//! Servidor bridge/1.7: dispatch único stdio+HTTP (espelho de
//! `common/bridge-server.mjs`), ingestão de eventos do backend
//! (equivalente aos handlers do socket em server.mjs) e handlers
//! de cada método com a semântica Node.

use crate::backend::*;
use crate::format::{build_conversation, kind_from_mime, url_encode_component, ConversationParts};
use crate::jobs::{self, JobState};
use crate::normalize::*;
use crate::store::{sanitize_media_id, ChatPatch, Store};
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use futures_util::StreamExt;
use serde_json::{json, Map, Value};
use sha1::{Digest, Sha1};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

pub const MESSAGES_PAGE_DEFAULT_LIMIT: i64 = 50;
pub const MESSAGES_PAGE_MAX_LIMIT: i64 = 200;
pub const MEDIA_FILE_MAX_BYTES: usize = 256 * 1024 * 1024;
pub const MEDIA_INLINE_MAX_DEFAULT_BYTES: usize = 8 * 1024 * 1024;

pub fn media_inline_max_bytes_from(raw: Option<&str>) -> usize {
    if let Some(s) = raw {
        let t = s.trim();
        if !t.is_empty() && t.chars().all(|c| c.is_ascii_digit()) {
            if let Ok(n) = t.parse::<usize>() {
                if n > 0 {
                    return n;
                }
            }
        }
    }
    MEDIA_INLINE_MAX_DEFAULT_BYTES
}

#[derive(Clone, Default)]
pub struct AuthState {
    pub state: String, // logged_out | waiting_qr | logged_in | error
    pub detail: Option<String>,
    pub qr: Option<String>,
}

pub struct MediaOut {
    pub bytes: Vec<u8>,
    pub content_type: String,
    pub filename: Option<String>,
}

pub struct App {
    pub store: Arc<Store>,
    pub backend: Arc<dyn Backend>,
    pub jobs: Arc<JobState>,
    auth: Mutex<AuthState>,
    token: Option<String>,
    inline_max: usize,
    subscribers: Mutex<Vec<mpsc::UnboundedSender<Value>>>,
    pub session_dir: PathBuf,
    pub offline: bool,
}

impl App {
    pub fn new(
        store: Arc<Store>,
        backend: Arc<dyn Backend>,
        session_dir: PathBuf,
        token: Option<String>,
        inline_max: usize,
        offline: bool,
    ) -> Self {
        App {
            store,
            backend,
            jobs: Arc::new(JobState::default()),
            auth: Mutex::new(AuthState {
                state: "logged_out".into(),
                detail: if offline { Some("modo offline (teste)".into()) } else { None },
                qr: None,
            }),
            token,
            inline_max,
            subscribers: Mutex::new(Vec::new()),
            session_dir,
            offline,
        }
    }

    pub fn auth_state(&self) -> AuthState {
        self.auth.lock().unwrap().clone()
    }

    pub async fn is_logged_in(&self) -> bool {
        self.auth.lock().unwrap().state == "logged_in" && self.backend.is_logged_in().await
    }

    async fn require_logged_in(&self) -> BridgeResult<()> {
        if self.is_logged_in().await {
            Ok(())
        } else {
            Err(not_connected())
        }
    }

    pub fn subscribe(&self) -> mpsc::UnboundedReceiver<Value> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.subscribers.lock().unwrap().push(tx);
        rx
    }

    pub async fn broadcast(&self, ev: Value) {
        let mut subs = self.subscribers.lock().unwrap();
        subs.retain(|tx| tx.send(ev.clone()).is_ok());
    }

    pub async fn broadcast_conversation_changed(self: &Arc<Self>, jid: &str) {
        if jid.is_empty() {
            return;
        }
        self.broadcast(json!({
            "type": "conversation.updated",
            "conversationId": format!("{}:{}", PROVIDER_ID, jid),
        }))
        .await;
        jobs::schedule_history_repair(self.clone());
    }

    async fn set_auth(&self, state: &str, detail: Option<String>) {
        {
            let mut a = self.auth.lock().unwrap();
            a.state = state.to_string();
            a.detail = detail.clone();
        }
        let mut ev = Map::new();
        ev.insert("type".into(), json!("login.updated"));
        ev.insert("state".into(), json!(state));
        if let Some(d) = detail {
            ev.insert("detail".into(), json!(d));
        }
        self.broadcast(Value::Object(ev)).await;
    }

    pub async fn subscribe_presence(&self, jid: &str) {
        if jid.is_empty() || jid == "status@broadcast" {
            return;
        }
        {
            let mut set = self.jobs.presence_subscribed.lock().unwrap();
            if set.contains(jid) {
                return;
            }
            set.insert(jid.to_string());
        }
        self.backend.subscribe_presence(jid).await;
    }

    /// Arranca a ligação do backend (pairing/reconnect) com o sink de ingestão.
    pub fn start_backend(self: &Arc<Self>) {
        if self.offline {
            return;
        }
        let app = self.clone();
        let sink: Sink = Arc::new(move |ev: BackendEvent| {
            let app = app.clone();
            tokio::spawn(async move {
                app.handle_event(ev).await;
            });
        });
        let backend = self.backend.clone();
        tokio::spawn(async move {
            backend.start(sink).await;
        });
    }

    pub async fn shutdown(&self) {
        self.store.shutdown();
    }

    // ---------- ingestão de eventos (equivalente aos handlers do socket) ----------

    pub async fn handle_event(self: &Arc<Self>, ev: BackendEvent) {
        match ev {
            BackendEvent::Qr(qr_string) => {
                let url = qr_to_data_url(&qr_string);
                self.auth.lock().unwrap().qr = Some(url);
                self.set_auth(
                    "waiting_qr",
                    Some("Lê o QR com WhatsApp → Definições → Dispositivos ligados".into()),
                )
                .await;
            }
            BackendEvent::LoggedIn { self_jid, self_lid, self_name } => {
                self.auth.lock().unwrap().qr = None;
                // Nome do perfil próprio alimenta pushNames do self (nunca inventado).
                let pn = if is_pn_jid(&self_jid) {
                    bare_jid(&self_jid)
                } else if is_pn_jid(&self_lid) {
                    bare_jid(&self_lid)
                } else {
                    bare_jid(&self_jid)
                };
                let lid = if is_lid_jid(&self_lid) {
                    bare_jid(&self_lid)
                } else if is_lid_jid(&self_jid) {
                    bare_jid(&self_jid)
                } else {
                    String::new()
                };
                self.store.set_self(&pn, &self_name);
                if !pn.is_empty() && !lid.is_empty() {
                    self.store.register_lid_alias(&lid, &pn);
                }
                if !self_name.trim().is_empty() {
                    if !pn.is_empty() {
                        self.store.remember_push_name(&pn, &self_name);
                    }
                    if !lid.is_empty() {
                        self.store.remember_push_name(&lid, &self_name);
                    }
                    self.store.set_self(&pn, &self_name);
                }
                self.set_auth("logged_in", None).await;
                let changed = self.store.repair_stored_history();
                for jid in changed {
                    self.broadcast_conversation_changed(&jid).await;
                }
                for jid in self.store.chat_jids() {
                    self.subscribe_presence(&jid).await;
                }
                let app = self.clone();
                tokio::spawn(async move {
                    jobs::refresh_participating_groups(&app).await;
                });
                let app = self.clone();
                tokio::spawn(async move {
                    jobs::resolve_known_lid_aliases(&app).await;
                });
                tokio::spawn(jobs::backfill_missing_names(self.clone()));
                tokio::spawn(jobs::refresh_abouts(self.clone(), false));
            }
            BackendEvent::LoggedOut => {
                self.set_auth("logged_out", Some("Sessão terminada no WhatsApp".into())).await;
                let backend = self.backend.clone();
                tokio::spawn(async move {
                    backend.restart_pairing().await;
                });
            }
            BackendEvent::ConnectionError { detail } => {
                self.set_auth("error", Some(detail)).await;
            }
            BackendEvent::ChatUpsert(list) | BackendEvent::ChatUpdate(list) => {
                let mut first_new = String::new();
                for chat in &list {
                    let id = chat.get("id").and_then(|v| v.as_str()).unwrap_or("");
                    if id.is_empty() || id == "status@broadcast" {
                        continue;
                    }
                    let jid = self.store.canonical_dm_jid(id);
                    let is_new = self.store.get_chat(&jid).is_none();
                    let title = chat
                        .get("name")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.is_empty())
                        .or_else(|| chat.get("subject").and_then(|v| v.as_str()))
                        .map(|s| s.to_string());
                    self.store.remember_chat(
                        &jid,
                        ChatPatch {
                            title,
                            unread: chat.get("unreadCount").and_then(|v| v.as_i64()),
                            archived: chat.get("conversationArchived").and_then(|v| v.as_bool()),
                            ..Default::default()
                        },
                    );
                    self.subscribe_presence(&jid).await;
                    if is_new && first_new.is_empty() {
                        first_new = jid;
                    }
                }
                if !first_new.is_empty() {
                    self.broadcast_conversation_changed(&first_new).await;
                }
            }
            BackendEvent::Contacts(list) => {
                let out = self.store.remember_contacts(&list);
                for jid in &out.avatar_force {
                    jobs::enqueue_avatar(self, jid, true).await;
                }
                for jid in &out.avatar_cleared {
                    if self.store.clear_avatar(jid) {
                        self.broadcast_conversation_changed(jid).await;
                    }
                }
                if !out.first_changed.is_empty() {
                    self.broadcast_conversation_changed(&out.first_changed).await;
                }
            }
            BackendEvent::LidMapping(pairs) => {
                let mut changed = String::new();
                for pair in &pairs {
                    let lid = pair.get("lid").and_then(|v| v.as_str()).unwrap_or("");
                    let pn = pair.get("pn").and_then(|v| v.as_str()).unwrap_or("");
                    if !lid.is_empty() && !pn.is_empty() && self.store.register_lid_alias(lid, pn) {
                        changed = bare_jid(pn);
                    }
                }
                if !changed.is_empty() {
                    self.broadcast_conversation_changed(&changed).await;
                }
            }
            BackendEvent::HistorySync { chats, messages, contacts, lid_pn_mappings } => {
                for pair in &lid_pn_mappings {
                    let lid = pair.get("lid").and_then(|v| v.as_str()).unwrap_or("");
                    let pn = pair.get("pn").and_then(|v| v.as_str()).unwrap_or("");
                    if !lid.is_empty() && !pn.is_empty() {
                        self.store.register_lid_alias(lid, pn);
                    }
                }
                let out = self.store.remember_contacts(&contacts);
                if !out.first_changed.is_empty() {
                    jobs::schedule_history_repair(self.clone());
                }
                for chat in &chats {
                    let id = chat.get("id").and_then(|v| v.as_str()).unwrap_or("");
                    if id.is_empty() || id == "status@broadcast" {
                        continue;
                    }
                    let jid = self.store.canonical_dm_jid(id);
                    let title = chat
                        .get("name")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.is_empty())
                        .or_else(|| chat.get("subject").and_then(|v| v.as_str()))
                        .map(|s| s.to_string());
                    self.store.remember_chat(
                        &jid,
                        ChatPatch {
                            title,
                            unread: chat.get("unreadCount").and_then(|v| v.as_i64()),
                            archived: chat.get("conversationArchived").and_then(|v| v.as_bool()),
                            ..Default::default()
                        },
                    );
                    self.subscribe_presence(&jid).await;
                }
                let mut sorted = messages;
                sorted.sort_by_key(|m| {
                    m.raw
                        .get("messageTimestamp")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0)
                });
                for inbound in &sorted {
                    self.store.learn_push_name_from_raw(&inbound.raw);
                    if let Some(norm) = self.normalize_inbound(&inbound.raw) {
                        self.store.apply_message(&norm, &inbound.ref_json, true);
                    }
                }
            }
            BackendEvent::MessageUpsert { messages, append_only } => {
                for inbound in &messages {
                    self.store.learn_push_name_from_raw(&inbound.raw);
                    let remote = inbound
                        .raw
                        .get("key")
                        .and_then(|k| k.get("remoteJid"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    self.subscribe_presence(&remote).await;
                    if let Some(reaction) = reaction_of(&inbound.raw) {
                        if let Some(target_id) = &reaction.target_id {
                            let chat_jid = self.store.canonical_dm_jid(&remote);
                            let full_target = format!("{chat_jid}:{target_id}");
                            let emoji = reaction.emoji.clone();
                            if let Some(updated) = self.store.replace_message(&chat_jid, &full_target, |prev| {
                                let mut next = prev.clone();
                                next.as_object_mut()
                                    .unwrap()
                                    .insert("reactions".into(), json!([emoji]));
                                Some(next)
                            }) {
                                self.broadcast(json!({
                                    "type": "message.updated",
                                    "conversationId": updated.get("conversationId").cloned().unwrap_or(Value::Null),
                                    "message": updated,
                                }))
                                .await;
                            }
                        }
                        continue;
                    }
                    let chat_jid = self.store.canonical_dm_jid(&remote);
                    if is_group_jid(&chat_jid) {
                        jobs::ensure_group_metadata_spawn(self.clone(), &chat_jid);
                    }
                    let Some(norm) = self.normalize_inbound(&inbound.raw) else { continue };
                    if let Some(edited_of) = &norm.edited_of_id {
                        let text = norm.message.get("text").and_then(|v| v.as_str()).unwrap_or("").to_string();
                        let edited_of = edited_of.clone();
                        let external = norm.external_id.clone();
                        if let Some(updated) = self.store.replace_message(&external, &edited_of, |prev| {
                            let mut next = prev.clone();
                            if let Some(obj) = next.as_object_mut() {
                                obj.insert("text".into(), json!(text));
                                obj.insert("edited".into(), json!(true));
                                obj.insert("editedAt".into(), json!(now_ms()));
                            }
                            Some(next)
                        }) {
                            self.broadcast(json!({
                                "type": "message.updated",
                                "conversationId": updated.get("conversationId").cloned().unwrap_or(Value::Null),
                                "message": updated,
                            }))
                            .await;
                        }
                        continue;
                    }
                    self.apply_and_broadcast(&norm, &inbound.ref_json, append_only, false).await;
                }
            }
            BackendEvent::MessageUpdate(updates) => {
                for upd in &updates {
                    let Some(key) = upd.get("key") else { continue };
                    let Some(update) = upd.get("update") else { continue };
                    let wa_id = key.get("id").and_then(|v| v.as_str()).unwrap_or("");
                    let remote = key.get("remoteJid").and_then(|v| v.as_str()).unwrap_or("");
                    if wa_id.is_empty() || remote.is_empty() {
                        continue;
                    }
                    let chat_jid = self.store.canonical_dm_jid(remote);
                    let id = format!("{chat_jid}:{wa_id}");
                    if let Some(edited) = extract_edited_content(update) {
                        if update.get("message").is_some() {
                            let text = edited.text.clone();
                            let ts_raw = update
                                .get("messageTimestamp")
                                .and_then(|v| v.as_i64())
                                .unwrap_or(0);
                            let edited_at = if ts_raw > 0 { ts_raw * 1000 } else { now_ms() };
                            if let Some(updated) = self.store.replace_message(&chat_jid, &id, |prev| {
                                let mut next = prev.clone();
                                if let Some(obj) = next.as_object_mut() {
                                    obj.insert("text".into(), json!(text));
                                    obj.insert("edited".into(), json!(true));
                                    obj.insert("editedAt".into(), json!(edited_at));
                                }
                                Some(next)
                            }) {
                                self.broadcast(json!({
                                    "type": "message.updated",
                                    "conversationId": updated.get("conversationId").cloned().unwrap_or(Value::Null),
                                    "message": updated,
                                }))
                                .await;
                            }
                            continue;
                        }
                    }
                    let revoked = update.get("messageStubType").and_then(|v| v.as_i64()) == Some(1)
                        || update.get("revoked").and_then(|v| v.as_bool()) == Some(true);
                    if revoked {
                        if let Some(updated) = self.store.mark_message_deleted(&chat_jid, &id) {
                            self.broadcast(json!({
                                "type": "message.updated",
                                "conversationId": updated.get("conversationId").cloned().unwrap_or(Value::Null),
                                "message": updated,
                            }))
                            .await;
                        }
                        continue;
                    }
                    let Some(status_raw) = update.get("status").and_then(|v| v.as_i64()) else { continue };
                    let status = map_status(status_raw).to_string();
                    if let Some(updated) = self.store.replace_message(&chat_jid, &id, |prev| {
                        if prev.get("status").and_then(|v| v.as_str()) == Some(status.as_str()) {
                            return None;
                        }
                        let mut next = prev.clone();
                        next.as_object_mut().unwrap().insert("status".into(), json!(status));
                        Some(next)
                    }) {
                        self.broadcast(json!({
                            "type": "message.updated",
                            "conversationId": updated.get("conversationId").cloned().unwrap_or(Value::Null),
                            "message": updated,
                        }))
                        .await;
                    }
                }
            }
            BackendEvent::MessageDelete(keys) => {
                for key in &keys {
                    let id = key.get("id").and_then(|v| v.as_str()).unwrap_or("");
                    let remote = key.get("remoteJid").and_then(|v| v.as_str()).unwrap_or("");
                    if id.is_empty() || remote.is_empty() {
                        continue;
                    }
                    let chat_jid = self.store.canonical_dm_jid(remote);
                    let full = format!("{chat_jid}:{id}");
                    if let Some(updated) = self.store.mark_message_deleted(&chat_jid, &full) {
                        self.broadcast(json!({
                            "type": "message.updated",
                            "conversationId": updated.get("conversationId").cloned().unwrap_or(Value::Null),
                            "message": updated,
                        }))
                        .await;
                    }
                }
            }
            BackendEvent::Presence(update) => {
                for t in presence_typing_of(&update) {
                    let conv_id = self.store.canonical_dm_jid(&t.external_id);
                    let in_group = is_group_jid(&conv_id);
                    let author_id = t.author_id.as_ref().map(|a| {
                        if in_group {
                            self.store.canonical_group_author(a)
                        } else {
                            a.clone()
                        }
                    });
                    let author_name = author_id
                        .as_ref()
                        .map(|a| self.store.resolved_name_for(a))
                        .unwrap_or_default();
                    let mut ev = Map::new();
                    ev.insert("type".into(), json!("typing"));
                    ev.insert("conversationId".into(), json!(format!("{PROVIDER_ID}:{conv_id}")));
                    ev.insert("typing".into(), json!(t.typing));
                    if let Some(a) = &author_id {
                        if !a.is_empty() {
                            ev.insert("authorId".into(), json!(a));
                        }
                    }
                    if !author_name.is_empty() {
                        ev.insert("authorName".into(), json!(author_name));
                    }
                    self.broadcast(Value::Object(ev)).await;
                }
            }
            BackendEvent::GroupUpdate(list) | BackendEvent::GroupUpsert(list) => {
                let mut first_changed = String::new();
                for group in &list {
                    let id = group.get("id").and_then(|v| v.as_str()).unwrap_or("");
                    if id.is_empty() || id == "status@broadcast" {
                        continue;
                    }
                    let jid = bare_jid(id);
                    let meta = self.store.ingest_group_metadata(group);
                    let subject = meta.as_ref().map(|m| m.1.clone()).unwrap_or_default();
                    let mut changed = meta.map(|m| m.2).unwrap_or(false);
                    let prev = self.store.get_chat(&jid);
                    match prev {
                        None => {
                            self.store.remember_chat(
                                &jid,
                                ChatPatch {
                                    title: Some(if subject.is_empty() { fallback_title(&jid) } else { subject.clone() }),
                                    ..Default::default()
                                },
                            );
                            self.subscribe_presence(&jid).await;
                            changed = true;
                        }
                        Some(prev_chat) => {
                            if !subject.is_empty() && prev_chat.title != subject {
                                self.store.remember_chat(
                                    &jid,
                                    ChatPatch { title: Some(subject.clone()), ..Default::default() },
                                );
                                self.subscribe_presence(&jid).await;
                                changed = true;
                            }
                        }
                    }
                    if changed && first_changed.is_empty() {
                        first_changed = jid;
                    }
                }
                if !first_changed.is_empty() {
                    self.broadcast_conversation_changed(&first_changed).await;
                }
            }
        }
    }

    fn normalize_inbound(&self, raw: &Value) -> Option<Normalized> {
        let opts = self.opts_for_raw(raw);
        normalize_message(raw, &opts)
    }

    fn opts_for_raw(&self, raw: &Value) -> NormalizeOpts {
        let key = raw.get("key").cloned().unwrap_or(Value::Null);
        let remote = key.get("remoteJid").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let canonical = self.store.canonical_dm_jid(&remote);
        let from_me = key.get("fromMe").and_then(|v| v.as_bool()).unwrap_or(false);
        let participant = key.get("participant").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let raw_author = if is_group_jid(&canonical) {
            if !participant.is_empty() {
                participant.clone()
            } else if from_me {
                self.store.self_jid()
            } else {
                String::new()
            }
        } else {
            canonical.clone()
        };
        let resolved_author = if raw_author.is_empty() {
            None
        } else {
            Some(self.store.canonical_group_author(&raw_author))
        };
        let author_name = if raw_author.is_empty() {
            None
        } else {
            let n = self.store.resolved_name_for(&raw_author);
            if n.is_empty() { None } else { Some(n) }
        };
        NormalizeOpts {
            my_jid: self.store.self_jid(),
            resolved_remote_jid: if canonical == remote { None } else { Some(canonical.clone()) },
            chat_title: self.store.title_for_chat(&canonical),
            self_name: self.store.own_display_name(),
            resolved_author_jid: resolved_author,
            author_name_for: author_name,
        }
    }

    async fn apply_and_broadcast(&self, norm: &Normalized, ref_json: &Value, silent: bool, from_history: bool) -> Value {
        let outcome = self.store.apply_message(norm, ref_json, from_history);
        if !silent {
            if outcome.is_new_message {
                self.broadcast(json!({
                    "type": "message.created",
                    "conversationId": outcome.stored.get("conversationId").cloned().unwrap_or(Value::Null),
                    "message": outcome.stored,
                    "conversationTitle": self.store.title_for_chat(&norm.external_id),
                }))
                .await;
                if !outcome.had_chat {
                    self.broadcast(json!({
                        "type": "conversation.updated",
                        "conversationId": outcome.stored.get("conversationId").cloned().unwrap_or(Value::Null),
                    }))
                    .await;
                }
            } else {
                self.broadcast(json!({
                    "type": "message.updated",
                    "conversationId": outcome.stored.get("conversationId").cloned().unwrap_or(Value::Null),
                    "message": outcome.stored,
                }))
                .await;
            }
        }
        outcome.stored
    }

    // ---------- dispatch (stdio + HTTP partilham) ----------

    pub async fn dispatch(self: &Arc<Self>, method: &str, params: &Value) -> BridgeResult<Value> {
        match method {
            "health" => Ok(json!({"ok": true})),
            "capabilities" => Ok(json!({
                "capabilities": CAPABILITIES,
                "protocol": "bridge/1.7",
                "features": ["messages.page", "media.file"],
            })),
            "conversations" => self.conversations_handler().await,
            "messages" => {
                let conversation_id = params
                    .get("conversationId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let wants_page = params.get("limit").is_some_and(|v| !v.is_null())
                    || params.get("before").is_some_and(|v| !v.is_null());
                let list = self.messages_handler(&conversation_id).await;
                if !wants_page {
                    return Ok(Value::Array(list));
                }
                paginate_messages(&list, params)
            }
            "send" => self.send_handler(params).await,
            "edit" => {
                self.edit_handler(params).await?;
                Ok(json!({"ok": true}))
            }
            "react" => {
                self.react_handler(params).await?;
                Ok(json!({"ok": true}))
            }
            "typing" => {
                self.typing_handler(params).await?;
                Ok(json!({"ok": true}))
            }
            "read" => {
                self.read_handler(params).await?;
                Ok(json!({"ok": true}))
            }
            "delete" => {
                self.delete_handler(params).await?;
                Ok(json!({"ok": true}))
            }
            "search" => Err(BridgeError::with_status("search não implementado nesta bridge", 501)),
            "hide" => Err(BridgeError::with_status("hide não implementado nesta bridge", 404)),
            "getMedia" => {
                let id = params.get("id").and_then(|v| v.as_str()).unwrap_or("");
                let media = self.get_media_bytes(id).await;
                match media {
                    None => Err(BridgeError::not_found(format!("media not found: {id}"))),
                    Some(m) => {
                        if m.bytes.len() > self.inline_max {
                            return Err(BridgeError::with_status(
                                "media demasiado grande para getMedia inline; usa getMediaFile",
                                413,
                            ));
                        }
                        let mut out = Map::new();
                        out.insert("contentType".into(), json!(m.content_type));
                        if let Some(f) = m.filename {
                            out.insert("filename".into(), json!(f));
                        }
                        out.insert("dataBase64".into(), json!(B64.encode(&m.bytes)));
                        Ok(Value::Object(out))
                    }
                }
            }
            "getMediaFile" => {
                let id = params.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
                self.get_media_file(&id).await.map(|(path, ct, size, filename)| {
                    let mut out = Map::new();
                    out.insert("path".into(), json!(path));
                    out.insert("contentType".into(), json!(ct));
                    out.insert("sizeBytes".into(), json!(size));
                    if let Some(f) = filename {
                        out.insert("filename".into(), json!(f));
                    }
                    Value::Object(out)
                })
            }
            "authStatus" => self.auth_status().await,
            "authQr" => {
                let qr = self.auth_qr().await;
                Ok(json!({"qr": qr}))
            }
            "authCookie" => Err(BridgeError::with_status(
                "O WhatsApp usa QR, não cookies. Usa o fluxo QR.",
                400,
            )),
            "authLogout" => {
                self.auth_logout().await?;
                Ok(json!({"ok": true}))
            }
            "setupInstall" => Err(BridgeError::with_status("setup não suportado nesta bridge", 501)),
            "setupCancel" => Err(BridgeError::with_status("setup não suportado nesta bridge", 501)),
            _ => Err(BridgeError::not_found(format!("método desconhecido: {method}"))),
        }
    }

    async fn conversations_handler(self: &Arc<Self>) -> BridgeResult<Value> {
        if self.auth.lock().unwrap().state != "logged_in" {
            return Ok(json!([]));
        }
        // Resolve LID->PN em falta (mapeamento local da lib), máx 50.
        let mut pending: HashSet<String> = HashSet::new();
        for jid in self.store.chat_jids() {
            let bare = bare_jid(&jid);
            if is_lid_jid(&bare) && self.store.lid_to_pn(&bare).is_empty() {
                pending.insert(bare);
            }
        }
        for (jid, _) in self.store.contacts_snapshot() {
            if is_lid_jid(&jid) && self.store.lid_to_pn(&jid).is_empty() {
                pending.insert(jid);
            }
        }
        for lid in pending.into_iter().take(50) {
            if let Some(pn) = self.backend.resolve_lid_alias(&lid).await {
                if !pn.is_empty() {
                    self.store.register_lid_alias(&lid, &pn);
                }
            }
        }
        if self.store.migrate_known_lid_chats() {
            // persistência é write-through no SQLite
        }
        let mut entries: Vec<Value> = Vec::new();
        let mut covered: HashSet<String> = HashSet::new();
        let mut seen: HashSet<String> = HashSet::new();
        let mut mark_covered = |jid: &str, covered: &mut HashSet<String>, seen: &mut HashSet<String>| {
            let bare = bare_jid(jid);
            if bare.is_empty() {
                return;
            }
            seen.insert(bare.clone());
            covered.insert(bare.clone());
            if is_lid_jid(&bare) {
                let pn = self.store.lid_to_pn(&bare);
                if !pn.is_empty() {
                    covered.insert(pn);
                }
            } else if is_pn_jid(&bare) {
                let lid = self.store.pn_to_lid(&bare);
                if !lid.is_empty() {
                    covered.insert(lid);
                }
            }
        };
        let mut pending_group_fetches: Vec<String> = Vec::new();
        for jid in self.store.chat_jids() {
            if is_group_jid(&jid) && self.store.is_community(&jid) {
                mark_covered(&jid, &mut covered, &mut seen);
                continue;
            }
            let chat = match self.store.get_chat(&jid) {
                Some(c) => c,
                None => continue,
            };
            let latest_ts = self.store.latest_message_ts(&jid);
            jobs::enqueue_avatar(self, &jid, false).await;
            let avatar_url = self.store.avatar_url_for(&jid);
            let is_group = is_group_jid(&jid);
            let members = if is_group {
                let m = self.store.group_members_for(&jid);
                if m.is_empty() { None } else { Some(Value::Array(m)) }
            } else {
                None
            };
            let description = if is_group {
                self.store
                    .get_group(&jid)
                    .and_then(|g| g.get("description").and_then(|v| v.as_str()).map(|s| s.trim().to_string()))
                    .unwrap_or_default()
            } else {
                String::new()
            };
            // Snapshot do espaço-mãe (a comunidade-mãe nunca é conversa).
            let space = if is_group {
                self.space_snapshot_for(&jid).await
            } else {
                None
            };
            let is_space_announce = is_group
                && self
                    .store
                    .get_group(&jid)
                    .and_then(|g| g.get("isCommunityAnnounce").cloned())
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
            if is_group {
                let n = self
                    .store
                    .get_group(&jid)
                    .and_then(|g| g.get("participants").and_then(|v| v.as_array()).map(|a| a.len()))
                    .unwrap_or(0);
                if n == 0 {
                    pendingGroup_fetches_push(&mut pending_group_fetches, &jid);
                }
            }
            let title = conversation_title(
                &jid,
                &chat.title,
                &self
                    .store
                    .contact_name_for(&jid)
                    .if_empty_then(|| if is_group { String::new() } else { self.store.push_name_for(&jid) }),
            );
            entries.push(build_conversation(
                PROVIDER_ID,
                &jid,
                "whatsapp",
                PLATFORM_NAME,
                ConversationParts {
                    title: well_formed(&title),
                    kind: if is_group { "group".into() } else { "dm".into() },
                    unread: chat.unread,
                    archived: chat.archived,
                    ts: if latest_ts != 0 { latest_ts } else { chat.ts },
                    preview: well_formed(&chat.preview),
                    encryption_note: Some("E2EE WhatsApp".into()),
                    avatar_url,
                    members,
                    description: if description.is_empty() { None } else { Some(description) },
                    space,
                    is_space_announce,
                    ..Default::default()
                },
            ));
            mark_covered(&jid, &mut covered, &mut seen);
        }
        for jid in pending_group_fetches.into_iter().take(3) {
            jobs::ensure_group_metadata_spawn(self.clone(), &jid);
        }
        // Placeholders de contactos (ts 0, sem não-lidas) para "New Message".
        let mut listed: HashSet<String> = HashSet::new();
        let mut add_placeholder = |jid: &str, name: &str, entries: &mut Vec<Value>| {
            let bare = bare_jid(jid);
            if name.trim().is_empty() || bare.is_empty() || covered.contains(&bare) {
                return;
            }
            let pn = if is_pn_jid(&bare) { bare.clone() } else { self.store.lid_to_pn(&bare) };
            let lid = if is_lid_jid(&bare) { bare.clone() } else { self.store.pn_to_lid(&bare) };
            if (!pn.is_empty() && covered.contains(&pn)) || (!lid.is_empty() && covered.contains(&lid)) {
                return;
            }
            let canonical = if !pn.is_empty() { pn } else if !lid.is_empty() { lid } else { bare };
            if listed.contains(&canonical) || seen.contains(&canonical) {
                return;
            }
            listed.insert(canonical.clone());
            let avatar_url = self.store.avatar_url_for(&canonical);
            entries.push(build_conversation(
                PROVIDER_ID,
                &canonical,
                "whatsapp",
                PLATFORM_NAME,
                ConversationParts {
                    title: well_formed(&conversation_title(&canonical, "", name)),
                    kind: "dm".into(),
                    unread: 0,
                    ts: 0,
                    preview: String::new(),
                    encryption_note: Some("E2EE WhatsApp".into()),
                    avatar_url,
                    ..Default::default()
                },
            ));
        };
        for (jid, name) in self.store.contacts_snapshot() {
            add_placeholder(&jid, &name, &mut entries);
        }
        for (jid, name) in self.store.push_names_snapshot() {
            add_placeholder(&jid, &name, &mut entries);
        }
        // avatares dos placeholders também entram na fila (como no Node)
        for e in &entries {
            if e.get("ts").and_then(|v| v.as_i64()) == Some(0) {
                if let Some(ext) = e.get("externalId").and_then(|v| v.as_str()) {
                    jobs::enqueue_avatar(self, ext, false).await;
                }
            }
        }
        entries.sort_by_key(|e| std::cmp::Reverse(e.get("sortKey").and_then(|v| v.as_i64()).unwrap_or(0)));
        Ok(Value::Array(entries))
    }

    async fn space_snapshot_for(self: &Arc<Self>, jid: &str) -> Option<Value> {
        let meta = self.store.get_group(jid)?;
        let parent_id = meta.get("linkedParent").and_then(|v| v.as_str())?.to_string();
        if parent_id.is_empty() || parent_id == bare_jid(jid) {
            return None;
        }
        jobs::enqueue_avatar(self, &parent_id, false).await;
        let parent_meta = self.store.get_group(&parent_id);
        let parent_title = parent_meta
            .as_ref()
            .and_then(|m| m.get("subject").and_then(|v| v.as_str()).map(|s| s.to_string()))
            .filter(|s| !s.is_empty())
            .or_else(|| self.store.get_chat(&parent_id).map(|c| c.title))
            .unwrap_or_else(|| fallback_title(&parent_id));
        let p_avatar = self.store.avatar_url_for(&parent_id);
        let p_desc = parent_meta
            .as_ref()
            .and_then(|m| m.get("description").and_then(|v| v.as_str()).map(|s| s.trim().to_string()))
            .unwrap_or_default();
        let mut m = Map::new();
        m.insert("id".into(), json!(parent_id));
        m.insert("title".into(), json!(well_formed(&parent_title)));
        if !p_desc.is_empty() {
            m.insert("description".into(), json!(well_formed(&p_desc)));
        }
        if let Some(u) = p_avatar {
            m.insert("avatarUrl".into(), json!(u));
        }
        Some(Value::Object(m))
    }

    async fn messages_handler(&self, external_id_in: &str) -> Vec<Value> {
        let mut external_id = strip_provider(external_id_in).to_string();
        let bare = bare_jid(&external_id);
        let migrated = if is_lid_jid(&bare) { self.store.lid_to_pn(&bare) } else { String::new() };
        if !migrated.is_empty()
            && self.store.get_chat(&migrated).is_some()
            && self.store.list_messages(&external_id).is_empty()
            && !self.store.list_messages(&migrated).is_empty()
        {
            external_id = migrated;
        }
        let list = self.store.list_messages(&external_id);
        if !is_group_jid(&external_id) {
            return list;
        }
        list.into_iter()
            .map(|m| {
                let author_id = m.get("authorId").and_then(|v| v.as_str()).unwrap_or("");
                if author_id.is_empty() {
                    return m;
                }
                let canon = self.store.canonical_group_author(author_id);
                if canon.is_empty() || canon == author_id {
                    m
                } else {
                    let mut next = m.clone();
                    next.as_object_mut()
                        .unwrap()
                        .insert("authorId".into(), json!(canon));
                    next
                }
            })
            .collect()
    }

    async fn send_handler(self: &Arc<Self>, params: &Value) -> BridgeResult<Value> {
        self.require_logged_in().await?;
        let conversation_id_raw = params.get("conversationId").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let conversation_id = strip_provider(&conversation_id_raw);
        let text = params.get("text").and_then(|v| v.as_str()).map(|s| s.to_string());
        let reply_to = params.get("replyTo").cloned();
        let reply_ref: Option<Value> = match &reply_to {
            Some(rt) if !rt.is_null() => self
                .store
                .find_ref_by_reply(&conversation_id, rt)
                .map(|rec| rec.ref_json),
            _ => None,
        };
        let send_one_media = |app: &Arc<Self>, media: MediaSend, is_first: bool| {
            let app = app.clone();
            let chat = conversation_id.clone();
            let reply = if is_first { reply_ref.clone() } else { None };
            async move {
                let sent = app.backend.send_media(&chat, media, reply).await?;
                app.stored_from_sent(&sent)
            }
        };
        let attachments = params.get("attachments").and_then(|v| v.as_array()).cloned().unwrap_or_default();
        if !attachments.is_empty() {
            let mut stored: Option<Value> = None;
            for (i, att) in attachments.iter().enumerate() {
                let name = att.get("name").and_then(|v| v.as_str()).unwrap_or("anexo").to_string();
                let data_b64 = att.get("dataBase64").and_then(|v| v.as_str()).unwrap_or("");
                if data_b64.is_empty() {
                    return Err(BridgeError::with_status(format!("Anexo \"{name}\" sem bytes para enviar."), 501));
                }
                let buffer = B64.decode(data_b64).map_err(|_| {
                    BridgeError::with_status(format!("Anexo \"{name}\" com base64 inválido."), 400)
                })?;
                let mime = att.get("mimeType").and_then(|v| v.as_str()).unwrap_or("application/octet-stream").to_string();
                let kind = att.get("kind").and_then(|v| v.as_str()).unwrap_or("").to_string();
                let caption = if i == 0 {
                    text.clone().filter(|t| !t.is_empty())
                } else {
                    None
                };
                let duration_ms = att.get("durationMs").and_then(|v| v.as_i64());
                let width = att.get("width").and_then(|v| v.as_i64());
                let height = att.get("height").and_then(|v| v.as_i64());
                let is_sticker = kind == "sticker" && mime == "image/webp" && width == Some(512) && height == Some(512);
                let media = if is_sticker {
                    MediaSend {
                        kind: "sticker".into(), mime_type: mime.clone(), name,
                        bytes: buffer, caption: None, duration_ms, width, height,
                        ptt: false, sticker: true,
                    }
                } else if kind == "image" || mime.starts_with("image/") {
                    MediaSend {
                        kind: "image".into(), mime_type: mime.clone(), name,
                        bytes: buffer, caption, duration_ms, width, height,
                        ptt: false, sticker: false,
                    }
                } else if kind == "voice" || kind == "audio" || mime.starts_with("audio/") {
                    let (bytes, audio_mime, ptt) = if kind == "voice" {
                        if mime.to_lowercase().contains("ogg") && mime.to_lowercase().contains("opus") {
                            eprintln!("[whatsapp] voice: push-to-talk nativo ({mime})");
                            (buffer, mime.clone(), true)
                        } else if let Some(transcoded) = transcode_voice_to_ogg_opus(&buffer, &mime).await {
                            eprintln!("[whatsapp] voice: {mime} transcodificado para ogg/opus via ffmpeg — push-to-talk");
                            (transcoded, "audio/ogg; codecs=opus".to_string(), true)
                        } else {
                            eprintln!("[whatsapp] voice: sem ffmpeg ou transcodificação falhou para {mime} — a enviar como áudio normal (ptt:false)");
                            (buffer, mime.clone(), false)
                        }
                    } else {
                        (buffer, mime.clone(), false)
                    };
                    MediaSend {
                        kind: if kind == "voice" { "voice".into() } else { "audio".into() },
                        mime_type: audio_mime, name,
                        bytes, caption: None, duration_ms, width, height,
                        ptt, sticker: false,
                    }
                } else if mime.starts_with("video/") {
                    MediaSend {
                        kind: "video".into(), mime_type: mime.clone(), name,
                        bytes: buffer, caption, duration_ms, width, height,
                        ptt: false, sticker: false,
                    }
                } else {
                    MediaSend {
                        kind: "document".into(), mime_type: mime.clone(), name,
                        bytes: buffer, caption, duration_ms, width, height,
                        ptt: false, sticker: false,
                    }
                };
                stored = Some(send_one_media(self, media, i == 0).await?);
            }
            return Ok(stored.unwrap_or(Value::Null));
        }
        let sent = self
            .backend
            .send_text(&conversation_id, text.as_deref().unwrap_or(""), reply_ref)
            .await?;
        self.stored_from_sent(&sent)
    }

    fn stored_from_sent(&self, sent: &SentMsg) -> BridgeResult<Value> {
        let opts = self.opts_for_raw(&sent.raw);
        let Some(norm) = normalize_message(&sent.raw, &opts) else {
            return Err(BridgeError::new("O WhatsApp não devolveu a mensagem enviada."));
        };
        let outcome = self.store.apply_message(&norm, &sent.ref_json, false);
        Ok(outcome.stored)
    }

    async fn ref_or_404(&self, message_id: &str, what: &str) -> BridgeResult<crate::store::RefRec> {
        self.store
            .find_ref(message_id)
            .ok_or_else(|| BridgeError::not_found(format!("Mensagem fora da sessão atual; impossível {what}.")))
    }

    async fn edit_handler(&self, params: &Value) -> BridgeResult<()> {
        self.require_logged_in().await?;
        let message_id = params.get("messageId").and_then(|v| v.as_str()).unwrap_or("");
        let rec = self.ref_or_404(message_id, "editar").await?;
        if is_legacy_ref(&rec.ref_json) {
            return Err(legacy_edit_err());
        }
        let text = params.get("text").and_then(|v| v.as_str()).unwrap_or("");
        self.backend.edit_message(&rec.ref_json, &rec.wa_key, text).await
    }

    async fn react_handler(&self, params: &Value) -> BridgeResult<()> {
        self.require_logged_in().await?;
        let message_id = params.get("messageId").and_then(|v| v.as_str()).unwrap_or("");
        let rec = self.ref_or_404(message_id, "reagir").await?;
        if is_legacy_ref(&rec.ref_json) {
            return Err(legacy_react_err());
        }
        let reaction = params.get("reaction").and_then(|v| v.as_str()).unwrap_or("");
        self.backend.react_message(&rec.ref_json, &rec.wa_key, reaction).await
    }

    async fn delete_handler(&self, params: &Value) -> BridgeResult<()> {
        self.require_logged_in().await?;
        let message_id = params.get("messageId").and_then(|v| v.as_str()).unwrap_or("");
        let rec = self.ref_or_404(message_id, "apagar").await?;
        if is_legacy_ref(&rec.ref_json) {
            return Err(legacy_delete_err());
        }
        self.backend.delete_message(&rec.ref_json, &rec.wa_key).await
    }

    async fn read_handler(self: &Arc<Self>, params: &Value) -> BridgeResult<()> {
        self.require_logged_in().await?;
        let ids = params.get("messageIds").and_then(|v| v.as_array()).cloned().unwrap_or_default();
        let recs: Vec<crate::store::RefRec> = ids
            .iter()
            .filter_map(|v| v.as_str())
            .filter_map(|id| self.store.find_ref(id))
            .collect();
        if recs.is_empty() {
            return Ok(());
        }
        let keys: Vec<Value> = recs.iter().map(|rec| rec.wa_key.clone()).collect();
        self.backend.read_receipts(keys).await?;
        // Sucesso no backend: zera o store local já (sem depender de um
        // ChatUpdate unreadCount=0 a seguir). remember_chat persiste em
        // SQLite de imediato; broadcast só quando o unread mudou.
        let mut seen: HashSet<String> = HashSet::new();
        let mut touched: Vec<String> = Vec::new();
        for rec in &recs {
            let jid = self.store.canonical_dm_jid(&rec.chat_jid);
            if jid.is_empty() || !seen.insert(jid.clone()) {
                continue;
            }
            let had_unread = self.store.get_chat(&jid).map(|c| c.unread).unwrap_or(0);
            self.store.remember_chat(
                &jid,
                ChatPatch {
                    unread: Some(0),
                    ..Default::default()
                },
            );
            if had_unread != 0 {
                touched.push(jid);
            }
        }
        for jid in &touched {
            self.broadcast_conversation_changed(jid).await;
        }
        Ok(())
    }

    async fn typing_handler(&self, params: &Value) -> BridgeResult<()> {
        self.require_logged_in().await?;
        let conversation_id = params.get("conversationId").and_then(|v| v.as_str()).unwrap_or("");
        if conversation_id.is_empty() {
            return Ok(());
        }
        let typing = params.get("typing").and_then(|v| v.as_bool()).unwrap_or(false);
        // Fire-and-forget: engole erros do backend (como no Node).
        self.backend.typing(&strip_provider(conversation_id), typing).await;
        Ok(())
    }

    async fn get_media_bytes(&self, id: &str) -> Option<MediaOut> {
        let media_id = id.to_string();
        if media_id.is_empty() {
            return None;
        }
        if let Some((bytes, ct)) = self.store.read_avatar_media(&media_id) {
            return Some(MediaOut { bytes, content_type: ct, filename: None });
        }
        if let Some((bytes, ct)) = self.store.read_cached_attachment(&media_id) {
            let filename = self
                .store
                .find_attachment(&media_id)
                .and_then(|(_, att)| att.get("name").and_then(|v| v.as_str()).map(|s| s.to_string()));
            return Some(MediaOut { bytes, content_type: ct, filename });
        }
        let found = self.store.find_attachment(&media_id)?;
        let (message_id, attachment) = found;
        let failed_at = self
            .jobs
            .media_failed_at
            .lock()
            .unwrap()
            .get(&media_id)
            .copied()
            .unwrap_or(0);
        if now_ms() - failed_at < jobs::MEDIA_RETRY_MS {
            return None;
        }
        if !self.is_logged_in().await {
            return None;
        }
        let Some(rec) = self.store.find_ref(&message_id) else {
            eprintln!("[whatsapp] sem referência tipada para descarregar media {media_id} ({message_id})");
            return None;
        };
        if is_legacy_ref(&rec.ref_json) {
            eprintln!("[whatsapp] sem dados originais para descarregar media {media_id} ({message_id}); reimporta o histórico completo");
            return None;
        }
        match self.backend.download_media(&rec.ref_json, &attachment).await {
            Some((bytes, returned_mime)) => {
                if bytes.is_empty() {
                    self.jobs.media_failed_at.lock().unwrap().insert(media_id, now_ms());
                    return None;
                }
                let mime = attachment
                    .get("mimeType")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_string())
                    .unwrap_or(returned_mime);
                let name = attachment.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
                self.store.cache_attachment_file(&media_id, &bytes, &mime, &name);
                self.jobs.media_failed_at.lock().unwrap().remove(&media_id);
                Some(MediaOut {
                    bytes,
                    content_type: mime,
                    filename: if name.is_empty() { None } else { Some(name) },
                })
            }
            None => {
                self.jobs.media_failed_at.lock().unwrap().insert(media_id, now_ms());
                None
            }
        }
    }

    async fn get_media_file(&self, id: &str) -> BridgeResult<(String, String, usize, Option<String>)> {
        let media = self
            .get_media_bytes(id)
            .await
            .ok_or_else(|| BridgeError::not_found("media não encontrada"))?;
        if media.bytes.len() > MEDIA_FILE_MAX_BYTES {
            return Err(BridgeError::with_status("media demasiado grande", 413));
        }
        let dir = self.session_dir.join("media");
        std::fs::create_dir_all(&dir).map_err(|e| BridgeError::new(e.to_string()))?;
        let file_name = served_media_file_name(id, &media.content_type, media.filename.as_deref());
        let dest = dir.join(&file_name);
        let up_to_date = std::fs::metadata(&dest)
            .map(|m| m.len() as usize == media.bytes.len())
            .unwrap_or(false);
        if !up_to_date {
            let tmp = dir.join(format!(".{file_name}.{}.tmp", std::process::id()));
            std::fs::write(&tmp, &media.bytes).map_err(|e| BridgeError::new(e.to_string()))?;
            std::fs::rename(&tmp, &dest).map_err(|e| {
                let _ = std::fs::remove_file(&tmp);
                BridgeError::new(e.to_string())
            })?;
        }
        Ok((format!("media/{file_name}"), media.content_type, media.bytes.len(), media.filename))
    }

    async fn auth_status(&self) -> BridgeResult<Value> {
        let a = self.auth.lock().unwrap().clone();
        let mut out = Map::new();
        out.insert("state".into(), json!(a.state));
        if let Some(d) = &a.detail {
            out.insert("detail".into(), json!(d));
        }
        if a.state == "logged_in" {
            let label = {
                let name = self.backend.self_profile_name().await;
                if !name.trim().is_empty() {
                    name
                } else {
                    user_part(&self.backend.self_jid().await)
                }
            };
            if !label.trim().is_empty() {
                out.insert("accountLabel".into(), json!(label));
            }
        }
        Ok(Value::Object(out))
    }

    async fn auth_qr(&self) -> Option<Value> {
        if let Some(qr) = self.auth.lock().unwrap().qr.clone() {
            return Some(json!(qr));
        }
        match self.backend.qr().await {
            Some(q) => Some(json!(qr_to_data_url(&q))),
            None => None,
        }
    }

    async fn auth_logout(&self) -> BridgeResult<()> {
        self.backend.logout().await;
        self.store.clear_all();
        let _ = std::fs::remove_file(self.session_dir.join("bridge-store.json"));
        self.jobs.presence_subscribed.lock().unwrap().clear();
        self.jobs.avatar_tried.lock().unwrap().clear();
        self.jobs.avatar_queued.lock().unwrap().clear();
        self.jobs.avatar_queue.lock().unwrap().clear();
        self.jobs.name_backfill_tried.lock().unwrap().clear();
        self.jobs.media_failed_at.lock().unwrap().clear();
        self.auth.lock().unwrap().qr = None;
        self.set_auth("logged_out", Some("Sessão local apagada".into())).await;
        Ok(())
    }

    fn authorized(&self, headers: &HeaderMap, path: &str, query_token: Option<&str>) -> bool {
        let Some(token) = &self.token else { return true };
        if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
            if let Some(bearer) = auth.strip_prefix("Bearer ").or_else(|| auth.strip_prefix("bearer ")) {
                if bearer == token.as_str() {
                    return true;
                }
            }
        }
        if headers.get("x-bridge-token").and_then(|v| v.to_str().ok()) == Some(token.as_str()) {
            return true;
        }
        path == "/events" && query_token == Some(token.as_str())
    }
}

// Os métodos que precisam de Arc<Self> (dispatch, conversas, envio)
// declaram `self: &Arc<Self>` diretamente.

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub fn strip_provider(id: &str) -> String {
    id.strip_prefix("com.strawberry.whatsapp:").unwrap_or(id).to_string()
}

trait IfEmptyThen {
    fn if_empty_then(self, f: impl FnOnce() -> String) -> String;
}
impl IfEmptyThen for String {
    fn if_empty_then(self, f: impl FnOnce() -> String) -> String {
        if self.is_empty() { f() } else { self }
    }
}

fn pendingGroup_fetches_push(v: &mut Vec<String>, jid: &str) {
    v.push(jid.to_string());
}

const MEDIA_EXT_BY_CONTENT_TYPE: &[(&str, &str)] = &[
    ("image/jpeg", "jpg"),
    ("image/png", "png"),
    ("image/webp", "webp"),
    ("image/gif", "gif"),
    ("image/svg+xml", "svg"),
    ("video/mp4", "mp4"),
    ("video/webm", "webm"),
    ("audio/mpeg", "mp3"),
    ("audio/ogg", "ogg"),
    ("audio/mp4", "m4a"),
    ("audio/wav", "wav"),
    ("audio/x-wav", "wav"),
    ("application/pdf", "pdf"),
];

pub fn media_extension(content_type: &str, filename: Option<&str>) -> String {
    let mime = content_type.split(';').next().unwrap_or("").trim().to_lowercase();
    for (m, ext) in MEDIA_EXT_BY_CONTENT_TYPE {
        if *m == mime {
            return ext.to_string();
        }
    }
    if let Some(name) = filename {
        if let Some(pos) = name.rfind('.') {
            let ext = &name[pos + 1..];
            if (1..=10).contains(&ext.len()) && ext.chars().all(|c| c.is_ascii_alphanumeric()) {
                return ext.to_lowercase();
            }
        }
    }
    "bin".to_string()
}

pub fn served_media_file_name(id: &str, content_type: &str, filename: Option<&str>) -> String {
    let safe: String = id
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' })
        .collect();
    let safe = safe.chars().take(64).collect::<String>();
    let safe = if safe.is_empty() { "media".to_string() } else { safe };
    let mut hasher = Sha1::new();
    hasher.update(id.as_bytes());
    let hash = format!("{:x}", hasher.finalize());
    format!("served-{safe}-{}.{}", &hash[..8], media_extension(content_type, filename))
}

/// Paginação bridge/1.7 sobre lista ascendente (sem limit/before → bare array
/// tratado pelo chamador; aqui devolve sempre a página quando chamado).
pub fn paginate_messages(list: &[Value], params: &Value) -> BridgeResult<Value> {
    let limit = parse_message_limit(params.get("limit"))?;
    let mut end = list.len();
    if let Some(before) = params.get("before").and_then(|v| v.as_str()) {
        if !before.is_empty() {
            let idx = list
                .iter()
                .position(|m| m.get("id").and_then(|v| v.as_str()) == Some(before))
                .ok_or_else(|| BridgeError::with_status("cursor inválido", 410))?;
            end = idx;
        }
    }
    let start = (end as i64 - limit).max(0) as usize;
    let page: Vec<Value> = list[start..end].to_vec();
    let has_more = start > 0;
    let mut out = Map::new();
    out.insert("messages".into(), Value::Array(page.clone()));
    out.insert("hasMore".into(), json!(has_more));
    if has_more {
        if let Some(first) = page.first() {
            if let Some(id) = first.get("id") {
                out.insert("nextCursor".into(), id.clone());
            }
        }
    }
    out.insert("total".into(), json!(list.len()));
    Ok(Value::Object(out))
}

pub fn parse_message_limit(raw: Option<&Value>) -> BridgeResult<i64> {
    let Some(raw) = raw.filter(|v| !v.is_null()) else {
        return Ok(MESSAGES_PAGE_DEFAULT_LIMIT);
    };
    let n: i64 = if let Some(i) = raw.as_i64() {
        if raw.as_f64().map(|f| f.fract() != 0.0).unwrap_or(false) {
            return Err(BridgeError::with_status("limit inválido", 400));
        }
        i
    } else if let Some(s) = raw.as_str() {
        let t = s.trim();
        if t.is_empty() || !t.chars().all(|c| c.is_ascii_digit()) {
            return Err(BridgeError::with_status("limit inválido", 400));
        }
        t.parse().map_err(|_| BridgeError::with_status("limit inválido", 400))?
    } else {
        return Err(BridgeError::with_status("limit inválido", 400));
    };
    if n <= 0 {
        return Err(BridgeError::with_status("limit inválido", 400));
    }
    Ok(n.min(MESSAGES_PAGE_MAX_LIMIT))
}

pub fn qr_to_data_url(qr: &str) -> String {
    if qr.starts_with("data:") {
        return qr.to_string();
    }
    match qrcode::QrCode::new(qr.as_bytes()) {
        Ok(code) => {
            let svg = code.render::<qrcode::render::svg::Color>().build();
            format!("data:image/svg+xml;base64,{}", B64.encode(svg.as_bytes()))
        }
        Err(_) => qr.to_string(),
    }
}

// ---------- ffmpeg (notas de voz) ----------

static FFMPEG_CACHE: OnceLock<bool> = OnceLock::new();

async fn ffmpeg_available() -> bool {
    if let Some(v) = FFMPEG_CACHE.get() {
        return *v;
    }
    let probe = tokio::process::Command::new("ffmpeg")
        .arg("-version")
        .kill_on_drop(true)
        .output();
    let ok = matches!(
        tokio::time::timeout(Duration::from_secs(5), probe).await,
        Ok(Ok(out)) if out.status.success()
    );
    let _ = FFMPEG_CACHE.set(ok);
    ok
}

pub async fn transcode_voice_to_ogg_opus(buffer: &[u8], mime: &str) -> Option<Vec<u8>> {
    if !ffmpeg_available().await {
        return None;
    }
    let m = mime.to_lowercase();
    let ext = if m.contains("webm") {
        "webm"
    } else if m.contains("mp4") || m.contains("m4a") || m.contains("aac") {
        "m4a"
    } else if m.contains("wav") {
        "wav"
    } else if m.contains("ogg") {
        "ogg"
    } else {
        "bin"
    };
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let stamp = format!("strawberry-voice-{}-{nanos}", std::process::id());
    let tmp = std::env::temp_dir();
    let in_path = tmp.join(format!("{stamp}-in.{ext}"));
    let out_path = tmp.join(format!("{stamp}-out.ogg"));
    let result = async {
        std::fs::write(&in_path, buffer).ok()?;
        let mut cmd = tokio::process::Command::new("ffmpeg");
        cmd.args(["-y", "-i"]).arg(&in_path).args([
            "-vn", "-c:a", "libopus", "-b:a", "32k", "-application", "voip",
        ]).arg(&out_path);
        cmd.kill_on_drop(true);
        let output = tokio::time::timeout(Duration::from_secs(30), cmd.output()).await.ok()?.ok()?;
        if !output.status.success() {
            eprintln!("[whatsapp] voice: ffmpeg falhou");
            return None;
        }
        let bytes = std::fs::read(&out_path).ok()?;
        if bytes.is_empty() { None } else { Some(bytes) }
    }
    .await;
    let _ = std::fs::remove_file(&in_path);
    let _ = std::fs::remove_file(&out_path);
    result
}

// ---------- HTTP ----------

const CORS_HEADERS: [(&str, &str); 3] = [
    ("Access-Control-Allow-Origin", "*"),
    ("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Bridge-Token"),
    ("Access-Control-Allow-Methods", "GET, POST, OPTIONS"),
];

fn json_response(status: StatusCode, body: Value) -> Response {
    let mut resp = axum::Json(body).into_response();
    *resp.status_mut() = status;
    for (k, v) in CORS_HEADERS {
        resp.headers_mut().insert(k, v.parse().unwrap());
    }
    resp
}

fn err_response(err: &BridgeError) -> Response {
    let status = StatusCode::from_u16(err.status).unwrap_or(StatusCode::BAD_GATEWAY);
    json_response(status, json!({"error": err.message}))
}

fn unauthorized_response() -> Response {
    json_response(
        StatusCode::UNAUTHORIZED,
        json!({"error": "não autorizado: token da bridge em falta ou inválido"}),
    )
}

async fn body_json(body: Bytes) -> BridgeResult<Value> {
    if body.is_empty() {
        return Ok(json!({}));
    }
    serde_json::from_slice(&body)
        .map_err(|e| BridgeError::with_status(format!("JSON inválido: {e}"), 400))
}

pub fn http_router(app: Arc<App>) -> Router {
    Router::new()
        .route("/health", get(|State(_): State<Arc<App>>| async { json_response(StatusCode::OK, json!({"ok": true})) }))
        .route("/capabilities", get(http_capabilities))
        .route("/conversations", get(http_conversations))
        .route("/conversations/:id/messages/search", get(http_search))
        .route("/conversations/:id/messages", get(http_messages))
        .route("/events", get(http_events))
        .route("/media/:id", get(http_media))
        .route("/messages/send", post(http_send))
        .route("/messages/edit", post(http_edit))
        .route("/messages/react", post(http_react))
        .route("/messages/typing", post(http_typing))
        .route("/messages/read", post(http_read))
        .route("/messages/delete", post(http_delete))
        .route("/messages/hide", post(http_hide))
        .route("/auth/status", get(http_auth_status))
        .route("/auth/qr", get(http_auth_qr))
        .route("/auth/cookie", post(http_auth_cookie))
        .route("/auth/logout", post(http_auth_logout))
        .route("/setup/install", post(http_setup_install))
        .route("/setup/cancel", post(http_setup_cancel))
        .fallback(http_fallback)
        .with_state(app)
}

fn check_auth(app: &App, headers: &HeaderMap, path: &str, query: &Query<HashMap<String, String>>) -> Option<Response> {
    if app.authorized(headers, path, query.get("token").map(|s| s.as_str())) {
        None
    } else {
        Some(unauthorized_response())
    }
}

async fn http_capabilities(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    query: Query<HashMap<String, String>>,
) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/capabilities", &query) {
        return r;
    }
    match app.dispatch("capabilities", &json!({})).await {
        Ok(v) => json_response(StatusCode::OK, v),
        Err(e) => err_response(&e),
    }
}

async fn http_conversations(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    query: Query<HashMap<String, String>>,
) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/conversations", &query) {
        return r;
    }
    match app.dispatch("conversations", &json!({})).await {
        Ok(v) => json_response(StatusCode::OK, v),
        Err(e) => err_response(&e),
    }
}

async fn http_messages(
    State(app): State<Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/conversations/x/messages", &Query(query.clone())) {
        return r;
    }
    let decoded = url_decode(&id);
    let mut params = Map::new();
    params.insert("conversationId".into(), json!(decoded));
    if let Some(l) = query.get("limit") {
        params.insert("limit".into(), json!(l));
    }
    if let Some(b) = query.get("before") {
        params.insert("before".into(), json!(b));
    }
    match app.dispatch("messages", &Value::Object(params)).await {
        Ok(v) => json_response(StatusCode::OK, v),
        Err(e) => err_response(&e),
    }
}

async fn http_search(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    query: Query<HashMap<String, String>>,
) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/conversations/x/messages/search", &query) {
        return r;
    }
    err_response(&BridgeError::with_status("search não implementado nesta bridge", 501))
}

async fn http_events(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    if !app.authorized(&headers, "/events", query.get("token").map(|s| s.as_str())) {
        return unauthorized_response();
    }
    let rx = app.subscribe();
    let stream = futures_util::stream::once(async {
        Ok::<_, std::convert::Infallible>(axum::response::sse::Event::default().comment("strawberry-bridge"))
    })
    .chain(futures_util::stream::unfold(rx, |mut rx| async move {
        match rx.recv().await {
            Some(ev) => Some((
                Ok::<_, std::convert::Infallible>(
                    axum::response::sse::Event::default().json_data(ev).unwrap_or_else(|_| axum::response::sse::Event::default()),
                ),
                rx,
            )),
            None => None,
        }
    }));
    let sse = axum::response::Sse::new(stream).keep_alive(
        axum::response::sse::KeepAlive::new().interval(Duration::from_secs(15)).text("ping"),
    );
    let mut resp = sse.into_response();
    for (k, v) in CORS_HEADERS {
        resp.headers_mut().insert(k, v.parse().unwrap());
    }
    resp
}

async fn http_media(
    State(app): State<Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    query: Query<HashMap<String, String>>,
) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/media/x", &query) {
        return r;
    }
    let decoded = url_decode(&id);
    match app.get_media_bytes(&decoded).await {
        Some(m) => {
            let mut resp = Response::new(axum::body::Body::from(m.bytes.clone()));
            *resp.status_mut() = StatusCode::OK;
            resp.headers_mut().insert("Content-Type", m.content_type.parse().unwrap_or_else(|_| "application/octet-stream".parse().unwrap()));
            resp.headers_mut().insert("Content-Length", m.bytes.len().to_string().parse().unwrap());
            resp.headers_mut().insert("Cache-Control", "public, max-age=86400".parse().unwrap());
            if let Some(name) = &m.filename {
                let safe: String = name.chars().map(|c| if c.is_ascii() && c != '"' { c } else { '_' }).collect();
                resp.headers_mut().insert("Content-Disposition", format!("inline; filename=\"{safe}\"").parse().unwrap_or_else(|_| "inline".parse().unwrap()));
            }
            for (k, v) in CORS_HEADERS {
                resp.headers_mut().insert(k, v.parse().unwrap());
            }
            resp
        }
        None => err_response(&BridgeError::not_found(format!("media not found: {decoded}"))),
    }
}

async fn post_dispatch(app: &Arc<App>, method: &str, body: Bytes) -> Response {
    match body_json(body).await {
        Ok(params) => match app.dispatch(method, &params).await {
            Ok(v) => json_response(StatusCode::OK, v),
            Err(e) => err_response(&e),
        },
        Err(e) => err_response(&e),
    }
}

async fn http_send(State(app): State<Arc<App>>, headers: HeaderMap, query: Query<HashMap<String, String>>, body: Bytes) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/messages/send", &query) { return r; }
    post_dispatch(&app, "send", body).await
}
async fn http_edit(State(app): State<Arc<App>>, headers: HeaderMap, query: Query<HashMap<String, String>>, body: Bytes) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/messages/edit", &query) { return r; }
    post_dispatch(&app, "edit", body).await
}
async fn http_react(State(app): State<Arc<App>>, headers: HeaderMap, query: Query<HashMap<String, String>>, body: Bytes) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/messages/react", &query) { return r; }
    post_dispatch(&app, "react", body).await
}
async fn http_typing(State(app): State<Arc<App>>, headers: HeaderMap, query: Query<HashMap<String, String>>, body: Bytes) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/messages/typing", &query) { return r; }
    post_dispatch(&app, "typing", body).await
}
async fn http_read(State(app): State<Arc<App>>, headers: HeaderMap, query: Query<HashMap<String, String>>, body: Bytes) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/messages/read", &query) { return r; }
    post_dispatch(&app, "read", body).await
}
async fn http_delete(State(app): State<Arc<App>>, headers: HeaderMap, query: Query<HashMap<String, String>>, body: Bytes) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/messages/delete", &query) { return r; }
    post_dispatch(&app, "delete", body).await
}
async fn http_hide(State(app): State<Arc<App>>, headers: HeaderMap, query: Query<HashMap<String, String>>, body: Bytes) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/messages/hide", &query) { return r; }
    post_dispatch(&app, "hide", body).await
}
async fn http_auth_status(State(app): State<Arc<App>>, headers: HeaderMap, query: Query<HashMap<String, String>>) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/auth/status", &query) { return r; }
    match app.dispatch("authStatus", &json!({})).await {
        Ok(v) => json_response(StatusCode::OK, v),
        Err(e) => err_response(&e),
    }
}
async fn http_auth_qr(State(app): State<Arc<App>>, headers: HeaderMap, query: Query<HashMap<String, String>>) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/auth/qr", &query) { return r; }
    match app.dispatch("authQr", &json!({})).await {
        Ok(v) => json_response(StatusCode::OK, v),
        Err(e) => err_response(&e),
    }
}
async fn http_auth_cookie(State(app): State<Arc<App>>, headers: HeaderMap, query: Query<HashMap<String, String>>, body: Bytes) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/auth/cookie", &query) { return r; }
    post_dispatch(&app, "authCookie", body).await
}
async fn http_auth_logout(State(app): State<Arc<App>>, headers: HeaderMap, query: Query<HashMap<String, String>>, body: Bytes) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/auth/logout", &query) { return r; }
    post_dispatch(&app, "authLogout", body).await
}
async fn http_setup_install(State(app): State<Arc<App>>, headers: HeaderMap, query: Query<HashMap<String, String>>, body: Bytes) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/setup/install", &query) { return r; }
    post_dispatch(&app, "setupInstall", body).await
}
async fn http_setup_cancel(State(app): State<Arc<App>>, headers: HeaderMap, query: Query<HashMap<String, String>>, body: Bytes) -> Response {
    if let Some(r) = check_auth(&app, &headers, "/setup/cancel", &query) { return r; }
    post_dispatch(&app, "setupCancel", body).await
}

async fn http_fallback(req: axum::extract::Request) -> Response {
    if req.method() == axum::http::Method::OPTIONS {
        let mut resp = Response::new(axum::body::Body::empty());
        *resp.status_mut() = StatusCode::NO_CONTENT;
        for (k, v) in CORS_HEADERS {
            resp.headers_mut().insert(k, v.parse().unwrap());
        }
        return resp;
    }
    json_response(
        StatusCode::NOT_FOUND,
        json!({"error": format!("not found: {} {}", req.method(), req.uri().path())}),
    )
}

pub fn url_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
            if let Ok(n) = u8::from_str_radix(hex, 16) {
                out.push(n);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

pub async fn run_http(app: Arc<App>, port: u16) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    axum::serve(listener, http_router(app))
        .with_graceful_shutdown(wait_for_shutdown_signal())
        .await?;
    Ok(())
}

// ---------- stdio NDJSON ----------

pub async fn run_stdio(app: Arc<App>) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    eprintln!("[whatsapp] transporte stdio ativo (porta ignorada); sessão em {}", app.session_dir.display());
    let stdin = tokio::io::stdin();
    let mut lines = BufReader::new(stdin).lines();
    let stdout = tokio::io::stdout();
    let mut writer = tokio::io::BufWriter::new(stdout);
    let mut events = app.subscribe();
    loop {
        tokio::select! {
            biased;
            line = lines.next_line() => {
                let Some(line) = line? else { break };
                if line.trim().is_empty() { continue; }
                let (id, method, params) = match serde_json::from_str::<Value>(&line) {
                    Ok(req) => (
                        req.get("id").cloned().unwrap_or(Value::Null),
                        req.get("method").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                        req.get("params").cloned().unwrap_or_else(|| json!({})),
                    ),
                    Err(e) => {
                        let out = json!({"id": null, "error": {"code": 500, "message": format!("JSON inválido: {e}")}});
                        writer.write_all(format!("{out}\n").as_bytes()).await?;
                        writer.flush().await?;
                        continue;
                    }
                };
                let out = match app.dispatch(&method, &params).await {
                    Ok(result) => json!({"id": id, "result": result}),
                    Err(err) => {
                        eprintln!("[whatsapp:stdio] {method} falhou: {}", err.message);
                        json!({"id": id, "error": {"code": err.status, "message": err.message}})
                    }
                };
                writer.write_all(format!("{out}\n").as_bytes()).await?;
                writer.flush().await?;
            }
            ev = events.recv() => {
                let Some(ev) = ev else { break };
                let out = json!({"method": "event", "params": ev});
                writer.write_all(format!("{out}\n").as_bytes()).await?;
                writer.flush().await?;
            }
        }
    }
    Ok(())
}

pub async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM");
        let mut int = signal(SignalKind::interrupt()).expect("SIGINT");
        tokio::select! {
            _ = term.recv() => {}
            _ = int.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::fake::{FakeBackend, FakeState};
    use crate::backend::{Backend, OfflineBackend};
    use std::sync::Mutex as StdMutex;

    fn temp_store(tag: &str) -> (Arc<Store>, PathBuf) {
        let dir = std::env::temp_dir().join(format!("strawberry-wa-rs-srv-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        (Arc::new(Store::load(dir.clone())), dir)
    }

    fn logged_in_app_with_fake(tag: &str) -> (Arc<App>, Arc<StdMutex<FakeState>>) {
        let (store, dir) = temp_store(tag);
        let fake = FakeBackend::logged_in_self();
        let state = fake.state.clone();
        let app = Arc::new(App::new(store, Arc::new(fake), dir, None, MEDIA_INLINE_MAX_DEFAULT_BYTES, false));
        app.auth.lock().unwrap().state = "logged_in".into();
        app.store.set_self("351910000000@s.whatsapp.net", "Eu Teste");
        (app, state)
    }

    #[test]
    fn pagination_contract() {
        let list: Vec<Value> = (0..5)
            .map(|i| json!({"id": format!("c:m{i}"), "text": format!("t{i}")}))
            .collect();
        // sem limit/before o dispatch devolve bare array (testado via dispatch);
        // paginate_messages assume página pedida.
        let page = paginate_messages(&list, &json!({"limit": 2})).unwrap();
        assert_eq!(page["total"], 5);
        assert_eq!(page["hasMore"], true);
        assert_eq!(page["messages"].as_array().unwrap().len(), 2);
        assert_eq!(page["messages"][0]["id"], "c:m3");
        assert_eq!(page["nextCursor"], "c:m3");
        let all = paginate_messages(&list, &json!({"limit": 200})).unwrap();
        assert_eq!(all["hasMore"], false);
        assert!(all.get("nextCursor").is_none());
        let before = paginate_messages(&list, &json!({"before": "c:m2"})).unwrap();
        assert_eq!(before["messages"].as_array().unwrap().len(), 2);
        assert_eq!(paginate_messages(&list, &json!({"before": "c:nope"})).unwrap_err().status, 410);
        assert_eq!(paginate_messages(&list, &json!({"limit": 0})).unwrap_err().status, 400);
        assert_eq!(paginate_messages(&list, &json!({"limit": "abc"})).unwrap_err().status, 400);
        assert_eq!(paginate_messages(&list, &json!({"limit": 2.5})).unwrap_err().status, 400);
        assert_eq!(parse_message_limit(Some(&json!(999))).unwrap(), 200);
    }

    #[test]
    fn served_file_naming() {
        let name = served_media_file_name("wa-abc", "image/png", None);
        let mut h = Sha1::new();
        h.update(b"wa-abc");
        let hash = format!("{:x}", h.finalize());
        assert_eq!(name, format!("served-wa-abc-{}.png", &hash[..8]));
        assert_eq!(media_extension("application/zip", Some("foto.png")), "png");
    }

    #[tokio::test]
    async fn dispatch_contract_offline() {
        let (store, dir) = temp_store("offline");
        let app = Arc::new(App::new(store, Arc::new(OfflineBackend::new(true)), dir.clone(), None, MEDIA_INLINE_MAX_DEFAULT_BYTES, true));
        assert_eq!(app.dispatch("health", &json!({})).await.unwrap()["ok"], true);
        let caps = app.dispatch("capabilities", &json!({})).await.unwrap();
        assert_eq!(caps["protocol"], "bridge/1.7");
        assert!(caps["capabilities"].as_array().unwrap().iter().any(|c| c == "voiceNotes"));
        assert_eq!(app.dispatch("conversations", &json!({})).await.unwrap(), json!([]));
        assert_eq!(app.dispatch("search", &json!({"q": "x"})).await.unwrap_err().status, 501);
        assert_eq!(app.dispatch("hide", &json!({})).await.unwrap_err().status, 404);
        assert_eq!(app.dispatch("setupInstall", &json!({})).await.unwrap_err().status, 501);
        assert_eq!(app.dispatch("setupCancel", &json!({})).await.unwrap_err().status, 501);
        assert_eq!(app.dispatch("authCookie", &json!({"value": "x"})).await.unwrap_err().status, 400);
        assert_eq!(app.dispatch("unknownMethod", &json!({})).await.unwrap_err().status, 404);
        assert_eq!(app.dispatch("send", &json!({"conversationId": "351920000000@s.whatsapp.net", "text": "oi"})).await.unwrap_err().status, 409);
        assert_eq!(app.dispatch("delete", &json!({"messageId": "x"})).await.unwrap_err().status, 409);
        assert_eq!(app.dispatch("getMedia", &json!({"id": "wa-inexistente"})).await.unwrap_err().status, 404);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn dispatch_send_edit_read_and_pagination() {
        let (app, state) = logged_in_app_with_fake("fake1");
        let sent = app
            .dispatch("send", &json!({"conversationId": "351920000000@s.whatsapp.net", "text": "olá"}))
            .await
            .unwrap();
        assert_eq!(sent["text"], "olá");
        assert_eq!(sent["side"], "out");
        assert!(state.lock().unwrap().sent_texts.len() == 1);
        let sent_id = sent["id"].as_str().unwrap().to_string();

        // mensagens: bare array sem limit/before
        let bare = app
            .dispatch("messages", &json!({"conversationId": "351920000000@s.whatsapp.net"}))
            .await
            .unwrap();
        assert!(bare.is_array());
        assert_eq!(bare.as_array().unwrap().len(), 1);
        let page = app
            .dispatch("messages", &json!({"conversationId": "351920000000@s.whatsapp.net", "limit": 50}))
            .await
            .unwrap();
        assert_eq!(page["total"], 1);
        assert_eq!(page["hasMore"], false);

        // edit/react/delete com ref conhecida; desconhecida → 404
        app.dispatch("edit", &json!({"messageId": sent_id, "text": "editado"})).await.unwrap();
        assert_eq!(state.lock().unwrap().edited, vec!["editado".to_string()]);
        assert_eq!(
            app.dispatch("edit", &json!({"messageId": "desconhecida:1", "text": "x"})).await.unwrap_err().status,
            404
        );
        app.dispatch("react", &json!({"messageId": sent_id, "reaction": "❤️"})).await.unwrap();
        app.dispatch("delete", &json!({"messageId": sent_id})).await.unwrap();
        assert!(state.lock().unwrap().deleted);

        // read ignora ids desconhecidos em silêncio
        app.dispatch("read", &json!({"messageIds": ["desconhecida:9"]})).await.unwrap();
        app.dispatch("read", &json!({"messageIds": [sent_id]})).await.unwrap();
        assert_eq!(state.lock().unwrap().read_keys.len(), 1);

        // typing roteado (fake regista)
        app.dispatch("typing", &json!({"conversationId": "351920000000@s.whatsapp.net", "typing": true})).await.unwrap();
        assert_eq!(state.lock().unwrap().typing_calls.len(), 1);
    }

    #[tokio::test]
    async fn dispatch_read_zeroes_local_unread() {
        let (app, state) = logged_in_app_with_fake("fake-read-unread");
        const JID: &str = "351920000000@s.whatsapp.net";
        let sent = app
            .dispatch("send", &json!({"conversationId": JID, "text": "olá"}))
            .await
            .unwrap();
        let sent_id = sent["id"].as_str().unwrap().to_string();
        app.store.remember_chat(
            JID,
            ChatPatch {
                unread: Some(3),
                ..Default::default()
            },
        );
        assert_eq!(app.store.get_chat(JID).unwrap().unread, 3);

        // ids desconhecidos: keys vazio ⇒ Ok(()) e unread intacto
        app.dispatch("read", &json!({"messageIds": ["desconhecida:9"]})).await.unwrap();
        assert_eq!(app.store.get_chat(JID).unwrap().unread, 3);
        assert!(state.lock().unwrap().read_keys.is_empty());

        // read com id conhecido ⇒ backend OK e store local zera já,
        // com broadcast conversation.updated para a conversa tocada
        let mut rx = app.subscribe();
        app.dispatch("read", &json!({"messageIds": [sent_id]})).await.unwrap();
        assert_eq!(state.lock().unwrap().read_keys.len(), 1);
        assert_eq!(app.store.get_chat(JID).unwrap().unread, 0);
        let ev = rx.try_recv().expect("broadcast conversation.updated");
        assert_eq!(ev["type"], "conversation.updated");
        assert_eq!(ev["conversationId"], format!("{PROVIDER_ID}:{JID}"));
    }

    #[tokio::test]
    async fn conversations_require_login_and_placeholders() {
        let (app, _state) = logged_in_app_with_fake("fake2");
        app.store.remember_contacts(&[json!({"id": "351920000000@s.whatsapp.net", "name": "Ana Martins"})]);
        let convs = app.dispatch("conversations", &json!({})).await.unwrap();
        let arr = convs.as_array().unwrap();
        assert!(arr.iter().any(|c| c["title"] == "Ana Martins" && c["sortKey"] == 0 && c["unread"] == 0));
    }

    #[tokio::test]
    async fn get_media_inline_limit_413() {
        let (app, state) = logged_in_app_with_fake("fake3");
        // semeia mensagem com anexo via send fake? mais simples: aplica direto
        let raw = json!({
            "key": {"remoteJid": "351920000000@s.whatsapp.net", "fromMe": false, "id": "W1"},
            "messageTimestamp": 1700000000,
            "message": {"imageMessage": {"mimetype": "image/png", "fileLength": 100, "fileName": "f.png"}}
        });
        let norm = normalize_message(&raw, &NormalizeOpts::default()).unwrap();
        let media_id = norm.message["attachments"][0]["id"].as_str().unwrap().to_string();
        app.store.apply_message(&norm, &json!({"kind": "fake", "id": "W1"}), false);
        state.lock().unwrap().media_bytes = Some((vec![7u8; 20], "image/png".into()));
        // inline_max default 8MiB → ok
        let got = app.dispatch("getMedia", &json!({"id": media_id})).await.unwrap();
        assert_eq!(got["contentType"], "image/png");
        assert!(!got["dataBase64"].as_str().unwrap().is_empty());
    }

    #[test]
    fn token_authorization() {
        let (store, dir) = temp_store("tok");
        let app = App::new(store, Arc::new(OfflineBackend::new(true)), dir, Some("segredo".into()), MEDIA_INLINE_MAX_DEFAULT_BYTES, true);
        let mut headers = HeaderMap::new();
        assert!(!app.authorized(&headers, "/conversations", None));
        headers.insert("authorization", "Bearer segredo".parse().unwrap());
        assert!(app.authorized(&headers, "/conversations", None));
        headers.clear();
        headers.insert("x-bridge-token", "segredo".parse().unwrap());
        assert!(app.authorized(&headers, "/conversations", None));
        headers.clear();
        assert!(app.authorized(&headers, "/events", Some("segredo")));
        assert!(!app.authorized(&headers, "/conversations", Some("segredo")));
        let _ = std::fs::remove_dir_all(app.session_dir.clone());
    }
}
