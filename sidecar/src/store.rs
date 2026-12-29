//! Store SQLite em disco (Fase 2).
//!
//! Chats, mensagens, refs tipadas e metadados de grupos vivem em SQLite
//! (`<SESSION_DIR>/bridge-store.sqlite3`, WAL) com queries paginadas por
//! conversa — nunca mapas de mensagens em RAM. Os mapas pequenos de
//! identidade (contactos/pushNames/abouts/aliases/avatares) ficam em
//! memória com escrita imediata (write-through) nas tabelas respetivas;
//! são limitados pelo número de contactos, não pelo histórico.
//!
//! Importador one-time: se o SQLite está vazio e existe um
//! `bridge-store.json` antigo (bridge Node), importa-o mantendo IDs
//! `wa-<hash>`, o layout `<SESSION_DIR>/media/` e o estado completo
//! (chats/mensagens/contactos/pushNames/abouts/aliases/grupos/avatares/
//! mediaRaw), e corre a mesma migração LID->PN + reparação de histórico
//! do arranque Node. As referências `mediaRaw` Baileys são preservadas
//! (reindexadas na migração) mas marcadas como legadas: o download de
//! media antiga via Baileys não é reutilizável pelo backend Rust
//! (sem bytes crus proto, `getMedia` devolve 404 honesto; os ficheiros
//! já em cache `media/att-*` continuam a ser servidos).
//! Re-pair por QR é obrigatório (sessão Baileys incompatível).
//!
//! Espelho JSON: em pontos de persistência-chave (importação/migração/
//! reparação e shutdown) exporta também `bridge-store.json` na forma
//! antiga, para rollback para a bridge Node não perder o histórico.

use crate::format::{avatar_hash, avatar_hash_str, format_attachment_meta, initials_of, kind_from_mime, tone_for};
use crate::normalize::*;
use rusqlite::{params, Connection};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

pub const MAX_MESSAGES_PER_CHAT: usize = 100;

#[derive(Debug, Clone)]
pub struct Chat {
    pub title: String,
    pub unread: i64,
    pub ts: i64,
    pub preview: String,
    pub archived: bool,
}

impl Chat {
    fn to_value(&self) -> Value {
        json!({
            "title": self.title,
            "unread": self.unread,
            "ts": self.ts,
            "preview": self.preview,
            "archived": self.archived,
        })
    }
    fn from_value(v: &Value) -> Self {
        Chat {
            title: v.get("title").and_then(|x| x.as_str()).unwrap_or("").to_string(),
            unread: v.get("unread").and_then(|x| x.as_i64()).unwrap_or(0),
            ts: v.get("ts").and_then(|x| x.as_i64()).unwrap_or(0),
            preview: v.get("preview").and_then(|x| x.as_str()).unwrap_or("").to_string(),
            archived: v.get("archived").and_then(|x| x.as_bool()).unwrap_or(false),
        }
    }
}

#[derive(Debug, Clone)]
pub struct RefRec {
    pub message_id: String,
    pub chat_jid: String,
    pub wa_key: Value,
    pub ref_json: Value,
}

#[derive(Default, Clone)]
pub struct ChatPatch {
    pub title: Option<String>,
    pub unread: Option<i64>,
    pub ts: Option<i64>,
    pub preview: Option<String>,
    pub archived: Option<bool>,
}

pub struct ApplyOutcome {
    pub stored: Value,
    pub is_new_message: bool,
    pub had_chat: bool,
}

struct Inner {
    conn: Connection,
    contacts: HashMap<String, String>,
    push_names: HashMap<String, String>,
    abouts: HashMap<String, String>,
    about_checked_at: HashMap<String, i64>,
    lid_to_pn: HashMap<String, String>,
    pn_to_lid: HashMap<String, String>,
    groups: HashMap<String, Value>,
    avatar_urls: HashMap<String, String>,
    avatar_checked_at: HashMap<String, i64>,
    /// JID próprio (backend) e nome do perfil próprio, definidos no login.
    self_jid: String,
    self_name: String,
}

pub struct Store {
    dir: PathBuf,
    inner: Mutex<Inner>,
}

#[derive(Default)]
pub struct ContactsOutcome {
    pub first_changed: String,
    pub avatar_force: Vec<String>,
    pub avatar_cleared: Vec<String>,
}

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS chats(jid TEXT PRIMARY KEY, title TEXT, unread INTEGER, ts INTEGER, preview TEXT, archived INTEGER);
CREATE TABLE IF NOT EXISTS messages(id TEXT PRIMARY KEY, chat_jid TEXT NOT NULL, ts INTEGER, seq INTEGER, json TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_messages_chat ON messages(chat_jid, ts, seq);
CREATE TABLE IF NOT EXISTS refs(message_id TEXT PRIMARY KEY, chat_jid TEXT, wa_key TEXT, ref_json TEXT);
CREATE TABLE IF NOT EXISTS media_refs(media_id TEXT PRIMARY KEY, message_id TEXT, chat_jid TEXT);
CREATE TABLE IF NOT EXISTS contacts(jid TEXT PRIMARY KEY, name TEXT);
CREATE TABLE IF NOT EXISTS push_names(jid TEXT PRIMARY KEY, name TEXT);
CREATE TABLE IF NOT EXISTS abouts(jid TEXT PRIMARY KEY, text TEXT);
CREATE TABLE IF NOT EXISTS about_checked(jid TEXT PRIMARY KEY, ts INTEGER);
CREATE TABLE IF NOT EXISTS aliases(lid TEXT PRIMARY KEY, pn TEXT);
CREATE TABLE IF NOT EXISTS groups(jid TEXT PRIMARY KEY, json TEXT);
CREATE TABLE IF NOT EXISTS avatars(jid TEXT PRIMARY KEY, url TEXT);
CREATE TABLE IF NOT EXISTS avatar_checked(jid TEXT PRIMARY KEY, ts INTEGER);
";

impl Store {
    pub fn load(dir: PathBuf) -> Store {
        let _ = std::fs::create_dir_all(&dir);
        let db_path = dir.join("bridge-store.sqlite3");
        let conn = Connection::open(&db_path).expect("abrir bridge-store.sqlite3");
        let _ = conn.pragma_update(None, "journal_mode", "WAL");
        let _ = conn.pragma_update(None, "synchronous", "NORMAL");
        conn.execute_batch(SCHEMA).expect("schema sqlite");
        let mut inner = Inner {
            conn,
            contacts: HashMap::new(),
            push_names: HashMap::new(),
            abouts: HashMap::new(),
            about_checked_at: HashMap::new(),
            lid_to_pn: HashMap::new(),
            pn_to_lid: HashMap::new(),
            groups: HashMap::new(),
            avatar_urls: HashMap::new(),
            avatar_checked_at: HashMap::new(),
            self_jid: String::new(),
            self_name: String::new(),
        };
        load_identity_tables(&mut inner);
        let store = Store {
            dir: dir.clone(),
            inner: Mutex::new(inner),
        };
        // Importador one-time do bridge-store.json antigo.
        let imported = store.import_legacy_json_if_needed();
        if imported {
            store.migrate_known_lid_chats();
            store.repair_stored_history();
            store.export_json_mirror();
        }
        store
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn media_dir(&self) -> PathBuf {
        self.dir.join("media")
    }

    pub fn shutdown(&self) {
        if let Ok(inner) = self.inner.lock() {
            let _ = inner.conn.pragma_update(None, "wal_checkpoint", "TRUNCATE");
        }
        self.export_json_mirror();
    }

    // ---------- chats ----------

    pub fn get_chat(&self, jid: &str) -> Option<Chat> {
        let inner = self.inner.lock().unwrap();
        chat_get(&inner.conn, jid)
    }

    pub fn chat_jids(&self) -> Vec<String> {
        let inner = self.inner.lock().unwrap();
        jids(&inner.conn, "SELECT jid FROM chats")
    }

    pub fn remember_chat(&self, jid: &str, patch: ChatPatch) -> Chat {
        let inner = self.inner.lock().unwrap();
        let mut chat = chat_get(&inner.conn, jid).unwrap_or(Chat {
            title: fallback_title(jid),
            unread: 0,
            ts: 0,
            preview: String::new(),
            archived: false,
        });
        if let Some(t) = patch.title {
            chat.title = t;
        }
        if let Some(u) = patch.unread {
            chat.unread = u;
        }
        if let Some(t) = patch.ts {
            chat.ts = t;
        }
        if let Some(p) = patch.preview {
            chat.preview = p;
        }
        if let Some(a) = patch.archived {
            chat.archived = a;
        }
        chat_put(&inner.conn, jid, &chat);
        chat
    }

    pub fn latest_message_ts(&self, jid: &str) -> i64 {
        let inner = self.inner.lock().unwrap();
        inner
            .conn
            .query_row(
                "SELECT COALESCE(MAX(ts),0) FROM messages WHERE chat_jid=?1",
                params![jid],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0)
    }

    // ---------- mensagens ----------

    pub fn list_messages(&self, chat_jid: &str) -> Vec<Value> {
        let inner = self.inner.lock().unwrap();
        messages_of(&inner.conn, chat_jid)
    }

    /// Conta total de mensagens guardadas (para paginação {total}).
    pub fn count_messages(&self, chat_jid: &str) -> i64 {
        let inner = self.inner.lock().unwrap();
        inner
            .conn
            .query_row("SELECT COUNT(*) FROM messages WHERE chat_jid=?1", params![chat_jid], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap_or(0)
    }

    /// Aplica uma mensagem normalizada (equivalente a applyNormalized).
    /// `ref_json`: referência tipada do backend para edit/react/delete/
    /// reply/download (persistida); `wa_key` é a chave canónica.
    pub fn apply_message(
        &self,
        norm: &Normalized,
        ref_json: &Value,
        from_history: bool,
    ) -> ApplyOutcome {
        let external_id = norm.external_id.clone();
        let mut message = norm.message.clone();
        let inner = self.inner.lock().unwrap();
        let mut list = messages_of(&inner.conn, &external_id);
        if let Some(reply_id) = &norm.reply_wa_id {
            if message.get("replyTo").is_none() {
                let target_id = format!("{external_id}:{reply_id}");
                if let Some(target) = list.iter().find(|m| m.get("id").and_then(|v| v.as_str()) == Some(target_id.as_str())) {
                    if let Some(obj) = message.as_object_mut() {
                        obj.insert(
                            "replyTo".into(),
                            json!({
                                "id": target_id,
                                "author": target.get("authorName").cloned().unwrap_or(Value::Null),
                                "text": target.get("text").cloned().unwrap_or(Value::Null),
                            }),
                        );
                    }
                }
            }
        }
        let msg_id = message.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let had_chat = chat_get(&inner.conn, &external_id).is_some();
        let existing_at = list.iter().position(|m| m.get("id").and_then(|v| v.as_str()) == Some(msg_id.as_str()));
        let (stored, is_new) = if let Some(at) = existing_at {
            let mut merged = list[at].clone();
            if let (Some(dst), Some(src)) = (merged.as_object_mut(), message.as_object()) {
                for (k, v) in src {
                    if k == "reactions" && v.is_null() {
                        continue;
                    }
                    dst.insert(k.clone(), v.clone());
                }
            }
            // reactions: preservar as guardadas quando a nova não traz
            if message.get("reactions").is_none() {
                if let Some(prev) = list[at].get("reactions") {
                    merged
                        .as_object_mut()
                        .unwrap()
                        .insert("reactions".into(), prev.clone());
                }
            }
            list[at] = merged.clone();
            replace_messages(&inner.conn, &external_id, &list);
            (merged, false)
        } else {
            list.push(message.clone());
            let kept = prune_messages(&inner.conn, &external_id, list);
            // chat/preview/unread
            let prev_chat = chat_get(&inner.conn, &external_id).unwrap_or(Chat {
                title: fallback_title(&external_id),
                unread: 0,
                ts: 0,
                preview: String::new(),
                archived: false,
            });
            let msg_ts = message.get("ts").and_then(|v| v.as_i64()).unwrap_or(0);
            let mut next = prev_chat.clone();
            next.ts = msg_ts.max(prev_chat.ts);
            next.preview = message.get("text").and_then(|v| v.as_str()).unwrap_or("").to_string();
            if message.get("side").and_then(|v| v.as_str()) == Some("in") && !from_history {
                next.unread = prev_chat.unread + 1;
            }
            chat_put(&inner.conn, &external_id, &next);
            let stored = kept
                .iter()
                .find(|m| m.get("id").and_then(|v| v.as_str()) == Some(msg_id.as_str()))
                .cloned()
                .unwrap_or_else(|| message.clone());
            (stored, true)
        };
        // índice de refs (edit/react/delete/reply/download)
        let _ = inner.conn.execute(
            "INSERT INTO refs(message_id, chat_jid, wa_key, ref_json) VALUES(?1,?2,?3,?4)
             ON CONFLICT(message_id) DO UPDATE SET chat_jid=excluded.chat_jid, wa_key=excluded.wa_key, ref_json=excluded.ref_json",
            params![msg_id, external_id, norm.wa_key.to_value().to_string(), ref_json.to_string()],
        );
        // media_refs a partir dos anexos guardados
        if let Some(atts) = stored.get("attachments").and_then(|v| v.as_array()) {
            for att in atts {
                if let Some(mid) = att.get("id").and_then(|v| v.as_str()) {
                    if !mid.is_empty() {
                        let _ = inner.conn.execute(
                            "INSERT INTO media_refs(media_id, message_id, chat_jid) VALUES(?1,?2,?3)
                             ON CONFLICT(media_id) DO UPDATE SET message_id=excluded.message_id, chat_jid=excluded.chat_jid",
                            params![mid, msg_id, external_id],
                        );
                    }
                }
            }
        }
        ApplyOutcome {
            stored,
            is_new_message: is_new,
            had_chat,
        }
    }

    pub fn find_ref(&self, message_id: &str) -> Option<RefRec> {
        let inner = self.inner.lock().unwrap();
        ref_get(&inner.conn, message_id)
    }

    /// Resolve o alvo de uma citação: id primeiro (índice), fallback
    /// preview da mais recente para trás (texto+autor).
    pub fn find_ref_by_reply(&self, chat_jid: &str, reply_to: &Value) -> Option<RefRec> {
        let inner = self.inner.lock().unwrap();
        if let Some(id) = reply_to.get("id").and_then(|v| v.as_str()) {
            if !id.is_empty() {
                if let Some(rec) = ref_get(&inner.conn, id) {
                    return Some(rec);
                }
            }
        }
        let text = reply_to.get("text").and_then(|v| v.as_str()).unwrap_or("");
        let author = reply_to.get("author").and_then(|v| v.as_str()).unwrap_or("");
        let list = messages_of(&inner.conn, &strip_provider(chat_jid));
        for m in list.iter().rev() {
            if m.get("text").and_then(|v| v.as_str()) == Some(text)
                && m.get("authorName").and_then(|v| v.as_str()) == Some(author)
            {
                let id = m.get("id").and_then(|v| v.as_str()).unwrap_or("");
                return ref_get(&inner.conn, id);
            }
        }
        None
    }

    /// Atualiza uma mensagem guardada; devolve a nova ou None se nada mudou.
    pub fn replace_message<F: FnOnce(&Value) -> Option<Value>>(
        &self,
        chat_jid: &str,
        message_id: &str,
        mutate: F,
    ) -> Option<Value> {
        let inner = self.inner.lock().unwrap();
        let mut list = messages_of(&inner.conn, chat_jid);
        let at = list.iter().position(|m| m.get("id").and_then(|v| v.as_str()) == Some(message_id))?;
        let prev = list[at].clone();
        let next = mutate(&prev)?;
        if next == prev {
            return None;
        }
        let prev_text = prev.get("text").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let next_text = next.get("text").and_then(|v| v.as_str()).unwrap_or("").to_string();
        list[at] = next.clone();
        replace_messages(&inner.conn, chat_jid, &list);
        if prev_text != next_text {
            if let Some(mut chat) = chat_get(&inner.conn, chat_jid) {
                if chat.preview == prev_text {
                    chat.preview = next_text;
                    chat_put(&inner.conn, chat_jid, &chat);
                }
            }
        }
        Some(next)
    }

    pub fn mark_message_deleted(&self, chat_jid: &str, message_id: &str) -> Option<Value> {
        self.replace_message(chat_jid, message_id, |prev| {
            if prev.get("deleted").and_then(|v| v.as_bool()) == Some(true)
                || prev.get("text").and_then(|v| v.as_str()) == Some("[mensagem apagada]")
            {
                return None;
            }
            let mut next = prev.clone();
            if let Some(obj) = next.as_object_mut() {
                obj.insert("deleted".into(), json!(true));
                obj.remove("edited");
                obj.insert("text".into(), json!("[mensagem apagada]"));
            }
            Some(next)
        })
    }

    // ---------- identidade ----------

    pub fn set_self(&self, jid: &str, name: &str) {
        let mut inner = self.inner.lock().unwrap();
        inner.self_jid = bare_jid(jid);
        if !name.trim().is_empty() {
            inner.self_name = name.trim().to_string();
        }
    }

    pub fn self_jid(&self) -> String {
        self.inner.lock().unwrap().self_jid.clone()
    }

    /// Nome do perfil próprio (contacto/pushName), nunca inventado.
    pub fn own_display_name(&self) -> String {
        let inner = self.inner.lock().unwrap();
        let self_jid = inner.self_jid.clone();
        let contact = aliased_name(&inner.contacts, &self_jid, &inner.lid_to_pn, &inner.pn_to_lid);
        let push = aliased_name(&inner.push_names, &self_jid, &inner.lid_to_pn, &inner.pn_to_lid);
        let known = if !inner.self_name.is_empty() {
            inner.self_name.clone()
        } else if !push.is_empty() {
            push
        } else if !contact.is_empty() && !contact.starts_with('@') {
            contact.clone()
        } else {
            contact
        };
        well_formed(if known.is_empty() { "Eu" } else { &known })
    }

    pub fn is_self_jid(&self, jid: &str) -> bool {
        let inner = self.inner.lock().unwrap();
        is_self_in(&inner, jid)
    }

    pub fn contact_name_for(&self, jid: &str) -> String {
        let inner = self.inner.lock().unwrap();
        aliased_name(&inner.contacts, jid, &inner.lid_to_pn, &inner.pn_to_lid)
    }

    pub fn push_name_for(&self, jid: &str) -> String {
        let inner = self.inner.lock().unwrap();
        aliased_name(&inner.push_names, jid, &inner.lid_to_pn, &inner.pn_to_lid)
    }

    pub fn about_for(&self, jid: &str) -> String {
        let inner = self.inner.lock().unwrap();
        aliased_name(&inner.abouts, jid, &inner.lid_to_pn, &inner.pn_to_lid)
    }

    /// Nome resolvido: contacto > pushName > participante > "".
    pub fn resolved_name_for(&self, jid: &str) -> String {
        let inner = self.inner.lock().unwrap();
        let contact = aliased_name(&inner.contacts, jid, &inner.lid_to_pn, &inner.pn_to_lid);
        if !contact.is_empty() {
            return contact;
        }
        let push = aliased_name(&inner.push_names, jid, &inner.lid_to_pn, &inner.pn_to_lid);
        if !push.is_empty() {
            return push;
        }
        group_participant_name_in(&inner.groups, jid, &inner.lid_to_pn, &inner.pn_to_lid)
    }

    pub fn remember_push_name(&self, jid: &str, name: &str) -> bool {
        let mut inner = self.inner.lock().unwrap();
        remember_push_name_in(&mut inner, jid, name)
    }

    pub fn pn_to_lid(&self, pn: &str) -> String {
        let inner = self.inner.lock().unwrap();
        inner.pn_to_lid.get(&bare_jid(pn)).cloned().unwrap_or_default()
    }

    pub fn lid_to_pn(&self, lid: &str) -> String {
        let inner = self.inner.lock().unwrap();
        inner.lid_to_pn.get(&bare_jid(lid)).cloned().unwrap_or_default()
    }

    pub fn canonical_dm_jid(&self, jid: &str) -> String {
        let inner = self.inner.lock().unwrap();
        canonical_dm_in(&inner, jid)
    }

    pub fn canonical_group_author(&self, jid: &str) -> String {
        let bare = bare_jid(jid);
        if bare.is_empty() {
            return String::new();
        }
        if is_lid_jid(&bare) {
            return self.canonical_dm_jid(&bare);
        }
        bare
    }

    pub fn register_lid_alias(&self, lid_jid: &str, pn_jid: &str) -> bool {
        let lid = bare_jid(lid_jid);
        let pn = bare_jid(pn_jid);
        if !is_lid_jid(&lid) || !is_pn_jid(&pn) {
            return false;
        }
        let mut inner = self.inner.lock().unwrap();
        register_lid_alias_in(&mut inner, &lid, &pn)
    }

    pub fn migrate_known_lid_chats(&self) -> bool {
        let pairs: Vec<(String, String)> = {
            let inner = self.inner.lock().unwrap();
            inner.lid_to_pn.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
        };
        let mut changed = false;
        for (lid, pn) in pairs {
            if self.migrate_lid_chat(&lid, &pn) {
                changed = true;
            }
        }
        changed
    }

    pub fn migrate_lid_chat(&self, lid_jid: &str, pn_jid: &str) -> bool {
        let lid = bare_jid(lid_jid);
        let pn = bare_jid(pn_jid);
        if !is_lid_jid(&lid) || !is_pn_jid(&pn) {
            return false;
        }
        let mut inner = self.inner.lock().unwrap();
        migrate_lid_chat_in(&mut inner, &lid, &pn)
    }

    pub fn title_for_chat(&self, jid: &str) -> String {
        let inner = self.inner.lock().unwrap();
        let chat_title = chat_get(&inner.conn, jid).map(|c| c.title).unwrap_or_default();
        let contact_or_push = {
            let c = aliased_name(&inner.contacts, jid, &inner.lid_to_pn, &inner.pn_to_lid);
            if !c.is_empty() {
                c
            } else if is_group_jid(jid) {
                String::new()
            } else {
                aliased_name(&inner.push_names, jid, &inner.lid_to_pn, &inner.pn_to_lid)
            }
        };
        well_formed(&conversation_title(jid, &chat_title, &contact_or_push))
    }

    pub fn learn_push_name_from_raw(&self, raw: &Value) -> bool {
        let mut inner = self.inner.lock().unwrap();
        learn_push_name_in(&mut inner, raw)
    }

    // ---------- contactos ----------

    pub fn remember_contacts(&self, list: &[Value]) -> ContactsOutcome {
        let mut inner = self.inner.lock().unwrap();
        let mut out = ContactsOutcome {
            first_changed: String::new(),
            avatar_force: Vec::new(),
            avatar_cleared: Vec::new(),
        };
        for c in list {
            if !c.is_object() {
                continue;
            }
            let hint = bare_jid(c.get("id").and_then(|v| v.as_str()).unwrap_or(""));
            if !hint.is_empty() && hint != "status@broadcast" && c.as_object().map(|o| o.contains_key("imgUrl")).unwrap_or(false) {
                match c.get("imgUrl") {
                    Some(Value::String(s)) if s == "changed" => {
                        inner.avatar_tried_remove(&hint);
                        let _ = inner.conn.execute("DELETE FROM avatar_checked WHERE jid=?1", params![hint]);
                        inner.avatar_checked_at.remove(&hint);
                        out.avatar_force.push(hint.clone());
                    }
                    Some(Value::String(s)) if s == "removed" => {
                        out.avatar_cleared.push(hint.clone());
                    }
                    Some(Value::Null) => out.avatar_cleared.push(hint.clone()),
                    _ => {}
                }
            }
            let raw_id = bare_jid(c.get("id").and_then(|v| v.as_str()).unwrap_or(""));
            let raw_pn = bare_jid(c.get("phoneNumber").and_then(|v| v.as_str()).unwrap_or(""));
            let raw_lid = bare_jid(c.get("lid").and_then(|v| v.as_str()).unwrap_or(""));
            let pn = if is_pn_jid(&raw_pn) {
                raw_pn.clone()
            } else if is_pn_jid(&raw_id) {
                raw_id.clone()
            } else {
                String::new()
            };
            let lid = if is_lid_jid(&raw_lid) {
                raw_lid.clone()
            } else if is_lid_jid(&raw_id) {
                raw_id.clone()
            } else {
                String::new()
            };
            if !pn.is_empty() && !lid.is_empty() && register_lid_alias_in(&mut inner, &lid, &pn) {
                if out.first_changed.is_empty() {
                    out.first_changed = pn.clone();
                }
            }
            let canonical = if !pn.is_empty() { pn.clone() } else { lid.clone() };
            if canonical.is_empty() {
                continue;
            }
            let agenda = c
                .get("name")
                .and_then(|v| v.as_str())
                .map(|s| well_formed(s.trim()))
                .unwrap_or_default();
            if !agenda.is_empty() && inner.contacts.get(&canonical) != Some(&agenda) {
                inner.contacts.insert(canonical.clone(), agenda.clone());
                let _ = inner.conn.execute(
                    "INSERT INTO contacts(jid,name) VALUES(?1,?2) ON CONFLICT(jid) DO UPDATE SET name=excluded.name",
                    params![canonical, agenda],
                );
                if out.first_changed.is_empty() {
                    out.first_changed = canonical.clone();
                }
            }
            let chosen = ["notify", "verifiedName"]
                .iter()
                .find_map(|k| c.get(*k).and_then(|v| v.as_str()).filter(|s| !s.trim().is_empty()))
                .map(|s| well_formed(s.trim()))
                .unwrap_or_default();
            if !chosen.is_empty() && remember_push_name_in(&mut inner, &canonical, &chosen) {
                if out.first_changed.is_empty() {
                    out.first_changed = canonical.clone();
                }
            }
        }
        out
    }

    pub fn contacts_snapshot(&self) -> Vec<(String, String)> {
        let inner = self.inner.lock().unwrap();
        inner.contacts.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }

    pub fn push_names_snapshot(&self) -> Vec<(String, String)> {
        let inner = self.inner.lock().unwrap();
        inner.push_names.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }

    // ---------- grupos ----------

    pub fn get_group(&self, jid: &str) -> Option<Value> {
        let inner = self.inner.lock().unwrap();
        inner.groups.get(&bare_jid(jid)).cloned()
    }

    pub fn ingest_group_metadata(&self, group: &Value) -> Option<(String, String, bool)> {
        let mut inner = self.inner.lock().unwrap();
        ingest_group_in(&mut inner, group)
    }

    pub fn group_members_for(&self, jid: &str) -> Vec<Value> {
        let inner = self.inner.lock().unwrap();
        group_members_in(&inner, jid)
    }

    pub fn set_group_linked_parent(&self, gid: &str, parent: &str, subject: &str) -> bool {
        let mut inner = self.inner.lock().unwrap();
        let gid_b = bare_jid(gid);
        let before = inner.groups.get(&gid_b).cloned();
        let mut next = before.clone().unwrap_or_else(|| json!({"description": "", "participants": []}));
        if let Some(obj) = next.as_object_mut() {
            obj.insert("linkedParent".into(), json!(parent));
            if subject.trim().is_empty() == false && obj.get("subject").is_none() {
                obj.insert("subject".into(), json!(subject.trim()));
            }
        }
        if before.as_ref() == Some(&next) {
            return false;
        }
        inner.groups.insert(gid_b.clone(), next.clone());
        let _ = inner.conn.execute(
            "INSERT INTO groups(jid,json) VALUES(?1,?2) ON CONFLICT(jid) DO UPDATE SET json=excluded.json",
            params![gid_b, next.to_string()],
        );
        true
    }

    pub fn is_community(&self, jid: &str) -> bool {
        let inner = self.inner.lock().unwrap();
        inner
            .groups
            .get(&bare_jid(jid))
            .and_then(|g| g.get("isCommunity"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
    }

    // ---------- avatares / media em disco ----------

    pub fn avatar_url_for(&self, jid: &str) -> Option<String> {
        let inner = self.inner.lock().unwrap();
        inner.avatar_urls.get(&bare_jid(jid)).cloned()
    }

    pub fn avatar_due(&self, jid: &str, now_ms: i64, has_avatar: bool) -> bool {
        let checked = {
            let inner = self.inner.lock().unwrap();
            inner.avatar_checked_at.get(&bare_jid(jid)).copied().unwrap_or(0)
        };
        let ttl = if has_avatar { crate::jobs::AVATAR_REFRESH_MS } else { crate::jobs::AVATAR_RETRY_MISSING_MS };
        now_ms - checked > ttl
    }

    pub fn mark_avatar_checked(&self, jid: &str, ts: i64) {
        let mut inner = self.inner.lock().unwrap();
        inner.avatar_checked_at.insert(bare_jid(jid), ts);
        let _ = inner.conn.execute(
            "INSERT INTO avatar_checked(jid,ts) VALUES(?1,?2) ON CONFLICT(jid) DO UPDATE SET ts=excluded.ts",
            params![bare_jid(jid), ts],
        );
    }

    pub fn avatar_checked_at(&self, jid: &str) -> i64 {
        let inner = self.inner.lock().unwrap();
        inner.avatar_checked_at.get(&bare_jid(jid)).copied().unwrap_or(0)
    }

    /// Guarda bytes de avatar; devolve a nova URL se mudou.
    pub fn store_avatar(&self, jid: &str, bytes: &[u8], mime: &str) -> Option<String> {
        let ext = match mime {
            "image/jpeg" => "jpg",
            "image/png" => "png",
            "image/webp" => "webp",
            "image/gif" => "gif",
            _ => return None,
        };
        let jid_hash = avatar_hash_str(jid);
        let stem = format!("avatar-{jid_hash}-{}", avatar_hash(bytes));
        let new_url = format!("/media/{stem}");
        let existing = self.avatar_url_for(jid);
        if existing.as_deref() == Some(new_url.as_str()) && self.avatar_file_for(&stem).is_some() {
            return None;
        }
        let media_dir = self.media_dir();
        if std::fs::create_dir_all(&media_dir).is_err() {
            return None;
        }
        remove_media_files(&media_dir, |f| {
            f.starts_with(&format!("avatar-{jid_hash}-")) && f != &format!("{stem}.{ext}")
        });
        if std::fs::write(media_dir.join(format!("{stem}.{ext}")), bytes).is_err() {
            return None;
        }
        {
            let mut inner = self.inner.lock().unwrap();
            inner.avatar_urls.insert(bare_jid(jid), new_url.clone());
            let _ = inner.conn.execute(
                "INSERT INTO avatars(jid,url) VALUES(?1,?2) ON CONFLICT(jid) DO UPDATE SET url=excluded.url",
                params![bare_jid(jid), new_url],
            );
        }
        Some(new_url)
    }

    pub fn clear_avatar(&self, jid: &str) -> bool {
        let key = bare_jid(jid);
        let had = {
            let mut inner = self.inner.lock().unwrap();
            let had = inner.avatar_urls.remove(&key).is_some();
            if had {
                let _ = inner.conn.execute("DELETE FROM avatars WHERE jid=?1", params![key]);
            }
            had
        };
        let media_dir = self.media_dir();
        let prefix = format!("avatar-{}-", avatar_hash_str(&key));
        remove_media_files(&media_dir, |f| f.starts_with(&prefix));
        had
    }

    pub fn avatar_file_for(&self, media_id: &str) -> Option<PathBuf> {
        media_file_for(&self.media_dir(), media_id, "")
    }

    pub fn attachment_file_for(&self, media_id: &str) -> Option<PathBuf> {
        media_file_for(&self.media_dir(), media_id, "att-")
    }

    pub fn read_avatar_media(&self, media_id: &str) -> Option<(Vec<u8>, String)> {
        let file = self.avatar_file_for(media_id)?;
        let bytes = std::fs::read(&file).ok()?;
        Some((bytes, mime_from_ext(&file).to_string()))
    }

    pub fn read_cached_attachment(&self, media_id: &str) -> Option<(Vec<u8>, String)> {
        let file = self.attachment_file_for(media_id)?;
        let bytes = std::fs::read(&file).ok()?;
        Some((bytes, mime_from_ext(&file).to_string()))
    }

    pub fn cache_attachment_file(&self, media_id: &str, bytes: &[u8], mime_type: &str, name: &str) -> Option<PathBuf> {
        let safe = sanitize_media_id(media_id);
        if safe.is_empty() {
            return None;
        }
        let ext = media_ext_for(mime_type, name);
        let dir = self.media_dir();
        std::fs::create_dir_all(&dir).ok()?;
        let target = format!("att-{safe}.{ext}");
        remove_media_files(&dir, |f| f.starts_with(&format!("att-{safe}.")) && f != &target);
        let path = dir.join(&target);
        std::fs::write(&path, bytes).ok()?;
        Some(path)
    }

    pub fn find_attachment(&self, media_id: &str) -> Option<(String, Value)> {
        let inner = self.inner.lock().unwrap();
        let row: Option<(String, String)> = inner
            .conn
            .query_row(
                "SELECT message_id, chat_jid FROM media_refs WHERE media_id=?1",
                params![media_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .ok();
        let (message_id, chat_jid) = row?;
        let list = messages_of(&inner.conn, &chat_jid);
        for m in &list {
            if m.get("id").and_then(|v| v.as_str()) == Some(message_id.as_str()) {
                if let Some(atts) = m.get("attachments").and_then(|v| v.as_array()) {
                    for att in atts {
                        let url_ok = att.get("url").and_then(|v| v.as_str()) == Some(format!("/media/{media_id}").as_str());
                        if att.get("id").and_then(|v| v.as_str()) == Some(media_id) || url_ok {
                            return Some((message_id, att.clone()));
                        }
                    }
                }
            }
        }
        None
    }

    // ---------- abouts ----------

    pub fn about_targets(&self) -> Vec<String> {
        let inner = self.inner.lock().unwrap();
        let mut targets = HashSet::new();
        let add = |jid: &str, targets: &mut HashSet<String>, inner: &Inner| {
            let bare = bare_jid(jid);
            if bare.is_empty() {
                return;
            }
            let canon = if is_pn_jid(&bare) {
                bare.clone()
            } else if is_lid_jid(&bare) {
                inner.lid_to_pn.get(&bare).cloned().unwrap_or_default()
            } else {
                String::new()
            };
            if !canon.is_empty() {
                targets.insert(canon);
            }
        };
        for jid in inner.contacts.keys() {
            add(jid, &mut targets, &inner);
        }
        // chats não-grupo
        let chat_jids: Vec<String> = jids(&inner.conn, "SELECT jid FROM chats");
        for jid in &chat_jids {
            if !is_group_jid(jid) {
                add(jid, &mut targets, &inner);
            }
        }
        for meta in inner.groups.values() {
            if let Some(parts) = meta.get("participants").and_then(|v| v.as_array()) {
                for p in parts {
                    let cand = p
                        .get("pn")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.is_empty())
                        .or_else(|| p.get("lid").and_then(|v| v.as_str()))
                        .or_else(|| p.get("id").and_then(|v| v.as_str()))
                        .unwrap_or("");
                    add(cand, &mut targets, &inner);
                }
            }
        }
        targets.into_iter().collect()
    }

    pub fn about_checked_at(&self, jid: &str) -> i64 {
        let inner = self.inner.lock().unwrap();
        inner.about_checked_at.get(&bare_jid(jid)).copied().unwrap_or(0)
    }

    pub fn set_about(&self, jid: &str, text: &str, checked_at: i64) {
        let mut inner = self.inner.lock().unwrap();
        inner.about_checked_at.insert(bare_jid(jid), checked_at);
        let _ = inner.conn.execute(
            "INSERT INTO about_checked(jid,ts) VALUES(?1,?2) ON CONFLICT(jid) DO UPDATE SET ts=excluded.ts",
            params![bare_jid(jid), checked_at],
        );
        if text.is_empty() {
            inner.abouts.remove(&bare_jid(jid));
            let _ = inner.conn.execute("DELETE FROM abouts WHERE jid=?1", params![bare_jid(jid)]);
        } else if inner.abouts.get(&bare_jid(jid)) != Some(&text.to_string()) {
            inner.abouts.insert(bare_jid(jid), text.to_string());
            let _ = inner.conn.execute(
                "INSERT INTO abouts(jid,text) VALUES(?1,?2) ON CONFLICT(jid) DO UPDATE SET text=excluded.text",
                params![bare_jid(jid), text],
            );
        }
    }

    pub fn clear_all(&self) {
        let mut inner = self.inner.lock().unwrap();
        for sql in [
            "DELETE FROM chats", "DELETE FROM messages", "DELETE FROM refs", "DELETE FROM media_refs",
            "DELETE FROM contacts", "DELETE FROM push_names", "DELETE FROM abouts", "DELETE FROM about_checked",
            "DELETE FROM aliases", "DELETE FROM groups", "DELETE FROM avatars", "DELETE FROM avatar_checked",
        ] {
            let _ = inner.conn.execute(sql, []);
        }
        inner.contacts.clear();
        inner.push_names.clear();
        inner.abouts.clear();
        inner.about_checked_at.clear();
        inner.lid_to_pn.clear();
        inner.pn_to_lid.clear();
        inner.groups.clear();
        inner.avatar_urls.clear();
        inner.avatar_checked_at.clear();
        inner.self_jid.clear();
        inner.self_name.clear();
    }

    // ---------- reparação de histórico ----------

    /// Repara histórico persistido (equivalente a repairStoredHistory).
    /// Devolve os jids de conversas alteradas (para broadcast).
    pub fn repair_stored_history(&self) -> Vec<String> {
        let inner = self.inner.lock().unwrap();
        repair_history_in(&inner)
    }

    // ---------- importador / espelho ----------

    fn import_legacy_json_if_needed(&self) -> bool {
        let file = self.dir.join("bridge-store.json");
        if !file.exists() {
            return false;
        }
        let mut inner = self.inner.lock().unwrap();
        let count: i64 = inner
            .conn
            .query_row("SELECT COUNT(*) FROM chats", [], |r| r.get(0))
            .unwrap_or(0);
        let msg_count: i64 = inner
            .conn
            .query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0))
            .unwrap_or(0);
        if count > 0 || msg_count > 0 {
            return false;
        }
        let Ok(text) = std::fs::read_to_string(&file) else { return false };
        let Ok(saved) = serde_json::from_str::<Value>(&text) else { return false };
        import_legacy_in(&mut inner, &saved, &self.dir);
        true
    }

    pub fn export_json_mirror(&self) {
        let Ok(inner) = self.inner.lock() else { return };
        let chats: Vec<Value> = jids(&inner.conn, "SELECT jid FROM chats")
            .iter()
            .filter_map(|jid| {
                chat_get(&inner.conn, jid).map(|c| json!([jid, c.to_value()]))
            })
            .collect();
        let mut messages = Map::new();
        for jid in jids(&inner.conn, "SELECT DISTINCT chat_jid FROM messages") {
            messages.insert(jid.clone(), Value::Array(messages_of(&inner.conn, &jid)));
        }
        let pairs = |m: &HashMap<String, String>| -> Vec<Value> {
            m.iter().map(|(k, v)| json!([k, v])).collect()
        };
        let pairs_i = |m: &HashMap<String, i64>| -> Vec<Value> {
            m.iter().map(|(k, v)| json!([k, v])).collect()
        };
        let media_raw: Vec<Value> = {
            let mut stmt = match inner.conn.prepare("SELECT message_id, ref_json FROM refs") {
                Ok(s) => s,
                Err(_) => return,
            };
            let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)));
            let mut out = Vec::new();
            if let Ok(rows) = rows {
                for row in rows.flatten() {
                    if let Ok(v) = serde_json::from_str::<Value>(&row.1) {
                        if v.get("kind").and_then(|x| x.as_str()) == Some("baileys-legacy") {
                            out.push(json!([row.0, v.get("entry").cloned().unwrap_or(Value::Null)]));
                        }
                    }
                }
            }
            out
        };
        let out = json!({
            "chats": chats,
            "messages": messages,
            "contacts": pairs(&inner.contacts),
            "pushNames": pairs(&inner.push_names),
            "abouts": pairs(&inner.abouts),
            "aboutsCheckedAt": pairs_i(&inner.about_checked_at),
            "aliases": pairs(&inner.lid_to_pn),
            "groups": inner.groups.iter().map(|(k, v)| json!([k, v])).collect::<Vec<_>>(),
            "avatars": pairs(&inner.avatar_urls),
            "avatarCheckedAt": pairs_i(&inner.avatar_checked_at),
            "mediaRaw": media_raw,
        });
        let _ = std::fs::write(self.dir.join("bridge-store.json"), out.to_string());
    }
}

// Contém avatarTried fora do Inner para remember_contacts poder limpar.
impl Inner {
    fn avatar_tried_remove(&mut self, _jid: &str) {
        // avatarTried vive no JobState (jobs.rs); aqui basta limpar checked,
        // o que torna o jid due outra vez.
    }
}

fn load_identity_tables(inner: &mut Inner) {
    let load_map = |conn: &Connection, sql: &str| -> HashMap<String, String> {
        let mut out = HashMap::new();
        if let Ok(mut stmt) = conn.prepare(sql) {
            if let Ok(rows) = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))) {
                for row in rows.flatten() {
                    out.insert(row.0, row.1);
                }
            }
        }
        out
    };
    inner.contacts = load_map(&inner.conn, "SELECT jid,name FROM contacts");
    inner.push_names = load_map(&inner.conn, "SELECT jid,name FROM push_names");
    inner.abouts = load_map(&inner.conn, "SELECT jid,text FROM abouts");
    inner.avatar_urls = load_map(&inner.conn, "SELECT jid,url FROM avatars");
    let load_ts = |conn: &Connection, sql: &str| -> HashMap<String, i64> {
        let mut out = HashMap::new();
        if let Ok(mut stmt) = conn.prepare(sql) {
            if let Ok(rows) = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))) {
                for row in rows.flatten() {
                    out.insert(row.0, row.1);
                }
            }
        }
        out
    };
    inner.about_checked_at = load_ts(&inner.conn, "SELECT jid,ts FROM about_checked");
    inner.avatar_checked_at = load_ts(&inner.conn, "SELECT jid,ts FROM avatar_checked");
    for (lid, pn) in load_map(&inner.conn, "SELECT lid,pn FROM aliases") {
        inner.pn_to_lid.insert(pn.clone(), lid.clone());
        inner.lid_to_pn.insert(lid, pn);
    }
    if let Ok(mut stmt) = inner.conn.prepare("SELECT jid,json FROM groups") {
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)));
        if let Ok(rows) = rows {
            for row in rows.flatten() {
                if let Ok(v) = serde_json::from_str::<Value>(&row.1) {
                    inner.groups.insert(row.0, v);
                }
            }
        }
    }
}

fn jids(conn: &Connection, sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    if let Ok(mut stmt) = conn.prepare(sql) {
        if let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) {
            for row in rows.flatten() {
                out.push(row);
            }
        }
    }
    out
}

fn chat_get(conn: &Connection, jid: &str) -> Option<Chat> {
    conn.query_row(
        "SELECT title,unread,ts,preview,archived FROM chats WHERE jid=?1",
        params![jid],
        |r| {
            Ok(Chat {
                title: r.get(0).unwrap_or_default(),
                unread: r.get(1).unwrap_or(0),
                ts: r.get(2).unwrap_or(0),
                preview: r.get(3).unwrap_or_default(),
                archived: r.get::<_, i64>(4).unwrap_or(0) != 0,
            })
        },
    )
    .ok()
}

fn chat_put(conn: &Connection, jid: &str, chat: &Chat) {
    let _ = conn.execute(
        "INSERT INTO chats(jid,title,unread,ts,preview,archived) VALUES(?1,?2,?3,?4,?5,?6)
         ON CONFLICT(jid) DO UPDATE SET title=excluded.title, unread=excluded.unread, ts=excluded.ts,
         preview=excluded.preview, archived=excluded.archived",
        params![jid, chat.title, chat.unread, chat.ts, chat.preview, if chat.archived { 1 } else { 0 }],
    );
}

fn messages_of(conn: &Connection, chat_jid: &str) -> Vec<Value> {
    let mut out = Vec::new();
    if let Ok(mut stmt) = conn.prepare(
        "SELECT json FROM messages WHERE chat_jid=?1 ORDER BY ts ASC, seq ASC",
    ) {
        if let Ok(rows) = stmt.query_map(params![chat_jid], |r| r.get::<_, String>(0)) {
            for row in rows.flatten() {
                if let Ok(v) = serde_json::from_str::<Value>(&row) {
                    out.push(v);
                }
            }
        }
    }
    out
}

fn replace_messages(conn: &Connection, chat_jid: &str, list: &[Value]) {
    let _ = conn.execute("DELETE FROM messages WHERE chat_jid=?1", params![chat_jid]);
    let mut seq: i64 = 0;
    for m in list {
        seq += 1;
        let id = m.get("id").and_then(|v| v.as_str()).unwrap_or("");
        let ts = m.get("ts").and_then(|v| v.as_i64()).unwrap_or(0);
        let _ = conn.execute(
            "INSERT OR REPLACE INTO messages(id,chat_jid,ts,seq,json) VALUES(?1,?2,?3,?4,?5)",
            params![id, chat_jid, ts, seq, m.to_string()],
        );
    }
}

fn prune_messages(conn: &Connection, chat_jid: &str, mut list: Vec<Value>) -> Vec<Value> {
    if list.len() <= MAX_MESSAGES_PER_CHAT {
        replace_messages(conn, chat_jid, &list);
        return list;
    }
    let dropped: Vec<Value> = list[..list.len() - MAX_MESSAGES_PER_CHAT].to_vec();
    let kept: Vec<Value> = list.split_off(list.len() - MAX_MESSAGES_PER_CHAT);
    let mut keep: HashSet<String> = kept
        .iter()
        .filter_map(|m| m.get("id").and_then(|v| v.as_str()).map(|s| s.to_string()))
        .collect();
    for m in &kept {
        if let Some(rid) = m.get("replyTo").and_then(|r| r.get("id")).and_then(|v| v.as_str()) {
            keep.insert(rid.to_string());
        }
    }
    let mut candidates: HashSet<String> = HashSet::new();
    for m in &dropped {
        if let Some(id) = m.get("id").and_then(|v| v.as_str()) {
            candidates.insert(id.to_string());
        }
        if let Some(rid) = m.get("replyTo").and_then(|r| r.get("id")).and_then(|v| v.as_str()) {
            candidates.insert(rid.to_string());
        }
    }
    for id in candidates {
        if !keep.contains(&id) {
            let _ = conn.execute("DELETE FROM refs WHERE message_id=?1", params![id]);
            let _ = conn.execute("DELETE FROM media_refs WHERE message_id=?1", params![id]);
        }
    }
    replace_messages(conn, chat_jid, &kept);
    kept
}

fn ref_get(conn: &Connection, message_id: &str) -> Option<RefRec> {
    conn.query_row(
        "SELECT chat_jid, wa_key, ref_json FROM refs WHERE message_id=?1",
        params![message_id],
        |r| {
            Ok(RefRec {
                message_id: message_id.to_string(),
                chat_jid: r.get(0).unwrap_or_default(),
                wa_key: serde_json::from_str(&r.get::<_, String>(1).unwrap_or_default()).unwrap_or(Value::Null),
                ref_json: serde_json::from_str(&r.get::<_, String>(2).unwrap_or_default()).unwrap_or(Value::Null),
            })
        },
    )
    .ok()
}

fn is_self_in(inner: &Inner, jid: &str) -> bool {
    let bare = bare_jid(jid);
    if inner.self_jid.is_empty() || bare.is_empty() {
        return false;
    }
    let self_jid = &inner.self_jid;
    if bare == *self_jid {
        return true;
    }
    if is_lid_jid(&bare) && inner.lid_to_pn.get(&bare) == Some(self_jid) {
        return true;
    }
    if is_pn_jid(&bare) && inner.pn_to_lid.get(&bare) == Some(self_jid) {
        return true;
    }
    if is_lid_jid(self_jid) && inner.lid_to_pn.get(self_jid) == Some(&bare) {
        return true;
    }
    if is_pn_jid(self_jid) && inner.pn_to_lid.get(self_jid) == Some(&bare) {
        return true;
    }
    false
}

fn canonical_dm_in(inner: &Inner, jid: &str) -> String {
    let bare = bare_jid(jid);
    if !is_lid_jid(&bare) {
        return jid.to_string();
    }
    inner.lid_to_pn.get(&bare).cloned().unwrap_or_else(|| jid.to_string())
}

fn remember_push_name_in(inner: &mut Inner, jid: &str, name: &str) -> bool {
    let bare = bare_jid(jid);
    let clean = well_formed(name.trim());
    if bare.is_empty() || clean.is_empty() {
        return false;
    }
    if !(is_pn_jid(&bare) || is_lid_jid(&bare)) {
        return false;
    }
    if is_placeholder_author_name(&clean, &bare) {
        return false;
    }
    let target = if is_lid_jid(&bare) {
        inner.lid_to_pn.get(&bare).cloned().unwrap_or_else(|| bare.clone())
    } else {
        bare.clone()
    };
    let mut changed = false;
    if inner.push_names.get(&target) != Some(&clean) {
        inner.push_names.insert(target.clone(), clean.clone());
        let _ = inner.conn.execute(
            "INSERT INTO push_names(jid,name) VALUES(?1,?2) ON CONFLICT(jid) DO UPDATE SET name=excluded.name",
            params![target, clean],
        );
        changed = true;
    }
    if target != bare && inner.push_names.remove(&bare).is_some() {
        let _ = inner.conn.execute("DELETE FROM push_names WHERE jid=?1", params![bare]);
        changed = true;
    }
    changed
}

fn register_lid_alias_in(inner: &mut Inner, lid: &str, pn: &str) -> bool {
    if !is_lid_jid(lid) || !is_pn_jid(pn) {
        return false;
    }
    let mut changed = false;
    if inner.lid_to_pn.get(lid) != Some(&pn.to_string()) {
        inner.lid_to_pn.insert(lid.to_string(), pn.to_string());
        inner.pn_to_lid.insert(pn.to_string(), lid.to_string());
        let _ = inner.conn.execute(
            "INSERT INTO aliases(lid,pn) VALUES(?1,?2) ON CONFLICT(lid) DO UPDATE SET pn=excluded.pn",
            params![lid, pn],
        );
        changed = true;
    }
    // nomes guardados só no LID passam para o PN
    for (map_name, table) in [("contacts", "contacts"), ("push", "push_names"), ("about", "abouts")] {
        let (lid_val, had) = match map_name {
            "contacts" => (inner.contacts.get(lid).cloned(), inner.contacts.contains_key(lid)),
            "push" => (inner.push_names.get(lid).cloned(), inner.push_names.contains_key(lid)),
            _ => (inner.abouts.get(lid).cloned(), inner.abouts.contains_key(lid)),
        };
        if had {
            if let Some(val) = lid_val {
                let exists = match map_name {
                    "contacts" => inner.contacts.contains_key(pn),
                    "push" => inner.push_names.contains_key(pn),
                    _ => inner.abouts.contains_key(pn),
                };
                if !exists {
                    match map_name {
                        "contacts" => {
                            inner.contacts.insert(pn.to_string(), val.clone());
                        }
                        "push" => {
                            inner.push_names.insert(pn.to_string(), val.clone());
                        }
                        _ => {
                            inner.abouts.insert(pn.to_string(), val.clone());
                        }
                    }
                }
                match map_name {
                    "contacts" => {
                        inner.contacts.remove(lid);
                    }
                    "push" => {
                        inner.push_names.remove(lid);
                    }
                    _ => {
                        inner.abouts.remove(lid);
                    }
                }
                let _ = inner.conn.execute("DELETE FROM contacts WHERE jid=?1", params![lid]).ok();
                let _ = match table {
                    "contacts" => inner.conn.execute("DELETE FROM contacts WHERE jid=?1", params![lid]),
                    "push_names" => inner.conn.execute("DELETE FROM push_names WHERE jid=?1", params![lid]),
                    _ => inner.conn.execute("DELETE FROM abouts WHERE jid=?1", params![lid]),
                };
                let _ = match table {
                    "contacts" => inner.conn.execute("INSERT INTO contacts(jid,name) VALUES(?1,?2) ON CONFLICT(jid) DO NOTHING", params![pn, val]),
                    "push_names" => inner.conn.execute("INSERT INTO push_names(jid,name) VALUES(?1,?2) ON CONFLICT(jid) DO NOTHING", params![pn, val]),
                    _ => inner.conn.execute("INSERT INTO abouts(jid,text) VALUES(?1,?2) ON CONFLICT(jid) DO NOTHING", params![pn, val]),
                };
                changed = true;
            }
        }
    }
    // Nota: migrate_lid_chat precisa de &mut Inner sem reentrar no mutex —
    // aqui fazemos a fusão inline via migrate_lid_chat_in.
    if migrate_lid_chat_in(inner, lid, pn) {
        changed = true;
    }
    changed
}

fn migrate_lid_chat_in(inner: &mut Inner, lid: &str, pn: &str) -> bool {
    let conn = &inner.conn;
    let prefix = format!("{lid}:");
    let next_id = |id: &str| -> String {
        if let Some(rest) = id.strip_prefix(&prefix) {
            format!("{pn}:{rest}")
        } else {
            id.to_string()
        }
    };
    let has_lid_chat = chat_get(conn, lid).is_some();
    let has_lid_msgs: bool = conn
        .query_row("SELECT COUNT(*) FROM messages WHERE chat_jid=?1", params![lid], |r| r.get::<_, i64>(0))
        .unwrap_or(0)
        > 0;
    let has_lid_avatar = inner.avatar_urls.contains_key(lid) || inner.avatar_checked_at.contains_key(lid);
    let has_lid_refs: bool = conn
        .query_row("SELECT COUNT(*) FROM refs WHERE message_id LIKE ?1", params![format!("{prefix}%")], |r| r.get::<_, i64>(0))
        .unwrap_or(0)
        > 0;
    if !has_lid_chat && !has_lid_msgs && !has_lid_avatar && !has_lid_refs {
        return false;
    }
    let mut touched = false;
    // refs: reindexar para o chat PN (wa_key remoteJid original mantém-se,
    // como no Node: o índice guarda externalId novo, a chave crua fica)
    {
        let rows: Vec<(String, String, String)> = {
            let mut stmt = conn.prepare("SELECT message_id, wa_key, ref_json FROM refs WHERE chat_jid=?1").unwrap();
            let mapped = stmt.query_map(params![lid], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)));
            mapped.map(|rows| rows.flatten().collect()).unwrap_or_default()
        };
        for (old_id, wa_key, ref_json) in rows {
            let _ = conn.execute("DELETE FROM refs WHERE message_id=?1", params![old_id]);
            let new_id = next_id(&old_id);
            let _ = conn.execute(
                "INSERT OR REPLACE INTO refs(message_id, chat_jid, wa_key, ref_json) VALUES(?1,?2,?3,?4)",
                params![new_id, pn, wa_key, ref_json],
            );
            let _ = conn.execute(
                "UPDATE media_refs SET message_id=?1, chat_jid=?2 WHERE message_id=?3",
                params![new_id, pn, old_id],
            );
            touched = true;
        }
    }
    // mensagens: reescrever e fundir no chat PN
    let lid_msgs = messages_of(conn, lid);
    if !lid_msgs.is_empty() || has_lid_msgs {
        let moved: Vec<Value> = lid_msgs
            .iter()
            .map(|m| {
                let mut m = m.clone();
                if let Some(obj) = m.as_object_mut() {
                    if let Some(id) = obj.get("id").and_then(|v| v.as_str()).map(|s| s.to_string()) {
                        obj.insert("id".into(), json!(next_id(&id)));
                    }
                    obj.insert("conversationId".into(), json!(format!("{PROVIDER_ID}:{pn}")));
                    if let Some(rt) = obj.get("replyTo").cloned() {
                        if let Some(rid) = rt.get("id").and_then(|v| v.as_str()).map(|s| s.to_string()) {
                            let nid = next_id(&rid);
                            if nid != rid {
                                let mut rt = rt;
                                rt.as_object_mut().unwrap().insert("id".into(), json!(nid));
                                obj.insert("replyTo".into(), rt);
                            }
                        }
                    }
                    if obj.get("authorId").and_then(|v| v.as_str()) == Some(lid) {
                        obj.insert("authorId".into(), json!(pn));
                    }
                }
                m
            })
            .collect();
        let base = messages_of(conn, pn);
        let mut by_id: HashMap<String, Value> = HashMap::new();
        let mut order: Vec<String> = Vec::new();
        for m in base.iter().chain(moved.iter()) {
            let id = m.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
            if !by_id.contains_key(&id) {
                order.push(id.clone());
            }
            by_id.entry(id).or_insert_with(|| m.clone());
        }
        let mut merged: Vec<Value> = order.iter().filter_map(|id| by_id.get(id).cloned()).collect();
        merged.sort_by_key(|m| m.get("ts").and_then(|v| v.as_i64()).unwrap_or(0));
        let _ = conn.execute("DELETE FROM messages WHERE chat_jid=?1", params![lid]);
        prune_messages(conn, pn, merged);
        touched = true;
    }
    // dados do chat: fundir (ts máx, preview do mais recente, unread somado)
    if let Some(old_chat) = chat_get(conn, lid) {
        if let Some(mut base_chat) = chat_get(conn, pn) {
            let newest_preview = if old_chat.ts > base_chat.ts {
                old_chat.preview.clone()
            } else {
                base_chat.preview.clone()
            };
            base_chat.ts = base_chat.ts.max(old_chat.ts);
            base_chat.preview = if newest_preview.is_empty() {
                if base_chat.preview.is_empty() { old_chat.preview.clone() } else { base_chat.preview.clone() }
            } else {
                newest_preview
            };
            base_chat.unread += old_chat.unread;
            chat_put(conn, pn, &base_chat);
        } else {
            chat_put(conn, pn, &old_chat);
        }
        let _ = conn.execute("DELETE FROM chats WHERE jid=?1", params![lid]);
        touched = true;
    } else if chat_get(conn, pn).is_none() {
        let list = messages_of(conn, pn);
        if let Some(last) = list.last() {
            chat_put(
                conn,
                pn,
                &Chat {
                    title: fallback_title(pn),
                    unread: 0,
                    ts: last.get("ts").and_then(|v| v.as_i64()).unwrap_or(0),
                    preview: last.get("text").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                    archived: false,
                },
            );
            touched = true;
        }
    }
    // avatar/verificação passam para o PN se o PN ainda não tiver
    if let Some(url) = inner.avatar_urls.remove(lid) {
        if !inner.avatar_urls.contains_key(pn) {
            inner.avatar_urls.insert(pn.to_string(), url.clone());
            let _ = conn.execute(
                "INSERT INTO avatars(jid,url) VALUES(?1,?2) ON CONFLICT(jid) DO NOTHING",
                params![pn, url],
            );
        }
        let _ = conn.execute("DELETE FROM avatars WHERE jid=?1", params![lid]);
        touched = true;
    }
    if let Some(ts) = inner.avatar_checked_at.remove(lid) {
        if !inner.avatar_checked_at.contains_key(pn) {
            inner.avatar_checked_at.insert(pn.to_string(), ts);
            let _ = conn.execute(
                "INSERT INTO avatar_checked(jid,ts) VALUES(?1,?2) ON CONFLICT(jid) DO NOTHING",
                params![pn, ts],
            );
        }
        let _ = conn.execute("DELETE FROM avatar_checked WHERE jid=?1", params![lid]);
        touched = true;
    }
    touched
}

fn participant_record(
    inner: &mut Inner,
    p: &Value,
    on_push_learned: &mut bool,
) -> Option<Value> {
    let raw_id = bare_jid(p.get("id").and_then(|v| v.as_str()).unwrap_or(""));
    let raw_pn = bare_jid(p.get("phoneNumber").and_then(|v| v.as_str()).unwrap_or(""));
    let raw_lid = bare_jid(p.get("lid").and_then(|v| v.as_str()).unwrap_or(""));
    let pn = if is_pn_jid(&raw_pn) {
        raw_pn.clone()
    } else if is_pn_jid(&raw_id) {
        raw_id.clone()
    } else {
        String::new()
    };
    let lid = if is_lid_jid(&raw_lid) {
        raw_lid.clone()
    } else if is_lid_jid(&raw_id) {
        raw_id.clone()
    } else {
        String::new()
    };
    if raw_id.is_empty() && pn.is_empty() && lid.is_empty() {
        return None;
    }
    if !pn.is_empty() && !lid.is_empty() {
        register_lid_alias_in(inner, &lid, &pn);
    }
    let canonical = if !pn.is_empty() { pn.clone() } else if !lid.is_empty() { lid.clone() } else { raw_id.clone() };
    let chosen = ["notify", "name"]
        .iter()
        .find_map(|k| p.get(*k).and_then(|v| v.as_str()).filter(|s| !s.trim().is_empty()))
        .map(|s| well_formed(s.trim()))
        .unwrap_or_default();
    if !chosen.is_empty() && !canonical.is_empty() && remember_push_name_in(inner, &canonical, &chosen) {
        *on_push_learned = true;
    }
    let admin_raw = p.get("admin").and_then(|v| v.as_str()).unwrap_or("");
    let admin = if admin_raw == "superadmin" || p.get("isSuperAdmin").and_then(|v| v.as_bool()) == Some(true) {
        "owner"
    } else if admin_raw == "admin" || p.get("isAdmin").and_then(|v| v.as_bool()) == Some(true) {
        "admin"
    } else {
        "member"
    };
    let mut m = Map::new();
    m.insert("id".into(), json!(if raw_id.is_empty() { if !pn.is_empty() { pn.clone() } else { lid.clone() } } else { raw_id }));
    if !pn.is_empty() {
        m.insert("pn".into(), json!(pn));
    }
    if !lid.is_empty() {
        m.insert("lid".into(), json!(lid));
    }
    m.insert("name".into(), json!(contact_display_name(p)));
    m.insert("admin".into(), json!(admin));
    Some(Value::Object(m))
}

fn ingest_group_in(inner: &mut Inner, group: &Value) -> Option<(String, String, bool)> {
    let jid = bare_jid(group.get("id").and_then(|v| v.as_str()).unwrap_or(""));
    if jid.is_empty() || !is_group_jid(&jid) {
        return None;
    }
    let subject_in = group
        .get("subject")
        .and_then(|v| v.as_str())
        .map(|s| well_formed(s.trim()))
        .unwrap_or_default();
    let prev = inner.groups.get(&jid).cloned();
    let prev_subject = prev
        .as_ref()
        .and_then(|p| p.get("subject"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let subject = if subject_in.is_empty() { prev_subject.clone() } else { subject_in.clone() };
    // linkedParent/isCommunity(/Announce): parcial preserva anterior
    let linked_raw = group
        .get("linkedParent")
        .and_then(|v| v.as_str())
        .map(bare_jid)
        .unwrap_or_default();
    let linked_parent: Option<String> = if !linked_raw.is_empty() && is_group_jid(&linked_raw) && linked_raw != jid {
        Some(linked_raw)
    } else if group.get("linkedParent").and_then(|v| v.as_str()).is_some() {
        None
    } else {
        prev.as_ref()
            .and_then(|p| p.get("linkedParent"))
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
    };
    let bool_or_prev = |key: &str, prev: &Option<Value>| -> bool {
        match group.get(key).and_then(|v| v.as_bool()) {
            Some(true) => true,
            Some(false) => false,
            None => prev
                .as_ref()
                .and_then(|p| p.get(key))
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
        }
    };
    let is_community = bool_or_prev("isCommunity", &prev);
    let is_announce = bool_or_prev("isCommunityAnnounce", &prev);
    let mut extra = Map::new();
    if !subject.is_empty() {
        extra.insert("subject".into(), json!(subject));
    }
    if let Some(lp) = &linked_parent {
        extra.insert("linkedParent".into(), json!(lp));
    }
    if is_community {
        extra.insert("isCommunity".into(), json!(true));
    }
    if is_announce {
        extra.insert("isCommunityAnnounce".into(), json!(true));
    }
    let mut names_changed = false;
    let desc_in = group.get("desc").and_then(|v| v.as_str()).map(|s| well_formed(s.trim()));
    let next: Value = if let Some(parts_in) = group.get("participants").and_then(|v| v.as_array()) {
        let mut participants: Vec<Value> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        for p in parts_in {
            if let Some(rec) = participant_record(inner, p, &mut names_changed) {
                let key = rec
                    .get("pn")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .or_else(|| rec.get("lid").and_then(|v| v.as_str()))
                    .or_else(|| rec.get("id").and_then(|v| v.as_str()))
                    .unwrap_or("")
                    .to_string();
                if seen.contains(&key) {
                    continue;
                }
                seen.insert(key);
                participants.push(rec);
            }
        }
        let description = desc_in
            .clone()
            .unwrap_or_else(|| prev.as_ref().and_then(|p| p.get("description")).and_then(|v| v.as_str()).unwrap_or("").to_string());
        let mut m = Map::new();
        m.insert("description".into(), json!(description));
        m.insert("participants".into(), json!(participants));
        for (k, v) in extra {
            m.insert(k, v);
        }
        Value::Object(m)
    } else if let Some(desc) = &desc_in {
        let mut m = prev.clone().unwrap_or_else(|| json!({"description": "", "participants": []}));
        if let Some(obj) = m.as_object_mut() {
            obj.insert("description".into(), json!(desc));
            for (k, v) in extra {
                obj.insert(k, v);
            }
        }
        m
    } else if prev.is_none() {
        let mut m = Map::new();
        m.insert("description".into(), json!(""));
        m.insert("participants".into(), json!([]));
        for (k, v) in extra {
            m.insert(k, v);
        }
        Value::Object(m)
    } else {
        let prev_v = prev.clone().unwrap();
        let mut m = prev_v.clone();
        // só atualiza se extra difere do anterior
        let mut same = true;
        for (k, v) in &extra {
            if prev_v.get(k) != Some(v) {
                same = false;
            }
        }
        if !same {
            if let Some(obj) = m.as_object_mut() {
                for (k, v) in extra {
                    obj.insert(k, v);
                }
            }
        }
        m
    };
    let meta_changed = prev.as_ref() != Some(&next);
    if meta_changed {
        inner.groups.insert(jid.clone(), next.clone());
        let _ = inner.conn.execute(
            "INSERT INTO groups(jid,json) VALUES(?1,?2) ON CONFLICT(jid) DO UPDATE SET json=excluded.json",
            params![jid, next.to_string()],
        );
    }
    Some((jid, subject, meta_changed || names_changed))
}

fn group_members_in(inner: &Inner, jid: &str) -> Vec<Value> {
    let meta = inner.groups.get(&bare_jid(jid));
    let parts = meta
        .and_then(|m| m.get("participants"))
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let mut out = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for rec in &parts {
        let candidate = rec
            .get("pn")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .or_else(|| rec.get("lid").and_then(|v| v.as_str()))
            .or_else(|| rec.get("id").and_then(|v| v.as_str()))
            .unwrap_or("")
            .to_string();
        let id = {
            let bare = bare_jid(&candidate);
            if bare.is_empty() {
                String::new()
            } else if is_lid_jid(&bare) {
                inner.lid_to_pn.get(&bare).cloned().unwrap_or_else(|| bare.clone())
            } else {
                bare
            }
        };
        if id.is_empty() || seen.contains(&id) {
            continue;
        }
        seen.insert(id.clone());
        let aliases = member_aliases(rec, &id, &inner.lid_to_pn, &inner.pn_to_lid);
        let mut lookup_names = vec![id.clone()];
        lookup_names.extend(aliases.iter().cloned());
        let find_name = |map: &HashMap<String, String>| -> String {
            for n in &lookup_names {
                let v = aliased_name(map, n, &inner.lid_to_pn, &inner.pn_to_lid);
                if !v.is_empty() {
                    return v;
                }
            }
            String::new()
        };
        let contact0 = find_name(&inner.contacts);
        let push = find_name(&inner.push_names);
        let is_self = is_self_in(inner, &id);
        let contact = if is_self && contact0.starts_with('@') && !push.is_empty() {
            String::new()
        } else {
            contact0
        };
        let identity = resolve_member_identity(
            &id,
            &contact,
            &push,
            rec.get("name").and_then(|v| v.as_str()).unwrap_or(""),
            &fallback_title(&id),
        );
        let role_raw = rec.get("admin").and_then(|v| v.as_str()).unwrap_or("member");
        let role = if role_raw == "owner" || role_raw == "admin" {
            role_raw.to_string()
        } else {
            "member".to_string()
        };
        let avatar_url = inner.avatar_urls.get(&id).cloned();
        let about = find_name(&inner.abouts);
        let mut m = Map::new();
        m.insert("id".into(), json!(id));
        m.insert("name".into(), json!(identity.name));
        m.insert("nameSource".into(), json!(identity.name_source));
        m.insert("initials".into(), json!(initials_of(&identity.name.clone(), "?")));
        m.insert("tone".into(), json!(tone_for(&id)));
        m.insert("role".into(), json!(role));
        if !aliases.is_empty() {
            m.insert("aliases".into(), json!(aliases));
        }
        if !about.is_empty() {
            m.insert("about".into(), json!(about));
        }
        if is_self {
            m.insert("isSelf".into(), json!(true));
        }
        if let Some(u) = avatar_url {
            m.insert("avatarUrl".into(), json!(u));
        }
        out.push(Value::Object(m));
    }
    out
}

fn group_participant_name_in(
    groups: &HashMap<String, Value>,
    jid: &str,
    lid_to_pn: &HashMap<String, String>,
    pn_to_lid: &HashMap<String, String>,
) -> String {
    let bare = bare_jid(jid);
    if bare.is_empty() {
        return String::new();
    }
    let pn = if is_pn_jid(&bare) {
        bare.clone()
    } else if is_lid_jid(&bare) {
        lid_to_pn.get(&bare).cloned().unwrap_or_default()
    } else {
        String::new()
    };
    let lid = if is_lid_jid(&bare) {
        bare.clone()
    } else if is_pn_jid(&bare) {
        pn_to_lid.get(&bare).cloned().unwrap_or_default()
    } else {
        String::new()
    };
    for meta in groups.values() {
        if let Some(parts) = meta.get("participants").and_then(|v| v.as_array()) {
            for p in parts {
                let p_pn = p.get("pn").and_then(|v| v.as_str()).unwrap_or("");
                let p_lid = p.get("lid").and_then(|v| v.as_str()).unwrap_or("");
                let p_id = p.get("id").and_then(|v| v.as_str()).unwrap_or("");
                let m = (!pn.is_empty() && p_pn == pn)
                    || (!lid.is_empty() && p_lid == lid)
                    || p_id == bare
                    || p_id == pn
                    || p_id == lid;
                if m {
                    let name = p.get("name").and_then(|v| v.as_str()).unwrap_or("");
                    if !name.is_empty() {
                        return name.to_string();
                    }
                }
            }
        }
    }
    String::new()
}

fn learn_push_name_in(inner: &mut Inner, raw: &Value) -> bool {
    let Some(key) = raw.get("key") else { return false };
    let mut changed = false;
    let pairs: [(&str, &str); 4] = [
        ("participant", "participantAlt"),
        ("participant", "participantPn"),
        ("remoteJid", "remoteJidAlt"),
        ("remoteJid", "remoteJidPn"),
    ];
    for (ka, kb) in pairs {
        let a = key.get(ka).and_then(|v| v.as_str()).unwrap_or("");
        let b = key.get(kb).and_then(|v| v.as_str()).unwrap_or("");
        if a.is_empty() || b.is_empty() {
            continue;
        }
        let ba = bare_jid(a);
        let bb = bare_jid(b);
        if is_lid_jid(&ba) && is_pn_jid(&bb) {
            if register_lid_alias_in(inner, &ba, &bb) {
                changed = true;
            }
        } else if is_lid_jid(&bb) && is_pn_jid(&ba) {
            if register_lid_alias_in(inner, &bb, &ba) {
                changed = true;
            }
        }
    }
    let push = raw.get("pushName").and_then(|v| v.as_str()).unwrap_or("").trim();
    if !push.is_empty() {
        let remote = key.get("remoteJid").and_then(|v| v.as_str()).unwrap_or("");
        let from_me = key.get("fromMe").and_then(|v| v.as_bool()).unwrap_or(false);
        let who = if from_me {
            bare_jid(&inner.self_jid.clone())
        } else if is_group_jid(remote) {
            key.get("participant").and_then(|v| v.as_str()).unwrap_or("").to_string()
        } else {
            canonical_dm_in(inner, remote)
        };
        if !who.is_empty() && remember_push_name_in(inner, &who, push) {
            changed = true;
        }
    }
    changed
}

fn stored_author_name_for(inner: &Inner, m: &Value, jid: &str, self_name: &str) -> String {
    if m.get("side").and_then(|v| v.as_str()) == Some("out") {
        return self_name.to_string();
    }
    let author_id = m.get("authorId").and_then(|v| v.as_str()).unwrap_or("");
    if !author_id.is_empty() {
        let contact = aliased_name(&inner.contacts, author_id, &inner.lid_to_pn, &inner.pn_to_lid);
        if !contact.is_empty() {
            return contact;
        }
        let push = aliased_name(&inner.push_names, author_id, &inner.lid_to_pn, &inner.pn_to_lid);
        if !push.is_empty() {
            return push;
        }
        let part = group_participant_name_in(&inner.groups, author_id, &inner.lid_to_pn, &inner.pn_to_lid);
        if !part.is_empty() {
            return part;
        }
    }
    if !is_group_jid(jid) {
        let contact = aliased_name(&inner.contacts, jid, &inner.lid_to_pn, &inner.pn_to_lid);
        if !contact.is_empty() {
            return contact;
        }
        let push = aliased_name(&inner.push_names, jid, &inner.lid_to_pn, &inner.pn_to_lid);
        if !push.is_empty() {
            return push;
        }
        if let Some(chat) = chat_get(&inner.conn, jid) {
            if !is_fallback_title(jid, &chat.title) {
                return chat.title;
            }
        }
    }
    String::new()
}

fn repaired_attachment_kind(att: &Value) -> String {
    let current = att.get("kind").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let mime = att
        .get("mimeType")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_lowercase();
    if current == "sticker" {
        return "sticker".into();
    }
    if current == "voice" && mime.starts_with("audio/") {
        return "voice".into();
    }
    // kind_from_mime devolve &str estático opcional
    let derived = crate::format::kind_from_mime(att.get("mimeType").and_then(|v| v.as_str()), att.get("name").and_then(|v| v.as_str()).unwrap_or(""));
    if let Some(d) = derived {
        return d.to_string();
    }
    if current == "voice" {
        return "audio".into();
    }
    if matches!(current.as_str(), "image" | "video" | "audio" | "file") {
        return current;
    }
    "file".into()
}

fn repair_history_in(inner: &Inner) -> Vec<String> {
    let mut changed_chats: Vec<String> = Vec::new();
    let self_name = {
        let contact = aliased_name(&inner.contacts, &inner.self_jid, &inner.lid_to_pn, &inner.pn_to_lid);
        let push = aliased_name(&inner.push_names, &inner.self_jid, &inner.lid_to_pn, &inner.pn_to_lid);
        let known = if !inner.self_name.is_empty() {
            inner.self_name.clone()
        } else if !push.is_empty() {
            push
        } else if !contact.is_empty() && !contact.starts_with('@') {
            contact.clone()
        } else {
            contact
        };
        well_formed(if known.is_empty() { "Eu" } else { &known })
    };
    let self_known = !self_name.is_empty() && self_name != "Eu";
    let chat_jids = jids(&inner.conn, "SELECT DISTINCT chat_jid FROM messages");
    for jid in &chat_jids {
        let mut list = messages_of(&inner.conn, jid);
        let mut chat_changed = false;
        if is_group_jid(jid) {
            let before_len = list.len();
            let dropped_texts: HashSet<String> = list
                .iter()
                .filter(|m| {
                    m.get("side").and_then(|v| v.as_str()) != Some("out")
                        && m.get("authorId").and_then(|v| v.as_str()).unwrap_or("").is_empty()
                        && is_placeholder_author_name(
                            m.get("authorName").and_then(|v| v.as_str()).unwrap_or(""),
                            "",
                        )
                })
                .filter_map(|m| m.get("text").and_then(|v| v.as_str()).map(|s| s.to_string()))
                .collect();
            list.retain(|m| {
                if m.get("side").and_then(|v| v.as_str()) == Some("out") {
                    return true;
                }
                let author_id = m.get("authorId").and_then(|v| v.as_str()).unwrap_or("");
                if !author_id.is_empty() {
                    return true;
                }
                !is_placeholder_author_name(m.get("authorName").and_then(|v| v.as_str()).unwrap_or(""), author_id)
            });
            if list.len() != before_len {
                chat_changed = true;
                // limpar refs das mensagens removidas (ids antes da retenção
                // já não estão na lista; refs órfãs são removidas abaixo)
                let kept: HashSet<String> = list.iter().filter_map(|m| m.get("id").and_then(|v| v.as_str()).map(|s| s.to_string())).collect();
                let _ = inner.conn.execute(
                    "DELETE FROM refs WHERE chat_jid=?1 AND message_id NOT IN (SELECT id FROM messages WHERE chat_jid=?1)",
                    params![jid],
                );
                let _ = kept;
                if let Some(mut chat) = chat_get(&inner.conn, jid) {
                    // Como no Node: o preview só muda se era o texto de uma
                    // mensagem removida; nesse caso passa à última mantida.
                    if dropped_texts.contains(&chat.preview) {
                        chat.preview = list
                            .last()
                            .and_then(|m| m.get("text"))
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string();
                        chat_put(&inner.conn, jid, &chat);
                    }
                }
            }
        }
        let mut author_by_id: HashMap<String, String> = HashMap::new();
        let mut preview_fix: Option<String> = None;
        for m in list.iter_mut() {
            let m_snapshot = m.clone();
            let Some(obj) = m.as_object_mut() else { continue };
            let m_id = obj.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let side = obj.get("side").and_then(|v| v.as_str()).unwrap_or("").to_string();
            // anexos
            if let Some(atts) = obj.get_mut("attachments").and_then(|v| v.as_array_mut()) {
                for att in atts.iter_mut() {
                    let att_snapshot = att.clone();
                    let Some(aobj) = att.as_object_mut() else { continue };
                    if aobj.get("id").is_none() && m_id.contains(':') {
                        let media_id = format!("wa-{}", avatar_hash_str(&m_id));
                        aobj.insert("id".into(), json!(media_id));
                        aobj.insert("url".into(), json!(format!("/media/{}", crate::format::url_encode_component(&format!("wa-{}", avatar_hash_str(&m_id))))));
                        chat_changed = true;
                    }
                    let meta = format_attachment_meta(
                        aobj.get("mimeType").and_then(|v| v.as_str()),
                        aobj.get("sizeBytes").and_then(|v| v.as_i64()),
                        aobj.get("name").and_then(|v| v.as_str()).unwrap_or(""),
                    );
                    if !meta.is_empty() && aobj.get("meta").and_then(|v| v.as_str()) != Some(meta.as_str()) {
                        aobj.insert("meta".into(), json!(meta));
                        chat_changed = true;
                    }
                    let next_kind = repaired_attachment_kind(&att_snapshot);
                    if aobj.get("kind").and_then(|v| v.as_str()) != Some(next_kind.as_str()) {
                        aobj.insert("kind".into(), json!(next_kind));
                        chat_changed = true;
                    }
                }
            }
            // placeholder de anexo no texto
            let mut placeholder_name: Option<String> = None;
            {
                let text = obj.get("text").and_then(|v| v.as_str()).unwrap_or("").to_string();
                let atts_snapshot: Vec<Value> = obj.get("attachments").and_then(|v| v.as_array()).cloned().unwrap_or_default();
                if let Some(att) = placeholder_attachment_of(&text, &atts_snapshot) {
                    placeholder_name = att.get("name").and_then(|v| v.as_str()).map(|s| s.to_string());
                    if !text.is_empty() {
                        obj.insert("text".into(), json!(""));
                        chat_changed = true;
                    }
                }
            }
            let current_author = obj.get("authorName").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let author_id = obj.get("authorId").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let mut candidate = String::new();
            if side == "out" {
                if is_placeholder_author_name(&current_author, &author_id) || (self_known && current_author != self_name) {
                    candidate = self_name.clone();
                }
            } else if is_placeholder_author_name(&current_author, &author_id) {
                candidate = stored_author_name_for(inner, &m_snapshot, jid, &self_name);
            }
            if !candidate.is_empty() && candidate != current_author {
                obj.insert("authorName".into(), json!(candidate));
                chat_changed = true;
            }
            let final_author = obj.get("authorName").and_then(|v| v.as_str()).unwrap_or("").to_string();
            author_by_id.insert(m_id.clone(), final_author);
            // replyTo.author placeholder
            if let Some(rt) = obj.get("replyTo").cloned() {
                let rt_author = rt.get("author").and_then(|v| v.as_str()).unwrap_or("").to_string();
                if is_placeholder_author_name(&rt_author, "") {
                    let rid = rt.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
                    let mut name = author_by_id.get(&rid).cloned().unwrap_or_default();
                    if name.is_empty() || is_placeholder_author_name(&name, "") {
                        name = String::new();
                    }
                    if name.is_empty() {
                        let target_jid = rid.split(':').next().unwrap_or(jid);
                        let probe = json!({"side": "in", "authorId": target_jid});
                        name = stored_author_name_for(inner, &probe, jid, &self_name);
                    }
                    if !name.is_empty() && name != rt_author {
                        if let Some(rt_obj) = obj.get_mut("replyTo").and_then(|v| v.as_object_mut()) {
                            rt_obj.insert("author".into(), json!(name));
                        }
                        chat_changed = true;
                    }
                }
            }
            if let Some(pname) = placeholder_name {
                preview_fix = Some(pname);
            }
        }
        if let Some(pname) = preview_fix {
            if let Some(mut chat) = chat_get(&inner.conn, jid) {
                let atts_all: Vec<Value> = list
                    .iter()
                    .flat_map(|m| m.get("attachments").and_then(|v| v.as_array()).cloned().unwrap_or_default())
                    .collect();
                if placeholder_attachment_of(&chat.preview, &atts_all).is_some() {
                    chat.preview = well_formed(&format!("📎 {pname}"));
                    chat_put(&inner.conn, jid, &chat);
                    chat_changed = true;
                }
            }
        }
        if chat_changed {
            replace_messages(&inner.conn, jid, &list);
            changed_chats.push(jid.clone());
            // media_refs para anexos reparados com id novo
            for m in &list {
                let mid = m.get("id").and_then(|v| v.as_str()).unwrap_or("");
                if let Some(atts) = m.get("attachments").and_then(|v| v.as_array()) {
                    for att in atts {
                        if let Some(media_id) = att.get("id").and_then(|v| v.as_str()) {
                            if !media_id.is_empty() {
                                let _ = inner.conn.execute(
                                    "INSERT INTO media_refs(media_id,message_id,chat_jid) VALUES(?1,?2,?3) ON CONFLICT(media_id) DO UPDATE SET message_id=excluded.message_id, chat_jid=excluded.chat_jid",
                                    params![media_id, mid, jid],
                                );
                            }
                        }
                    }
                }
            }
        }
    }
    changed_chats
}

fn import_legacy_in(inner: &mut Inner, saved: &Value, dir: &Path) {
    let conn = &inner.conn;
    if let Some(chats) = saved.get("chats").and_then(|v| v.as_array()) {
        for entry in chats {
            if let Some(pair) = entry.as_array() {
                if pair.len() == 2 {
                    if let (Some(jid), Some(chat)) = (pair[0].as_str(), Some(Chat::from_value(&pair[1]))) {
                        chat_put(conn, jid, &chat);
                    }
                }
            }
        }
    }
    if let Some(messages) = saved.get("messages").and_then(|v| v.as_object()) {
        for (jid, list) in messages {
            if let Some(arr) = list.as_array() {
                replace_messages(conn, jid, arr);
                for m in arr {
                    let mid = m.get("id").and_then(|v| v.as_str()).unwrap_or("");
                    if let Some(atts) = m.get("attachments").and_then(|v| v.as_array()) {
                        for att in atts {
                            if let Some(media_id) = att.get("id").and_then(|v| v.as_str()) {
                                if !media_id.is_empty() {
                                    let _ = conn.execute(
                                        "INSERT INTO media_refs(media_id,message_id,chat_jid) VALUES(?1,?2,?3) ON CONFLICT(media_id) DO UPDATE SET message_id=excluded.message_id, chat_jid=excluded.chat_jid",
                                        params![media_id, mid, jid],
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    let load_pairs = |key: &str, table: &str, col: &str, target: &mut HashMap<String, String>| {
        if let Some(arr) = saved.get(key).and_then(|v| v.as_array()) {
            for entry in arr {
                if let Some(pair) = entry.as_array() {
                    if pair.len() == 2 {
                        if let (Some(k), Some(v)) = (pair[0].as_str(), pair[1].as_str()) {
                            if !k.is_empty() && !v.is_empty() {
                                target.insert(k.to_string(), v.to_string());
                                let _ = conn.execute(
                                    &format!("INSERT OR REPLACE INTO {table}(jid,{col}) VALUES(?1,?2)"),
                                    params![k, v],
                                );
                            }
                        }
                    }
                }
            }
        }
    };
    load_pairs("contacts", "contacts", "name", &mut inner.contacts);
    load_pairs("pushNames", "push_names", "name", &mut inner.push_names);
    load_pairs("abouts", "abouts", "text", &mut inner.abouts);
    if let Some(arr) = saved.get("aboutsCheckedAt").and_then(|v| v.as_array()) {
        for entry in arr {
            if let Some(pair) = entry.as_array() {
                if pair.len() == 2 {
                    if let (Some(k), Some(v)) = (pair[0].as_str(), pair[1].as_i64()) {
                        inner.about_checked_at.insert(k.to_string(), v);
                        let _ = conn.execute(
                            "INSERT OR REPLACE INTO about_checked(jid,ts) VALUES(?1,?2)",
                            params![k, v],
                        );
                    }
                }
            }
        }
    }
    if let Some(arr) = saved.get("aliases").and_then(|v| v.as_array()) {
        for entry in arr {
            if let Some(pair) = entry.as_array() {
                if pair.len() == 2 {
                    let lid = pair[0].as_str().unwrap_or("");
                    let pn = pair[1].as_str().unwrap_or("");
                    if is_lid_jid(lid) && is_pn_jid(pn) {
                        inner.lid_to_pn.insert(lid.to_string(), pn.to_string());
                        inner.pn_to_lid.insert(pn.to_string(), lid.to_string());
                        let _ = conn.execute(
                            "INSERT OR REPLACE INTO aliases(lid,pn) VALUES(?1,?2)",
                            params![lid, pn],
                        );
                    }
                }
            }
        }
    }
    if let Some(arr) = saved.get("groups").and_then(|v| v.as_array()) {
        for entry in arr {
            if let Some(pair) = entry.as_array() {
                if pair.len() == 2 {
                    let jid = pair[0].as_str().unwrap_or("");
                    let meta = &pair[1];
                    if !is_group_jid(jid) || !meta.is_object() {
                        continue;
                    }
                    let participants: Vec<Value> = meta
                        .get("participants")
                        .and_then(|v| v.as_array())
                        .map(|a| {
                            a.iter()
                                .filter(|p| {
                                    p.is_object()
                                        && (p.get("id").is_some() || p.get("pn").is_some() || p.get("lid").is_some())
                                })
                                .cloned()
                                .collect()
                        })
                        .unwrap_or_default();
                    let description = meta.get("description").and_then(|v| v.as_str()).unwrap_or("").to_string();
                    let subject = meta.get("subject").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
                    let linked_parent = meta
                        .get("linkedParent")
                        .and_then(|v| v.as_str())
                        .filter(|s| is_group_jid(s) && *s != jid)
                        .map(|s| s.to_string());
                    let is_community = meta.get("isCommunity").and_then(|v| v.as_bool()).unwrap_or(false);
                    let is_announce = meta.get("isCommunityAnnounce").and_then(|v| v.as_bool()).unwrap_or(false);
                    if participants.is_empty() && description.is_empty() && subject.is_empty() && linked_parent.is_none() && !is_community && !is_announce {
                        continue;
                    }
                    for p in &participants {
                        let p_lid = p.get("lid").and_then(|v| v.as_str()).unwrap_or("");
                        let p_pn = p.get("pn").and_then(|v| v.as_str()).unwrap_or("");
                        if is_lid_jid(p_lid) && is_pn_jid(p_pn) && !inner.lid_to_pn.contains_key(p_lid) && !inner.pn_to_lid.contains_key(p_pn) {
                            inner.lid_to_pn.insert(p_lid.to_string(), p_pn.to_string());
                            inner.pn_to_lid.insert(p_pn.to_string(), p_lid.to_string());
                            let _ = conn.execute(
                                "INSERT OR REPLACE INTO aliases(lid,pn) VALUES(?1,?2)",
                                params![p_lid, p_pn],
                            );
                        }
                    }
                    let mut m = Map::new();
                    m.insert("description".into(), json!(description));
                    m.insert("participants".into(), json!(participants));
                    if !subject.is_empty() {
                        m.insert("subject".into(), json!(subject));
                    }
                    if let Some(lp) = linked_parent {
                        m.insert("linkedParent".into(), json!(lp));
                    }
                    if is_community {
                        m.insert("isCommunity".into(), json!(true));
                    }
                    if is_announce {
                        m.insert("isCommunityAnnounce".into(), json!(true));
                    }
                    let v = Value::Object(m);
                    inner.groups.insert(jid.to_string(), v.clone());
                    let _ = conn.execute(
                        "INSERT OR REPLACE INTO groups(jid,json) VALUES(?1,?2)",
                        params![jid, v.to_string()],
                    );
                }
            }
        }
    }
    // avatares: só os que ainda têm ficheiro em media/
    if let Some(arr) = saved.get("avatars").and_then(|v| v.as_array()) {
        for entry in arr {
            if let Some(pair) = entry.as_array() {
                if pair.len() == 2 {
                    if let (Some(jid), Some(url)) = (pair[0].as_str(), pair[1].as_str()) {
                        if url.starts_with("/media/") {
                            if media_file_for(&dir.join("media"), &url["/media/".len()..], "").is_some() {
                                inner.avatar_urls.insert(jid.to_string(), url.to_string());
                                let _ = conn.execute(
                                    "INSERT OR REPLACE INTO avatars(jid,url) VALUES(?1,?2)",
                                    params![jid, url],
                                );
                            }
                        }
                    }
                }
            }
        }
    }
    if let Some(arr) = saved.get("avatarCheckedAt").and_then(|v| v.as_array()) {
        for entry in arr {
            if let Some(pair) = entry.as_array() {
                if pair.len() == 2 {
                    if let (Some(k), Some(v)) = (pair[0].as_str(), pair[1].as_i64()) {
                        inner.avatar_checked_at.insert(k.to_string(), v);
                        let _ = conn.execute(
                            "INSERT OR REPLACE INTO avatar_checked(jid,ts) VALUES(?1,?2)",
                            params![k, v],
                        );
                    }
                }
            }
        }
    }
    // mediaRaw Baileys: preservado como ref legada não reutilizável
    if let Some(arr) = saved.get("mediaRaw").and_then(|v| v.as_array()) {
        for entry in arr {
            if let Some(pair) = entry.as_array() {
                if pair.len() != 2 {
                    continue;
                }
                let message_id = pair[0].as_str().unwrap_or("");
                let e = &pair[1];
                let bytes = e.get("messageBytes").and_then(|v| v.as_str()).unwrap_or("");
                if message_id.is_empty() || bytes.is_empty() {
                    continue;
                }
                let key = e.get("key").cloned().unwrap_or(Value::Null);
                if key.get("remoteJid").and_then(|v| v.as_str()).unwrap_or("").is_empty()
                    || key.get("id").and_then(|v| v.as_str()).unwrap_or("").is_empty()
                {
                    continue;
                }
                let chat_jid = key.get("remoteJid").and_then(|v| v.as_str()).unwrap_or("").to_string();
                let ref_json = json!({"kind": "baileys-legacy", "entry": e});
                let _ = conn.execute(
                    "INSERT OR REPLACE INTO refs(message_id,chat_jid,wa_key,ref_json) VALUES(?1,?2,?3,?4)",
                    params![message_id, chat_jid, key.to_string(), ref_json.to_string()],
                );
            }
        }
    }
}

fn strip_provider(conversation_id: &str) -> String {
    conversation_id
        .strip_prefix("com.strawberry.whatsapp:")
        .unwrap_or(conversation_id)
        .to_string()
}

// ---------- ficheiros de media (layout atual) ----------

pub fn sanitize_media_id(id: &str) -> String {
    if !id.is_empty() && id.chars().all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-') {
        id.to_string()
    } else {
        String::new()
    }
}

fn media_file_for(dir: &Path, media_id: &str, prefix: &str) -> Option<PathBuf> {
    let safe = sanitize_media_id(media_id);
    if safe.is_empty() {
        return None;
    }
    let want = format!("{prefix}{safe}.");
    let entries = std::fs::read_dir(dir).ok()?;
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with(&want) {
            return Some(entry.path());
        }
    }
    None
}

fn remove_media_files<F: Fn(&str) -> bool>(dir: &Path, pred: F) {
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if pred(&name) {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
}

pub fn mime_from_ext(file: &Path) -> &'static str {
    let ext = file.extension().and_then(|e| e.to_str()).unwrap_or("").to_lowercase();
    match ext.as_str() {
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "mp4" => "video/mp4",
        "3gp" => "video/3gpp",
        "mov" => "video/quicktime",
        "webm" => "video/webm",
        "ogg" | "opus" => "audio/ogg",
        "mp3" => "audio/mpeg",
        "m4a" => "audio/mp4",
        "aac" => "audio/aac",
        "amr" => "audio/amr",
        "wav" => "audio/wav",
        "pdf" => "application/pdf",
        "zip" => "application/zip",
        "txt" => "text/plain",
        _ => "application/octet-stream",
    }
}

pub fn media_ext_for(mime_type: &str, name: &str) -> String {
    let base = mime_type.split(';').next().unwrap_or("").trim().to_lowercase();
    let from_map = match base.as_str() {
        "image/jpeg" => Some("jpg"),
        "image/png" => Some("png"),
        "image/webp" => Some("webp"),
        "image/gif" => Some("gif"),
        "video/mp4" => Some("mp4"),
        "video/3gpp" => Some("3gp"),
        "video/quicktime" => Some("mov"),
        "video/webm" => Some("webm"),
        "audio/ogg" => Some("ogg"),
        "audio/opus" => Some("opus"),
        "audio/mpeg" => Some("mp3"),
        "audio/mp4" => Some("m4a"),
        "audio/aac" => Some("aac"),
        "audio/amr" => Some("amr"),
        "audio/wav" => Some("wav"),
        "application/pdf" => Some("pdf"),
        "application/zip" => Some("zip"),
        "text/plain" => Some("txt"),
        _ => None,
    };
    if let Some(e) = from_map {
        return e.to_string();
    }
    if name.contains('.') {
        let from_name = name.rsplit('.').next().unwrap_or("").to_lowercase();
        if (1..=5).contains(&from_name.len()) && from_name.chars().all(|c| c.is_ascii_alphanumeric()) {
            return from_name;
        }
    }
    if base.starts_with("image/") {
        "img".into()
    } else if base.starts_with("video/") {
        "mp4".into()
    } else if base.starts_with("audio/") {
        "ogg".into()
    } else {
        "bin".into()
    }
}

pub fn kind_from_mime_str(mime: &str, name: &str) -> Option<String> {
    crate::format::kind_from_mime(Some(mime), name).map(|s| s.to_string())
}

pub fn _kind_unused(_: &dyn Fn() -> String) {}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fixture_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("strawberry-wa-rs-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn migrate_lid_chats_and_repair_history() {
        // Fixtures dos testes §8/§9 de test.mjs (versão Node).
        let mig_lid = "218472135053370@lid";
        let mig_pn = "351930000000@s.whatsapp.net";
        let mig_pn2 = "351940000000@s.whatsapp.net";
        let only_lid = "218472135053371@lid";
        let dir = fixture_dir("mig");
        let fixture = json!({
            "chats": [
                [mig_pn, {"title": "+351930000000", "unread": 1, "ts": 1000, "preview": "antiga", "archived": false}],
                [mig_lid, {"title": "Contacto WhatsApp", "unread": 2, "ts": 2000, "preview": "[video WhatsApp]", "archived": false}],
                [only_lid, {"title": "Contacto WhatsApp", "unread": 0, "ts": 3000, "preview": "só lid", "archived": false}]
            ],
            "messages": {
                (mig_pn): [{"id": format!("{mig_pn}:M1"), "conversationId": format!("com.strawberry.whatsapp:{mig_pn}"), "side": "in", "authorName": "Sofia", "authorId": mig_pn, "text": "antiga", "ts": 1000, "status": "read"}],
                (mig_lid): [{"id": format!("{mig_lid}:M2"), "conversationId": format!("com.strawberry.whatsapp:{mig_lid}"), "side": "in", "authorName": "Sofia", "authorId": mig_lid, "text": "[video WhatsApp]", "ts": 2000, "status": "read", "replyTo": {"id": format!("{mig_lid}:M1"), "author": "Sofia", "text": "antiga"}}],
                (only_lid): [{"id": format!("{only_lid}:M3"), "conversationId": format!("com.strawberry.whatsapp:{only_lid}"), "side": "in", "authorName": "Outra", "authorId": only_lid, "text": "só lid", "ts": 3000, "status": "read"}]
            },
            "contacts": [[mig_pn, "Sofia"]],
            "aliases": [[mig_lid, mig_pn], [only_lid, mig_pn2]],
            "mediaRaw": [[format!("{mig_lid}:M2"), {"key": {"remoteJid": mig_lid, "id": "M2", "fromMe": false}, "messageBytes": "AA=="}]]
        });
        std::fs::write(dir.join("bridge-store.json"), fixture.to_string()).unwrap();
        let store = Store::load(dir.clone());
        assert!(store.get_chat(mig_lid).is_none(), "chat LID fundido deixa de existir");
        assert!(store.get_chat(only_lid).is_none(), "chat LID sem PN é renomeado");
        let pn_chat = store.get_chat(mig_pn).unwrap();
        assert_eq!(pn_chat.preview, "[video WhatsApp]");
        assert_eq!(pn_chat.ts, 2000);
        assert_eq!(pn_chat.unread, 3, "não-lidas somadas");
        assert_eq!(store.get_chat(mig_pn2).unwrap().preview, "só lid");
        let pn_msgs = store.list_messages(mig_pn);
        let ids: Vec<&str> = pn_msgs.iter().filter_map(|m| m.get("id").and_then(|v| v.as_str())).collect();
        assert_eq!(ids, vec![format!("{mig_pn}:M1").as_str(), format!("{mig_pn}:M2").as_str()]);
        assert_eq!(pn_msgs[1]["authorId"], mig_pn);
        assert_eq!(pn_msgs[1]["replyTo"]["id"], format!("{mig_pn}:M1"));
        assert!(store.find_ref(&format!("{mig_pn}:M2")).is_some(), "mediaRaw reindexado");
        assert!(store.find_ref(&format!("{mig_lid}:M2")).is_none());
        // espelho JSON escrito (compatibilidade/rollback)
        let mirrored: Value = serde_json::from_str(&std::fs::read_to_string(dir.join("bridge-store.json")).unwrap()).unwrap();
        assert!(mirrored.get("pushNames").is_some());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn repair_legacy_history() {
        let leg_dm = "351950000000@s.whatsapp.net";
        let leg_group = "120363000000000001@g.us";
        let leg_member_lid = "123456789012345@lid";
        let leg_member_pn = "351960000000@s.whatsapp.net";
        let leg_self = "351970000000@s.whatsapp.net";
        let dir = fixture_dir("repair");
        let fixture = json!({
            "chats": [
                [leg_dm, {"title": "+351950000000", "unread": 0, "ts": 4000, "preview": "[foto.png]", "archived": false}],
                [leg_group, {"title": "Equipa", "unread": 0, "ts": 5000, "preview": "olá", "archived": false}]
            ],
            "messages": {
                (leg_dm): [
                    {"id": format!("{leg_dm}:L1"), "conversationId": format!("com.strawberry.whatsapp:{leg_dm}"), "side": "in", "authorName": "+351950000000", "authorId": leg_dm, "text": "[foto.png]", "ts": 1000, "status": "read",
                     "attachments": [{"name": "foto.png", "meta": "PNG · 200 KB", "kind": "file", "mimeType": "image/png", "sizeBytes": 204800}]},
                    {"id": format!("{leg_dm}:L2"), "conversationId": format!("com.strawberry.whatsapp:{leg_dm}"), "side": "in", "authorName": "Marina Silva", "authorId": leg_dm, "text": "recebido", "ts": 2000, "status": "read",
                     "replyTo": {"id": format!("{leg_dm}:L1"), "author": "Marina Silva", "text": "[foto.png]"}},
                    {"id": format!("{leg_dm}:L3"), "conversationId": format!("com.strawberry.whatsapp:{leg_dm}"), "side": "out", "authorName": "Marina Silva", "authorId": leg_self, "text": "ok", "ts": 2500, "status": "delivered"}
                ],
                (leg_group): [
                    {"id": format!("{leg_group}:G1"), "conversationId": format!("com.strawberry.whatsapp:{leg_group}"), "side": "in", "authorName": "Participante WhatsApp", "authorId": leg_member_lid, "text": "", "ts": 3000, "status": "read",
                     "attachments": [{"name": "tabs.gp", "mimeType": "application/zip", "sizeBytes": 4096, "kind": "file"}, {"name": "nota.wav", "mimeType": "audio/wav", "sizeBytes": 1024, "kind": "file"}]},
                    {"id": format!("{leg_group}:G2"), "conversationId": format!("com.strawberry.whatsapp:{leg_group}"), "side": "in", "authorName": "Contacto WhatsApp", "authorId": leg_member_lid, "text": "[nota.wav]", "ts": 3500, "status": "read",
                     "attachments": [{"name": "nota.wav", "mimeType": "audio/wav", "sizeBytes": 1024, "kind": "file"}]},
                    {"id": format!("{leg_group}:G3"), "conversationId": format!("com.strawberry.whatsapp:{leg_group}"), "side": "in", "authorName": "Participante WhatsApp", "authorId": "", "text": "sem remetente recuperável", "ts": 3600, "status": "read"},
                    {"id": format!("{leg_group}:G4"), "conversationId": format!("com.strawberry.whatsapp:{leg_group}"), "side": "in", "authorName": "Sofia", "authorId": "", "text": "nome real mantido", "ts": 3700, "status": "read"}
                ]
            },
            "contacts": [[leg_dm, "Ana Martins"]],
            "pushNames": [[leg_member_pn, "Rita Perfil"], [leg_self, "Sérgio"]],
            "aliases": [[leg_member_lid, leg_member_pn]],
            "groups": [[leg_group, {"description": "", "participants": [{"id": leg_member_lid, "pn": leg_member_pn, "lid": leg_member_lid, "name": "Rita Participante", "admin": "member"}]}]]
        });
        std::fs::write(dir.join("bridge-store.json"), fixture.to_string()).unwrap();
        let store = Store::load(dir.clone());
        assert_eq!(store.get_chat(leg_dm).unwrap().preview, "📎 foto.png");
        assert_eq!(store.get_chat(leg_group).unwrap().preview, "olá");
        let dm: HashMap<String, Value> = store
            .list_messages(leg_dm)
            .into_iter()
            .map(|m| (m.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string(), m))
            .collect();
        let l1 = &dm[&format!("{leg_dm}:L1")];
        assert_eq!(l1["text"], "");
        assert_eq!(l1["authorName"], "Ana Martins");
        assert_eq!(l1["attachments"][0]["kind"], "image");
        assert!(l1["attachments"][0]["id"].as_str().unwrap().starts_with("wa-"));
        let l2 = &dm[&format!("{leg_dm}:L2")];
        assert_eq!(l2["authorName"], "Ana Martins");
        assert_eq!(l2["replyTo"]["author"], "Ana Martins");
        assert_eq!(dm[&format!("{leg_dm}:L3")]["authorName"], "Eu");
        let g: HashMap<String, Value> = store
            .list_messages(leg_group)
            .into_iter()
            .map(|m| (m.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string(), m))
            .collect();
        let g1 = &g[&format!("{leg_group}:G1")];
        assert_eq!(g1["authorName"], "Rita Perfil");
        assert!(g.get(&format!("{leg_group}:G3")).is_none(), "placeholder sem authorId eliminado");
        assert_eq!(g[&format!("{leg_group}:G4")]["text"], "nome real mantido");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
