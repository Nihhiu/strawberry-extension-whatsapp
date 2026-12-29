//! Jobs de fundo com as constantes atuais da bridge Node (server.mjs):
//! fila de avatares (concorrência 2, gap 200ms, máx 300KB, pausa 60s em
//! rate-limit, retries/TTLs 3h/12h), abouts USync (lotes 30, gap 800ms,
//! TTL 6h, só PN), backfill conservador de nomes (nunca inventar pushName
//! de fetchStatus/onWhatsApp — só campo explícito de nome da lib),
//! presença subscrita por chat, group metadata lazy (máx 3/sync,
//! cooldown 2min).

use crate::backend::ProfilePic;
use crate::format::sniff_image_mime;
use crate::normalize::*;
use crate::server::App;
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub const MAX_AVATAR_BYTES: usize = 300 * 1024;
pub const AVATAR_FETCH_CONCURRENCY: usize = 2;
pub const AVATAR_FETCH_GAP_MS: u64 = 200;
pub const AVATAR_RATE_LIMIT_PAUSE_MS: i64 = 60_000;
pub const AVATAR_RETRY_MISSING_MS: i64 = 3 * 60 * 60 * 1000;
pub const AVATAR_REFRESH_MS: i64 = 12 * 60 * 60 * 1000;
pub const ABOUT_REFRESH_TTL_MS: i64 = 6 * 60 * 60 * 1000;
pub const ABOUT_BATCH_SIZE: usize = 30;
pub const ABOUT_BATCH_GAP_MS: u64 = 800;
pub const NAME_BACKFILL_MAX: usize = 10;
pub const NAME_BACKFILL_GAP_MS: u64 = 500;
pub const GROUP_FETCH_RETRY_MS: i64 = 2 * 60 * 1000;
pub const MEDIA_RETRY_MS: i64 = 60_000;

#[derive(Default)]
pub struct JobState {
    pub avatar_queue: Mutex<VecDeque<String>>,
    pub avatar_queued: Mutex<HashSet<String>>,
    pub avatar_tried: Mutex<HashSet<String>>,
    pub avatar_workers: Mutex<usize>,
    pub avatar_paused_until: Mutex<i64>,
    pub avatar_pump_pending: Mutex<bool>,
    pub name_backfill_tried: Mutex<HashSet<String>>,
    pub name_backfill_running: Mutex<bool>,
    pub about_running: Mutex<bool>,
    pub about_pending: Mutex<bool>,
    pub group_fetch_pending: Mutex<HashSet<String>>,
    pub group_fetch_tried_at: Mutex<HashMap<String, i64>>,
    pub media_failed_at: Mutex<HashMap<String, i64>>,
    pub presence_subscribed: Mutex<HashSet<String>>,
    pub history_repair_scheduled: Mutex<bool>,
}

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub async fn enqueue_avatar(app: &Arc<App>, jid: &str, force: bool) {
    if !app.is_logged_in().await {
        return;
    }
    let key = bare_jid(jid);
    if key.is_empty() || key == "status@broadcast" {
        return;
    }
    if !(is_pn_jid(&key) || is_lid_jid(&key) || is_group_jid(&key)) {
        return;
    }
    {
        let queued = app.jobs.avatar_queued.lock().unwrap();
        if queued.contains(&key) {
            return;
        }
    }
    if !force {
        let tried = app.jobs.avatar_tried.lock().unwrap().contains(&key);
        if tried {
            return;
        }
        let has = app.store.avatar_url_for(&key).is_some();
        if !app.store.avatar_due(&key, now_ms(), has) {
            return;
        }
    }
    app.jobs.avatar_queued.lock().unwrap().insert(key.clone());
    app.jobs.avatar_queue.lock().unwrap().push_back(key);
    pump_avatar_queue(app.clone());
}

fn pump_avatar_queue(app: Arc<App>) {
    // Pausa por rate-limit: reagenda o pump para quando a pausa acabar.
    {
        let paused_until = *app.jobs.avatar_paused_until.lock().unwrap();
        let now = now_ms();
        if now < paused_until {
            let mut pending = app.jobs.avatar_pump_pending.lock().unwrap();
            if *pending {
                return;
            }
            *pending = true;
            drop(pending);
            let app2 = app.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis((paused_until - now).max(1000) as u64)).await;
                *app2.jobs.avatar_pump_pending.lock().unwrap() = false;
                pump_avatar_queue(app2);
            });
            return;
        }
    }
    loop {
        let workers = *app.jobs.avatar_workers.lock().unwrap();
        if workers >= AVATAR_FETCH_CONCURRENCY {
            return;
        }
        let key = app.jobs.avatar_queue.lock().unwrap().pop_front();
        let Some(key) = key else { return };
        *app.jobs.avatar_workers.lock().unwrap() += 1;
        let app_task = app.clone();
        tokio::spawn(async move {
            let retry = fetch_avatar(&app_task, &key).await;
            if retry {
                let mut q = app_task.jobs.avatar_queue.lock().unwrap();
                q.push_front(key.clone());
                let until = now_ms() + AVATAR_RATE_LIMIT_PAUSE_MS;
                *app_task.jobs.avatar_paused_until.lock().unwrap() = until;
            } else {
                app_task.jobs.avatar_queued.lock().unwrap().remove(&key);
                app_task.jobs.avatar_tried.lock().unwrap().insert(key.clone());
                app_task.store.mark_avatar_checked(&key, now_ms());
            }
            tokio::time::sleep(Duration::from_millis(AVATAR_FETCH_GAP_MS)).await;
            *app_task.jobs.avatar_workers.lock().unwrap() -= 1;
            pump_avatar_queue(app_task);
        });
    }
}

/// Devolve true se deve re-tentar após a pausa (rate-limit).
async fn fetch_avatar(app: &Arc<App>, jid: &str) -> bool {
    if now_ms() < *app.jobs.avatar_paused_until.lock().unwrap() {
        return true;
    }
    let mut result = app.backend.fetch_profile_picture(jid).await;
    if matches!(result, ProfilePic::Missing) {
        // A foto pode estar indexada no id alterno (LID <-> PN).
        let alt = if is_lid_jid(jid) {
            app.store.canonical_dm_jid(jid)
        } else if is_pn_jid(jid) {
            // pn -> lid via alias inverso guardado
            app.store.pn_to_lid(jid)
        } else {
            String::new()
        };
        if !alt.is_empty() && alt != jid {
            result = app.backend.fetch_profile_picture(&alt).await;
        }
    }
    match result {
        ProfilePic::RateLimited => {
            let until = now_ms() + AVATAR_RATE_LIMIT_PAUSE_MS;
            *app.jobs.avatar_paused_until.lock().unwrap() = until;
            true
        }
        ProfilePic::Missing => {
            if app.store.clear_avatar(jid) {
                app.broadcast_conversation_changed(jid).await;
            }
            false
        }
        ProfilePic::Found(bytes, content_type) => {
            if bytes.is_empty() || bytes.len() > MAX_AVATAR_BYTES {
                return false;
            }
            let mime = sniff_image_mime(&bytes)
                .map(|s| s.to_string())
                .unwrap_or_else(|| content_type.split(';').next().unwrap_or("").trim().to_string());
            if app.store.store_avatar(jid, &bytes, &mime).is_some() {
                app.broadcast_conversation_changed(jid).await;
            }
            false
        }
    }
}

pub async fn refresh_abouts(app: Arc<App>, force: bool) {
    {
        let mut running = app.jobs.about_running.lock().unwrap();
        if *running {
            *app.jobs.about_pending.lock().unwrap() = true;
            return;
        }
        *running = true;
    }
    let result = refresh_abouts_inner(&app, force).await;
    let _ = result;
    *app.jobs.about_running.lock().unwrap() = false;
    if *app.jobs.about_pending.lock().unwrap() {
        *app.jobs.about_pending.lock().unwrap() = false;
        Box::pin(refresh_abouts(app, force)).await;
    }
}

async fn refresh_abouts_inner(app: &Arc<App>, force: bool) -> Option<()> {
    if !app.is_logged_in().await {
        return None;
    }
    let now = now_ms();
    let targets: Vec<String> = app
        .store
        .about_targets()
        .into_iter()
        .filter(|jid| force || now - app.store.about_checked_at(jid) >= ABOUT_REFRESH_TTL_MS)
        .collect();
    if targets.is_empty() {
        return None;
    }
    let mut changed_jid: Option<String> = None;
    let mut i = 0;
    while i < targets.len() {
        if !app.is_logged_in().await {
            break;
        }
        let end = (i + ABOUT_BATCH_SIZE).min(targets.len());
        let batch = &targets[i..end];
        let list = app.backend.fetch_abouts(batch).await;
        if let Some(hits) = list {
            let checked_at = now_ms();
            for jid in batch {
                app.store.set_about(jid, app.store.about_for(jid).as_str(), checked_at);
                // set_about com texto atual só marca checked; abaixo aplicam-se hits
            }
            let by_id: HashMap<String, String> = hits.into_iter().map(|(k, v)| (bare_jid(&k), v)).collect();
            for jid in batch {
                // entrada direta ou via alias
                let mut entry = by_id.get(jid).cloned();
                if entry.is_none() {
                    entry = by_id.iter().find(|(rid, _)| {
                        app.store.canonical_dm_jid(rid) == *jid || app.store.pn_to_lid(jid) == **rid
                    }).map(|(_, v)| v.clone());
                }
                if let Some(text) = entry {
                    let prev = app.store.about_for(jid);
                    if text != prev {
                        app.store.set_about(jid, &text, checked_at);
                        if changed_jid.is_none() {
                            changed_jid = Some(jid.clone());
                        }
                    }
                }
            }
        }
        i = end;
        if i < targets.len() {
            tokio::time::sleep(Duration::from_millis(ABOUT_BATCH_GAP_MS)).await;
        }
    }
    if let Some(jid) = changed_jid {
        // Se a conversa é participante de um grupo, avisa pelo grupo.
        let mut notify = jid.clone();
        for gid in app.store.chat_jids() {
            if is_group_jid(&gid) {
                if let Some(meta) = app.store.get_group(&gid) {
                    if let Some(parts) = meta.get("participants").and_then(|v| v.as_array()) {
                        let has = parts.iter().any(|p| {
                            let cand = p.get("pn").and_then(|v| v.as_str()).unwrap_or("");
                            let cand = if cand.is_empty() { p.get("lid").and_then(|v| v.as_str()).unwrap_or("") } else { cand };
                            app.store.canonical_group_author(cand) == jid
                        });
                        if has {
                            notify = gid;
                            break;
                        }
                    }
                }
            }
        }
        app.broadcast_conversation_changed(&notify).await;
    }
    Some(())
}

pub async fn backfill_missing_names(app: Arc<App>) {
    {
        let mut running = app.jobs.name_backfill_running.lock().unwrap();
        if *running {
            return;
        }
        *running = true;
    }
    let outcome = backfill_inner(&app).await;
    let _ = outcome;
    *app.jobs.name_backfill_running.lock().unwrap() = false;
}

async fn backfill_inner(app: &Arc<App>) -> Option<()> {
    if !app.is_logged_in().await {
        return None;
    }
    let self_jid = app.backend.self_jid().await;
    let mut missing: HashSet<String> = HashSet::new();
    let consider = |jid: &str, missing: &mut HashSet<String>| {
        let mut bare = bare_jid(jid);
        if is_lid_jid(&bare) {
            bare = app.store.canonical_dm_jid(&bare);
        }
        if bare.is_empty() || !is_pn_jid(&bare) || bare == self_jid {
            return;
        }
        if app.jobs.name_backfill_tried.lock().unwrap().contains(&bare) {
            return;
        }
        if !app.store.contact_name_for(&bare).is_empty()
            || !app.store.push_name_for(&bare).is_empty()
            || !app.store.resolved_name_for(&bare).is_empty()
        {
            return;
        }
        missing.insert(bare);
    };
    for jid in app.store.chat_jids() {
        consider(&jid, &mut missing);
    }
    for jid in app.store.chat_jids() {
        for m in app.store.list_messages(&jid) {
            if let Some(a) = m.get("authorId").and_then(|v| v.as_str()) {
                consider(a, &mut missing);
            }
        }
    }
    for gid in app.store.chat_jids() {
        if let Some(meta) = app.store.get_group(&gid) {
            if let Some(parts) = meta.get("participants").and_then(|v| v.as_array()) {
                for p in parts {
                    if let Some(pn) = p.get("pn").and_then(|v| v.as_str()) {
                        consider(pn, &mut missing);
                    } else if let Some(id) = p.get("id").and_then(|v| v.as_str()) {
                        consider(id, &mut missing);
                    }
                }
            }
        }
    }
    let queue: Vec<String> = missing.into_iter().take(NAME_BACKFILL_MAX).collect();
    let mut learned = false;
    for jid in queue {
        if !app.is_logged_in().await {
            break;
        }
        app.jobs.name_backfill_tried.lock().unwrap().insert(jid.clone());
        // Conservador: só campo explícito de nome devolvido pela lib;
        // nunca o texto de estado («Sobre») como nome.
        if let Some(found) = app.backend.fetch_name_lookup(&jid).await {
            if app.store.remember_push_name(&jid, &found) {
                learned = true;
            }
        }
        tokio::time::sleep(Duration::from_millis(NAME_BACKFILL_GAP_MS)).await;
    }
    if learned {
        schedule_history_repair(app.clone());
    }
    Some(())
}

pub async fn ensure_group_metadata(app: Arc<App>, jid: &str) {
    let key = bare_jid(jid);
    if key.is_empty() || !is_group_jid(&key) || !app.is_logged_in().await {
        return;
    }
    {
        let pending = app.jobs.group_fetch_pending.lock().unwrap();
        if pending.contains(&key) {
            return;
        }
    }
    if app
        .store
        .get_group(&key)
        .and_then(|g| g.get("participants").and_then(|v| v.as_array()).map(|a| a.len()))
        .unwrap_or(0)
        > 0
    {
        return;
    }
    let last_try = app
        .jobs
        .group_fetch_tried_at
        .lock()
        .unwrap()
        .get(&key)
        .copied()
        .unwrap_or(0);
    if now_ms() - last_try < GROUP_FETCH_RETRY_MS {
        return;
    }
    app.jobs.group_fetch_pending.lock().unwrap().insert(key.clone());
    app.jobs
        .group_fetch_tried_at
        .lock()
        .unwrap()
        .insert(key.clone(), now_ms());
    let fetched = app.backend.fetch_group_metadata(&key).await;
    app.jobs.group_fetch_pending.lock().unwrap().remove(&key);
    if let Some(group) = fetched {
        let mut g = group.clone();
        if g.get("id").is_none() {
            g.as_object_mut()
                .unwrap()
                .insert("id".into(), serde_json::json!(key));
        }
        if let Some((_, _, changed)) = app.store.ingest_group_metadata(&g) {
            if changed {
                app.broadcast_conversation_changed(&key).await;
            }
        }
    }
}

pub fn ensure_group_metadata_spawn(app: Arc<App>, jid: &str) {
    let jid = jid.to_string();
    tokio::spawn(async move {
        ensure_group_metadata(app, &jid).await;
    });
}

pub async fn refresh_participating_groups(app: &Arc<App>) {
    let fetched = app.backend.fetch_all_groups().await;
    let mut notify: Option<String> = None;
    let mut any_changed = false;
    for group in &fetched {
        let jid = bare_jid(group.get("id").and_then(|v| v.as_str()).unwrap_or(""));
        if jid.is_empty() || jid == "status@broadcast" {
            continue;
        }
        let meta = app.store.ingest_group_metadata(group);
        let subject = meta.as_ref().map(|m| m.1.clone()).unwrap_or_default();
        let mut changed = meta.map(|m| m.2).unwrap_or(false);
        let prev = app.store.get_chat(&jid);
        match prev {
            None => {
                app.store.remember_chat(
                    &jid,
                    crate::store::ChatPatch {
                        title: Some(if subject.is_empty() { fallback_title(&jid) } else { subject.clone() }),
                        ..Default::default()
                    },
                );
                app.subscribe_presence(&jid).await;
                changed = true;
            }
            Some(prev_chat) => {
                if !subject.is_empty() && prev_chat.title != subject {
                    app.store.remember_chat(
                        &jid,
                        crate::store::ChatPatch { title: Some(subject.clone()), ..Default::default() },
                    );
                    app.subscribe_presence(&jid).await;
                    changed = true;
                }
            }
        }
        if changed {
            any_changed = true;
            if notify.is_none() {
                notify = Some(jid.clone());
            }
        }
        // Comunidade: ligar subgrupos conhecidos ao espaço.
        if group.get("isCommunity").and_then(|v| v.as_bool()) == Some(true) {
            let linked = app.backend.fetch_linked_groups(&jid).await;
            for g in &linked {
                let gid = bare_jid(g.get("id").and_then(|v| v.as_str()).unwrap_or(""));
                if gid.is_empty() || gid == jid || app.store.is_community(&gid) {
                    continue;
                }
                let before = app.store.get_group(&gid);
                if before.is_none() && app.store.get_chat(&gid).is_none() {
                    continue;
                }
                if before
                    .as_ref()
                    .and_then(|b| b.get("linkedParent"))
                    .and_then(|v| v.as_str())
                    == Some(jid.as_str())
                {
                    continue;
                }
                let gsubject = g.get("subject").and_then(|v| v.as_str()).unwrap_or("");
                if app.store.set_group_linked_parent(&gid, &jid, gsubject) {
                    any_changed = true;
                    if notify.is_none() {
                        notify = Some(gid.clone());
                    }
                }
            }
        }
    }
    if any_changed {
        if let Some(jid) = notify {
            app.broadcast_conversation_changed(&jid).await;
        }
    }
    tokio::spawn(backfill_missing_names(app.clone()));
    tokio::spawn(refresh_abouts(app.clone(), false));
}

pub async fn resolve_known_lid_aliases(app: &Arc<App>) {
    let mut lids: HashSet<String> = HashSet::new();
    for jid in app.store.chat_jids() {
        let bare = bare_jid(&jid);
        if is_lid_jid(&bare) {
            lids.insert(bare);
        }
    }
    for (jid, _) in app.store.contacts_snapshot() {
        if is_lid_jid(&jid) {
            lids.insert(jid);
        }
    }
    let mut changed = String::new();
    for lid in lids {
        if let Some(pn) = app.backend.resolve_lid_alias(&lid).await {
            if app.store.register_lid_alias(&lid, &pn) && changed.is_empty() {
                changed = pn;
            }
        }
    }
    if !changed.is_empty() {
        app.broadcast_conversation_changed(&changed).await;
    }
}

pub fn schedule_history_repair(app: Arc<App>) {
    let mut scheduled = app.jobs.history_repair_scheduled.lock().unwrap();
    if *scheduled {
        return;
    }
    *scheduled = true;
    drop(scheduled);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(800)).await;
        *app.jobs.history_repair_scheduled.lock().unwrap() = false;
        let changed = app.store.repair_stored_history();
        for jid in changed {
            app.broadcast(serde_json::json!({
                "type": "conversation.updated",
                "conversationId": format!("{}:{}", crate::normalize::PROVIDER_ID, jid),
            }))
            .await;
        }
    });
}

pub fn find_group_of_member(_app: &App, _jid: &str) -> Option<Value> {
    None
}
