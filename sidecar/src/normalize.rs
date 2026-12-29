//! Porte 1:1 de `normalize.mjs` (WhatsApp). Funções PURAS (sem rede),
//! testadas com fixtures de mensagens com a forma proto do Baileys
//! (key/pushName/message/messageTimestamp). O backend Rust converte os
//! tipos da lib para este mesmo `Value` proto na fronteira (backend.rs),
//! para a identidade/normalização ficar idêntica à versão Node.

use crate::format::{avatar_hash_str, format_attachment_meta, kind_from_mime, MessageParts, build_message};
use serde_json::{json, Map, Value};
use std::collections::HashMap;

pub const PROVIDER_ID: &str = "com.strawberry.whatsapp";
pub const PLATFORM_NAME: &str = "WhatsApp";
pub const CAPABILITIES: [&str; 10] = [
    "sendText",
    "media",
    "voiceNotes",
    "reactions",
    "reply",
    "edit",
    "delete",
    "typing",
    "readReceipts",
    "groups",
];

pub fn is_group_jid(jid: &str) -> bool {
    jid.ends_with("@g.us")
}

pub fn user_part(jid: &str) -> String {
    jid.split('@').next().unwrap_or("").split(':').next().unwrap_or("").to_string()
}

/// Título inicial enquanto o nome real não chega via chats.upsert.
pub fn fallback_title(jid: &str) -> String {
    if is_group_jid(jid) {
        return "Grupo WhatsApp".to_string();
    }
    let user = user_part(jid);
    if jid.ends_with("@lid") {
        return "Contacto WhatsApp".to_string();
    }
    if !user.is_empty() {
        format!("+{user}")
    } else {
        "WhatsApp".to_string()
    }
}

/// Garante texto well-formed (sem surrogates soltos) — em Rust as strings
/// são sempre Unicode válido, por isso é a identidade.
pub fn well_formed(text: &str) -> String {
    text.to_string()
}

/// JID sem sufixo de dispositivo (`3519...:12@s.whatsapp.net` → `...@s.whatsapp.net`).
pub fn bare_jid(jid: &str) -> String {
    let raw = jid.trim();
    if raw.is_empty() {
        return String::new();
    }
    match raw.find('@') {
        None => raw.split(':').next().unwrap_or("").to_string(),
        Some(at) => format!(
            "{}@{}",
            raw[..at].split(':').next().unwrap_or(""),
            &raw[at + 1..]
        ),
    }
}

pub fn is_pn_jid(jid: &str) -> bool {
    jid.ends_with("@s.whatsapp.net") || jid.ends_with("@hosted")
}

pub fn is_lid_jid(jid: &str) -> bool {
    jid.ends_with("@lid")
}

/// Nome legível de um contacto: nome na agenda > notify > verificado.
pub fn contact_display_name(contact: &Value) -> String {
    for key in ["name", "notify", "verifiedName"] {
        let v = contact
            .get(key)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim();
        if !v.is_empty() {
            return well_formed(v);
        }
    }
    String::new()
}

/// Título de recurso (sem nome real do contacto/grupo)?
pub fn is_fallback_title(jid: &str, title: &str) -> bool {
    let value = title.trim();
    if value.is_empty() {
        return true;
    }
    if is_group_jid(jid) {
        return value == "Grupo WhatsApp" || value == "WhatsApp";
    }
    if value == "Contacto WhatsApp" || value == "WhatsApp" {
        return true;
    }
    let user = user_part(jid);
    !user.is_empty() && value == format!("+{user}")
}

/// Título final da conversa: contacto (agenda/notify) > nome do chat > fallback.
pub fn conversation_title(jid: &str, chat_title: &str, contact_name: &str) -> String {
    let contact = contact_name.trim();
    let chat = chat_title.trim();
    if !is_group_jid(jid) {
        if !contact.is_empty() {
            return well_formed(contact);
        }
        if !chat.is_empty() && !is_fallback_title(jid, chat) {
            return well_formed(chat);
        }
        return fallback_title(jid);
    }
    if !chat.is_empty() && !is_fallback_title(jid, chat) {
        return well_formed(chat);
    }
    if !contact.is_empty() {
        return well_formed(contact);
    }
    fallback_title(jid)
}

const MEDIA_KEYS: [(&str, &str); 5] = [
    ("imageMessage", "image"),
    ("videoMessage", "video"),
    ("audioMessage", "audio"),
    ("documentMessage", "document"),
    ("stickerMessage", "sticker"),
];

fn num_field(v: &Value, key: &str) -> Option<i64> {
    v.get(key).and_then(|x| {
        x.as_i64()
            .or_else(|| x.as_f64().map(|f| f as i64))
            .or_else(|| x.as_str().and_then(|s| s.parse::<i64>().ok()))
    })
}

/// Anexo de uma mensagem (proto). Com `media_id`, o anexo ganha `id`
/// (e o `url` /media/<id> é derivado por normalizeAttachment).
pub fn attachment_of(message: &Value, media_id: Option<&str>) -> Option<Value> {
    for (key, kind) in MEDIA_KEYS {
        let Some(media) = message.get(key) else { continue };
        if media.is_null() {
            continue;
        }
        let mut content_type = media
            .get("mimetype")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if content_type.is_empty() {
            content_type = format!("application/{kind}");
        }
        let file_name = media
            .get("fileName")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        let name = if file_name.is_empty() {
            format!("{kind} WhatsApp")
        } else {
            file_name.clone()
        };
        let mime_kind = kind_from_mime(Some(&content_type), &file_name);
        let attach_kind: &str = if kind == "sticker" {
            "sticker"
        } else if kind == "audio" {
            if media.get("ptt").and_then(|v| v.as_bool()).unwrap_or(false) {
                "voice"
            } else {
                "audio"
            }
        } else if kind == "image" {
            match mime_kind {
                Some("video") => "video",
                Some("audio") => "audio",
                _ => "image",
            }
        } else if kind == "video" {
            match mime_kind {
                Some("image") => "image",
                Some("audio") => "audio",
                _ => "video",
            }
        } else {
            match mime_kind {
                Some("audio") => "audio",
                Some("image") => "image",
                Some("video") => "video",
                _ => "file",
            }
        };
        let mut m = Map::new();
        m.insert("name".into(), json!(name));
        m.insert(
            "meta".into(),
            json!(format_attachment_meta(
                Some(&content_type),
                num_field(media, "fileLength"),
                &name
            )),
        );
        m.insert("kind".into(), json!(attach_kind));
        m.insert("mimeType".into(), json!(content_type));
        if let Some(fl) = num_field(media, "fileLength") {
            m.insert("sizeBytes".into(), json!(fl));
        }
        if let Some(sec) = num_field(media, "seconds") {
            m.insert("durationMs".into(), json!(sec * 1000));
        }
        if let Some(w) = num_field(media, "width") {
            m.insert("width".into(), json!(w));
        }
        if let Some(h) = num_field(media, "height") {
            m.insert("height".into(), json!(h));
        }
        if let Some(id) = media_id {
            if !id.is_empty() {
                m.insert("id".into(), json!(id));
            }
        }
        return Some(Value::Object(m));
    }
    None
}

#[derive(Debug, Clone, Default)]
pub struct Content {
    pub text: String,
    pub attachment: Option<Value>,
    pub quoted_id: Option<String>,
    pub edited_of_id: Option<String>,
}

/// Extrai texto/quote de um proto message. Null para mensagens de protocolo
/// puras (edit/reaction têm tratamento próprio) e para status broadcast.
pub fn extract_content(message: &Value, media_id: Option<&str>) -> Option<Content> {
    if let Some(proto) = message.get("protocolMessage") {
        if !proto.is_null() {
            if let Some(edited) = proto.get("editedMessage") {
                if !edited.is_null() {
                    let mut inner = extract_content(edited, media_id)?;
                    inner.edited_of_id = proto
                        .get("key")
                        .and_then(|k| k.get("id"))
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string());
                    return Some(inner);
                }
            }
            return None; // revoke/outros: sem texto para mostrar
        }
    }
    if let Some(r) = message.get("reactionMessage") {
        if !r.is_null() {
            return None;
        }
    }
    let extended = message.get("extendedTextMessage");
    let attachment = attachment_of(message, media_id);
    let mut text = message
        .get("conversation")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| {
            extended
                .and_then(|e| e.get("text"))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        })
        .unwrap_or_default();
    let is_sticker = message.get("stickerMessage").is_some_and(|v| !v.is_null());
    if text.is_empty() && !is_sticker {
        for key in ["imageMessage", "videoMessage", "documentMessage"] {
            if let Some(cap) = message
                .get(key)
                .and_then(|m| m.get("caption"))
                .and_then(|v| v.as_str())
            {
                if !cap.is_empty() {
                    text = cap.to_string();
                    break;
                }
            }
        }
    }
    if text.is_empty() && attachment.is_none() {
        return None;
    }
    let context_info = extended
        .and_then(|e| e.get("contextInfo"))
        .or_else(|| message.get("imageMessage").and_then(|m| m.get("contextInfo")))
        .or_else(|| message.get("videoMessage").and_then(|m| m.get("contextInfo")))
        .or_else(|| message.get("documentMessage").and_then(|m| m.get("contextInfo")))
        .or_else(|| message.get("audioMessage").and_then(|m| m.get("contextInfo")))
        .or_else(|| message.get("stickerMessage").and_then(|m| m.get("contextInfo")));
    let quoted_id = context_info
        .and_then(|c| c.get("stanzaId"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    Some(Content {
        text,
        attachment,
        quoted_id,
        edited_of_id: None,
    })
}

/// Edição recebida em `messages.update`.
pub fn extract_edited_content(update: &Value) -> Option<Content> {
    let inner = update
        .get("message")
        .and_then(|m| m.get("editedMessage"))
        .and_then(|m| m.get("message"))?;
    if !inner.is_object() {
        return None;
    }
    extract_content(inner, None)
}

#[derive(Debug, Clone)]
pub struct Reaction {
    pub target_id: Option<String>,
    pub emoji: String,
    pub sender: String,
}

pub fn reaction_of(raw: &Value) -> Option<Reaction> {
    let reaction = raw.get("message")?.get("reactionMessage")?;
    let emoji = reaction
        .get("reaction")
        .and_then(|r| r.get("text"))
        .and_then(|v| v.as_str())
        .or_else(|| reaction.get("text").and_then(|v| v.as_str()))
        .unwrap_or("");
    if emoji.is_empty() {
        return None;
    }
    let target_id = reaction
        .get("key")
        .and_then(|k| k.get("id"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let sender = raw
        .get("pushName")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .unwrap_or_else(|| {
            user_part(
                raw.get("key")
                    .and_then(|k| k.get("participant"))
                    .and_then(|v| v.as_str())
                    .or_else(|| {
                        raw.get("key")
                            .and_then(|k| k.get("remoteJid"))
                            .and_then(|v| v.as_str())
                    })
                    .unwrap_or(""),
            )
        });
    Some(Reaction {
        target_id,
        emoji: emoji.to_string(),
        sender,
    })
}

/// Baileys message status: 0 error,1 pending,2 sent,3 delivered,4 read,5 played.
pub fn map_status(status: i64) -> &'static str {
    match status {
        4 | 5 => "read",
        3 => "delivered",
        2 => "sent",
        1 => "sending",
        _ => "failed",
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TypingEvent {
    pub external_id: String,
    pub typing: bool,
    pub author_id: Option<String>,
}

/// Update de presença -> um evento de typing por participante observado.
pub fn presence_typing_of(update: &Value) -> Vec<TypingEvent> {
    let external_id = update.get("id").and_then(|v| v.as_str()).unwrap_or("");
    if external_id.is_empty() || external_id == "status@broadcast" {
        return Vec::new();
    }
    let mut out = Vec::new();
    if let Some(presences) = update.get("presences").and_then(|v| v.as_object()) {
        for (jid, presence) in presences {
            let state = presence
                .get("lastKnownPresence")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let typing = match state {
                "composing" | "recording" => Some(true),
                "paused" | "available" => Some(false),
                _ => None,
            };
            if let Some(t) = typing {
                out.push(TypingEvent {
                    external_id: external_id.to_string(),
                    typing: t,
                    author_id: if jid.is_empty() {
                        None
                    } else {
                        Some(jid.clone())
                    },
                });
            }
        }
    }
    out
}

#[derive(Debug, Clone, Default)]
pub struct WaKey {
    pub remote_jid: String,
    pub id: String,
    pub from_me: bool,
    pub participant: Option<String>,
}

impl WaKey {
    pub fn to_value(&self) -> Value {
        let mut m = Map::new();
        m.insert("remoteJid".into(), json!(self.remote_jid));
        m.insert("id".into(), json!(self.id));
        m.insert("fromMe".into(), json!(self.from_me));
        if let Some(p) = &self.participant {
            if !p.is_empty() {
                m.insert("participant".into(), json!(p));
            }
        }
        Value::Object(m)
    }
    pub fn from_value(v: &Value) -> Self {
        WaKey {
            remote_jid: v.get("remoteJid").and_then(|x| x.as_str()).unwrap_or("").to_string(),
            id: v.get("id").and_then(|x| x.as_str()).unwrap_or("").to_string(),
            from_me: v.get("fromMe").and_then(|x| x.as_bool()).unwrap_or(false),
            participant: v
                .get("participant")
                .and_then(|x| x.as_str())
                .map(|s| s.to_string()),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct NormalizeOpts {
    pub my_jid: String,
    /// JID remoto já resolvido (canonicalDmJid), se diferente do cru.
    pub resolved_remote_jid: Option<String>,
    pub chat_title: String,
    pub self_name: String,
    /// Id de autor já resolvido (canonicalGroupAuthor), se aplicável.
    pub resolved_author_jid: Option<String>,
    /// Nome conhecido do autor (authorNameFor), se pushName faltar.
    pub author_name_for: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Normalized {
    pub external_id: String,
    pub message: Value,
    pub wa_key: WaKey,
    pub reply_wa_id: Option<String>,
    /// `<remoteJid>:<editedId>` quando é uma edição.
    pub edited_of_id: Option<String>,
}

/// Normaliza uma mensagem upsert. Devolve None se não mostrar.
pub fn normalize_message(raw: &Value, opts: &NormalizeOpts) -> Option<Normalized> {
    let key = raw.get("key")?;
    let original_remote = key.get("remoteJid").and_then(|v| v.as_str()).unwrap_or("");
    if original_remote.is_empty() || original_remote == "status@broadcast" {
        return None;
    }
    let remote_jid = opts
        .resolved_remote_jid
        .clone()
        .unwrap_or_else(|| original_remote.to_string());
    let remote_jid = if remote_jid.is_empty() {
        original_remote.to_string()
    } else {
        remote_jid
    };
    let key_id = key.get("id").and_then(|v| v.as_str()).unwrap_or("");
    let media_id = if !key_id.is_empty() {
        format!("wa-{}", avatar_hash_str(&format!("{remote_jid}:{key_id}")))
    } else {
        String::new()
    };
    let message_obj = raw.get("message").cloned().unwrap_or(Value::Null);
    let content = extract_content(
        &message_obj,
        if media_id.is_empty() { None } else { Some(&media_id) },
    )?;
    let ts_raw = raw.get("messageTimestamp");
    let ts = ts_raw
        .and_then(|v| {
            v.as_i64()
                .or_else(|| v.as_f64().map(|f| f as i64))
                .or_else(|| v.get("low").and_then(|x| x.as_i64()))
        })
        .map(|n| {
            // segundos (proto) ou ms já? Baileys: segundos.
            n * 1000
        })
        .filter(|n| *n != 0)
        .unwrap_or_else(now_ms);
    let from_me = key.get("fromMe").and_then(|v| v.as_bool()).unwrap_or(false);
    let in_group = is_group_jid(&remote_jid);
    let participant = key.get("participant").and_then(|v| v.as_str()).unwrap_or("");
    let raw_author: String = if in_group {
        if !participant.is_empty() {
            participant.to_string()
        } else if from_me {
            opts.my_jid.clone()
        } else {
            String::new()
        }
    } else {
        remote_jid.clone()
    };
    let author_id = opts
        .resolved_author_jid
        .clone()
        .unwrap_or_else(|| raw_author.clone());
    let push_name = raw.get("pushName").and_then(|v| v.as_str()).unwrap_or("");
    let mut author_candidate = push_name.to_string();
    if author_candidate.is_empty() {
        if let Some(n) = &opts.author_name_for {
            author_candidate = n.clone();
        }
    }
    if author_candidate.is_empty() {
        if !in_group && !opts.chat_title.is_empty() && !is_fallback_title(&remote_jid, &opts.chat_title) {
            author_candidate = opts.chat_title.clone();
        } else if in_group {
            let user = user_part(&raw_author);
            author_candidate = if !user.is_empty() {
                format!("+{user}")
            } else {
                "Participante WhatsApp".to_string()
            };
        } else {
            author_candidate = fallback_title(if raw_author.is_empty() { &remote_jid } else { &raw_author });
        }
    }
    let author_name = if from_me {
        let n = if !push_name.is_empty() {
            push_name.to_string()
        } else if !opts.self_name.is_empty() {
            opts.self_name.clone()
        } else {
            "Eu".to_string()
        };
        well_formed(&n)
    } else {
        well_formed(&author_candidate)
    };
    let message = build_message(MessageParts {
        id: format!("{remote_jid}:{key_id}"),
        conversation_id: format!("{PROVIDER_ID}:{remote_jid}"),
        side: if from_me { "out" } else { "in" }.to_string(),
        author_name,
        author_id: if author_id.is_empty() { None } else { Some(author_id) },
        text: content.text.clone(),
        ts: Some(ts),
        platform_name: PLATFORM_NAME.to_string(),
        edited: content.edited_of_id.is_some(),
        attachments: content.attachment.as_ref().map(|a| json!([a.clone()])),
        ..Default::default()
    });
    Some(Normalized {
        external_id: remote_jid.clone(),
        message,
        wa_key: WaKey {
            remote_jid: remote_jid.clone(),
            id: key_id.to_string(),
            from_me,
            participant: if participant.is_empty() {
                None
            } else {
                Some(participant.to_string())
            },
        },
        reply_wa_id: content.quoted_id.clone(),
        edited_of_id: content
            .edited_of_id
            .as_ref()
            .map(|id| format!("{remote_jid}:{id}")),
    })
}

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// Consulta um mapa JID->nome, tentando também o alias LID<->PN conhecido.
pub fn aliased_name(
    map: &HashMap<String, String>,
    jid: &str,
    lid_to_pn: &HashMap<String, String>,
    pn_to_lid: &HashMap<String, String>,
) -> String {
    let bare = bare_jid(jid);
    if bare.is_empty() {
        return String::new();
    }
    if let Some(direct) = map.get(&bare) {
        if !direct.trim().is_empty() {
            return direct.clone();
        }
    }
    let alt = if is_lid_jid(&bare) {
        lid_to_pn.get(&bare).cloned().unwrap_or_default()
    } else if is_pn_jid(&bare) {
        pn_to_lid.get(&bare).cloned().unwrap_or_default()
    } else {
        String::new()
    };
    if !alt.is_empty() {
        if let Some(via) = map.get(&alt) {
            if !via.trim().is_empty() {
                return via.clone();
            }
        }
    }
    String::new()
}

/// Aliases PN/LID conhecidos de um membro (excluindo o próprio id canónico).
pub fn member_aliases(
    rec: &Value,
    id: &str,
    lid_to_pn: &HashMap<String, String>,
    pn_to_lid: &HashMap<String, String>,
) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut add = |jid: &str, out: &mut Vec<String>| {
        let bare = bare_jid(jid);
        if bare.is_empty() || bare == id {
            return;
        }
        if !(is_pn_jid(&bare) || is_lid_jid(&bare)) {
            return;
        }
        if !out.contains(&bare) {
            out.push(bare);
        }
    };
    let canonical = bare_jid(id);
    let rec_pn = rec.get("pn").and_then(|v| v.as_str()).unwrap_or("");
    let rec_lid = rec.get("lid").and_then(|v| v.as_str()).unwrap_or("");
    let rec_id = rec.get("id").and_then(|v| v.as_str()).unwrap_or("");
    let pn = if is_pn_jid(&canonical) {
        canonical.clone()
    } else if let Some(v) = lid_to_pn.get(&canonical) {
        v.clone()
    } else if !rec_pn.is_empty() {
        rec_pn.to_string()
    } else if is_pn_jid(rec_id) {
        bare_jid(rec_id)
    } else {
        String::new()
    };
    let lid = if is_lid_jid(&canonical) {
        canonical.clone()
    } else if let Some(v) = pn_to_lid.get(&canonical) {
        v.clone()
    } else if !rec_lid.is_empty() {
        rec_lid.to_string()
    } else if is_lid_jid(rec_id) {
        bare_jid(rec_id)
    } else {
        String::new()
    };
    for raw in [rec_pn, rec_lid, rec_id, pn.as_str(), lid.as_str()] {
        add(raw, &mut out);
    }
    if !pn.is_empty() {
        if let Some(v) = pn_to_lid.get(&pn) {
            add(v, &mut out);
        }
    }
    if !lid.is_empty() {
        if let Some(v) = lid_to_pn.get(&lid) {
            add(v, &mut out);
        }
    }
    out
}

pub struct MemberIdentity {
    pub name: String,
    pub name_source: &'static str,
}

/// Identidade apresentável: contacto > pushName > participante > fallback.
pub fn resolve_member_identity(
    id: &str,
    contact_name: &str,
    push_name: &str,
    participant_name: &str,
    fallback_name: &str,
) -> MemberIdentity {
    let contact = contact_name.trim();
    if !contact.is_empty() {
        return MemberIdentity {
            name: well_formed(contact),
            name_source: "contact",
        };
    }
    let push = push_name.trim();
    if !push.is_empty() {
        return MemberIdentity {
            name: well_formed(push),
            name_source: "profile",
        };
    }
    let participant = participant_name.trim();
    if !participant.is_empty() {
        return MemberIdentity {
            name: well_formed(participant),
            name_source: "profile",
        };
    }
    let fb_owned;
    let fb_ref: &str = if fallback_name.trim().is_empty() {
        fb_owned = fallback_title(id);
        &fb_owned
    } else {
        fallback_name.trim()
    };
    MemberIdentity {
        name: well_formed(fb_ref),
        name_source: "fallback",
    }
}

/// Nome de autor que é apenas placeholder/fallback (não um nome real).
pub fn is_placeholder_author_name(name: &str, jid: &str) -> bool {
    let value = name.trim();
    if value.is_empty() {
        return true;
    }
    if value == "Marina Silva" {
        return true;
    }
    if value.to_lowercase().starts_with("grupo whatsapp") {
        // /^Grupo Whats ?App\b/i — "Grupo WhatsApp(t)" casa ("WhatsApp" + \b antes de "(")
        let lower = value.to_lowercase();
        if lower.starts_with("grupo whatsapp") || lower.starts_with("grupo whats app") {
            return true;
        }
    }
    if matches!(
        value,
        "Participante WhatsApp" | "Contacto WhatsApp" | "WhatsApp" | "Eu"
    ) {
        return true;
    }
    if value.starts_with('+') && value[1..].chars().all(|c| c.is_ascii_digit()) && value.len() > 1 {
        return true;
    }
    if value.chars().all(|c| c.is_ascii_digit()) && !value.is_empty() {
        return true;
    }
    // JIDs crus (mas não @username escolhidos pelo utilizador)
    {
        let bare = bare_jid(value);
        if bare == value
            && (is_pn_jid(&bare) || is_lid_jid(&bare) || is_group_jid(&bare) || bare.ends_with("@c.us"))
            && !value.starts_with('@')
        {
            // exige forma usuario@dominio sem espaços
            if !value.contains(|c: char| c.is_whitespace()) {
                return true;
            }
        }
    }
    let bare = bare_jid(jid);
    if !bare.is_empty() && value == bare {
        return true;
    }
    if !bare.is_empty() && value == user_part(&bare) {
        return true;
    }
    false
}

pub fn lookup_status_of(hit: &Value) -> String {
    let raw = match hit.get("status") {
        Some(Value::Object(_)) => hit
            .get("status")
            .and_then(|s| s.get("status"))
            .cloned()
            .unwrap_or(Value::Null),
        other => other.cloned().unwrap_or(Value::Null),
    };
    raw.as_str().map(|s| s.trim().to_string()).unwrap_or_default()
}

/// Se `text` for exatamente o placeholder antigo de um anexo, devolve esse anexo.
pub fn placeholder_attachment_of<'a>(text: &str, attachments: &'a [Value]) -> Option<&'a Value> {
    let value = text.trim();
    if value.is_empty() {
        return None;
    }
    let lower = value.to_lowercase();
    for att in attachments {
        let name = att.get("name").and_then(|v| v.as_str()).unwrap_or("").trim();
        if name.is_empty() {
            continue;
        }
        let nl = name.to_lowercase();
        if lower == nl || lower == format!("[{nl}]") {
            return Some(att);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const ME: &str = "351910000000@s.whatsapp.net";
    const ANA: &str = "351920000000@s.whatsapp.net";
    const GROUP: &str = "120207000000000000@g.us";
    const TS: i64 = 1_700_000_000;

    fn dm_fixture() -> Value {
        json!({
            "key": {"remoteJid": ANA, "fromMe": false, "id": "W1"},
            "pushName": "Ana Martins",
            "messageTimestamp": TS,
            "message": {"conversation": "Olá, viste o desenho?"}
        })
    }

    #[test]
    fn dm_received() {
        let dm = normalize_message(&dm_fixture(), &NormalizeOpts { my_jid: ME.into(), ..Default::default() }).unwrap();
        assert_eq!(dm.external_id, ANA);
        assert_eq!(dm.message["side"], "in");
        assert_eq!(dm.message["authorName"], "Ana Martins");
        assert_eq!(dm.message["conversationId"], format!("com.strawberry.whatsapp:{ANA}"));
        assert_eq!(dm.message["ts"], TS * 1000);
    }

    #[test]
    fn group_participant_and_no_group_title_as_author() {
        let raw = json!({
            "key": {"remoteJid": GROUP, "fromMe": false, "id": "W2", "participant": ANA},
            "pushName": "Ana Martins",
            "messageTimestamp": TS + 60,
            "message": {"extendedTextMessage": {"text": "reunião às 15h", "contextInfo": {"stanzaId": "W1"}}}
        });
        let grp = normalize_message(&raw, &NormalizeOpts { my_jid: ME.into(), ..Default::default() }).unwrap();
        assert_eq!(grp.message["text"], "reunião às 15h");
        assert_eq!(grp.reply_wa_id.as_deref(), Some("W1"));
        assert_eq!(grp.message["authorName"], "Ana Martins");
        assert_eq!(grp.message["authorId"], ANA);

        for (id, title) in [("W2b", "Grupo WhatsApp"), ("W2c", "Team4Food25")] {
            let raw = json!({
                "key": {"remoteJid": GROUP, "fromMe": false, "id": id, "participant": ANA},
                "messageTimestamp": TS + 90,
                "message": {"conversation": "sem push"}
            });
            let g = normalize_message(&raw, &NormalizeOpts { my_jid: ME.into(), chat_title: title.into(), ..Default::default() }).unwrap();
            assert_eq!(g.message["authorName"], "+351920000000");
            assert_ne!(g.message["authorName"], "Team4Food25");
        }
    }

    #[test]
    fn group_resolved_author_and_self_name() {
        let lid_dev: String = format!("{}:4@lid", "90508164620523");
        let raw = json!({
            "key": {"remoteJid": GROUP, "fromMe": false, "id": "W2d", "participant": lid_dev},
            "messageTimestamp": TS + 110,
            "message": {"conversation": "com nome resolvido"}
        });
        let g = normalize_message(&raw, &NormalizeOpts {
            my_jid: ME.into(),
            chat_title: "Team4Food25".into(),
            resolved_author_jid: Some(ANA.into()),
            author_name_for: Some("Ana Martins".into()),
            ..Default::default()
        }).unwrap();
        assert_eq!(g.message["authorId"], ANA);
        assert_eq!(g.message["authorName"], "Ana Martins");

        let mine = json!({
            "key": {"remoteJid": GROUP, "fromMe": true, "id": "W2f", "participant": ME},
            "messageTimestamp": TS + 125,
            "message": {"conversation": "minha com nome"}
        });
        let named = normalize_message(&mine, &NormalizeOpts {
            my_jid: ME.into(), chat_title: "Team4Food25".into(), self_name: "Sérgio Gabriel".into(), ..Default::default()
        }).unwrap();
        assert_eq!(named.message["authorName"], "Sérgio Gabriel");
        let unnamed = normalize_message(&mine, &NormalizeOpts { my_jid: ME.into(), ..Default::default() }).unwrap();
        assert_eq!(unnamed.message["authorName"], "Eu");
    }

    #[test]
    fn media_attachments() {
        let out = json!({
            "key": {"remoteJid": ANA, "fromMe": true, "id": "W3"},
            "messageTimestamp": TS + 120,
            "message": {"imageMessage": {"caption": "o mockup", "mimetype": "image/png", "fileLength": 204800, "fileName": "mockup.png"}}
        });
        let n = normalize_message(&out, &NormalizeOpts { my_jid: ME.into(), ..Default::default() }).unwrap();
        assert_eq!(n.message["text"], "o mockup");
        let att = &n.message["attachments"][0];
        assert_eq!(att["name"], "mockup.png");
        assert_eq!(att["meta"], "PNG · 200 KB");
        assert_eq!(att["kind"], "image");
        let expect_id = format!("wa-{}", avatar_hash_str(&format!("{ANA}:W3")));
        assert_eq!(att["id"], expect_id);
        assert_eq!(att["url"], format!("/media/{expect_id}"));

        let ptt_raw = json!({
            "key": {"remoteJid": ANA, "fromMe": false, "id": "W4"},
            "messageTimestamp": TS + 180,
            "message": {"audioMessage": {"mimetype": "audio/ogg; codecs=opus", "ptt": true, "seconds": 7, "fileLength": 12000, "fileName": "voz.ogg"}}
        });
        let ptt = normalize_message(&ptt_raw, &Default::default()).unwrap();
        assert_eq!(ptt.message["attachments"][0]["kind"], "voice");
        assert_eq!(ptt.message["attachments"][0]["durationMs"], 7000);

        let sticker = json!({
            "key": {"remoteJid": GROUP, "fromMe": false, "id": "W5", "participant": ANA},
            "messageTimestamp": TS + 200,
            "message": {"stickerMessage": {"mimetype": "image/webp", "fileLength": 9999, "width": 512, "height": 512}}
        });
        let s = normalize_message(&sticker, &Default::default()).unwrap();
        assert_eq!(s.message["attachments"][0]["kind"], "sticker");
        assert_eq!(s.message["attachments"][0]["width"], 512);
        assert_eq!(s.message["text"], "");
    }

    #[test]
    fn presence_edit_reaction_status() {
        let t = presence_typing_of(&json!({"id": ANA, "presences": {ANA: {"lastKnownPresence": "composing"}}}));
        assert_eq!(t, vec![TypingEvent { external_id: ANA.into(), typing: true, author_id: Some(ANA.into()) }]);
        let t2 = presence_typing_of(&json!({"id": GROUP, "presences": {ANA: {"lastKnownPresence": "paused"}, ME: {"lastKnownPresence": "composing"}}}));
        assert_eq!(t2.len(), 2);
        assert!(!t2[0].typing);
        assert!(presence_typing_of(&json!({"id": "status@broadcast", "presences": {ANA: {"lastKnownPresence": "composing"}}})).is_empty());
        assert!(presence_typing_of(&json!({"id": ANA, "presences": {ANA: {"lastKnownPresence": "unavailable"}}})).is_empty());

        let inner = extract_content(&json!({"protocolMessage": {"type": 14, "key": {"id": "W3"}, "editedMessage": {"conversation": "o mockup final"}}}), None).unwrap();
        assert_eq!(inner.text, "o mockup final");
        assert_eq!(inner.edited_of_id.as_deref(), Some("W3"));

        let reaction = reaction_of(&json!({
            "key": {"remoteJid": ANA, "fromMe": false, "id": "W9"},
            "pushName": "Ana Martins",
            "message": {"reactionMessage": {"text": "❤️", "key": {"id": "W1"}}}
        })).unwrap();
        assert_eq!(reaction.emoji, "❤️");
        assert_eq!(reaction.target_id.as_deref(), Some("W1"));

        assert_eq!(map_status(4), "read");
        assert_eq!(map_status(3), "delivered");
        assert!(normalize_message(&json!({
            "key": {"remoteJid": "status@broadcast", "fromMe": false, "id": "S1"},
            "messageTimestamp": TS, "message": {"conversation": "oi"}
        }), &Default::default()).is_none());
    }

    #[test]
    fn titles_and_jids() {
        assert_eq!(contact_display_name(&json!({"name": " Ana ", "notify": "X"})), "Ana");
        assert_eq!(contact_display_name(&json!({"notify": "Ana WhatsApp"})), "Ana WhatsApp");
        assert_eq!(contact_display_name(&json!({"id": ANA})), "");
        assert!(is_fallback_title(ANA, "+351920000000"));
        assert!(is_fallback_title(ANA, "Contacto WhatsApp"));
        assert!(!is_fallback_title(ANA, "Ana Martins"));
        assert_eq!(conversation_title(ANA, "+351920000000", "Ana Martins"), "Ana Martins");
        assert_eq!(conversation_title(ANA, "Ana no WhatsApp", ""), "Ana no WhatsApp");
        assert_eq!(conversation_title(GROUP, "Team4Food25", ""), "Team4Food25");
        assert_eq!(bare_jid("351920000000:12@s.whatsapp.net"), ANA);
        assert_eq!(bare_jid("90508164620523:3@lid"), "90508164620523@lid");
        assert!(is_pn_jid(ANA));
        assert!(is_lid_jid("90508164620523@lid"));
        assert!(!is_lid_jid(ANA));
    }

    #[test]
    fn canonical_remote_and_no_push() {
        let raw = json!({
            "key": {"remoteJid": "90508164620523@lid", "fromMe": false, "id": "W7"},
            "pushName": "Ana",
            "messageTimestamp": TS,
            "message": {"conversation": "olá"}
        });
        let n = normalize_message(&raw, &NormalizeOpts {
            resolved_remote_jid: Some(ANA.into()),
            chat_title: "Ana Martins".into(),
            ..Default::default()
        }).unwrap();
        assert_eq!(n.external_id, ANA);
        assert_eq!(n.message["id"], format!("{ANA}:W7"));

        let no_push = json!({
            "key": {"remoteJid": ANA, "fromMe": false, "id": "W8"},
            "messageTimestamp": TS,
            "message": {"conversation": "oi"}
        });
        let n2 = normalize_message(&no_push, &NormalizeOpts { chat_title: "Ana Martins".into(), ..Default::default() }).unwrap();
        assert_eq!(n2.message["authorName"], "Ana Martins");
    }

    #[test]
    fn caption_and_attachment_classification() {
        let c = extract_content(&json!({"imageMessage": {"mimetype": "image/png", "fileLength": 204800, "fileName": "foto.png"}}), None).unwrap();
        assert_eq!(c.text, "");
        assert_eq!(c.attachment.as_ref().unwrap()["name"], "foto.png");
        let c2 = extract_content(&json!({"stickerMessage": {"mimetype": "image/webp", "caption": "não deve aparecer"}}), None).unwrap();
        assert_eq!(c2.text, "");
        assert_eq!(c2.attachment.unwrap()["kind"], "sticker");

        assert_eq!(attachment_of(&json!({"documentMessage": {"mimetype": "audio/wav", "fileName": "nota.wav", "fileLength": 1024}}), None).unwrap()["kind"], "audio");
        assert_eq!(attachment_of(&json!({"documentMessage": {"mimetype": "application/pdf", "fileName": "a.pdf"}}), None).unwrap()["kind"], "file");
        assert_eq!(attachment_of(&json!({"audioMessage": {"mimetype": "audio/ogg; codecs=opus", "ptt": true}}), None).unwrap()["kind"], "voice");
    }

    #[test]
    fn identity_resolution() {
        let lid2 = "90508164620523@lid";
        let mut l2p = HashMap::new();
        l2p.insert(lid2.to_string(), ANA.to_string());
        let mut p2l = HashMap::new();
        p2l.insert(ANA.to_string(), lid2.to_string());
        let mut push = HashMap::new();
        push.insert(ANA.to_string(), "Nome Escolhido".to_string());
        assert_eq!(aliased_name(&push, lid2, &l2p, &p2l), "Nome Escolhido");
        assert_eq!(aliased_name(&push, ANA, &l2p, &p2l), "Nome Escolhido");
        let aliases = member_aliases(&json!({"id": lid2, "pn": ANA, "lid": lid2}), ANA, &l2p, &p2l);
        assert_eq!(aliases, vec![lid2.to_string()]);

        let id1 = resolve_member_identity(ANA, "Ana", "X", "Y", "");
        assert_eq!((id1.name.as_str(), id1.name_source), ("Ana", "contact"));
        let id2 = resolve_member_identity(lid2, "", "Nome Escolhido", "Y", "");
        assert_eq!((id2.name.as_str(), id2.name_source), ("Nome Escolhido", "profile"));
        let id3 = resolve_member_identity(ANA, "", "", "", "");
        assert_eq!((id3.name.as_str(), id3.name_source), ("+351920000000", "fallback"));

        assert!(is_placeholder_author_name("Participante WhatsApp", ""));
        assert!(is_placeholder_author_name("+351920000000", ""));
        assert!(is_placeholder_author_name("90508164620523@lid", ""));
        assert!(is_placeholder_author_name("Grupo WhatsApp(t)", ""));
        assert!(is_placeholder_author_name("Marina Silva", ""));
        assert!(!is_placeholder_author_name("Ana Martins", ""));
        assert!(!is_placeholder_author_name("@nihhiu", ""));
        assert!(is_placeholder_author_name("351917290919@s.whatsapp.net", ""));

        assert_eq!(placeholder_attachment_of("[foto.png]", &json!([{"name": "foto.png"}]).as_array().unwrap()).unwrap()["name"], "foto.png");
        assert!(placeholder_attachment_of("texto real", &json!([{"name": "foto.png"}]).as_array().unwrap()).is_none());
        assert_eq!(lookup_status_of(&json!({"status": {"status": "Disponível"}})), "Disponível");
        assert_eq!(lookup_status_of(&json!({"status": {"status": null}})), "");
        assert_eq!(extract_edited_content(&json!({"message": {"editedMessage": {"message": {"conversation": "novo"}}}})).unwrap().text, "novo");
        assert!(extract_edited_content(&json!({"status": 4})).is_none());
    }
}
