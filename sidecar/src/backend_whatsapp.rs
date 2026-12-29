//! Backend real sobre a lib `whatsapp-rust` v0.9.0 (rev pinada
//! `8574c261…`, spike GO em `docs/research/whatsapp-rust-spike.md`).
//!
//! **NÃO TESTADO COM REDE**: nenhum pair/envio/receção foi executado
//! (sem número de teste); tudo aqui está validado só por compilação e
//! leitura da API do checkout da lib. Runtime (incl. `SqliteStore::open`,
//! QR real, history-sync real) por validar com um número descartável.
//!
//! Forma das referências persistidas (`ref_json`):
//! ```json
//! {"kind":"wa-rust","chat":<jid>,"id":<id>,"sender":<jid|null>,"from_me":<bool>,
//!  "media":{...campos proto p/ download...}, "msg_b64":"<proto original>"}
//! ```
//! `media` e `msg_b64` são adições necessárias ao contrato mínimo:
//! - o `attachment` normalizado que o servidor passa a `download_media`
//!   não tem `directPath`/`mediaKey`/hashes (só nome/mime/tamanho), por
//!   isso o descritor proto de media viaja na ref (persistida na store);
//! - `build_quote_context_with_info` exige o proto citado, por isso o
//!   proto original vai em `msg_b64` (omitido se > 256 KiB; nesse caso o
//!   reply usa um `ContextInfo` manual sem `quotedMessage` — fallback).
//!
//! Ciclo de vida: `start()` constrói UM `Bot` (SqliteStore em
//! `<dir>/wa-session.sqlite`) e faz `Bot::spawn()`. `logout()` faz
//! `Client::logout()` e apaga só os ficheiros `wa-session.sqlite*`.
//! `restart_pairing()` = parar o bot atual (shutdown do handle + espera
//! limitada da libertação da store), apagar a sessão da lib e construir
//! um `Bot` novo com o mesmo sink (novo pairing por QR).

use crate::backend::*;
use crate::format::sniff_image_mime;
use crate::normalize::{bare_jid, is_group_jid, is_lid_jid, is_pn_jid};
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use whatsapp_rust::bot::{Bot, BotHandle};
use whatsapp_rust::download::{DownloadLimits, MediaType};
use whatsapp_rust::http::{HttpClient, HttpRequest, UreqHttpClient};
use whatsapp_rust::media::{self, AudioOptions, DocumentOptions, ImageOptions, VideoOptions};
use whatsapp_rust::proto_helpers::{build_quote_context_with_info, MessageBuilderExt, MessageExt};
use whatsapp_rust::types::events::Event;
use whatsapp_rust::types::message::MessageInfo;
use whatsapp_rust::waproto::protobuf::MessageField;
use whatsapp_rust::wacore_binary::JidExt;
use whatsapp_rust::store::SqliteStore;
use whatsapp_rust::wacore::store::DevicePropsOverride;
use whatsapp_rust::{Client, EditRequest, GroupHierarchy, GroupMetadata, GroupOverview, Jid, MessageId, MessageRef, SendRequest, SendResult, SubgroupKind};

use whatsapp_rust::waproto::whatsapp as wa;

type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

const SESSION_DB: &str = "wa-session.sqlite";
const MAX_MSG_B64_BYTES: usize = 256 * 1024;

fn lk<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn now_secs() -> i64 {
    chrono::Utc::now().timestamp()
}

fn parse_jid(s: &str) -> Result<Jid, BridgeError> {
    s.parse::<Jid>()
        .map_err(|e| BridgeError::with_status(format!("JID inválido \"{s}\": {e}"), 400))
}

fn b64_encode(bytes: &[u8]) -> String {
    B64.encode(bytes)
}

fn b64_decode(s: &str) -> Option<Vec<u8>> {
    B64.decode(s).ok()
}

/// Bytes de um campo proto persistido: base64 STANDARD (formato que
/// escrevemos) ou array de números (forma JSON de `Buffer` do Baileys).
fn bytes_from_value(v: &Value) -> Option<Vec<u8>> {
    if let Some(s) = v.as_str() {
        return b64_decode(s);
    }
    if let Some(arr) = v.as_array() {
        let mut out = Vec::with_capacity(arr.len());
        for n in arr {
            out.push(u8::try_from(n.as_u64()?).ok()?);
        }
        return Some(out);
    }
    None
}

fn proto_b64(msg: &wa::Message) -> Option<String> {
    let bytes = whatsapp_rust::waproto::codec::message_to_vec(msg);
    if bytes.len() > MAX_MSG_B64_BYTES {
        return None;
    }
    Some(b64_encode(&bytes))
}

// ---------------------------------------------------------------------------
// Estado partilhado (handlers do Bot e métodos do Backend leem o mesmo)
// ---------------------------------------------------------------------------

#[derive(Default, Clone)]
struct Identity {
    pn: String,
    lid: String,
    name: String,
}

struct Shared {
    client: Mutex<Option<Arc<Client>>>,
    handle: Mutex<Option<BotHandle>>,
    sink: Mutex<Option<Sink>>,
    qr: Mutex<Option<String>>,
    logged_in: Mutex<bool>,
    identity: Mutex<Identity>,
    /// lid (jid completo, sem dispositivo) -> pn (jid completo).
    aliases: Mutex<HashMap<String, String>>,
    generation: Mutex<u64>,
    /// Logout iniciado localmente via `logout()`: não reemite LoggedOut
    /// para o servidor (que reiniciaria o pairing de imediato).
    suppress_logged_out: AtomicBool,
}

impl Shared {
    fn new() -> Self {
        Shared {
            client: Mutex::new(None),
            handle: Mutex::new(None),
            sink: Mutex::new(None),
            qr: Mutex::new(None),
            logged_in: Mutex::new(false),
            identity: Mutex::new(Identity::default()),
            aliases: Mutex::new(HashMap::new()),
            generation: Mutex::new(0),
            suppress_logged_out: AtomicBool::new(false),
        }
    }

    fn bump_generation(&self) -> u64 {
        let mut g = lk(&self.generation);
        *g += 1;
        *g
    }

    fn generation(&self) -> u64 {
        *lk(&self.generation)
    }

    /// Aprende um par LID/PN em qualquer ordem (valida famílias).
    fn learn_pair(&self, a: &str, b: &str) {
        let a = bare_jid(a);
        let b = bare_jid(b);
        let (lid, pn) = if is_lid_jid(&a) && is_pn_jid(&b) {
            (a, b)
        } else if is_pn_jid(&a) && is_lid_jid(&b) {
            (b, a)
        } else {
            return;
        };
        if lid.is_empty() || pn.is_empty() {
            return;
        }
        lk(&self.aliases).insert(lid, pn);
    }

    fn clear_session_state(&self) {
        *lk(&self.qr) = None;
        *lk(&self.logged_in) = false;
        *lk(&self.identity) = Identity::default();
        lk(&self.aliases).clear();
    }
}

// ---------------------------------------------------------------------------
// Descritor de media (proto) persistido na ref_json p/ download tipado
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct MediaDesc {
    kind: String,
    direct_path: Option<String>,
    url: Option<String>,
    static_url: Option<String>,
    media_key: Option<Vec<u8>>,
    file_sha256: Option<Vec<u8>>,
    file_enc_sha256: Option<Vec<u8>>,
    file_length: Option<u64>,
    mimetype: Option<String>,
}

impl MediaDesc {
    fn to_value(&self) -> Value {
        let mut m = Map::new();
        m.insert("kind".into(), json!(self.kind));
        if let Some(v) = &self.direct_path {
            m.insert("directPath".into(), json!(v));
        }
        if let Some(v) = &self.url {
            m.insert("url".into(), json!(v));
        }
        if let Some(v) = &self.static_url {
            m.insert("staticUrl".into(), json!(v));
        }
        if let Some(v) = &self.media_key {
            m.insert("mediaKey".into(), json!(b64_encode(v)));
        }
        if let Some(v) = &self.file_sha256 {
            m.insert("fileSha256".into(), json!(b64_encode(v)));
        }
        if let Some(v) = &self.file_enc_sha256 {
            m.insert("fileEncSha256".into(), json!(b64_encode(v)));
        }
        if let Some(v) = self.file_length {
            m.insert("fileLength".into(), json!(v));
        }
        if let Some(v) = &self.mimetype {
            m.insert("mimetype".into(), json!(v));
        }
        Value::Object(m)
    }

    fn from_value(v: &Value) -> Option<MediaDesc> {
        let kind = v.get("kind").and_then(|x| x.as_str())?.to_string();
        let get_s = |k: &str| v.get(k).and_then(|x| x.as_str()).map(|s| s.to_string());
        let get_b = |k: &str| v.get(k).and_then(bytes_from_value);
        Some(MediaDesc {
            kind,
            direct_path: get_s("directPath"),
            url: get_s("url"),
            static_url: get_s("staticUrl"),
            media_key: get_b("mediaKey"),
            file_sha256: get_b("fileSha256"),
            file_enc_sha256: get_b("fileEncSha256"),
            file_length: v.get("fileLength").and_then(|x| x.as_u64()),
            mimetype: get_s("mimetype"),
        })
    }
}

// ---------------------------------------------------------------------------
// Ref parsing (ref_json -> MessageRef reconstruído por operação)
// ---------------------------------------------------------------------------

struct RefParts {
    chat: String,
    id: String,
    sender: Option<String>,
    from_me: bool,
    media: Option<MediaDesc>,
    msg_b64: Option<String>,
}

fn parse_ref(ref_json: &Value) -> Option<RefParts> {
    if ref_json.get("kind").and_then(|v| v.as_str()) != Some("wa-rust") {
        return None;
    }
    let chat = ref_json.get("chat").and_then(|v| v.as_str())?.to_string();
    let id = ref_json.get("id").and_then(|v| v.as_str())?.to_string();
    if chat.is_empty() || id.is_empty() {
        return None;
    }
    let sender = ref_json
        .get("sender")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string());
    let from_me = ref_json.get("from_me").and_then(|v| v.as_bool()).unwrap_or(false);
    let media = ref_json.get("media").and_then(MediaDesc::from_value);
    let msg_b64 = ref_json
        .get("msg_b64")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    Some(RefParts { chat, id, sender, from_me, media, msg_b64 })
}

fn make_ref_json(
    chat: &str,
    id: &str,
    sender: Option<&str>,
    from_me: bool,
    media: Option<&MediaDesc>,
    msg_b64: Option<String>,
) -> Value {
    let mut m = Map::new();
    m.insert("kind".into(), json!("wa-rust"));
    m.insert("chat".into(), json!(chat));
    m.insert("id".into(), json!(id));
    m.insert("sender".into(), sender.map(|s| json!(s)).unwrap_or(Value::Null));
    m.insert("from_me".into(), json!(from_me));
    if let Some(d) = media {
        m.insert("media".into(), d.to_value());
    }
    if let Some(b) = msg_b64 {
        m.insert("msg_b64".into(), json!(b));
    }
    Value::Object(m)
}

fn ref_jids(parts: &RefParts) -> Result<(Jid, Option<Jid>, MessageId), BridgeError> {
    let chat = parse_jid(&parts.chat)?;
    let sender = parts
        .sender
        .as_deref()
        .map(parse_jid)
        .transpose()?;
    let mid = MessageId::new(parts.id.as_str())
        .map_err(|e| BridgeError::with_status(format!("id de mensagem inválido: {e}"), 400))?;
    Ok((chat, sender, mid))
}

// ---------------------------------------------------------------------------
// Conversão proto da lib -> Value forma proto Baileys
// ---------------------------------------------------------------------------

enum ContentConv {
    /// `message:{...}` convertido + descritor de media (se aplicável).
    Value(Value, Option<MediaDesc>),
    /// Revoke (protocolMessage REVOKE): id da mensagem alvo.
    Revoke(String),
    Skip,
}

fn ctx_value(ctx: &wa::ContextInfo) -> Value {
    let mut m = Map::new();
    if let Some(v) = &ctx.stanza_id {
        m.insert("stanzaId".into(), json!(v));
    }
    if let Some(v) = &ctx.participant {
        m.insert("participant".into(), json!(v));
    }
    if let Some(v) = &ctx.remote_jid {
        m.insert("remoteJid".into(), json!(v));
    }
    if !ctx.mentioned_jid.is_empty() {
        m.insert("mentionedJid".into(), json!(ctx.mentioned_jid));
    }
    Value::Object(m)
}

fn media_fields(
    mimetype: &Option<String>,
    file_length: Option<u64>,
    caption: &Option<String>,
    width: Option<u32>,
    height: Option<u32>,
    seconds: Option<u32>,
    file_name: &Option<String>,
    gif_playback: Option<bool>,
    ptt: Option<bool>,
    title: &Option<String>,
    context: &whatsapp_rust::waproto::protobuf::MessageField<wa::ContextInfo>,
) -> Value {
    let mut m = Map::new();
    if let Some(v) = caption {
        m.insert("caption".into(), json!(v));
    }
    if let Some(v) = mimetype {
        m.insert("mimetype".into(), json!(v));
    }
    if let Some(v) = file_length {
        m.insert("fileLength".into(), json!(v));
    }
    if let Some(v) = file_name {
        m.insert("fileName".into(), json!(v));
    }
    if let Some(v) = title {
        m.insert("title".into(), json!(v));
    }
    if let Some(v) = width {
        m.insert("width".into(), json!(v));
    }
    if let Some(v) = height {
        m.insert("height".into(), json!(v));
    }
    if let Some(v) = seconds {
        m.insert("seconds".into(), json!(v));
    }
    if let Some(v) = gif_playback {
        m.insert("gifPlayback".into(), json!(v));
    }
    if let Some(v) = ptt {
        m.insert("ptt".into(), json!(v));
    }
    if let Some(c) = context.as_option() {
        m.insert("contextInfo".into(), ctx_value(c));
    }
    Value::Object(m)
}

fn desc_from(
    kind: &str,
    url: &Option<String>,
    direct_path: &Option<String>,
    static_url: &Option<String>,
    media_key: &Option<Vec<u8>>,
    file_sha256: &Option<Vec<u8>>,
    file_enc_sha256: &Option<Vec<u8>>,
    file_length: Option<u64>,
    mimetype: &Option<String>,
) -> MediaDesc {
    MediaDesc {
        kind: kind.to_string(),
        direct_path: direct_path.clone(),
        url: url.clone(),
        static_url: static_url.clone(),
        media_key: media_key.clone(),
        file_sha256: file_sha256.clone(),
        file_enc_sha256: file_enc_sha256.clone(),
        file_length,
        mimetype: mimetype.clone(),
    }
}

/// Converte o corpo `wa::Message` (já desembrulhado pelo chamador quando
/// necessário) para a forma `message:{}` do Baileys. Wrappers
/// (ephemeral/view-once/device-sent/document-with-caption/edit) são
/// desembrulhados por `get_base_message()` — com a ressalva documentada
/// no cabeçalho sobre edits secretos reembrulhados pela lib como
/// protocolMessage antes do dispatch (caminho tratado explicitamente).
fn convert_content(msg: &wa::Message) -> ContentConv {
    let base = msg.get_base_message();

    if let Some(pm) = base.protocol_message.as_option() {
        if pm.edited_message.is_set() {
            if let Some(inner) = pm.edited_message.as_option() {
                return match convert_content(inner) {
                    ContentConv::Value(v, media) => {
                        let target_id = pm
                            .key
                            .as_option()
                            .and_then(|k| k.id.clone())
                            .unwrap_or_default();
                        ContentConv::Value(
                            json!({"protocolMessage": {"editedMessage": v, "key": {"id": target_id}}}),
                            media,
                        )
                    }
                    ContentConv::Revoke(id) => ContentConv::Revoke(id),
                    ContentConv::Skip => ContentConv::Skip,
                };
            }
            return ContentConv::Skip;
        }
        if pm.r#type == Some(wa::message::protocol_message::Type::REVOKE) {
            let target = pm
                .key
                .as_option()
                .and_then(|k| k.id.clone())
                .unwrap_or_default();
            if !target.is_empty() {
                return ContentConv::Revoke(target);
            }
        }
        return ContentConv::Skip;
    }

    if let Some(text) = &base.conversation {
        return ContentConv::Value(json!({"conversation": text}), None);
    }

    if let Some(ext) = base.extended_text_message.as_option() {
        let mut m = Map::new();
        if let Some(t) = &ext.text {
            m.insert("text".into(), json!(t));
        }
        if let Some(c) = ext.context_info.as_option() {
            m.insert("contextInfo".into(), ctx_value(c));
        }
        return ContentConv::Value(json!({"extendedTextMessage": Value::Object(m)}), None);
    }

    if let Some(img) = base.image_message.as_option() {
        let v = media_fields(
            &img.mimetype,
            img.file_length,
            &img.caption,
            img.width,
            img.height,
            None,
            &None,
            None,
            None,
            &None,
            &img.context_info,
        );
        let d = desc_from(
            "image",
            &img.url,
            &img.direct_path,
            &img.static_url,
            &img.media_key,
            &img.file_sha256,
            &img.file_enc_sha256,
            img.file_length,
            &img.mimetype,
        );
        return ContentConv::Value(json!({"imageMessage": v}), Some(d));
    }

    // ptv_message é um VideoMessage com campo próprio no proto.
    if let Some(vid) = base.video_message.as_option().or_else(|| base.ptv_message.as_option()) {
        let v = media_fields(
            &vid.mimetype,
            vid.file_length,
            &vid.caption,
            vid.width,
            vid.height,
            vid.seconds,
            &None,
            vid.gif_playback,
            None,
            &None,
            &vid.context_info,
        );
        let d = desc_from(
            "video",
            &vid.url,
            &vid.direct_path,
            &vid.static_url,
            &vid.media_key,
            &vid.file_sha256,
            &vid.file_enc_sha256,
            vid.file_length,
            &vid.mimetype,
        );
        return ContentConv::Value(json!({"videoMessage": v}), Some(d));
    }

    if let Some(aud) = base.audio_message.as_option() {
        let v = media_fields(
            &aud.mimetype,
            aud.file_length,
            &None,
            None,
            None,
            aud.seconds,
            &None,
            None,
            aud.ptt,
            &None,
            &aud.context_info,
        );
        let d = desc_from(
            "audio",
            &aud.url,
            &aud.direct_path,
            &None,
            &aud.media_key,
            &aud.file_sha256,
            &aud.file_enc_sha256,
            aud.file_length,
            &aud.mimetype,
        );
        return ContentConv::Value(json!({"audioMessage": v}), Some(d));
    }

    if let Some(doc) = base.document_message.as_option() {
        let v = media_fields(
            &doc.mimetype,
            doc.file_length,
            &doc.caption,
            None,
            None,
            None,
            &doc.file_name,
            None,
            None,
            &doc.title,
            &doc.context_info,
        );
        let d = desc_from(
            "document",
            &doc.url,
            &doc.direct_path,
            &None,
            &doc.media_key,
            &doc.file_sha256,
            &doc.file_enc_sha256,
            doc.file_length,
            &doc.mimetype,
        );
        return ContentConv::Value(json!({"documentMessage": v}), Some(d));
    }

    if let Some(st) = base.sticker_message.as_option() {
        let v = media_fields(
            &st.mimetype,
            st.file_length,
            &None,
            st.width,
            st.height,
            None,
            &None,
            None,
            None,
            &None,
            &st.context_info,
        );
        let d = desc_from(
            "sticker",
            &st.url,
            &st.direct_path,
            &None,
            &st.media_key,
            &st.file_sha256,
            &st.file_enc_sha256,
            st.file_length,
            &st.mimetype,
        );
        return ContentConv::Value(json!({"stickerMessage": v}), Some(d));
    }

    if let Some(r) = base.reaction_message.as_option() {
        let mut key = Map::new();
        if let Some(k) = r.key.as_option() {
            if let Some(v) = &k.id {
                key.insert("id".into(), json!(v));
            }
            if let Some(v) = &k.remote_jid {
                key.insert("remoteJid".into(), json!(v));
            }
            if let Some(v) = k.from_me {
                key.insert("fromMe".into(), json!(v));
            }
            if let Some(v) = &k.participant {
                key.insert("participant".into(), json!(v));
            }
        }
        let v = json!({
            "reactionMessage": {
                "text": r.text.clone().unwrap_or_default(),
                "key": Value::Object(key),
            }
        });
        return ContentConv::Value(v, None);
    }

    // Polls/updates/location/contact/interactive/etc.: sem texto nem
    // anexo na normalização do servidor (extract_content devolve None),
    // por isso são descartados aqui com o mesmo resultado visível.
    ContentConv::Skip
}

enum Conv {
    Msg(RawInbound),
    /// Chave Baileys da mensagem alvo do revoke (p/ MessageUpdate).
    Revoke(Value),
    Skip,
}

fn inbound_to_raw(shared: &Shared, message: &wa::Message, info: &MessageInfo) -> Conv {
    let src = &info.source;
    let chat = src.chat.to_string();
    let sender = src.sender.to_string();
    let is_group = src.is_group || src.chat.is_group();

    // Aliases LID/PN aprendidos dos alts do envelope.
    if let Some(alt) = &src.sender_alt {
        shared.learn_pair(&sender, &alt.to_string());
    }
    if let Some(alt) = &src.recipient_alt {
        shared.learn_pair(&chat, &alt.to_string());
    }

    let mut key = Map::new();
    key.insert("remoteJid".into(), json!(chat));
    key.insert("id".into(), json!(info.id.to_string()));
    key.insert("fromMe".into(), json!(src.is_from_me));
    if is_group {
        key.insert("participant".into(), json!(sender));
        if let Some(alt) = &src.sender_alt {
            let alt_s = alt.to_string();
            key.insert("participantAlt".into(), json!(alt_s));
            if alt.is_pn() {
                key.insert("participantPn".into(), json!(alt_s));
            }
        }
    }
    let chat_alt: Option<&Jid> = if is_group {
        None
    } else if src.is_from_me {
        src.recipient_alt.as_ref()
    } else {
        src.sender_alt.as_ref()
    };
    if let Some(alt) = chat_alt {
        let alt_s = alt.to_string();
        key.insert("remoteJidAlt".into(), json!(alt_s));
        if alt.is_pn() && src.chat.is_lid() {
            key.insert("remoteJidPn".into(), json!(alt_s));
        }
    }

    let id_str = info.id.to_string();
    match convert_content(message) {
        ContentConv::Value(msg_value, media) => {
            let mut raw = Map::new();
            raw.insert("key".into(), Value::Object(key));
            let push = info.push_name.as_str();
            if !push.is_empty() {
                raw.insert("pushName".into(), json!(push));
            }
            raw.insert("messageTimestamp".into(), json!(info.timestamp.as_secs()));
            raw.insert("message".into(), msg_value);
            let ref_json = make_ref_json(
                &chat,
                &id_str,
                Some(&sender),
                src.is_from_me,
                media.as_ref(),
                proto_b64(message),
            );
            Conv::Msg(RawInbound { raw: Value::Object(raw), ref_json })
        }
        ContentConv::Revoke(target_id) => {
            let mut k = Map::new();
            k.insert("remoteJid".into(), json!(chat));
            k.insert("id".into(), json!(target_id));
            k.insert("fromMe".into(), json!(src.is_from_me));
            if is_group {
                k.insert("participant".into(), json!(sender));
            }
            Conv::Revoke(Value::Object(k))
        }
        ContentConv::Skip => Conv::Skip,
    }
}

fn history_to_raw(_shared: &Shared, wmi: &wa::WebMessageInfo, fallback_chat: &str) -> Option<RawInbound> {
    let key_msg = wmi.key.as_option()?;
    let remote = key_msg
        .remote_jid
        .clone()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| fallback_chat.to_string());
    if remote.is_empty() {
        return None;
    }
    let id = key_msg.id.clone().filter(|s| !s.is_empty())?;
    let from_me = key_msg.from_me.unwrap_or(false);
    let participant = key_msg
        .participant
        .clone()
        .filter(|s| !s.is_empty())
        .or_else(|| wmi.participant.clone().filter(|s| !s.is_empty()));
    let group = is_group_jid(&remote);

    let mut key = Map::new();
    key.insert("remoteJid".into(), json!(remote));
    key.insert("id".into(), json!(id));
    key.insert("fromMe".into(), json!(from_me));
    if group {
        if let Some(p) = &participant {
            key.insert("participant".into(), json!(p));
        }
    }

    let msg = wmi.message.as_option()?;
    let (value, media) = match convert_content(msg) {
        ContentConv::Value(v, m) => (v, m),
        // Revokes dentro do histórico não têm canal neste evento
        // (HistorySync só transporta upserts); são omitidos.
        ContentConv::Revoke(_) | ContentConv::Skip => return None,
    };

    let ts = wmi
        .message_timestamp
        .or(wmi.message_c2s_timestamp)
        .map(|t| t as i64)
        .unwrap_or_else(now_secs);

    let mut raw = Map::new();
    raw.insert("key".into(), Value::Object(key));
    if let Some(pn) = wmi.push_name.as_ref().filter(|s| !s.is_empty()) {
        raw.insert("pushName".into(), json!(pn));
    }
    raw.insert("messageTimestamp".into(), json!(ts));
    raw.insert("message".into(), value);

    let sender: Option<String> = participant.clone().or_else(|| {
        if from_me {
            None
        } else {
            Some(remote.clone())
        }
    });
    let ref_json = make_ref_json(&remote, &id, sender.as_deref(), from_me, media.as_ref(), proto_b64(msg));
    Some(RawInbound { raw: Value::Object(raw), ref_json })
}

// ---------------------------------------------------------------------------
// Quote (reply) a partir da ref persistida
// ---------------------------------------------------------------------------

fn quote_context(client: &Client, target: &Jid, reply_ref: &Value) -> Option<wa::ContextInfo> {
    let parts = parse_ref(reply_ref)?;
    let quoted_chat: Jid = parts.chat.parse().ok()?;
    let sender_jid: Option<Jid> = parts
        .sender
        .as_deref()
        .and_then(|s| s.parse::<Jid>().ok())
        .or_else(|| {
            if parts.from_me {
                client.pn().or_else(|| client.lid())
            } else {
                Some(quoted_chat.clone())
            }
        });
    let sender_jid = sender_jid?;

    if let Some(b64) = &parts.msg_b64 {
        if let Some(bytes) = b64_decode(b64) {
            if let Ok(m) = whatsapp_rust::waproto::codec::message_decode(&bytes) {
                return Some(build_quote_context_with_info(
                    parts.id.clone(),
                    &sender_jid,
                    &quoted_chat,
                    target,
                    &m,
                ));
            }
        }
    }
    // Fallback sem quotedMessage (proto não persistido/grande): o cliente
    // WhatsApp do destinatário pode não conseguir renderizar a citação.
    let mut ctx = wa::ContextInfo::default();
    ctx.stanza_id = Some(parts.id.clone());
    ctx.participant = Some(sender_jid.to_string());
    if quoted_chat.to_string() != target.to_string() {
        ctx.remote_jid = Some(quoted_chat.to_string());
    }
    Some(ctx)
}

fn sent_from_result(chat: &Jid, result: &SendResult) -> SentMsg {
    let mid = result.message_id.to_string();
    let (msg_value, media) = match convert_content(&result.message) {
        ContentConv::Value(v, m) => (v, m),
        _ => (json!({}), None),
    };
    let raw = json!({
        "key": {"remoteJid": chat.to_string(), "fromMe": true, "id": mid},
        "messageTimestamp": now_secs(),
        "message": msg_value,
    });
    let ref_json = make_ref_json(
        &chat.to_string(),
        &mid,
        None,
        true,
        media.as_ref(),
        proto_b64(&result.message),
    );
    SentMsg { raw, ref_json }
}

// ---------------------------------------------------------------------------
// Eventos da lib -> BackendEvent
// ---------------------------------------------------------------------------

async fn handle_event(shared: &Shared, sink: &Sink, event: &Event, client: &Arc<Client>) {
    match event {
        Event::PairingQrCode(qr) => {
            *lk(&shared.qr) = Some(qr.code.clone());
            sink(BackendEvent::Qr(qr.code.clone()));
        }
        Event::PairingQrCodesExhausted(_) => {
            sink(BackendEvent::ConnectionError {
                detail: "códigos QR de pairing esgotados; liga de novo a conta".into(),
            });
        }
        Event::Connected(_) => {
            *lk(&shared.client) = Some(client.clone());
            let pn = client.pn().map(|j| j.to_string());
            let lid = client.lid().map(|j| j.to_string());
            let name = client.push_name();
            {
                let mut id = lk(&shared.identity);
                if let Some(p) = &pn {
                    id.pn = p.clone();
                }
                if let Some(l) = &lid {
                    id.lid = l.clone();
                }
                if !name.trim().is_empty() {
                    id.name = name.clone();
                }
            }
            if let (Some(p), Some(l)) = (&pn, &lid) {
                shared.learn_pair(l, p);
            }
            *lk(&shared.qr) = None;
            let logged = pn.is_some() || lid.is_some();
            *lk(&shared.logged_in) = logged;
            if logged {
                sink(BackendEvent::LoggedIn {
                    self_jid: pn.clone().or(lid.clone()).unwrap_or_default(),
                    self_lid: lid.unwrap_or_default(),
                    self_name: name,
                });
            }
        }
        Event::SelfPushNameUpdated(u) => {
            let mut id = lk(&shared.identity);
            if !u.new_name.trim().is_empty() {
                id.name = u.new_name.clone();
            }
        }
        Event::LoggedOut(_) => {
            *lk(&shared.logged_in) = false;
            *lk(&shared.qr) = None;
            *lk(&shared.identity) = Identity::default();
            if shared.suppress_logged_out.swap(false, Ordering::SeqCst) {
                eprintln!("[whatsapp] logout local (não reinicia pairing automaticamente)");
            } else {
                sink(BackendEvent::LoggedOut);
            }
        }
        Event::Disconnected(_)
        | Event::ConnectFailure(_)
        | Event::StreamError(_)
        | Event::TemporaryBan(_)
        | Event::ClientOutdated(_) => {
            sink(BackendEvent::ConnectionError {
                detail: format!("ligação WhatsApp interrompida ({:?}); a lib tenta reconectar", event.kind()),
            });
        }
        Event::Messages(batch) => {
            let mut raws: Vec<RawInbound> = Vec::new();
            let mut updates: Vec<Value> = Vec::new();
            for inbound in batch.iter() {
                match inbound_to_raw(shared, &inbound.message, &inbound.info) {
                    Conv::Msg(r) => raws.push(r),
                    Conv::Revoke(k) => {
                        updates.push(json!({"key": k, "update": {"revoked": true}}));
                    }
                    Conv::Skip => {}
                }
            }
            if !updates.is_empty() {
                sink(BackendEvent::MessageUpdate(updates));
            }
            if !raws.is_empty() {
                sink(BackendEvent::MessageUpsert { messages: raws, append_only: false });
            }
        }
        Event::Receipt(r) => {
            use whatsapp_rust::wacore::types::presence::ReceiptType;
            let status: Option<i64> = match r.r#type {
                ReceiptType::Delivered => Some(3),
                ReceiptType::Sent => Some(2),
                ReceiptType::Read => Some(4),
                ReceiptType::Played => Some(5),
                // ReadSelf/PlayedSelf (lidos noutro dispositivo) e os
                // restantes tipos não são mudanças de estado das nossas
                // mensagens enviadas: não emitem MessageUpdate.
                _ => None,
            };
            if let Some(status) = status {
                let chat = r.source.chat.to_string();
                let is_group = r.source.is_group || r.source.chat.is_group();
                let mut updates = Vec::new();
                for mid in &r.message_ids {
                    let mut k = Map::new();
                    k.insert("remoteJid".into(), json!(chat));
                    k.insert("id".into(), json!(mid.to_string()));
                    k.insert("fromMe".into(), json!(r.source.is_from_me));
                    if is_group && !r.source.is_from_me {
                        k.insert("participant".into(), json!(r.source.sender.to_string()));
                    }
                    updates.push(json!({"key": Value::Object(k), "update": {"status": status}}));
                }
                if !updates.is_empty() {
                    sink(BackendEvent::MessageUpdate(updates));
                }
            }
        }
        Event::ChatPresence(u) => {
            use whatsapp_rust::ChatActivity;
            let state = match u.state {
                ChatActivity::Typing => "composing",
                ChatActivity::RecordingAudio => "recording",
                ChatActivity::Idle => "paused",
                _ => return,
            };
            let chat = u.source.chat.to_string();
            let sender = u.source.sender.to_string();
            sink(BackendEvent::Presence(json!({
                "id": chat,
                "presences": { sender: {"lastKnownPresence": state} },
            })));
        }
        Event::Presence(u) => {
            use whatsapp_rust::PresenceStatus;
            let state = match u.status {
                PresenceStatus::Available => "available",
                PresenceStatus::Unavailable => "unavailable",
                _ => return,
            };
            let from = u.from.to_string();
            sink(BackendEvent::Presence(json!({
                "id": from.clone(),
                "presences": { from: {"lastKnownPresence": state} },
            })));
        }
        Event::PictureUpdate(u) => {
            let img = if u.removed { "removed" } else { "changed" };
            sink(BackendEvent::Contacts(vec![json!({"id": u.jid.to_string(), "imgUrl": img})]));
        }
        Event::ContactUpdated(u) => {
            // O perfil mudou (a lib manda refrescar picture/cache):
            // força re-fetch do avatar via Contacts imgUrl="changed".
            sink(BackendEvent::Contacts(vec![json!({"id": u.jid.to_string(), "imgUrl": "changed"})]));
        }
        Event::ContactNumberChanged(u) => {
            let mut pairs = Vec::new();
            for (lid, pn) in [(&u.old_lid, &u.old_jid), (&u.new_lid, &u.new_jid)] {
                if let (Some(l), p) = (lid, pn) {
                    let l = l.to_string();
                    let p = p.to_string();
                    shared.learn_pair(&l, &p);
                    pairs.push(json!({"lid": l, "pn": p}));
                }
            }
            if !pairs.is_empty() {
                sink(BackendEvent::LidMapping(pairs));
            }
        }
        Event::GroupUpdate(u) => {
            use whatsapp_rust::wacore::stanza::groups::GroupNotificationAction as Act;
            let mut v = json!({"id": u.group_jid.to_string()});
            match &*u.action {
                Act::Subject { subject, .. } => {
                    v["subject"] = json!(subject);
                }
                Act::Description { description: Some(d), .. } => {
                    v["desc"] = json!(d);
                }
                Act::Description { description: None, .. } => {
                    v["desc"] = json!("");
                }
                _ => {}
            }
            sink(BackendEvent::GroupUpdate(vec![v]));
        }
        Event::HistorySync(lazy) => {
            let Some(hs) = lazy.get() else {
                eprintln!("[whatsapp] history-sync não descodificável (sync_type={})", lazy.sync_type());
                return;
            };
            let mut chats: Vec<Value> = Vec::new();
            let mut messages: Vec<RawInbound> = Vec::new();
            let mut contacts: Vec<Value> = Vec::new();
            let mut mappings: Vec<Value> = Vec::new();
            for m in &hs.phone_number_to_lid_mappings {
                if let (Some(pn), Some(lid)) = (&m.pn_jid, &m.lid_jid) {
                    if !pn.is_empty() && !lid.is_empty() {
                        shared.learn_pair(lid, pn);
                        mappings.push(json!({"lid": lid, "pn": pn}));
                    }
                }
            }
            for c in &hs.inline_contacts {
                let pn = c.pn_jid.clone().filter(|s| !s.is_empty());
                let lid = c.lid_jid.clone().filter(|s| !s.is_empty());
                if let (Some(p), Some(l)) = (&pn, &lid) {
                    shared.learn_pair(l, p);
                    mappings.push(json!({"lid": l, "pn": p}));
                }
                let id = pn.or(lid);
                if let Some(id) = id {
                    let mut o = json!({"id": id});
                    if let Some(p) = &c.pn_jid {
                        if !p.is_empty() {
                            o["phoneNumber"] = json!(p);
                        }
                    }
                    if let Some(l) = &c.lid_jid {
                        if !l.is_empty() {
                            o["lid"] = json!(l);
                        }
                    }
                    if let Some(n) = &c.full_name {
                        if !n.is_empty() {
                            o["name"] = json!(n);
                        }
                    }
                    contacts.push(o);
                }
            }
            for p in &hs.pushnames {
                if let Some(id) = p.id.as_ref().filter(|s| !s.is_empty()) {
                    let mut o = json!({"id": id});
                    if let Some(n) = p.pushname.as_ref().filter(|s| !s.is_empty()) {
                        o["notify"] = json!(n);
                    }
                    contacts.push(o);
                }
            }
            for conv in &hs.conversations {
                let cid = if !conv.id.is_empty() {
                    conv.id.clone()
                } else {
                    conv.new_jid.clone().unwrap_or_default()
                };
                if cid.is_empty() || cid == "status@broadcast" {
                    continue;
                }
                let mut chat = json!({"id": cid});
                if let Some(n) = conv.name.as_ref().filter(|s| !s.is_empty()) {
                    chat["name"] = json!(n);
                    chat["subject"] = json!(n);
                }
                if let Some(u) = conv.unread_count {
                    chat["unreadCount"] = json!(u);
                }
                if let Some(a) = conv.archived {
                    chat["conversationArchived"] = json!(a);
                }
                chats.push(chat);
                for hm in &conv.messages {
                    if let Some(wmi) = hm.message.as_option() {
                        if let Some(raw) = history_to_raw(shared, wmi, &cid) {
                            messages.push(raw);
                        }
                    }
                }
            }
            // Gap: status_v3_messages e participant[] das conversas não
            // são mapeados (o servidor descarta status na mesma e a
            // ingestão de HistorySync não consome participantes).
            sink(BackendEvent::HistorySync { chats, messages, contacts, lid_pn_mappings: mappings });
        }
        _ => {}
    }
}

// ---------------------------------------------------------------------------
// Ciclo de vida do Bot
// ---------------------------------------------------------------------------

fn session_db_url(dir: &Path) -> String {
    dir.join(SESSION_DB).to_string_lossy().replace('\\', "/")
}

fn wipe_session_files(dir: &Path) {
    let Ok(rd) = std::fs::read_dir(dir) else { return };
    for entry in rd.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with(SESSION_DB) {
            match std::fs::remove_file(entry.path()) {
                Ok(()) => eprintln!("[whatsapp] sessão da lib apagada: {}", entry.path().display()),
                Err(e) => eprintln!("[whatsapp] FALHA ao apagar {}: {e}", entry.path().display()),
            }
        }
    }
}

async fn build_and_spawn(shared: &Arc<Shared>, dir: &Path, sink: &Sink) -> Result<(), String> {
    // Geração nova invalida handlers de um bot anterior ainda a terminar.
    let gen = shared.bump_generation();
    std::fs::create_dir_all(dir).map_err(|e| format!("criar {}: {e}", dir.display()))?;
    let url = session_db_url(dir);
    let store = SqliteStore::open(&url)
        .await
        .map_err(|e| format!("SqliteStore::open({url}): {e}"))?;

    let sink_h = sink.clone();
    let shared_h = shared.clone();
    // Nome mostrado em "Dispositivos ligados" no telemóvel. Sem override a lib
    // envia `os: "rust"` e o WhatsApp mostra literalmente "rust". O override só
    // se aplica a novos emparelhamentos (sessões antigas mantêm o nome antigo).
    let device_props = DevicePropsOverride::new().with_os("Strawberry");
    let bot = Bot::builder()
        .with_backend(store)
        .with_device_props(device_props)
        .on_event(move |event: Arc<Event>, client: Arc<Client>| {
            let sink = sink_h.clone();
            let shared = shared_h.clone();
            async move {
                if shared.generation() != gen {
                    return;
                }
                handle_event(&shared, &sink, &event, &client).await;
            }
        })
        .build()
        .await
        .map_err(|e| format!("Bot::build: {e}"))?;

    let handle = bot.spawn();
    *lk(&shared.client) = Some(handle.client());
    *lk(&shared.handle) = Some(handle);
    Ok(())
}

/// Para o bot atual (se houver): invalida a geração, desliga o handle
/// com timeout (largar o handle aborta a tarefa, conforme a lib) e
/// espera com timeout a libertação da store antes de apagar ficheiros.
async fn stop_current(shared: &Shared) {
    shared.bump_generation();
    let handle = lk(&shared.handle).take();
    if let Some(h) = handle {
        if tokio::time::timeout(Duration::from_secs(15), h.shutdown()).await.is_err() {
            eprintln!("[whatsapp] timeout no shutdown do bot anterior (handle abortado ao largar)");
        }
    }
    let client = lk(&shared.client).take();
    if let Some(c) = client {
        let released = c.store_release();
        drop(c);
        if tokio::time::timeout(Duration::from_secs(10), released.wait()).await.is_err() {
            eprintln!("[whatsapp] timeout à espera da libertação da store da lib");
        }
    }
    shared.clear_session_state();
}

// ---------------------------------------------------------------------------
// Metadados de grupos: lib -> Value que o servidor ingere
// ---------------------------------------------------------------------------

fn participant_value(p: &whatsapp_rust::GroupParticipant) -> Value {
    let mut m = json!({"id": p.jid.to_string()});
    if let Some(pn) = &p.phone_number {
        m["phoneNumber"] = json!(pn.to_string());
    }
    if let Some(l) = &p.lid {
        m["lid"] = json!(l.to_string());
    }
    if let Some(d) = p.details.as_ref().and_then(|d| d.display_name.as_ref()) {
        m["name"] = json!(d.to_string());
    }
    if p.is_super_admin() {
        m["admin"] = json!("superadmin");
    } else if p.is_admin() {
        m["admin"] = json!("admin");
    }
    m
}

fn metadata_value(m: &GroupMetadata) -> Value {
    let mut o = Map::new();
    o.insert("id".into(), json!(m.id.to_string()));
    if let Some(s) = &m.subject {
        o.insert("subject".into(), json!(s));
    }
    if let Some(d) = &m.description {
        // A ingestão do servidor lê a descrição em "desc".
        o.insert("desc".into(), json!(d));
    }
    let parts: Vec<Value> = m.participants.iter().map(participant_value).collect();
    o.insert("participants".into(), Value::Array(parts));
    if m.is_parent_group {
        o.insert("isCommunity".into(), json!(true));
    }
    if m.is_default_sub_group {
        o.insert("isCommunityAnnounce".into(), json!(true));
    }
    if let Some(parent) = &m.parent_group_jid {
        o.insert("linkedParent".into(), json!(parent.to_string()));
    }
    Value::Object(o)
}

fn overview_value(o: &GroupOverview) -> Value {
    let mut m = json!({"id": o.id.to_string()});
    if let Some(s) = &o.subject {
        m["subject"] = json!(s);
    }
    match &o.hierarchy {
        GroupHierarchy::Community => {
            m["isCommunity"] = json!(true);
        }
        GroupHierarchy::Subgroup { parent, kind } => {
            m["linkedParent"] = json!(parent.to_string());
            if matches!(kind, SubgroupKind::Announcement) {
                m["isCommunityAnnounce"] = json!(true);
            }
        }
        _ => {}
    }
    m
}

fn contact_err_is_429(e: &whatsapp_rust::ContactError) -> bool {
    match e {
        whatsapp_rust::ContactError::Iq(whatsapp_rust::IqError::ServerError { code: 429, .. }) => true,
        whatsapp_rust::ContactError::Iq(whatsapp_rust::IqError::Unclassified(inner)) => {
            matches!(inner, whatsapp_rust::wacore::request::IqError::ServerError { code: 429, .. })
        }
        _ => false,
    }
}

fn u32_opt(v: Option<i64>) -> Option<u32> {
    v.and_then(|x| u32::try_from(x).ok())
}

fn secs_opt(v: Option<i64>) -> Option<u32> {
    v.and_then(|x| if x > 0 { u32::try_from(x / 1000).ok() } else { None }).filter(|s| *s > 0)
}

fn kind_default_mime(kind: &str) -> &'static str {
    match kind {
        "image" => "image/jpeg",
        "video" => "video/mp4",
        "audio" => "audio/ogg; codecs=opus",
        "sticker" => "image/webp",
        _ => "application/octet-stream",
    }
}

// ---------------------------------------------------------------------------
// WaBackend
// ---------------------------------------------------------------------------

pub struct WaBackend {
    dir: PathBuf,
    shared: Arc<Shared>,
    http: Arc<UreqHttpClient>,
}

impl WaBackend {
    pub fn open(dir: PathBuf) -> Self {
        WaBackend {
            dir,
            shared: Arc::new(Shared::new()),
            http: Arc::new(UreqHttpClient::new()),
        }
    }

    fn client(&self) -> Option<Arc<Client>> {
        lk(&self.shared.client).clone()
    }

    fn require_client(&self) -> BridgeResult<Arc<Client>> {
        self.client().ok_or_else(not_connected)
    }
}

async fn do_logout(shared: &Shared, dir: &Path) {
        // Invalida handlers do bot atual antes do logout da lib despachar
        // LoggedOut (evita re-pairing automático após logout local).
        shared.bump_generation();
        shared.suppress_logged_out.store(true, Ordering::SeqCst);
        let client = lk(&shared.client).take();
        let released = client.as_ref().map(|c| c.store_release());
        if let Some(c) = &client {
            let report = c.logout().await;
            let confirmed = matches!(
                report.deregistration,
                whatsapp_rust::DeregistrationOutcome::Confirmed
            );
            eprintln!("[whatsapp] logout: deregistration confirmado={confirmed}");
        }
        let handle = lk(&shared.handle).take();
        if let Some(h) = handle {
            if tokio::time::timeout(Duration::from_secs(10), h.shutdown()).await.is_err() {
                eprintln!("[whatsapp] timeout no shutdown pós-logout (handle abortado ao largar)");
            }
        }
        drop(client);
        if let Some(r) = released {
            let _ = tokio::time::timeout(Duration::from_secs(10), r.wait()).await;
        }
        shared.clear_session_state();
        wipe_session_files(dir);
        shared.suppress_logged_out.store(false, Ordering::SeqCst);
}

impl Backend for WaBackend {
    fn is_logged_in(&self) -> BoxFut<'_, bool> {
        let v = *lk(&self.shared.logged_in);
        Box::pin(async move { v })
    }
    fn self_jid(&self) -> BoxFut<'_, String> {
        let id = lk(&self.shared.identity).clone();
        Box::pin(async move {
            if !id.pn.is_empty() {
                id.pn
            } else {
                id.lid
            }
        })
    }
    fn self_lid(&self) -> BoxFut<'_, String> {
        let v = lk(&self.shared.identity).lid.clone();
        Box::pin(async move { v })
    }
    fn self_profile_name(&self) -> BoxFut<'_, String> {
        let v = lk(&self.shared.identity).name.clone();
        Box::pin(async move { v })
    }
    fn qr(&self) -> BoxFut<'_, Option<String>> {
        let v = lk(&self.shared.qr).clone();
        Box::pin(async move { v })
    }
    fn start(&self, sink: Sink) -> BoxFut<'_, ()> {
        let shared = self.shared.clone();
        let dir = self.dir.clone();
        Box::pin(async move {
            *lk(&shared.sink) = Some(sink.clone());
            if let Err(e) = build_and_spawn(&shared, &dir, &sink).await {
                eprintln!("[whatsapp] falha ao arrancar bot: {e}");
                sink(BackendEvent::ConnectionError {
                    detail: format!("falha ao arrancar a sessão WhatsApp: {e}"),
                });
            }
        })
    }
    fn logout(&self) -> BoxFut<'_, ()> {
        let dir = self.dir.clone();
        let shared = self.shared.clone();
        Box::pin(async move { do_logout(&shared, &dir).await })
    }
    fn restart_pairing(&self) -> BoxFut<'_, ()> {
        let shared = self.shared.clone();
        let dir = self.dir.clone();
        Box::pin(async move {
            let sink = lk(&shared.sink).clone();
            stop_current(&shared).await;
            wipe_session_files(&dir);
            match sink {
                Some(sink) => {
                    if let Err(e) = build_and_spawn(&shared, &dir, &sink).await {
                        eprintln!("[whatsapp] falha ao reiniciar pairing: {e}");
                        sink(BackendEvent::ConnectionError {
                            detail: format!("falha ao reiniciar o pairing: {e}"),
                        });
                    }
                }
                None => {
                    eprintln!("[whatsapp] restart_pairing sem sink (start nunca chamado); sessão apagada");
                }
            }
        })
    }
    fn resolve_lid_alias(&self, lid: &str) -> BoxFut<'_, Option<String>> {
        let bare = bare_jid(lid);
        let shared = self.shared.clone();
        let client = self.client();
        Box::pin(async move {
            if bare.is_empty() {
                return None;
            }
            if let Some(pn) = lk(&shared.aliases).get(&bare).cloned() {
                return Some(pn);
            }
            // Cache/backend da lib (sem IQ de rede): get_lid_pn_entry.
            let Some(client) = client else { return None };
            let jid_str = if bare.contains('@') {
                bare.clone()
            } else {
                format!("{bare}@lid")
            };
            let Ok(jid) = jid_str.parse::<Jid>() else { return None };
            match client.get_lid_pn_entry(&jid).await {
                Ok(Some(entry)) => {
                    let pn = format!("{}@s.whatsapp.net", entry.phone_number);
                    lk(&shared.aliases).insert(bare.clone(), pn.clone());
                    Some(pn)
                }
                _ => None,
            }
        })
    }
    fn subscribe_presence(&self, jid: &str) -> BoxFut<'_, ()> {
        let client = self.client();
        let jid_s = jid.to_string();
        Box::pin(async move {
            if let Some(c) = client {
                if let Ok(j) = jid_s.parse::<Jid>() {
                    let _ = c.presence().subscribe(j).await;
                }
            }
        })
    }
    fn fetch_profile_picture(&self, jid: &str) -> BoxFut<'_, ProfilePic> {
        let client = self.client();
        let http = self.http.clone();
        let jid_s = jid.to_string();
        Box::pin(async move {
            let Some(client) = client else { return ProfilePic::Missing };
            let Ok(j) = jid_s.parse::<Jid>() else { return ProfilePic::Missing };
            let target = if is_group_jid(&jid_s) {
                whatsapp_rust::ProfilePictureTarget::Group(&j)
            } else {
                whatsapp_rust::ProfilePictureTarget::Contact(&j)
            };
            let req = whatsapp_rust::ProfilePictureRequest::new(
                target,
                whatsapp_rust::ProfilePictureType::Full,
            );
            match client.pictures().lookup(req).await {
                Ok(whatsapp_rust::ProfilePictureLookup::Found(pic)) => {
                    match http.execute(HttpRequest::get(pic.url)).await {
                        Ok(resp) if resp.status_code == 429 => ProfilePic::RateLimited,
                        Ok(resp) if resp.status_code == 200 && !resp.body.is_empty() => {
                            let mime = sniff_image_mime(&resp.body).unwrap_or("image/jpeg").to_string();
                            ProfilePic::Found(resp.body, mime)
                        }
                        _ => ProfilePic::Missing,
                    }
                }
                Ok(_) => ProfilePic::Missing,
                Err(e) => {
                    if contact_err_is_429(&e) {
                        ProfilePic::RateLimited
                    } else {
                        eprintln!("[whatsapp] pictures.lookup {jid_s}: {e}");
                        ProfilePic::Missing
                    }
                }
            }
        })
    }
    fn fetch_abouts(&self, batch: &[String]) -> BoxFut<'_, Option<Vec<(String, String)>>> {
        let client = self.client();
        let shared = self.shared.clone();
        let batch: Vec<String> = batch.to_vec();
        Box::pin(async move {
            let Some(client) = client else { return None };
            let mut jids: Vec<Jid> = Vec::new();
            for s in &batch {
                if let Ok(j) = s.parse::<Jid>() {
                    jids.push(j);
                }
            }
            if jids.is_empty() {
                return if batch.is_empty() { Some(Vec::new()) } else { None };
            }
            match client.contacts().get_user_info(&jids).await {
                Ok(map) => {
                    let mut out = Vec::new();
                    for (j, info) in &map {
                        if let Some(pn) = &info.pn_jid {
                            shared.learn_pair(&j.to_string(), &pn.to_string());
                        }
                        if let Some(l) = &info.lid {
                            shared.learn_pair(&j.to_string(), &l.to_string());
                        }
                        if info.status_error.is_none() {
                            out.push((j.to_string(), info.status.clone().unwrap_or_default()));
                        }
                    }
                    Some(out)
                }
                Err(e) => {
                    eprintln!("[whatsapp] get_user_info (abouts) falhou: {e}");
                    None
                }
            }
        })
    }
    fn fetch_name_lookup(&self, jid: &str) -> BoxFut<'_, Option<String>> {
        let client = self.client();
        let jid_s = jid.to_string();
        Box::pin(async move {
            let Some(client) = client else { return None };
            let Ok(j) = jid_s.parse::<Jid>() else { return None };
            let Ok(map) = client.contacts().get_user_info(&[j]).await else { return None };
            // Só nome explícito da lib (verified_name de negócio).
            // UserInfo não tem campo de nome de agenda/pushName e o
            // status/about NUNCA é usado como nome.
            let bare = bare_jid(&jid_s);
            for (k, info) in &map {
                if bare_jid(&k.to_string()) == bare {
                    if let Some(name) = info
                        .verified_name
                        .as_ref()
                        .and_then(|v| v.name.clone())
                        .filter(|s| !s.trim().is_empty())
                    {
                        return Some(name);
                    }
                }
            }
            None
        })
    }
    fn fetch_group_metadata(&self, jid: &str) -> BoxFut<'_, Option<Value>> {
        let client = self.client();
        let shared = self.shared.clone();
        let jid_s = jid.to_string();
        Box::pin(async move {
            let Some(client) = client else { return None };
            let Ok(j) = jid_s.parse::<Jid>() else { return None };
            match client.groups().fetch_metadata(&j).await {
                Ok(meta) => {
                    for p in &meta.participants {
                        if let Some(pn) = &p.phone_number {
                            shared.learn_pair(&p.jid.to_string(), &pn.to_string());
                        }
                        if let Some(l) = &p.lid {
                            shared.learn_pair(&p.jid.to_string(), &l.to_string());
                        }
                    }
                    Some(metadata_value(&meta))
                }
                Err(e) => {
                    eprintln!("[whatsapp] fetch_metadata {jid_s} falhou: {e}");
                    None
                }
            }
        })
    }
    fn fetch_all_groups(&self) -> BoxFut<'_, Vec<Value>> {
        let client = self.client();
        Box::pin(async move {
            let Some(client) = client else { return Vec::new() };
            // Gap face ao Baileys: list_participating é overview-only
            // (sem participants/desc). Não fazemos fan-out de
            // fetch_metadata por grupo; a metadata completa é pedida
            // preguiçosamente pelos jobs quando faltar.
            match client.groups().list_participating().await {
                Ok(list) => list.iter().map(overview_value).collect(),
                Err(e) => {
                    eprintln!("[whatsapp] list_participating falhou: {e}");
                    Vec::new()
                }
            }
        })
    }
    fn fetch_linked_groups(&self, community_jid: &str) -> BoxFut<'_, Vec<Value>> {
        let client = self.client();
        let community = bare_jid(community_jid);
        Box::pin(async move {
            let Some(client) = client else { return Vec::new() };
            match client.groups().list_participating().await {
                Ok(list) => list
                    .iter()
                    .filter(|o| {
                        o.parent_group_jid()
                            .map(|p| bare_jid(&p.to_string()) == community)
                            .unwrap_or(false)
                    })
                    .map(overview_value)
                    .collect(),
                Err(_) => Vec::new(),
            }
        })
    }
    fn send_text(&self, chat_jid: &str, text: &str, reply_ref: Option<Value>) -> BoxFut<'_, BridgeResult<SentMsg>> {
        let client = match self.require_client() {
            Ok(c) => c,
            Err(e) => return Box::pin(async move { Err(e) }),
        };
        let chat = match parse_jid(chat_jid) {
            Ok(j) => j,
            Err(e) => return Box::pin(async move { Err(e) }),
        };
        let text = text.to_string();
        Box::pin(async move {
            let msg = match reply_ref.as_ref().and_then(|r| quote_context(&client, &chat, r)) {
                Some(ctx) => wa::Message::text_with_context(text, ctx),
                None => wa::Message::text(text),
            };
            let result = client
                .send(SendRequest::new(&chat, msg))
                .await
                .map_err(|e| BridgeError::new(format!("enviar texto falhou: {e}")))?;
            Ok(sent_from_result(&chat, &result))
        })
    }
    fn send_media(&self, chat_jid: &str, media: MediaSend, reply_ref: Option<Value>) -> BoxFut<'_, BridgeResult<SentMsg>> {
        let client = match self.require_client() {
            Ok(c) => c,
            Err(e) => return Box::pin(async move { Err(e) }),
        };
        let chat = match parse_jid(chat_jid) {
            Ok(j) => j,
            Err(e) => return Box::pin(async move { Err(e) }),
        };
        Box::pin(async move {
            let ctx_box: Option<Box<wa::ContextInfo>> =
                reply_ref.as_ref().and_then(|r| quote_context(&client, &chat, r)).map(Box::new);
            let caption = media.caption.clone().filter(|c| !c.is_empty());
            let is_sticker = media.sticker || media.kind == "sticker";
            let mtype = if is_sticker {
                MediaType::Sticker
            } else if media.kind == "image" || media.mime_type.starts_with("image/") {
                MediaType::Image
            } else if media.kind == "video" || media.mime_type.starts_with("video/") {
                MediaType::Video
            } else if media.kind == "audio" || media.kind == "voice" || media.mime_type.starts_with("audio/") {
                if media.ptt {
                    MediaType::Ptt
                } else {
                    MediaType::Audio
                }
            } else {
                MediaType::Document
            };
            let upload = client
                .upload(media.bytes.clone(), mtype, whatsapp_rust::UploadOptions::default())
                .await
                .map_err(|e| BridgeError::new(format!("upload de media falhou: {e}")))?;

            let msg = if is_sticker {
                let mut m = wa::Message::default();
                m.sticker_message = MessageField::some({
                    let mut s = wa::message::StickerMessage::default();
                    s.url = Some(upload.url.clone());
                    s.direct_path = Some(upload.direct_path.clone());
                    s.media_key = Some(upload.media_key.to_vec());
                    s.file_sha256 = Some(upload.file_sha256.to_vec());
                    s.file_enc_sha256 = Some(upload.file_enc_sha256.to_vec());
                    s.file_length = Some(upload.file_length);
                    s.media_key_timestamp = Some(upload.media_key_timestamp);
                    s.mimetype = Some(media.mime_type.clone());
                    s.width = u32_opt(media.width);
                    s.height = u32_opt(media.height);
                    if let Some(ctx) = ctx_box.clone() {
                        s.context_info = MessageField::some(*ctx);
                    }
                    s
                });
                m
            } else if media.kind == "image" || media.mime_type.starts_with("image/") {
                let mut opts = ImageOptions::default().with_mimetype(media.mime_type.clone());
                if let Some(c) = &caption {
                    opts = opts.with_caption(c.clone());
                }
                if let Some(ctx) = ctx_box.clone() {
                    opts = opts.with_context_info(ctx);
                }
                let mut msg = media::image_message(upload, opts);
                if let Some(img) = msg.image_message.as_option_mut() {
                    img.width = u32_opt(media.width);
                    img.height = u32_opt(media.height);
                }
                msg
            } else if media.kind == "video" || media.mime_type.starts_with("video/") {
                let mut opts = VideoOptions::default().with_mimetype(media.mime_type.clone());
                if let Some(c) = &caption {
                    opts = opts.with_caption(c.clone());
                }
                if let Some(s) = secs_opt(media.duration_ms) {
                    opts = opts.with_duration_seconds(s);
                }
                if let Some(ctx) = ctx_box.clone() {
                    opts = opts.with_context_info(ctx);
                }
                let mut msg = media::video_message(upload, opts);
                if let Some(vid) = msg.video_message.as_option_mut() {
                    vid.width = u32_opt(media.width);
                    vid.height = u32_opt(media.height);
                }
                msg
            } else if media.kind == "audio" || media.kind == "voice" || media.mime_type.starts_with("audio/") {
                let mut opts = AudioOptions::default()
                    .with_mimetype(media.mime_type.clone())
                    .with_ptt(media.ptt);
                if let Some(s) = secs_opt(media.duration_ms) {
                    opts = opts.with_duration_seconds(s);
                }
                if let Some(ctx) = ctx_box.clone() {
                    opts = opts.with_context_info(ctx);
                }
                media::audio_message(upload, opts)
            } else {
                let mut opts = DocumentOptions::default().with_mimetype(media.mime_type.clone());
                if !media.name.is_empty() {
                    opts = opts.with_file_name(media.name.clone());
                }
                if let Some(c) = &caption {
                    opts = opts.with_caption(c.clone());
                }
                if let Some(ctx) = ctx_box.clone() {
                    opts = opts.with_context_info(ctx);
                }
                media::document_message(upload, opts)
            };

            let result = client
                .send(SendRequest::new(&chat, msg))
                .await
                .map_err(|e| BridgeError::new(format!("enviar media falhou: {e}")))?;
            Ok(sent_from_result(&chat, &result))
        })
    }
    fn edit_message(&self, ref_json: &Value, _wa_key: &Value, text: &str) -> BoxFut<'_, BridgeResult<()>> {
        if is_legacy_ref(ref_json) {
            return Box::pin(async { Err(legacy_edit_err()) });
        }
        let client = match self.require_client() {
            Ok(c) => c,
            Err(e) => return Box::pin(async move { Err(e) }),
        };
        let Some(parts) = parse_ref(ref_json) else {
            return Box::pin(async { Err(BridgeError::new("referência de mensagem inválida para editar")) });
        };
        let text = text.to_string();
        Box::pin(async move {
            let (chat, sender, mid) = ref_jids(&parts)?;
            let mref = MessageRef::new(&chat, mid, sender.as_ref(), parts.from_me)
                .map_err(|e| BridgeError::new(format!("referência inválida: {e}")))?;
            let content = {
                let mut m = wa::Message::default();
                m.extended_text_message = MessageField::some({
                    let mut t = wa::message::ExtendedTextMessage::default();
                    t.text = Some(text);
                    t
                });
                m
            };
            client
                .edit_message(EditRequest::new(mref, content))
                .await
                .map(|_| ())
                .map_err(|e| BridgeError::new(format!("editar mensagem falhou: {e}")))
        })
    }
    fn react_message(&self, ref_json: &Value, _wa_key: &Value, emoji: &str) -> BoxFut<'_, BridgeResult<()>> {
        if is_legacy_ref(ref_json) {
            return Box::pin(async { Err(legacy_react_err()) });
        }
        let client = match self.require_client() {
            Ok(c) => c,
            Err(e) => return Box::pin(async move { Err(e) }),
        };
        let Some(parts) = parse_ref(ref_json) else {
            return Box::pin(async { Err(BridgeError::new("referência de mensagem inválida para reagir")) });
        };
        let emoji = emoji.to_string();
        Box::pin(async move {
            let (chat, sender, mid) = ref_jids(&parts)?;
            let mref = MessageRef::new(&chat, mid, sender.as_ref(), parts.from_me)
                .map_err(|e| BridgeError::new(format!("referência inválida: {e}")))?;
            client
                .send_reaction(&mref, &emoji)
                .await
                .map(|_| ())
                .map_err(|e| BridgeError::new(format!("reagir falhou: {e}")))
        })
    }
    fn delete_message(&self, ref_json: &Value, _wa_key: &Value) -> BoxFut<'_, BridgeResult<()>> {
        if is_legacy_ref(ref_json) {
            return Box::pin(async { Err(legacy_delete_err()) });
        }
        let client = match self.require_client() {
            Ok(c) => c,
            Err(e) => return Box::pin(async move { Err(e) }),
        };
        let Some(parts) = parse_ref(ref_json) else {
            return Box::pin(async { Err(BridgeError::new("referência de mensagem inválida para apagar")) });
        };
        Box::pin(async move {
            let (chat, sender, mid) = ref_jids(&parts)?;
            let mref = MessageRef::new(&chat, mid, sender.as_ref(), parts.from_me)
                .map_err(|e| BridgeError::new(format!("referência inválida: {e}")))?;
            client
                .revoke_message(&mref)
                .await
                .map(|_| ())
                .map_err(|e| BridgeError::new(format!("apagar mensagem falhou: {e}")))
        })
    }
    fn read_receipts(&self, keys: Vec<Value>) -> BoxFut<'_, BridgeResult<()>> {
        if keys.is_empty() {
            return Box::pin(async { Ok(()) });
        }
        let client = match self.require_client() {
            Ok(c) => c,
            Err(e) => return Box::pin(async move { Err(e) }),
        };
        Box::pin(async move {
            let mut groups: HashMap<(String, Option<String>), Vec<String>> = HashMap::new();
            for k in &keys {
                let Some(chat_s) = k.get("remoteJid").and_then(|v| v.as_str()) else { continue };
                let Some(id) = k.get("id").and_then(|v| v.as_str()).filter(|s| !s.is_empty()) else { continue };
                let sender = k
                    .get("participant")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_string());
                groups.entry((chat_s.to_string(), sender)).or_default().push(id.to_string());
            }
            let mut first_err: Option<BridgeError> = None;
            for ((chat_s, sender_s), ids) in &groups {
                let Ok(chat) = chat_s.parse::<Jid>() else { continue };
                let sender: Option<Jid> = sender_s.as_deref().and_then(|s| s.parse::<Jid>().ok());
                let id_refs: Vec<&str> = ids.iter().map(|s| s.as_str()).collect();
                if let Err(e) = client.mark_as_read(&chat, sender.as_ref(), &id_refs).await {
                    if first_err.is_none() {
                        first_err = Some(BridgeError::new(format!("marcar como lida falhou: {e}")));
                    }
                }
            }
            match first_err {
                Some(e) => Err(e),
                None => Ok(()),
            }
        })
    }
    fn typing(&self, chat_jid: &str, typing: bool) -> BoxFut<'_, ()> {
        let client = self.client();
        let chat_s = chat_jid.to_string();
        Box::pin(async move {
            if let Some(c) = client {
                if let Ok(j) = chat_s.parse::<Jid>() {
                    if typing {
                        let _ = c.chatstate().send_composing(&j).await;
                    } else {
                        let _ = c.chatstate().send_paused(&j).await;
                    }
                }
            }
        })
    }
    fn download_media(&self, ref_json: &Value, attachment: &Value) -> BoxFut<'_, Option<(Vec<u8>, String)>> {
        if is_legacy_ref(ref_json) {
            return Box::pin(async { None });
        }
        let client = self.client();
        let ref_owned = ref_json.clone();
        let att_owned = attachment.clone();
        Box::pin(async move {
            let Some(client) = client else { return None };
            // O attachment do servidor é a forma normalizada (sem
            // directPath/mediaKey/hashes); o descritor proto viaja na
            // ref_json. O fallback abaixo cobre um attachment proto cru.
            let desc = ref_owned
                .get("media")
                .and_then(MediaDesc::from_value)
                .or_else(|| {
                    if att_owned.get("directPath").is_some() || att_owned.get("mediaKey").is_some() {
                        MediaDesc::from_value(&att_owned)
                    } else {
                        None
                    }
                });
            let Some(desc) = desc else { return None };
            let limits = DownloadLimits::default();
            let result = match desc.kind.as_str() {
                "image" => {
                    let mut p = wa::message::ImageMessage::default();
                    p.url = desc.url.clone();
                    p.direct_path = desc.direct_path.clone();
                    p.media_key = desc.media_key.clone();
                    p.file_sha256 = desc.file_sha256.clone();
                    p.file_enc_sha256 = desc.file_enc_sha256.clone();
                    p.file_length = desc.file_length;
                    p.static_url = desc.static_url.clone();
                    client.download(&p, limits).await
                }
                "video" => {
                    let mut p = wa::message::VideoMessage::default();
                    p.url = desc.url.clone();
                    p.direct_path = desc.direct_path.clone();
                    p.media_key = desc.media_key.clone();
                    p.file_sha256 = desc.file_sha256.clone();
                    p.file_enc_sha256 = desc.file_enc_sha256.clone();
                    p.file_length = desc.file_length;
                    p.static_url = desc.static_url.clone();
                    client.download(&p, limits).await
                }
                "audio" => {
                    let mut p = wa::message::AudioMessage::default();
                    p.url = desc.url.clone();
                    p.direct_path = desc.direct_path.clone();
                    p.media_key = desc.media_key.clone();
                    p.file_sha256 = desc.file_sha256.clone();
                    p.file_enc_sha256 = desc.file_enc_sha256.clone();
                    p.file_length = desc.file_length;
                    client.download(&p, limits).await
                }
                "document" => {
                    let mut p = wa::message::DocumentMessage::default();
                    p.url = desc.url.clone();
                    p.direct_path = desc.direct_path.clone();
                    p.media_key = desc.media_key.clone();
                    p.file_sha256 = desc.file_sha256.clone();
                    p.file_enc_sha256 = desc.file_enc_sha256.clone();
                    p.file_length = desc.file_length;
                    client.download(&p, limits).await
                }
                "sticker" => {
                    let mut p = wa::message::StickerMessage::default();
                    p.url = desc.url.clone();
                    p.direct_path = desc.direct_path.clone();
                    p.media_key = desc.media_key.clone();
                    p.file_sha256 = desc.file_sha256.clone();
                    p.file_enc_sha256 = desc.file_enc_sha256.clone();
                    p.file_length = desc.file_length;
                    client.download(&p, limits).await
                }
                _ => return None,
            };
            match result {
                Ok(bytes) => {
                    let mime = att_owned
                        .get("mimeType")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.is_empty())
                        .map(|s| s.to_string())
                        .or_else(|| desc.mimetype.clone())
                        .unwrap_or_else(|| kind_default_mime(&desc.kind).to_string());
                    Some((bytes, mime))
                }
                Err(e) => {
                    eprintln!("[whatsapp] download_media ({}) falhou: {e}", desc.kind);
                    None
                }
            }
        })
    }
}
