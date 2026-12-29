//! Fronteira com o protocolo WhatsApp (trait `Backend`).
//!
//! - `OfflineBackend`: placeholder honesto (modo `STRAWBERRY_OFFLINE=1` e
//!   build por omissão sem a lib). Serve o histórico importado da store,
//!   `authStatus=logged_out`, QR=null, mutações 409 (paridade com o handler
//!   Node desligado), media só da cache em disco.
//! - Atrás da feature `whatsapp`, `backend_whatsapp.rs` implementa esta
//!   mesma trait sobre a lib whatsapp-rust (ver spike).
//!
//! `ref_json` é a referência tipada persistida de uma mensagem (edit/
//! react/delete/reply/download). Para mensagens importadas do histórico
//! Node é `{"kind":"baileys-legacy", ...}` e o backend real responde
//! honestamente que não é reutilizável (404/501 conforme o método).

use serde_json::Value;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct BridgeError {
    pub message: String,
    pub status: u16,
}

impl BridgeError {
    pub fn new(message: impl Into<String>) -> Self {
        BridgeError { message: message.into(), status: 502 }
    }
    pub fn with_status(message: impl Into<String>, status: u16) -> Self {
        BridgeError { message: message.into(), status }
    }
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::with_status(message, 404)
    }
}

impl std::fmt::Display for BridgeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}
impl std::error::Error for BridgeError {}

pub type BridgeResult<T> = Result<T, BridgeError>;

pub fn not_connected() -> BridgeError {
    BridgeError::with_status("WhatsApp não está ligado. Liga a conta na app (QR).", 409)
}

/// Eventos da ligação/lib para o servidor ingerir (equivalentes aos
/// eventos do socket Baileys em server.mjs).
#[derive(Debug, Clone)]
pub enum BackendEvent {
    /// QR de pairing (string crua da lib; o servidor converte para data URL).
    Qr(String),
    LoggedIn {
        self_jid: String,
        self_lid: String,
        self_name: String,
    },
    /// 401/logout remoto: limpar sessão da lib e voltar a pairing.
    LoggedOut,
    ConnectionError {
        detail: String,
    },
    ChatUpsert(Vec<Value>),
    ChatUpdate(Vec<Value>),
    Contacts(Vec<Value>),
    LidMapping(Vec<Value>),
    HistorySync {
        chats: Vec<Value>,
        messages: Vec<RawInbound>,
        contacts: Vec<Value>,
        lid_pn_mappings: Vec<Value>,
    },
    MessageUpsert {
        messages: Vec<RawInbound>,
        append_only: bool,
    },
    MessageUpdate(Vec<Value>),
    MessageDelete(Vec<Value>),
    Presence(Value),
    GroupUpdate(Vec<Value>),
    GroupUpsert(Vec<Value>),
}

#[derive(Debug, Clone)]
pub struct RawInbound {
    /// Mensagem em forma proto Baileys (key/pushName/message/messageTimestamp
    /// + alts na key). O adapter da lib produz esta forma.
    pub raw: Value,
    /// Referência tipada da lib, persistida para edit/react/delete/reply.
    pub ref_json: Value,
}

#[derive(Debug, Clone)]
pub struct SentMsg {
    pub raw: Value,
    pub ref_json: Value,
}

#[derive(Debug, Clone)]
pub struct MediaSend {
    pub kind: String,
    pub mime_type: String,
    pub name: String,
    pub bytes: Vec<u8>,
    pub caption: Option<String>,
    pub duration_ms: Option<i64>,
    pub width: Option<i64>,
    pub height: Option<i64>,
    pub ptt: bool,
    pub sticker: bool,
}

#[derive(Debug, Clone)]
pub enum ProfilePic {
    Found(Vec<u8>, String),
    Missing,
    RateLimited,
}

pub type Sink = Arc<dyn Fn(BackendEvent) + Send + Sync>;

type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait Backend: Send + Sync {
    fn is_logged_in(&self) -> BoxFut<'_, bool>;
    fn self_jid(&self) -> BoxFut<'_, String>;
    fn self_lid(&self) -> BoxFut<'_, String>;
    fn self_profile_name(&self) -> BoxFut<'_, String>;
    fn qr(&self) -> BoxFut<'_, Option<String>>;
    fn start(&self, sink: Sink) -> BoxFut<'_, ()>;
    fn logout(&self) -> BoxFut<'_, ()>;
    fn restart_pairing(&self) -> BoxFut<'_, ()>;
    fn resolve_lid_alias(&self, lid: &str) -> BoxFut<'_, Option<String>>;
    fn subscribe_presence(&self, jid: &str) -> BoxFut<'_, ()>;
    fn fetch_profile_picture(&self, jid: &str) -> BoxFut<'_, ProfilePic>;
    /// None = a consulta falhou/sem suporte (não marca checked-at);
    /// Some = lista de hits (jid, texto-do-estado) do lote.
    fn fetch_abouts(&self, batch: &[String]) -> BoxFut<'_, Option<Vec<(String, String)>>>;
    fn fetch_name_lookup(&self, jid: &str) -> BoxFut<'_, Option<String>>;
    fn fetch_group_metadata(&self, jid: &str) -> BoxFut<'_, Option<Value>>;
    fn fetch_all_groups(&self) -> BoxFut<'_, Vec<Value>>;
    fn fetch_linked_groups(&self, community_jid: &str) -> BoxFut<'_, Vec<Value>>;
    fn send_text(&self, chat_jid: &str, text: &str, reply_ref: Option<Value>) -> BoxFut<'_, BridgeResult<SentMsg>>;
    fn send_media(&self, chat_jid: &str, media: MediaSend, reply_ref: Option<Value>) -> BoxFut<'_, BridgeResult<SentMsg>>;
    fn edit_message(&self, ref_json: &Value, wa_key: &Value, text: &str) -> BoxFut<'_, BridgeResult<()>>;
    fn react_message(&self, ref_json: &Value, wa_key: &Value, emoji: &str) -> BoxFut<'_, BridgeResult<()>>;
    fn delete_message(&self, ref_json: &Value, wa_key: &Value) -> BoxFut<'_, BridgeResult<()>>;
    fn read_receipts(&self, keys: Vec<Value>) -> BoxFut<'_, BridgeResult<()>>;
    fn typing(&self, chat_jid: &str, typing: bool) -> BoxFut<'_, ()>;
    fn download_media(&self, ref_json: &Value, attachment: &Value) -> BoxFut<'_, Option<(Vec<u8>, String)>>;
}

/// Backend desligado/offline: honesto, sem rede.
pub struct OfflineBackend {
    pub offline_detail: Option<String>,
}

impl OfflineBackend {
    pub fn new(offline: bool) -> Self {
        OfflineBackend {
            offline_detail: if offline { Some("modo offline (teste)".into()) } else { None },
        }
    }
}

fn legacy_ref_err(what: &str) -> BridgeError {
    BridgeError::not_found(format!(
        "Mensagem fora da sessão atual; impossível {what}."
    ))
}

macro_rules! offline_reply {
    () => {
        Box::pin(async { Err(not_connected()) })
    };
}

impl Backend for OfflineBackend {
    fn is_logged_in(&self) -> BoxFut<'_, bool> {
        Box::pin(async { false })
    }
    fn self_jid(&self) -> BoxFut<'_, String> {
        Box::pin(async { String::new() })
    }
    fn self_lid(&self) -> BoxFut<'_, String> {
        Box::pin(async { String::new() })
    }
    fn self_profile_name(&self) -> BoxFut<'_, String> {
        Box::pin(async { String::new() })
    }
    fn qr(&self) -> BoxFut<'_, Option<String>> {
        Box::pin(async { None })
    }
    fn start(&self, _sink: Sink) -> BoxFut<'_, ()> {
        Box::pin(async {})
    }
    fn logout(&self) -> BoxFut<'_, ()> {
        Box::pin(async {})
    }
    fn restart_pairing(&self) -> BoxFut<'_, ()> {
        Box::pin(async {})
    }
    fn resolve_lid_alias(&self, _lid: &str) -> BoxFut<'_, Option<String>> {
        Box::pin(async { None })
    }
    fn subscribe_presence(&self, _jid: &str) -> BoxFut<'_, ()> {
        Box::pin(async {})
    }
    fn fetch_profile_picture(&self, _jid: &str) -> BoxFut<'_, ProfilePic> {
        Box::pin(async { ProfilePic::Missing })
    }
    fn fetch_abouts(&self, _batch: &[String]) -> BoxFut<'_, Option<Vec<(String, String)>>> {
        Box::pin(async { None })
    }
    fn fetch_name_lookup(&self, _jid: &str) -> BoxFut<'_, Option<String>> {
        Box::pin(async { None })
    }
    fn fetch_group_metadata(&self, _jid: &str) -> BoxFut<'_, Option<Value>> {
        Box::pin(async { None })
    }
    fn fetch_all_groups(&self) -> BoxFut<'_, Vec<Value>> {
        Box::pin(async { Vec::new() })
    }
    fn fetch_linked_groups(&self, _community_jid: &str) -> BoxFut<'_, Vec<Value>> {
        Box::pin(async { Vec::new() })
    }
    fn send_text(&self, _chat: &str, _text: &str, _reply: Option<Value>) -> BoxFut<'_, BridgeResult<SentMsg>> {
        offline_reply!()
    }
    fn send_media(&self, _chat: &str, _m: MediaSend, _r: Option<Value>) -> BoxFut<'_, BridgeResult<SentMsg>> {
        offline_reply!()
    }
    fn edit_message(&self, _r: &Value, _k: &Value, _t: &str) -> BoxFut<'_, BridgeResult<()>> {
        offline_reply!()
    }
    fn react_message(&self, _r: &Value, _k: &Value, _e: &str) -> BoxFut<'_, BridgeResult<()>> {
        offline_reply!()
    }
    fn delete_message(&self, _r: &Value, _k: &Value) -> BoxFut<'_, BridgeResult<()>> {
        offline_reply!()
    }
    fn read_receipts(&self, _keys: Vec<Value>) -> BoxFut<'_, BridgeResult<()>> {
        offline_reply!()
    }
    fn typing(&self, _chat: &str, _t: bool) -> BoxFut<'_, ()> {
        Box::pin(async {})
    }
    fn download_media(&self, _r: &Value, _a: &Value) -> BoxFut<'_, Option<(Vec<u8>, String)>> {
        Box::pin(async { None })
    }
}

/// Helper para backends reais: refs legadas Baileys não são reutilizáveis.
pub fn is_legacy_ref(ref_json: &Value) -> bool {
    ref_json.get("kind").and_then(|v| v.as_str()) == Some("baileys-legacy")
}

pub fn legacy_edit_err() -> BridgeError {
    legacy_ref_err("editar")
}
pub fn legacy_react_err() -> BridgeError {
    legacy_ref_err("reagir")
}
pub fn legacy_delete_err() -> BridgeError {
    legacy_ref_err("apagar")
}

#[cfg(test)]
pub mod fake {
    use super::*;
    use std::sync::Mutex as StdMutex;

    #[derive(Default)]
    pub struct FakeState {
        pub logged_in: bool,
        pub self_jid: String,
        pub self_name: String,
        pub sent_texts: Vec<String>,
        pub sent_media: Vec<MediaSend>,
        pub edited: Vec<String>,
        pub reacted: Vec<String>,
        pub deleted: bool,
        pub read_keys: Vec<Value>,
        pub typing_calls: Vec<(String, bool)>,
        pub abouts: Vec<(String, String)>,
        pub pictures: std::collections::HashMap<String, ProfilePic>,
        pub groups: Vec<Value>,
        pub group_meta: std::collections::HashMap<String, Value>,
        pub media_bytes: Option<(Vec<u8>, String)>,
        pub aliases: std::collections::HashMap<String, String>,
        pub name_lookup: Option<String>,
        pub counter: u64,
    }

    pub struct FakeBackend {
        pub state: Arc<StdMutex<FakeState>>,
    }

    impl FakeBackend {
        pub fn logged_in_self() -> Self {
            let mut st = FakeState::default();
            st.logged_in = true;
            st.self_jid = "351910000000@s.whatsapp.net".into();
            st.self_name = "Eu Teste".into();
            FakeBackend { state: Arc::new(StdMutex::new(st)) }
        }
        fn next_raw(&self, chat: &str, text: &str) -> SentMsg {
            let mut st = self.state.lock().unwrap();
            st.counter += 1;
            let id = format!("FAKE{}", st.counter);
            let ts = 1_700_000_100 + st.counter as i64;
            SentMsg {
                raw: serde_json::json!({
                    "key": {"remoteJid": chat, "fromMe": true, "id": id},
                    "messageTimestamp": ts,
                    "message": {"conversation": text}
                }),
                ref_json: serde_json::json!({"kind": "fake", "id": id, "chat": chat}),
            }
        }
    }

    impl Backend for FakeBackend {
        fn is_logged_in(&self) -> BoxFut<'_, bool> {
            let v = self.state.lock().unwrap().logged_in;
            Box::pin(async move { v })
        }
        fn self_jid(&self) -> BoxFut<'_, String> {
            let v = self.state.lock().unwrap().self_jid.clone();
            Box::pin(async move { v })
        }
        fn self_lid(&self) -> BoxFut<'_, String> {
            Box::pin(async { String::new() })
        }
        fn self_profile_name(&self) -> BoxFut<'_, String> {
            let v = self.state.lock().unwrap().self_name.clone();
            Box::pin(async move { v })
        }
        fn qr(&self) -> BoxFut<'_, Option<String>> {
            Box::pin(async { None })
        }
        fn start(&self, _sink: Sink) -> BoxFut<'_, ()> {
            Box::pin(async {})
        }
        fn logout(&self) -> BoxFut<'_, ()> {
            Box::pin(async {})
        }
        fn restart_pairing(&self) -> BoxFut<'_, ()> {
            Box::pin(async {})
        }
        fn resolve_lid_alias(&self, lid: &str) -> BoxFut<'_, Option<String>> {
            let v = self.state.lock().unwrap().aliases.get(lid).cloned();
            Box::pin(async move { v })
        }
        fn subscribe_presence(&self, _jid: &str) -> BoxFut<'_, ()> {
            Box::pin(async {})
        }
        fn fetch_profile_picture(&self, jid: &str) -> BoxFut<'_, ProfilePic> {
            let v = self
                .state
                .lock()
                .unwrap()
                .pictures
                .get(jid)
                .cloned()
                .unwrap_or(ProfilePic::Missing);
            Box::pin(async move { v })
        }
        fn fetch_abouts(&self, _batch: &[String]) -> BoxFut<'_, Option<Vec<(String, String)>>> {
            let v = self.state.lock().unwrap().abouts.clone();
            Box::pin(async move { Some(v) })
        }
        fn fetch_name_lookup(&self, _jid: &str) -> BoxFut<'_, Option<String>> {
            let v = self.state.lock().unwrap().name_lookup.clone();
            Box::pin(async move { v })
        }
        fn fetch_group_metadata(&self, jid: &str) -> BoxFut<'_, Option<Value>> {
            let v = self.state.lock().unwrap().group_meta.get(jid).cloned();
            Box::pin(async move { v })
        }
        fn fetch_all_groups(&self) -> BoxFut<'_, Vec<Value>> {
            let v = self.state.lock().unwrap().groups.clone();
            Box::pin(async move { v })
        }
        fn fetch_linked_groups(&self, _c: &str) -> BoxFut<'_, Vec<Value>> {
            Box::pin(async { Vec::new() })
        }
        fn send_text(&self, chat: &str, text: &str, _r: Option<Value>) -> BoxFut<'_, BridgeResult<SentMsg>> {
            self.state.lock().unwrap().sent_texts.push(text.to_string());
            let chat = chat.to_string();
            let text = text.to_string();
            Box::pin(async move { Ok(self.next_raw(&chat, &text)) })
        }
        fn send_media(&self, chat: &str, m: MediaSend, _r: Option<Value>) -> BoxFut<'_, BridgeResult<SentMsg>> {
            let caption = m.caption.clone().unwrap_or_default();
            self.state.lock().unwrap().sent_media.push(m);
            let chat = chat.to_string();
            Box::pin(async move { Ok(self.next_raw(&chat, &caption)) })
        }
        fn edit_message(&self, _r: &Value, _k: &Value, text: &str) -> BoxFut<'_, BridgeResult<()>> {
            self.state.lock().unwrap().edited.push(text.to_string());
            Box::pin(async { Ok(()) })
        }
        fn react_message(&self, _r: &Value, _k: &Value, emoji: &str) -> BoxFut<'_, BridgeResult<()>> {
            self.state.lock().unwrap().reacted.push(emoji.to_string());
            Box::pin(async { Ok(()) })
        }
        fn delete_message(&self, _r: &Value, _k: &Value) -> BoxFut<'_, BridgeResult<()>> {
            self.state.lock().unwrap().deleted = true;
            Box::pin(async { Ok(()) })
        }
        fn read_receipts(&self, keys: Vec<Value>) -> BoxFut<'_, BridgeResult<()>> {
            self.state.lock().unwrap().read_keys.extend(keys);
            Box::pin(async { Ok(()) })
        }
        fn typing(&self, chat: &str, t: bool) -> BoxFut<'_, ()> {
            self.state.lock().unwrap().typing_calls.push((chat.to_string(), t));
            Box::pin(async {})
        }
        fn download_media(&self, _r: &Value, _a: &Value) -> BoxFut<'_, Option<(Vec<u8>, String)>> {
            let v = self.state.lock().unwrap().media_bytes.clone();
            Box::pin(async move { v })
        }
    }
}
