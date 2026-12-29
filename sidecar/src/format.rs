//! Porte 1:1 de `common/normalize.mjs` (helpers puros partilhados).
//! Convertem dados de cada plataforma para Conversation/Message do contrato
//! em src/lib/providers/types.ts do core Strawberry.

use chrono::{Datelike, Local, TimeZone, Timelike};
use serde_json::{json, Map, Value};
use unicode_segmentation::UnicodeSegmentation;

const TONES: [&str; 5] = ["peach", "berry", "plum", "mint", "sky"];

pub fn tone_for(seed: &str) -> &'static str {
    let mut h: u32 = 0;
    for ch in seed.chars() {
        // JS usa code units UTF-16; para seeds habituais (JIDs ASCII) é igual.
        h = h.wrapping_mul(31).wrapping_add(ch as u32);
    }
    TONES[(h % TONES.len() as u32) as usize]
}

fn graphemes_of(text: &str) -> Vec<&str> {
    text.graphemes(true).collect()
}

/// Iniciais para o avatar. Nunca pode devolver surrogates soltos (em Rust as
/// strings são sempre Unicode válido; os grafemas vêm do Intl.Segmenter
/// equivalente, unicode-segmentation).
pub fn initials_of(name: &str, fallback: &str) -> String {
    let words: Vec<&str> = name.split_whitespace().collect();
    if words.is_empty() {
        return fallback.to_string();
    }
    let raw: String = if words.len() == 1 {
        graphemes_of(words[0]).into_iter().take(2).collect()
    } else {
        let first = graphemes_of(words[0]);
        let last = graphemes_of(words[words.len() - 1]);
        let mut s = String::new();
        if let Some(g) = first.first() {
            s.push_str(g);
        }
        if let Some(g) = last.first() {
            s.push_str(g);
        }
        s
    };
    raw.to_uppercase()
}

pub fn time_label(ts_ms: i64) -> String {
    match Local.timestamp_millis_opt(ts_ms).single() {
        Some(dt) => format!("{:02}:{:02}", dt.hour(), dt.minute()),
        None => String::new(),
    }
}

/// Grupo da sidebar + etiqueta de hora, à maneira do Kitchen Sink.
pub fn group_label_for(ts_ms: i64) -> &'static str {
    let Some(dt) = Local.timestamp_millis_opt(ts_ms).single() else {
        return "Earlier";
    };
    let today = Local::now().date_naive();
    let d = dt.date_naive();
    if d >= today {
        "Today"
    } else if d >= today.pred_opt().unwrap_or(today) {
        "Yesterday"
    } else {
        "Earlier"
    }
}

pub fn last_at_label_for(ts_ms: i64) -> String {
    let group = group_label_for(ts_ms);
    if group == "Today" {
        return time_label(ts_ms);
    }
    if group == "Yesterday" {
        return "Yesterday".to_string();
    }
    let Some(dt) = Local.timestamp_millis_opt(ts_ms).single() else {
        return String::new();
    };
    let now = Local::now();
    let diff_days = (now.timestamp_millis() - ts_ms) as f64 / 86_400_000.0;
    if diff_days < 7.0 {
        // en-GB weekday curto: Mon Tue Wed Thu Fri Sat Sun
        match dt.weekday() {
            chrono::Weekday::Mon => "Mon".into(),
            chrono::Weekday::Tue => "Tue".into(),
            chrono::Weekday::Wed => "Wed".into(),
            chrono::Weekday::Thu => "Thu".into(),
            chrono::Weekday::Fri => "Fri".into(),
            chrono::Weekday::Sat => "Sat".into(),
            chrono::Weekday::Sun => "Sun".into(),
        }
    } else {
        format!("{:02}/{:02}", dt.day(), dt.month())
    }
}

#[derive(Default, Clone, Debug)]
pub struct ConversationParts {
    pub title: String,
    pub subtitle: Option<String>,
    pub kind: String, // "dm" default
    pub online: bool,
    pub unread: i64,
    pub priority: bool,
    pub archived: bool,
    pub ts: i64,
    pub preview: String,
    pub encryption_note: Option<String>,
    pub avatar_url: Option<String>,
    pub members: Option<Value>,
    pub description: Option<String>,
    pub space: Option<Value>,
    pub is_space_announce: bool,
}

/// Porte de buildConversation({providerId, externalId, platformId, ...}).
#[allow(clippy::too_many_arguments)]
pub fn build_conversation(
    provider_id: &str,
    external_id: &str,
    platform_id: &str,
    platform_name: &str,
    p: ConversationParts,
) -> Value {
    let mut m = Map::new();
    let kind = if p.kind.is_empty() { "dm" } else { &p.kind };
    m.insert("id".into(), json!(format!("{provider_id}:{external_id}")));
    m.insert("providerId".into(), json!(provider_id));
    m.insert("externalId".into(), json!(external_id));
    m.insert("platformId".into(), json!(platform_id));
    m.insert("platformName".into(), json!(platform_name));
    m.insert("title".into(), json!(p.title));
    m.insert("initials".into(), json!(initials_of(&p.title.clone(), "?")));
    m.insert("tone".into(), json!(tone_for(external_id)));
    m.insert(
        "subtitle".into(),
        json!(p.subtitle.unwrap_or_else(|| platform_name.to_string())),
    );
    m.insert("online".into(), json!(p.online));
    m.insert("kind".into(), json!(kind));
    m.insert("unread".into(), json!(p.unread));
    m.insert("priority".into(), json!(p.priority));
    m.insert("archived".into(), json!(p.archived));
    m.insert("groupLabel".into(), json!(group_label_for(p.ts)));
    m.insert("lastPreview".into(), json!(p.preview));
    m.insert("lastAtLabel".into(), json!(last_at_label_for(p.ts)));
    m.insert("sortKey".into(), json!(p.ts));
    if let Some(v) = p.encryption_note {
        m.insert("encryptionNote".into(), json!(v));
    }
    if let Some(v) = p.avatar_url {
        m.insert("avatarUrl".into(), json!(v));
    }
    if let Some(Value::Array(arr)) = &p.members {
        if !arr.is_empty() {
            m.insert("members".into(), p.members.clone().unwrap());
        }
    }
    if let Some(v) = &p.description {
        if !v.is_empty() {
            m.insert("description".into(), json!(v));
        }
    }
    if let Some(v) = p.space {
        m.insert("space".into(), v);
    }
    if p.is_space_announce {
        m.insert("isSpaceAnnounce".into(), json!(true));
    }
    Value::Object(m)
}

const EXT_KINDS: &[(&str, &str)] = &[
    ("jpg", "image"), ("jpeg", "image"), ("png", "image"), ("webp", "image"),
    ("gif", "image"), ("bmp", "image"), ("heic", "image"), ("svg", "image"),
    ("mp4", "video"), ("m4v", "video"), ("mov", "video"), ("mkv", "video"),
    ("webm", "video"), ("3gp", "video"), ("avi", "video"),
    ("mp3", "audio"), ("wav", "audio"), ("ogg", "audio"), ("oga", "audio"),
    ("opus", "audio"), ("m4a", "audio"), ("aac", "audio"), ("amr", "audio"),
    ("flac", "audio"),
];

fn extension_of(name: &str) -> String {
    let base = name.trim().to_lowercase();
    if !base.contains('.') {
        return String::new();
    }
    let ext = base.rsplit('.').next().unwrap_or("");
    if (1..=5).contains(&ext.len()) && ext.chars().all(|c| c.is_ascii_alphanumeric()) {
        ext.to_string()
    } else {
        String::new()
    }
}

/// Tipo de anexo deduzido do MIME e, em fallback, da extensão do nome.
pub fn kind_from_mime(mime_type: Option<&str>, name: &str) -> Option<&'static str> {
    let base = mime_type
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_lowercase();
    if base.starts_with("image/") {
        return Some("image");
    }
    if base.starts_with("video/") {
        return Some("video");
    }
    if base.starts_with("audio/") || base == "application/ogg" {
        return Some("audio");
    }
    let ext = extension_of(name);
    EXT_KINDS.iter().find(|(e, _)| *e == ext).map(|(_, k)| *k)
}

/// Normaliza um anexo bruto para AttachmentRef estruturado. Bytes
/// (`dataBase64`) nunca passam.
pub fn normalize_attachment(a: &Value) -> Option<Value> {
    let obj = a.as_object()?;
    let get = |k: &str| obj.get(k);
    let name_v = get("name")
        .or_else(|| get("fileName"))
        .or_else(|| get("filename"))
        .cloned()
        .unwrap_or_else(|| json!("anexo"));
    let name = name_v.as_str().unwrap_or("anexo").to_string();
    let mime_type = get("mimeType")
        .or_else(|| get("contentType"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let size_bytes = get("sizeBytes").or_else(|| get("size")).cloned();
    let id = get("id")
        .or_else(|| get("mediaId"))
        .cloned();
    let url = get("url")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| {
            id.as_ref().map(|v| {
                format!("/media/{}", url_encode_component(&v.as_str().unwrap_or("").to_string()))
            })
        });
    let meta = get("meta")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .unwrap_or_else(|| {
            format_attachment_meta(
                mime_type.as_deref(),
                size_bytes.as_ref().and_then(|v| v.as_i64()),
                &name,
            )
        });
    let kind = get("kind")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| kind_from_mime(mime_type.as_deref(), &name).map(|s| s.to_string()));
    let mut m = Map::new();
    m.insert("name".into(), json!(name));
    m.insert("meta".into(), json!(meta));
    if let Some(k) = kind {
        m.insert("kind".into(), json!(k));
    }
    if let Some(mt) = mime_type {
        m.insert("mimeType".into(), json!(mt));
    }
    if let Some(s) = size_bytes {
        if let Some(n) = s.as_i64() {
            m.insert("sizeBytes".into(), json!(n));
        } else if let Some(n) = s.as_f64() {
            m.insert("sizeBytes".into(), json!(n as i64));
        }
    }
    if let Some(d) = get("durationMs") {
        if let Some(n) = d.as_i64() {
            m.insert("durationMs".into(), json!(n));
        }
    }
    if let Some(w) = get("width") {
        if let Some(n) = w.as_i64() {
            m.insert("width".into(), json!(n));
        }
    }
    if let Some(h) = get("height") {
        if let Some(n) = h.as_i64() {
            m.insert("height".into(), json!(n));
        }
    }
    if let Some(v) = id {
        m.insert("id".into(), json!(v.as_str().unwrap_or("")));
    }
    if let Some(u) = url {
        m.insert("url".into(), json!(u));
    }
    Some(Value::Object(m))
}

pub fn normalize_attachments(list: Option<&Value>) -> Option<Value> {
    let arr = list?.as_array()?;
    let out: Vec<Value> = arr.iter().filter_map(normalize_attachment).collect();
    if out.is_empty() {
        None
    } else {
        Some(Value::Array(out))
    }
}

pub fn url_encode_component(s: &str) -> String {
    // encodeURIComponent: não escapa A-Za-z0-9 - _ . ! ~ * ' ( )
    let mut out = String::new();
    for &b in s.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'!' | b'~' | b'*'
            | b'\'' | b'(' | b')' => out.push(b as char),
            _ => out.push_str(&format!("%{:02X}", b)),
        }
    }
    out
}

#[derive(Default)]
pub struct MessageParts {
    pub id: String,
    pub conversation_id: String,
    pub side: String, // "in" | "out"
    pub author_name: String,
    pub author_id: Option<String>,
    pub text: String,
    pub ts: Option<i64>,
    pub platform_name: String,
    pub status: Option<String>,
    pub edited: bool,
    pub deleted: bool,
    pub reply_to: Option<Value>,
    pub reactions: Option<Value>,
    pub attachments: Option<Value>,
}

pub fn build_message(p: MessageParts) -> Value {
    let status_word = match p.status.as_deref() {
        Some("sent") => "Sent",
        Some("read") => "Seen",
        _ => "Delivered",
    };
    let ts = p.ts.unwrap_or(0);
    let at_label = if p.side == "out" {
        format!("{} · {}", time_label(ts), status_word)
    } else {
        format!("{} · {}", time_label(ts), p.platform_name)
    };
    let mut m = Map::new();
    m.insert("id".into(), json!(p.id));
    m.insert("conversationId".into(), json!(p.conversation_id));
    m.insert("side".into(), json!(p.side));
    m.insert("authorName".into(), json!(p.author_name));
    m.insert("text".into(), json!(p.text));
    m.insert("atLabel".into(), json!(at_label));
    if p.ts.is_some() {
        m.insert("ts".into(), json!(ts));
    }
    if let Some(a) = p.author_id {
        if !a.is_empty() {
            m.insert("authorId".into(), json!(a));
        }
    }
    let status = p
        .status
        .clone()
        .unwrap_or_else(|| if p.side == "out" { "delivered".into() } else { "received".into() });
    m.insert("status".into(), json!(status));
    if p.edited {
        m.insert("edited".into(), json!(true));
    }
    if p.deleted {
        m.insert("deleted".into(), json!(true));
    }
    if let Some(r) = p.reply_to {
        m.insert("replyTo".into(), r);
    }
    if let Some(Value::Array(arr)) = &p.reactions {
        if !arr.is_empty() {
            m.insert("reactions".into(), p.reactions.clone().unwrap());
        }
    }
    if let Some(atts) = normalize_attachments(p.attachments.as_ref()) {
        m.insert("attachments".into(), atts);
    }
    Value::Object(m)
}

fn ext_label(ext: &str) -> String {
    let upper = ext.to_uppercase();
    match ext {
        "pdf" | "doc" | "docx" | "xls" | "xlsx" | "ppt" | "pptx" | "odt" | "ods" | "odp"
        | "rtf" | "zip" | "rar" | "7z" | "tar" | "gz" | "txt" | "csv" | "md" | "json" | "xml"
        | "apk" | "epub" | "gp" | "gpx" | "heic" | "svg" => upper,
        _ => {
            if !ext.is_empty() && ext.len() <= 5 && ext.chars().all(|c| c.is_ascii_alphanumeric()) {
                upper
            } else {
                String::new()
            }
        }
    }
}

fn mime_label(base: &str) -> &'static str {
    match base {
        "application/pdf" => "PDF",
        "application/zip" | "application/x-zip-compressed" => "ZIP",
        "application/x-rar-compressed" | "application/vnd.rar" => "RAR",
        "application/x-7z-compressed" => "7Z",
        "application/msword" => "DOC",
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document" => "DOCX",
        "application/vnd.ms-excel" => "XLS",
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" => "XLSX",
        "application/vnd.ms-powerpoint" => "PPT",
        "application/vnd.openxmlformats-officedocument.presentationml.presentation" => "PPTX",
        "application/vnd.oasis.opendocument.text" => "ODT",
        "application/vnd.oasis.opendocument.spreadsheet" => "ODS",
        "application/vnd.oasis.opendocument.presentation" => "ODP",
        "application/rtf" => "RTF",
        "application/json" => "JSON",
        "application/xml" => "XML",
        "text/plain" => "TXT",
        "text/csv" => "CSV",
        "text/markdown" => "MD",
        "text/html" => "HTML",
        "text/xml" => "XML",
        "image/jpeg" => "JPG",
        "image/jpg" => "JPG",
        "image/png" => "PNG",
        "image/webp" => "WEBP",
        "image/gif" => "GIF",
        "image/bmp" => "BMP",
        "image/heic" => "HEIC",
        "image/svg+xml" => "SVG",
        "video/mp4" => "MP4",
        "video/3gpp" => "3GP",
        "video/quicktime" => "MOV",
        "video/webm" => "WEBM",
        "video/x-matroska" => "MKV",
        "video/x-msvideo" => "AVI",
        "audio/ogg" => "OGG",
        "audio/opus" => "OPUS",
        "audio/mpeg" => "MP3",
        "audio/mp4" => "M4A",
        "audio/aac" => "AAC",
        "audio/amr" => "AMR",
        "audio/wav" => "WAV",
        "audio/x-wav" => "WAV",
        "audio/flac" => "FLAC",
        "application/ogg" => "OGG",
        "application/vnd.android.package-archive" => "APK",
        "application/epub+zip" => "EPUB",
        _ => "",
    }
}

pub fn format_size(size_bytes: Option<i64>) -> String {
    let Some(n) = size_bytes.filter(|v| *v > 0) else {
        return String::new();
    };
    if n < 1024 {
        return format!("{} B", n.max(1));
    }
    let kb = n as f64 / 1024.0;
    let short = |v: f64| -> String {
        if v >= 10.0 {
            format!("{}", v.round() as i64)
        } else {
            let r = (v * 10.0).round() / 10.0;
            if r == r.trunc() && r < 10.0 {
                // JS: String(1.0) === "1"; String(1.5) === "1.5"
                format!("{}", r as i64)
            } else {
                format!("{r}")
            }
        }
    };
    if kb < 1024.0 {
        // JS: KB usa Math.round inteiro (o `short` só vale para MB/GB).
        format!("{} KB", kb.round() as i64)
    } else {
        let mb = kb / 1024.0;
        if mb < 1024.0 {
            format!("{} MB", short(mb))
        } else {
            format!("{} GB", short(mb / 1024.0))
        }
    }
}

pub fn format_attachment_meta(
    content_type: Option<&str>,
    size_bytes: Option<i64>,
    name: &str,
) -> String {
    let ext = extension_of(name);
    let base_raw = content_type.unwrap_or("");
    let base = base_raw.split(';').next().unwrap_or("").trim().to_lowercase();
    let mut label = ext_label(&ext);
    if label.is_empty() && !base.is_empty() {
        label = mime_label(&base).to_string();
        if label.is_empty() {
            let subtype = base.rsplit('/').next().unwrap_or("");
            if (1..=4).contains(&subtype.len())
                && subtype.chars().all(|c| c.is_ascii_alphanumeric())
            {
                label = subtype.to_uppercase();
            }
        }
    }
    if label.is_empty() {
        label = "FILE".to_string();
    }
    let size = format_size(size_bytes);
    if size.is_empty() {
        label
    } else {
        format!("{label} · {size}")
    }
}

/// Assinatura mágica de imagem → MIME (null se não for um formato suportado).
pub fn sniff_image_mime(buffer: &[u8]) -> Option<&'static str> {
    if buffer.len() >= 8 && buffer[0] == 0x89 && buffer[1] == 0x50 && buffer[2] == 0x4e && buffer[3] == 0x47 {
        return Some("image/png");
    }
    if buffer.len() >= 3 && buffer[0] == 0xff && buffer[1] == 0xd8 && buffer[2] == 0xff {
        return Some("image/jpeg");
    }
    if buffer.len() >= 6 && &buffer[0..4] == b"GIF8" {
        return Some("image/gif");
    }
    if buffer.len() >= 12 && &buffer[0..4] == b"RIFF" && &buffer[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    None
}

/// Hash determinístico (djb2 xor, base36) para ids de media/avatar estáveis.
pub fn avatar_hash(value: &[u8]) -> String {
    let mut h: u32 = 5381;
    for &b in value {
        h = (h.wrapping_mul(33)) ^ b as u32;
    }
    if h == 0 {
        return "0".to_string();
    }
    let mut n = h;
    let mut digits = Vec::new();
    while n > 0 {
        let d = (n % 36) as u8;
        digits.push(if d < 10 { b'0' + d } else { b'a' + (d - 10) });
        n /= 36;
    }
    digits.reverse();
    String::from_utf8(digits).unwrap()
}

pub fn avatar_hash_str(value: &str) -> String {
    avatar_hash(value.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn initials_never_break_emoji() {
        assert_eq!(initials_of("IT things 😅", "?"), "I😅");
        assert_eq!(initials_of("Vigo 🇺🇬", "?"), "V🇺🇬");
        assert_eq!(initials_of("😅", "?"), "😅");
        assert_eq!(initials_of("Sofia Sousa", "?"), "SS");
        assert_eq!(initials_of("", "?"), "?");
    }

    #[test]
    fn attachment_meta_cases() {
        assert_eq!(format_attachment_meta(Some("application/zip"), Some(4096), "tabs.gp"), "GP · 4 KB");
        assert_eq!(
            format_attachment_meta(
                Some("application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
                Some(2048),
                "contrato.docx"
            ),
            "DOCX · 2 KB"
        );
        assert_eq!(format_attachment_meta(Some("application/octet-stream"), Some(1048576), ""), "FILE · 1 MB");
        assert_eq!(format_attachment_meta(Some("image/jpeg"), Some(512), ""), "JPG · 512 B");
        assert_eq!(format_attachment_meta(Some("audio/ogg; codecs=opus"), Some(7000), "voz.ogg"), "OGG · 7 KB");
        assert_eq!(format_attachment_meta(Some("application/pdf"), Some(0), "x.pdf"), "PDF");
        assert_eq!(format_attachment_meta(None, None, "notas.gp"), "GP");
    }

    #[test]
    fn kind_from_mime_cases() {
        assert_eq!(kind_from_mime(Some("audio/wav"), "nota.wav"), Some("audio"));
        assert_eq!(kind_from_mime(Some("image/webp"), "sticker.webp"), Some("image"));
        assert_eq!(kind_from_mime(Some("application/octet-stream"), "nota.mp3"), Some("audio"));
        assert_eq!(kind_from_mime(Some("application/pdf"), "a.pdf"), None);
    }

    #[test]
    fn sniff_and_hash() {
        assert_eq!(sniff_image_mime(&[0x89, 0x50, 0x4e, 0x47, 0, 0, 0, 0]), Some("image/png"));
        assert_eq!(sniff_image_mime(&[0xff, 0xd8, 0xff, 0x10]), Some("image/jpeg"));
        assert_eq!(sniff_image_mime(b"GIF89a"), Some("image/gif"));
        assert_eq!(sniff_image_mime(b"RIFF\0\0\0\0WEBP"), Some("image/webp"));
        assert_eq!(sniff_image_mime(b"<svg></svg>"), None);
        assert_eq!(sniff_image_mime(&[]), None);
        let h = avatar_hash_str("351920000000@s.whatsapp.net");
        assert!(h.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit()));
        assert_eq!(h, avatar_hash_str("351920000000@s.whatsapp.net"));
        assert_ne!(h, avatar_hash_str("120207000000000000@g.us"));
    }

    #[test]
    fn build_conversation_omits_empty_fields() {
        let dm = build_conversation(
            "com.strawberry.whatsapp",
            "351920000000@s.whatsapp.net",
            "whatsapp",
            "WhatsApp",
            ConversationParts {
                title: "Ana Martins".into(),
                ts: 1_700_000_000_000,
                preview: "olá".into(),
                members: Some(json!([])),
                description: Some(String::new()),
                ..Default::default()
            },
        );
        assert!(dm.get("members").is_none());
        assert!(dm.get("description").is_none());
        assert!(dm.get("space").is_none());
        assert_eq!(dm["id"], "com.strawberry.whatsapp:351920000000@s.whatsapp.net");
    }
}
