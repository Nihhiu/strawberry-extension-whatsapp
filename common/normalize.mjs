// Strawberry — helpers de normalização partilhados pelas bridges.
// Convertem dados de cada plataforma para Conversation/Message do
// contrato em src/lib/providers/types.ts.

const TONES = ["peach", "berry", "plum", "mint", "sky"];

export function toneFor(seed) {
  let h = 0;
  for (const ch of String(seed)) h = (h * 31 + ch.charCodeAt(0)) >>> 0;
  return TONES[h % TONES.length];
}

const graphemeSegmenter =
  typeof Intl !== "undefined" && typeof Intl.Segmenter === "function"
    ? new Intl.Segmenter(undefined, { granularity: "grapheme" })
    : null;

/** Divide um texto em grafemas (nunca parte pares substitutos nem emojis compostos). */
function graphemesOf(text) {
  const value = String(text ?? "");
  if (!value) return [];
  if (graphemeSegmenter) return Array.from(graphemeSegmenter.segment(value), (part) => part.segment);
  return Array.from(value);
}

/**
 * Iniciais para o avatar. Nunca pode devolver surrogates soltos: um título
 * como "IT things 😅" cortado por code units gerava `\uD83D` solto no JSON e
 * o `serde_json` do núcleo Rust rejeitava a resposta inteira da bridge.
 */
export function initialsOf(name, fallback = "?") {
  const words = String(name ?? "")
    .trim()
    .split(/\s+/)
    .filter(Boolean);
  if (words.length === 0) return fallback;
  const raw =
    words.length === 1
      ? graphemesOf(words[0]).slice(0, 2).join("")
      : graphemesOf(words[0])[0] + graphemesOf(words[words.length - 1])[0];
  const upper = raw.toUpperCase();
  return typeof upper.toWellFormed === "function" ? upper.toWellFormed() : upper;
}

export function timeLabel(ts) {
  const d = new Date(ts);
  return d.toLocaleTimeString("en-GB", { hour: "2-digit", minute: "2-digit" });
}

/** Grupo da sidebar + etiqueta de hora, à maneira do Kitchen Sink. */
export function groupLabelFor(ts) {
  const d = new Date(ts);
  const today = new Date();
  today.setHours(0, 0, 0, 0);
  const yesterday = new Date(today.getTime() - 86_400_000);
  if (d >= today) return "Today";
  if (d >= yesterday) return "Yesterday";
  return "Earlier";
}

export function lastAtLabelFor(ts) {
  const group = groupLabelFor(ts);
  if (group === "Today") return timeLabel(ts);
  if (group === "Yesterday") return "Yesterday";
  const d = new Date(ts);
  const diffDays = (Date.now() - d.getTime()) / 86_400_000;
  if (diffDays < 7) return d.toLocaleDateString("en-GB", { weekday: "short" });
  return d.toLocaleDateString("en-GB", { day: "2-digit", month: "short" });
}

export function buildConversation({
  providerId,
  externalId,
  platformId,
  platformName,
  title,
  subtitle,
  kind = "dm",
  online = false,
  unread = 0,
  priority = false,
  archived = false,
  ts,
  preview,
  encryptionNote,
  avatarUrl,
  members,
  description,
  space,
  isSpaceAnnounce,
}) {
  return {
    id: `${providerId}:${externalId}`,
    providerId,
    externalId,
    platformId,
    platformName,
    title,
    initials: initialsOf(title),
    tone: toneFor(externalId),
    subtitle: subtitle ?? platformName,
    online,
    kind,
    unread,
    priority,
    archived,
    groupLabel: groupLabelFor(ts),
    lastPreview: preview ?? "",
    lastAtLabel: lastAtLabelFor(ts),
    sortKey: ts,
    ...(encryptionNote ? { encryptionNote } : {}),
    ...(avatarUrl ? { avatarUrl } : {}),
    ...(Array.isArray(members) && members.length ? { members } : {}),
    ...(description ? { description } : {}),
    ...(space ? { space } : {}),
    ...(isSpaceAnnounce ? { isSpaceAnnounce: true } : {}),
  };
}

const EXT_KINDS = {
  jpg: "image",
  jpeg: "image",
  png: "image",
  webp: "image",
  gif: "image",
  bmp: "image",
  heic: "image",
  svg: "image",
  mp4: "video",
  m4v: "video",
  mov: "video",
  mkv: "video",
  webm: "video",
  "3gp": "video",
  avi: "video",
  mp3: "audio",
  wav: "audio",
  ogg: "audio",
  oga: "audio",
  opus: "audio",
  m4a: "audio",
  aac: "audio",
  amr: "audio",
  flac: "audio",
};

function extensionOf(name) {
  const base = String(name ?? "").trim().toLowerCase();
  if (!base || !base.includes(".")) return "";
  const ext = base.split(".").pop() ?? "";
  return /^[a-z0-9]{1,5}$/.test(ext) ? ext : "";
}

/**
 * Tipo de anexo deduzido do MIME e, em fallback, da extensão do nome.
 * Devolve undefined se não for possível reconhecer (o chamador decide).
 */
export function kindFromMime(mimeType, name = "") {
  const base = String(mimeType ?? "").split(";")[0].trim().toLowerCase();
  if (base.startsWith("image/")) return "image";
  if (base.startsWith("video/")) return "video";
  if (base.startsWith("audio/") || base === "application/ogg") return "audio";
  const ext = extensionOf(name);
  if (ext && EXT_KINDS[ext]) return EXT_KINDS[ext];
  return undefined;
}

/**
 * Normaliza um anexo bruto de qualquer bridge para AttachmentRef estruturado
 * (src/lib/providers/types.ts): aceita as grafias comuns (fileName/filename,
 * contentType/mimeType, size/sizeBytes, id/mediaId) e PRESERVA os campos
 * estruturados em vez de os colapsar no texto `meta` — `meta` continua como
 * fallback legível para bridges antigas. Bytes (`dataBase64`) nunca passam.
 */
export function normalizeAttachment(a) {
  if (!a || typeof a !== "object") return null;
  const name = a.name ?? a.fileName ?? a.filename ?? "anexo";
  const mimeType = a.mimeType ?? a.contentType ?? undefined;
  const sizeBytes = a.sizeBytes ?? a.size ?? undefined;
  const id = a.id ?? a.mediaId ?? undefined;
  const url = a.url ?? (id != null ? `/media/${encodeURIComponent(id)}` : undefined);
  const meta = a.meta ?? formatAttachmentMeta(mimeType, sizeBytes, name);
  const kind = a.kind ?? kindFromMime(mimeType, name);
  return {
    name: String(name),
    meta,
    ...(kind ? { kind } : {}),
    ...(mimeType ? { mimeType } : {}),
    ...(sizeBytes != null ? { sizeBytes: Number(sizeBytes) } : {}),
    ...(a.durationMs != null ? { durationMs: Number(a.durationMs) } : {}),
    ...(a.width != null ? { width: Number(a.width) } : {}),
    ...(a.height != null ? { height: Number(a.height) } : {}),
    ...(id != null ? { id: String(id) } : {}),
    ...(url ? { url } : {}),
  };
}

export function normalizeAttachments(list) {
  if (!Array.isArray(list)) return undefined;
  const out = list.map(normalizeAttachment).filter(Boolean);
  return out.length ? out : undefined;
}

export function buildMessage({
  id,
  conversationId,
  side,
  authorName,
  authorId,
  text,
  ts,
  platformName,
  status,
  edited,
  deleted,
  replyTo,
  reactions,
  attachments,
}) {
  const statusWord = status === "sent" ? "Sent" : status === "read" ? "Seen" : "Delivered";
  const atLabel =
    side === "out" ? `${timeLabel(ts)} · ${statusWord}` : `${timeLabel(ts)} · ${platformName}`;
  return {
    id,
    conversationId,
    side,
    authorName,
    text,
    atLabel,
    ...(Number.isFinite(ts) ? { ts } : {}),
    ...(authorId ? { authorId } : {}),
    status: status ?? (side === "out" ? "delivered" : "received"),
    ...(edited ? { edited: true } : {}),
    ...(deleted ? { deleted: true } : {}),
    ...(replyTo ? { replyTo } : {}),
    ...(reactions?.length ? { reactions } : {}),
    ...(normalizeAttachments(attachments) ? { attachments: normalizeAttachments(attachments) } : {}),
  };
}

const EXT_LABELS = {
  ...Object.fromEntries(Object.keys(EXT_KINDS).map((ext) => [ext, ext.toUpperCase()])),
  pdf: "PDF",
  doc: "DOC",
  docx: "DOCX",
  xls: "XLS",
  xlsx: "XLSX",
  ppt: "PPT",
  pptx: "PPTX",
  odt: "ODT",
  ods: "ODS",
  odp: "ODP",
  rtf: "RTF",
  zip: "ZIP",
  rar: "RAR",
  "7z": "7Z",
  tar: "TAR",
  gz: "GZ",
  txt: "TXT",
  csv: "CSV",
  md: "MD",
  json: "JSON",
  xml: "XML",
  apk: "APK",
  epub: "EPUB",
  gp: "GP",
  gpx: "GPX",
  heic: "HEIC",
  svg: "SVG",
};

const MIME_LABELS = {
  "application/pdf": "PDF",
  "application/zip": "ZIP",
  "application/x-zip-compressed": "ZIP",
  "application/x-rar-compressed": "RAR",
  "application/vnd.rar": "RAR",
  "application/x-7z-compressed": "7Z",
  "application/msword": "DOC",
  "application/vnd.openxmlformats-officedocument.wordprocessingml.document": "DOCX",
  "application/vnd.ms-excel": "XLS",
  "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": "XLSX",
  "application/vnd.ms-powerpoint": "PPT",
  "application/vnd.openxmlformats-officedocument.presentationml.presentation": "PPTX",
  "application/vnd.oasis.opendocument.text": "ODT",
  "application/vnd.oasis.opendocument.spreadsheet": "ODS",
  "application/vnd.oasis.opendocument.presentation": "ODP",
  "application/rtf": "RTF",
  "application/json": "JSON",
  "application/xml": "XML",
  "text/plain": "TXT",
  "text/csv": "CSV",
  "text/markdown": "MD",
  "text/html": "HTML",
  "text/xml": "XML",
  "image/jpeg": "JPG",
  "image/jpg": "JPG",
  "image/png": "PNG",
  "image/webp": "WEBP",
  "image/gif": "GIF",
  "image/bmp": "BMP",
  "image/heic": "HEIC",
  "image/svg+xml": "SVG",
  "video/mp4": "MP4",
  "video/3gpp": "3GP",
  "video/quicktime": "MOV",
  "video/webm": "WEBM",
  "video/x-matroska": "MKV",
  "video/x-msvideo": "AVI",
  "audio/ogg": "OGG",
  "audio/opus": "OPUS",
  "audio/mpeg": "MP3",
  "audio/mp4": "M4A",
  "audio/aac": "AAC",
  "audio/amr": "AMR",
  "audio/wav": "WAV",
  "audio/x-wav": "WAV",
  "audio/flac": "FLAC",
  "application/ogg": "OGG",
  "application/vnd.android.package-archive": "APK",
  "application/epub+zip": "EPUB",
};

function formatSize(sizeBytes) {
  const n = Number(sizeBytes);
  if (!Number.isFinite(n) || n <= 0) return "";
  if (n < 1024) return `${Math.max(1, Math.round(n))} B`;
  const kb = n / 1024;
  if (kb < 1024) return `${Math.max(1, Math.round(kb))} KB`;
  const mb = kb / 1024;
  const short = (v) => (v >= 10 ? String(Math.round(v)) : String(Math.round(v * 10) / 10));
  if (mb < 1024) return `${short(mb)} MB`;
  return `${short(mb / 1024)} GB`;
}

export function formatAttachmentMeta(contentType, sizeBytes, name) {
  const ext = extensionOf(name);
  const base = String(contentType ?? "").split(";")[0].trim().toLowerCase();
  let label = "";
  if (ext) {
    label = EXT_LABELS[ext] ?? (/^[a-z0-9]{1,5}$/.test(ext) ? ext.toUpperCase() : "");
  }
  if (!label && base) {
    label = MIME_LABELS[base] ?? "";
    if (!label) {
      const subtype = base.split("/").pop() ?? "";
      if (/^[a-z0-9]{1,4}$/.test(subtype)) label = subtype.toUpperCase();
    }
  }
  if (!label) label = "FILE";
  const size = formatSize(sizeBytes);
  return size ? `${label} · ${size}` : label;
}

/** Assinatura mágica de imagem → MIME (null se não for um formato suportado). */
export function sniffImageMime(buffer) {
  if (!buffer || !buffer.length) return null;
  if (buffer.length >= 8 && buffer[0] === 0x89 && buffer[1] === 0x50 && buffer[2] === 0x4e && buffer[3] === 0x47) {
    return "image/png";
  }
  if (buffer.length >= 3 && buffer[0] === 0xff && buffer[1] === 0xd8 && buffer[2] === 0xff) return "image/jpeg";
  if (buffer.length >= 6 && buffer.toString("ascii", 0, 6).startsWith("GIF8")) return "image/gif";
  if (
    buffer.length >= 12 &&
    buffer.toString("ascii", 0, 4) === "RIFF" &&
    buffer.toString("ascii", 8, 12) === "WEBP"
  ) {
    return "image/webp";
  }
  return null;
}

/** Hash determinístico (djb2, base36) para ids de media/avatar estáveis e seguros. */
export function avatarHash(value) {
  const isBuffer = typeof Buffer !== "undefined" && Buffer.isBuffer(value);
  const data = isBuffer ? value : Buffer.from(String(value ?? ""), "utf8");
  let h = 5381;
  for (let i = 0; i < data.length; i++) h = ((h * 33) ^ data[i]) >>> 0;
  return h.toString(36);
}
