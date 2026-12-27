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
  };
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
  const meta = a.meta ?? formatAttachmentMeta(mimeType, sizeBytes);
  const kind =
    a.kind ??
    (mimeType?.startsWith("image/")
      ? "image"
      : mimeType?.startsWith("audio/")
        ? "audio"
        : undefined);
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

export function formatAttachmentMeta(contentType, sizeBytes) {
  const kind = String(contentType ?? "ficheiro").split("/").pop()?.toUpperCase() ?? "FILE";
  const kb = sizeBytes ? `${Math.max(1, Math.round(sizeBytes / 1024))} KB` : "";
  return kb ? `${kind} · ${kb}` : kind;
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
