// Strawberry — normalização Baileys (WhatsApp) -> contrato Bridge v1.
// Funções PURAS (sem rede), testadas em test.mjs com fixtures de mensagens
// com a forma proto do Baileys (key/pushName/message/messageTimestamp).
import { avatarHash, buildMessage, formatAttachmentMeta, kindFromMime } from "./common/normalize.mjs";

export const PROVIDER_ID = "com.strawberry.whatsapp";
export const PLATFORM_NAME = "WhatsApp";
export const CAPABILITIES = [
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

export function isGroupJid(jid = "") {
  return String(jid).endsWith("@g.us");
}

export function userPart(jid = "") {
  return String(jid).split("@")[0].split(":")[0];
}

/** Título inicial enquanto o nome real não chega via chats.upsert. */
export function fallbackTitle(jid) {
  if (isGroupJid(jid)) return "Grupo WhatsApp";
  const user = userPart(jid);
  if (jid.endsWith("@lid")) return "Contacto WhatsApp";
  return user ? `+${user}` : "WhatsApp";
}

/** Garante texto well-formed (sem surrogates soltos) para nunca partir o JSON do RPC. */
export function wellFormed(text) {
  const value = String(text ?? "");
  return typeof value.toWellFormed === "function" ? value.toWellFormed() : value;
}

/** JID sem sufixo de dispositivo (`3519...:12@s.whatsapp.net` → `3519...@s.whatsapp.net`). */
export function bareJid(jid = "") {
  const raw = String(jid ?? "").trim();
  if (!raw) return "";
  const at = raw.indexOf("@");
  if (at < 0) return raw.split(":")[0];
  return `${raw.slice(0, at).split(":")[0]}@${raw.slice(at + 1)}`;
}

export function isPnJid(jid = "") {
  return /@(s\.whatsapp\.net|hosted)$/.test(String(jid));
}

export function isLidJid(jid = "") {
  return String(jid).endsWith("@lid");
}

/** Nome legível de um contacto Baileys: nome na agenda > notify > verificado. */
export function contactDisplayName(contact = {}) {
  for (const key of ["name", "notify", "verifiedName"]) {
    const value = typeof contact?.[key] === "string" ? contact[key].trim() : "";
    if (value) return wellFormed(value);
  }
  return "";
}

/** Título de recurso (sem nome real do contacto/grupo)? */
export function isFallbackTitle(jid, title) {
  const value = typeof title === "string" ? title.trim() : "";
  if (!value) return true;
  if (isGroupJid(jid)) return value === "Grupo WhatsApp" || value === "WhatsApp";
  if (value === "Contacto WhatsApp" || value === "WhatsApp") return true;
  const user = userPart(jid);
  return Boolean(user) && value === `+${user}`;
}

/** Título final da conversa: contacto (agenda/notify) > nome do chat > fallback. */
export function conversationTitle(jid, chatTitle, contactName) {
  const contact = typeof contactName === "string" ? contactName.trim() : "";
  const chat = typeof chatTitle === "string" ? chatTitle.trim() : "";
  if (!isGroupJid(jid)) {
    if (contact) return wellFormed(contact);
    if (chat && !isFallbackTitle(jid, chat)) return wellFormed(chat);
    return fallbackTitle(jid);
  }
  if (chat && !isFallbackTitle(jid, chat)) return wellFormed(chat);
  if (contact) return wellFormed(contact);
  return fallbackTitle(jid);
}

const MEDIA_KEYS = [
  ["imageMessage", "image"],
  ["videoMessage", "video"],
  ["audioMessage", "audio"],
  ["documentMessage", "document"],
  ["stickerMessage", "sticker"],
];

/**
 * Anexo de uma mensagem Baileys. Com `mediaId`, o anexo ganha `id` (e o
 * `url` /media/<id> é derivado por normalizeAttachment): a app pede os bytes
 * ao bridge em getMedia, que descarrega do WhatsApp e guarda em cache.
 */
export function attachmentOf(message = {}, { mediaId } = {}) {
  for (const [key, kind] of MEDIA_KEYS) {
    const media = message[key];
    if (!media) continue;
    const contentType = media.mimetype ?? `application/${kind}`;
    const fileName =
      typeof media.fileName === "string" && media.fileName.trim() ? media.fileName.trim() : "";
    const name = fileName || `${kind} WhatsApp`;
    const mimeKind = kindFromMime(contentType, fileName);
    // Estruturados (v1.2): nota de voz = audioMessage com ptt=true.
    // Sticker mantém kind próprio: a app renderiza-o plano/transparente e
    // pode guardá-lo na biblioteca; no envio, só stickers webp 512×512
    // voltam como sticker nativo (resto cai para imagem/vídeo por mime).
    // Documentos do WhatsApp podem trazer mime de áudio/imagem (ex.: .wav
    // enviado como ficheiro, stickers antigos): o mime/extensão manda.
    let attachKind;
    if (kind === "sticker") attachKind = "sticker";
    else if (kind === "audio") attachKind = media.ptt ? "voice" : "audio";
    else if (kind === "image") {
      attachKind = mimeKind === "video" || mimeKind === "audio" ? mimeKind : "image";
    } else if (kind === "video") {
      attachKind = mimeKind === "image" || mimeKind === "audio" ? mimeKind : "video";
    } else if (mimeKind === "audio" || mimeKind === "image" || mimeKind === "video") {
      attachKind = mimeKind;
    } else {
      attachKind = "file";
    }
    return {
      name,
      meta: formatAttachmentMeta(contentType, media.fileLength, name),
      kind: attachKind,
      mimeType: contentType,
      ...(media.fileLength != null ? { sizeBytes: Number(media.fileLength) } : {}),
      ...(media.seconds != null ? { durationMs: Number(media.seconds) * 1000 } : {}),
      ...(media.width != null && Number.isFinite(Number(media.width))
        ? { width: Number(media.width) }
        : {}),
      ...(media.height != null && Number.isFinite(Number(media.height))
        ? { height: Number(media.height) }
        : {}),
      ...(mediaId ? { id: mediaId } : {}),
    };
  }
  return null;
}

/**
 * Extrai texto/quote de um proto message do Baileys.
 * Devolve null para mensagens de protocolo puras (edit/reaction têm
 * tratamento próprio) e para status broadcast.
 */
export function extractContent(message = {}, options = {}) {
  if (message.protocolMessage) {
    // Edição: o texto novo vive dentro da mensagem editada.
    const edited = message.protocolMessage.editedMessage;
    if (edited) {
      const inner = extractContent(edited, options);
      return inner ? { ...inner, editedOfId: message.protocolMessage.key?.id ?? null } : null;
    }
    return null; // revoke/tipo outros: sem texto para mostrar
  }
  if (message.reactionMessage) return null;

  const extended = message.extendedTextMessage;
  const attachment = attachmentOf(message, options);
  let text = message.conversation ?? extended?.text ?? "";
  // Legenda real de media (imagem/vídeo/documento). Stickers nunca têm
  // legenda nem placeholder: o texto fica vazio e a app mostra o anexo.
  const isSticker = Boolean(message.stickerMessage);
  if (!text && !isSticker) {
    const media =
      message.imageMessage ?? message.videoMessage ?? message.documentMessage ?? null;
    const caption = media && typeof media.caption === "string" ? media.caption : "";
    if (caption) text = caption;
  }
  if (!text && !attachment) return null;

  const contextInfo =
    extended?.contextInfo ??
    message.imageMessage?.contextInfo ??
    message.videoMessage?.contextInfo ??
    message.documentMessage?.contextInfo ??
    message.audioMessage?.contextInfo ??
    message.stickerMessage?.contextInfo ??
    null;
  const quotedId = contextInfo?.stanzaId ?? null;
  return { text, attachment, quotedId };
}

/**
 * Edição recebida em `messages.update` (Baileys: update.message.editedMessage
 * .message). Devolve o conteúdo extraído ou null quando não é uma edição.
 */
export function extractEditedContent(update) {
  const inner = update?.message?.editedMessage?.message;
  if (!inner || typeof inner !== "object") return null;
  return extractContent(inner);
}

export function reactionOf(raw) {
  const reaction = raw?.message?.reactionMessage;
  const emoji = reaction?.reaction?.text ?? reaction?.text;
  if (!emoji) return null;
  return {
    targetId: reaction.key?.id ?? null,
    emoji,
    sender: raw.pushName ?? userPart(raw.key?.participant ?? raw.key?.remoteJid),
  };
}

/** Baileys message status: 0 error,1 pending,2 sent,3 delivered,4 read,5 played. */
export function mapStatus(status) {
  switch (status) {
    case 4:
    case 5:
      return "read";
    case 3:
      return "delivered";
    case 2:
      return "sent";
    case 1:
      return "sending";
    default:
      return "failed";
  }
}

/**
 * Update de presença do Baileys (`presence.update`: {id: jid da conversa,
 * presences: {jid do participante: {lastKnownPresence}}}) -> um evento de
 * typing por participante observado: [{externalId, typing, authorId}] ou [].
 * O servidor só emite para conversas subscritas (`sock.presenceSubscribe`);
 * sem subscrição o WhatsApp não envia nada. `composing`/`recording` contam
 * como a escrever; `paused`/`available` (parar de escrever chega muitas
 * vezes como `available`, não `paused`) contam como parou. Em grupos cada
 * membro tem o seu evento para a app mostrar QUEM está a escrever (e o STOP
 * de um não apaga os outros).
 */
export function presenceTypingOf(update = {}) {
  const externalId = update?.id ?? "";
  if (!externalId || externalId === "status@broadcast") return [];
  const out = [];
  for (const [jid, presence] of Object.entries(update.presences ?? {})) {
    const state = presence?.lastKnownPresence;
    let typing = null;
    if (state === "composing" || state === "recording") typing = true;
    else if (state === "paused" || state === "available") typing = false;
    if (typing === null) continue;
    out.push({ externalId, typing, ...(jid ? { authorId: jid } : {}) });
  }
  return out;
}

/**
 * Normaliza uma mensagem upsert do Baileys.
 * Devolve { externalId, message, waKey, replyWaId } ou null se não mostrar.
 *
 * Em grupos, o autor é SEMPRE o participante (`key.participant`), nunca o
 * título do grupo: `authorId` é o id canónico do membro (para a app cruzar
 * com `Conversation.members[].id`) e o nome cai para contacto/participante
 * antes do fallback do JID. Opcionais: `resolveAuthorJid(jid)` canonicaliza
 * o id do autor (LID->PN, como o servidor faz aos chats) e
 * `authorNameFor(jid)` dá o nome conhecido desse participante e
 * `selfName` é o nome do perfil do próprio utilizador (NUNCA um nome
 * inventado / hardcoded, que ficaria persistido no histórico para sempre).
 */
export function normalizeBaileysMessage(
  raw,
  {
    myJid = "",
    chatTitle = "",
    selfName = "",
    resolveRemoteJid,
    resolveAuthorJid,
    authorNameFor,
  } = {},
) {
  const key = raw?.key ?? {};
  const originalRemoteJid = key.remoteJid ?? "";
  if (!originalRemoteJid || originalRemoteJid === "status@broadcast") return null;
  // Permite ao servidor redirecionar DMs LID->PN (chats canónicos) sem mexer
  // no resto da normalização: id, conversationId e waKey usam o JID final.
  const resolved =
    typeof resolveRemoteJid === "function" ? resolveRemoteJid(originalRemoteJid) : originalRemoteJid;
  const remoteJid = resolved || originalRemoteJid;

  // Id estável da media (o mesmo antes/depois de reiniciar): a app pede os
  // bytes em /media/<id> e o bridge descarrega sob demanda.
  const mediaId = key.id ? `wa-${avatarHash(`${remoteJid}:${key.id}`)}` : "";
  const content = extractContent(raw.message ?? {}, mediaId ? { mediaId } : {});
  if (!content) return null;

  const ts =
    (typeof raw.messageTimestamp === "number"
      ? raw.messageTimestamp * 1000
      : raw.messageTimestamp?.toNumber?.() * 1000) || Date.now();
  const fromMe = !!key.fromMe;
  const inGroup = isGroupJid(remoteJid);
  // Em grupo: quem enviou é o participante (ou eu, numa mensagem minha sem
  // participant). Em DM: o próprio contacto.
  const rawAuthor = inGroup ? key.participant || (fromMe ? myJid : "") || "" : remoteJid;
  const authorId =
    rawAuthor && typeof resolveAuthorJid === "function"
      ? resolveAuthorJid(rawAuthor)
      : rawAuthor;
  let authorCandidate = raw.pushName;
  if (!authorCandidate && rawAuthor && typeof authorNameFor === "function") {
    authorCandidate = authorNameFor(rawAuthor) || "";
  }
  if (!authorCandidate) {
    // Só numa DM o título do chat pode ser o nome do autor. Num grupo o
    // título é o nome do GRUPO — nunca serve de nome de remetente.
    if (!inGroup && chatTitle && !isFallbackTitle(remoteJid, chatTitle)) {
      authorCandidate = chatTitle;
    } else if (inGroup) {
      const user = userPart(rawAuthor);
      authorCandidate = user ? `+${user}` : "Participante WhatsApp";
    } else {
      authorCandidate = fallbackTitle(rawAuthor || remoteJid);
    }
  }
  const authorName = fromMe
    ? wellFormed(raw.pushName || selfName || "Eu")
    : wellFormed(authorCandidate);

  const message = buildMessage({
    id: `${remoteJid}:${key.id}`,
    conversationId: `${PROVIDER_ID}:${remoteJid}`,
    side: fromMe ? "out" : "in",
    authorName,
    authorId,
    text: content.text,
    ts,
    platformName: PLATFORM_NAME,
    edited: Boolean(content.editedOfId),
    attachments: content.attachment ? [content.attachment] : undefined,
  });

  return {
    externalId: remoteJid,
    message,
    raw,
    waKey: {
      remoteJid,
      id: key.id,
      fromMe,
      ...(key.participant ? { participant: key.participant } : {}),
    },
    replyWaId: content.quotedId ?? null,
    ...(content.editedOfId ? { editedOfId: `${remoteJid}:${content.editedOfId}` } : {}),
  };
}

/** Consulta um mapa JID->nome, tentando também o alias LID<->PN conhecido. */
export function aliasedName(map, jid, lidToPn, pnToLid) {
  if (!(map instanceof Map)) return "";
  const bare = bareJid(jid);
  if (!bare) return "";
  const direct = map.get(bare);
  if (typeof direct === "string" && direct.trim()) return direct;
  let alt = "";
  if (isLidJid(bare)) alt = lidToPn?.get?.(bare) ?? "";
  else if (isPnJid(bare)) alt = pnToLid?.get?.(bare) ?? "";
  if (alt) {
    const viaAlias = map.get(alt);
    if (typeof viaAlias === "string" && viaAlias.trim()) return viaAlias;
  }
  return "";
}

/** Aliases PN/LID conhecidos de um membro (excluindo o próprio id canónico). */
export function memberAliases(rec = {}, id = "", lidToPn, pnToLid) {
  const out = [];
  const add = (jid) => {
    const bare = bareJid(jid);
    if (!bare || bare === id) return;
    if (!(isPnJid(bare) || isLidJid(bare))) return;
    if (!out.includes(bare)) out.push(bare);
  };
  const canonical = bareJid(id);
  const pn = isPnJid(canonical)
    ? canonical
    : lidToPn?.get?.(canonical) || rec.pn || (isPnJid(rec.id) ? bareJid(rec.id) : "");
  const lid = isLidJid(canonical)
    ? canonical
    : pnToLid?.get?.(canonical) || rec.lid || (isLidJid(rec.id) ? bareJid(rec.id) : "");
  for (const raw of [rec.pn, rec.lid, rec.id, pn, lid]) add(raw);
  if (pn && pnToLid?.get?.(pn)) add(pnToLid.get(pn));
  if (lid && lidToPn?.get?.(lid)) add(lidToPn.get(lid));
  return out;
}

/**
 * Identidade apresentável de um membro/autor: contacto (agenda) > nome
 * escolhido no WhatsApp (pushName) > nome de participante > fallback.
 */
export function resolveMemberIdentity({
  id = "",
  contactName = "",
  pushName = "",
  participantName = "",
  fallbackName = "",
} = {}) {
  const clean = (v) => (typeof v === "string" ? v.trim() : "");
  const contact = clean(contactName);
  if (contact) return { name: wellFormed(contact), nameSource: "contact" };
  const push = clean(pushName);
  if (push) return { name: wellFormed(push), nameSource: "profile" };
  const participant = clean(participantName);
  if (participant) return { name: wellFormed(participant), nameSource: "profile" };
  return {
    name: wellFormed(clean(fallbackName) || fallbackTitle(id)),
    nameSource: "fallback",
  };
}

/** Nome de autor que é apenas placeholder/fallback (não um nome real). */
export function isPlaceholderAuthorName(name, jid = "") {
  const value = String(name ?? "").trim();
  if (!value) return true;
  if (value === "Marina Silva") return true;
  if (/^Grupo Whats ?App\b/i.test(value)) return true;
  if (
    value === "Participante WhatsApp" ||
    value === "Contacto WhatsApp" ||
    value === "WhatsApp" ||
    value === "Eu"
  ) {
    return true;
  }
  if (/^\+?\d+$/.test(value)) return true;
  // JIDs crus, mas não nomes escolhidos que comecem por @ (ex.: @username).
  if (/^[^@\s]+@(?:s\.whatsapp\.net|lid|g\.us|c\.us)$/i.test(value)) return true;
  const bare = bareJid(jid);
  if (bare && value === bare) return true;
  if (bare && value === userPart(bare)) return true;
  return false;
}

/**
 * Se `text` for exatamente o placeholder antigo de um anexo (`[nome]` ou
 * `nome`, sem distinguir maiúsculas), devolve esse anexo; senão null.
 */
export function lookupStatusOf(hit) {
  if (!hit || typeof hit !== "object") return "";
  const raw =
    hit.status && typeof hit.status === "object" ? hit.status.status : hit.status;
  return typeof raw === "string" ? raw.trim() : "";
}

export function placeholderAttachmentOf(text, attachments) {
  const value = String(text ?? "").trim();
  if (!value || !Array.isArray(attachments)) return null;
  const lower = value.toLowerCase();
  for (const att of attachments) {
    if (!att || typeof att !== "object") continue;
    const name = typeof att.name === "string" ? att.name.trim() : "";
    if (!name) continue;
    const nameLower = name.toLowerCase();
    if (lower === nameLower || lower === `[${nameLower}]`) return att;
  }
  return null;
}
