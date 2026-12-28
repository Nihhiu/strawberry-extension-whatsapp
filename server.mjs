// Strawberry — Bridge WhatsApp (Baileys), porta 8791, Bridge v1.1.
//
// Age como UMA conta WhatsApp (o número do utilizador) via protocolo
// WhatsApp Web multi-dispositivo — o mesmo princípio do whatsmeow do Beeper,
// aqui através do Baileys (Node) para uniformidade com as outras bridges.
// A sessão fica em ./session (NUNCA commitar; ver .gitignore) e o login é por
// QR na app. Se isto deixar de funcionar, remove a extensão na app — o núcleo
// não depende dela.
//
// Arranque:  npm install && npm start
// Teste offline (sem ligar ao WhatsApp):  STRAWBERRY_OFFLINE=1 npm start
import { rm } from "node:fs/promises";
import { existsSync, mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { spawn, spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { BridgeError, createBridgeServer } from "./common/bridge-server.mjs";
import { buildConversation, initialsOf, toneFor } from "./common/normalize.mjs";
import {
  CAPABILITIES,
  PLATFORM_NAME,
  PROVIDER_ID,
  bareJid,
  contactDisplayName,
  conversationTitle,
  fallbackTitle,
  isFallbackTitle,
  isGroupJid,
  isLidJid,
  isPnJid,
  mapStatus,
  userPart,
  normalizeBaileysMessage,
  presenceTypingOf,
  reactionOf,
  wellFormed,
} from "./normalize.mjs";
import { avatarHash, sniffImageMime } from "./common/normalize.mjs";

const PORT = Number(process.env.PORT ?? 8791);
const OFFLINE = process.env.STRAWBERRY_OFFLINE === "1";
const SESSION_DIR =
  process.env.STRAWBERRY_SESSION_DIR ??
  process.env.WHATSAPP_SESSION_DIR ??
  path.join(path.dirname(fileURLToPath(import.meta.url)), "session");

let sock = null;
let authState = { state: "logged_out", detail: OFFLINE ? "modo offline (teste)" : undefined };
let qrDataUrl = null;
let logoutRequested = false;
let shuttingDown = false;
let reconnectTimer = null;

const MAX_MESSAGES_PER_CHAT = 100;
const chats = new Map(); // jid -> {title, unread, ts, preview, archived}
const messagesByChat = new Map(); // jid -> normalized Message[]
const index = new Map(); // `${jid}:${waId}` -> { waKey, rawMessage, externalId } (sem o wrapper normalizado)
const contacts = new Map(); // jid canónico (PN quando conhecido) -> nome (agenda/notify)
const lidToPn = new Map(); // @lid -> PN (@s.whatsapp.net)
const pnToLid = new Map(); // PN -> @lid
// Metadados dos grupos (participantes/descrição) para a app mostrar quem
// envia cada mensagem e a lista de membros nos detalhes. Guarda-se o
// participante cru normalizado (pn/lid/name/admin); os ids canónicos são
// resolvidos à leitura, acompanhando aliases LID<->PN e contactos novos.
const groups = new Map(); // jid do grupo -> { description, participants: [{ id, pn, lid, name, admin }] }

// Media recebida (imagens, stickers, vídeos, áudio, documentos): os bytes
// são descarregados do WhatsApp só quando a app pede /media/<id> (getMedia),
// ficam em session/media/att-<id>.<ext> e as chamadas seguintes leem a cache.
// A mensagem crua (proto Baileys) guarda-se por id para o download continuar
// a funcionar depois de reiniciar o processo.
let waProto = null; // atribuído no connect() (Baileys é importado dinamicamente)
const mediaRaw = new Map(); // messageId -> { key, messageBytes } (proto.Message em base64)
const mediaInflight = new Map(); // mediaId -> Promise<{buffer, contentType, filename?}|null>
const mediaFailedAt = new Map(); // mediaId -> ts da última falha (cooldown de re-tentativa)
const MEDIA_RETRY_MS = 60_000;
const MEDIA_EXTS = {
  "image/jpeg": "jpg",
  "image/png": "png",
  "image/webp": "webp",
  "image/gif": "gif",
  "video/mp4": "mp4",
  "video/3gpp": "3gp",
  "video/quicktime": "mov",
  "video/webm": "webm",
  "audio/ogg": "ogg",
  "audio/opus": "opus",
  "audio/mpeg": "mp3",
  "audio/mp4": "m4a",
  "audio/aac": "aac",
  "audio/amr": "amr",
  "audio/wav": "wav",
  "application/pdf": "pdf",
  "application/zip": "zip",
  "text/plain": "txt",
};
const QUIET_LOGGER = { info() {}, warn() {}, error() {}, debug() {}, trace() {}, fatal() {} };

// Fotos de perfil: bytes em session/media/avatar-<jidHash>-<contentHash>.<ext>
// e mapa jid -> /media/<id> (servido por getMedia; o núcleo guarda o data URL
// só em memória). URL inclui hash do conteúdo para invalidar a cache da app
// quando a foto muda.
const MEDIA_DIR = path.join(SESSION_DIR, "media");
const avatarUrls = new Map(); // jid -> "/media/avatar-<jidHash>-<contentHash>"
const avatarCheckedAt = new Map(); // jid -> ts do último pedido (TTL de re-tentativa)
const avatarTried = new Set(); // jids já tentados neste processo
const avatarQueued = new Set(); // jids na fila
const avatarQueue = []; // fila FIFO de jids
let avatarWorkers = 0;
let avatarPausedUntil = 0; // backoff se o WhatsApp responder rate-overlimit
let avatarPauseTimer = null;
const AVATAR_EXTS = { "image/jpeg": "jpg", "image/png": "png", "image/webp": "webp", "image/gif": "gif" };
const MAX_AVATAR_BYTES = 300 * 1024;
const AVATAR_FETCH_CONCURRENCY = 2;
const AVATAR_FETCH_GAP_MS = 200;
const AVATAR_RATE_LIMIT_PAUSE_MS = 60_000;
const AVATAR_RETRY_MISSING_MS = 3 * 60 * 60 * 1000;
const AVATAR_REFRESH_MS = 12 * 60 * 60 * 1000;

// Persistência local: o WhatsApp não reenvia chats/histórico ao reconectar
// um dispositivo já sincronizado, por isso o estado vive em disco
// (session/bridge-store.json, ignorado pelo git) e é recarregado no arranque.
const STORE_FILE = path.join(SESSION_DIR, "bridge-store.json");
try {
  if (existsSync(STORE_FILE)) {
    const saved = JSON.parse(readFileSync(STORE_FILE, "utf8"));
    for (const [jid, chat] of saved.chats ?? []) chats.set(jid, chat);
    for (const [jid, list] of Object.entries(saved.messages ?? {})) messagesByChat.set(jid, list);
    // Contactos (agenda/notify) e aliases LID<->PN: alimentam "New Message"
    // sem criar conversas no Inbox; stores antigos não têm estes campos.
    for (const [jid, name] of saved.contacts ?? []) {
      if (typeof jid === "string" && typeof name === "string" && name) contacts.set(jid, name);
    }
    for (const [lid, pn] of saved.aliases ?? []) {
      if (isLidJid(lid) && isPnJid(pn)) {
        lidToPn.set(lid, pn);
        pnToLid.set(pn, lid);
      }
    }
    // Metadados de grupos (membros/descrição) — bridges antigas não têm.
    for (const [jid, meta] of saved.groups ?? []) {
      if (!isGroupJid(jid) || !meta || typeof meta !== "object") continue;
      const participants = Array.isArray(meta.participants)
        ? meta.participants.filter((p) => p && typeof p === "object" && (p.id || p.pn || p.lid))
        : [];
      const description = typeof meta.description === "string" ? meta.description : "";
      if (!participants.length && !description) continue;
      for (const p of participants) {
        if (isLidJid(p.lid) && isPnJid(p.pn) && !lidToPn.has(p.lid) && !pnToLid.has(p.pn)) {
          lidToPn.set(p.lid, p.pn);
          pnToLid.set(p.pn, p.lid);
        }
      }
      groups.set(jid, { description, participants });
    }
    // Avatares: só mantém os que ainda têm ficheiro em session/media/.
    for (const [jid, url] of saved.avatars ?? []) {
      if (typeof jid === "string" && typeof url === "string" && url.startsWith("/media/")) {
        if (avatarFileFor(url.slice("/media/".length))) avatarUrls.set(jid, url);
      }
    }
    for (const [jid, ts] of saved.avatarCheckedAt ?? []) {
      if (typeof jid === "string" && typeof ts === "number" && Number.isFinite(ts)) {
        avatarCheckedAt.set(jid, ts);
      }
    }
    // Mensagens cruas de anexos (para descarregar media depois de reiniciar).
    for (const [messageId, entry] of saved.mediaRaw ?? []) {
      if (typeof messageId !== "string" || !entry || typeof entry.messageBytes !== "string") continue;
      const key = entry.key;
      if (!key || typeof key !== "object" || !key.remoteJid || !key.id) continue;
      mediaRaw.set(messageId, {
        key: {
          remoteJid: String(key.remoteJid),
          id: String(key.id),
          fromMe: !!key.fromMe,
          ...(key.participant ? { participant: String(key.participant) } : {}),
        },
        messageBytes: entry.messageBytes,
      });
    }
  }
} catch { /* store ilegível: começa vazio */ }

/** Nome do perfil do próprio utilizador (pushName), nunca um nome inventado. */
function ownDisplayName() {
  const self = currentMyJid();
  const push = typeof sock?.user?.name === "string" ? sock.user.name.trim() : "";
  return wellFormed((self && contacts.get(self)) || push || "Eu");
}

/** Fallback antigo inventado/impreciso que ficou persistido no histórico. */
function looksLikeBadAuthorName(name) {
  const value = String(name ?? "").trim();
  return !value || value === "Marina Silva" || /^Grupo Whats ?App$/i.test(value);
}

/** Nome de autor conhecido para uma mensagem já guardada, sem inventar nada. */
function storedAuthorNameFor(m, jid, selfName) {
  if (m.side === "out") return selfName;
  const fromAuthor = m.authorId ? authorNameForJid(m.authorId) : "";
  if (fromAuthor) return fromAuthor;
  if (!isGroupJid(jid)) {
    const contact = contactNameFor(jid);
    if (contact) return contact;
    const title = chats.get(jid)?.title;
    if (title && !isFallbackTitle(jid, title)) return title;
    const user = userPart(jid);
    return user ? `+${user}` : "Contacto WhatsApp";
  }
  // Em grupos, o título é o nome do GRUPO e não identifica o remetente.
  const user = userPart(m.authorId ?? "");
  return user ? `+${user}` : "Participante WhatsApp";
}

/**
 * Repara histórico persistido por versões antigas da bridge:
 *  - anexos sem `id`/`url`: o id estável deriva de `m.id`
 *    (`<remoteJid>:<waKey.id>`), o mesmo que `normalizeBaileysMessage` gera
 *    hoje; sem ele a app não tem URL para pedir os bytes e o getMedia não
 *    consegue encontrar a mensagem para descarregar.
 *  - `authorName` / `replyTo.author` com o nome inventado ("Marina Silva")
 *    ou o título do grupo ("Grupo WhatsApp").
 * Corre no arranque e de novo após o login, quando contactos e nome do
 * perfil próprio estão disponíveis.
 */
function repairStoredHistory({ notify = false } = {}) {
  const changedConversations = new Set();
  let changed = false;
  const selfName = ownDisplayName();
  for (const [jid, list] of messagesByChat) {
    if (!Array.isArray(list)) continue;
    let chatChanged = false;
    const authorById = new Map();
    for (const m of list) {
      if (!m || typeof m !== "object") continue;
      let updated = null;
      for (const att of m.attachments ?? []) {
        if (att && typeof att === "object" && !att.id && typeof m.id === "string" && m.id.includes(":")) {
          const mediaId = `wa-${avatarHash(m.id)}`;
          att.id = mediaId;
          att.url = `/media/${encodeURIComponent(mediaId)}`;
          chatChanged = true;
        }
      }
      if (m.side === "out" || looksLikeBadAuthorName(m.authorName)) {
        const name = storedAuthorNameFor(m, jid, selfName);
        if (name && m.authorName !== name) {
          (updated ??= { ...m }).authorName = name;
          chatChanged = true;
        }
      }
      authorById.set(m.id, (updated ?? m).authorName);
      if (m.replyTo) {
        const targetAuthor = m.replyTo.id ? authorById.get(String(m.replyTo.id)) : "";
        const badReply = looksLikeBadAuthorName(m.replyTo.author);
        if (targetAuthor && m.replyTo.author !== targetAuthor) {
          (updated ??= { ...m }).replyTo = { ...m.replyTo, author: targetAuthor };
          chatChanged = true;
        } else if (badReply) {
          const targetJid = String(m.replyTo.id ?? "").split(":")[0] || jid;
          const fallback = storedAuthorNameFor(
            { side: "in", authorId: targetJid },
            jid,
            selfName,
          );
          if (fallback && fallback !== m.replyTo.author) {
            (updated ??= { ...m }).replyTo = { ...m.replyTo, author: fallback };
            chatChanged = true;
          }
        }
      }
      if (updated) {
        const at = list.indexOf(m);
        if (at >= 0) list[at] = updated;
        changed = true;
      }
    }
    if (chatChanged) changedConversations.add(jid);
  }
  if (changed) {
    try {
      persistStoreNow();
    } catch { /* best-effort */ }
  }
  if (notify) {
    for (const jid of changedConversations) {
      broadcast({ type: "conversation.updated", conversationId: `${PROVIDER_ID}:${jid}` });
    }
  }
  return changed;
}

// Aliases LID->PN já guardados: funde logo no arranque eventuais chats LID
// antigos no chat PN (o mesmo id que a app tem vinculado à pessoa).
if (migrateKnownLidChats()) {
  try {
    persistStoreNow();
  } catch { /* best-effort */ }
}
repairStoredHistory();

let persistTimer = null;
function persistStoreNow() {
  try {
    mkdirSync(SESSION_DIR, { recursive: true });
    writeFileSync(
      STORE_FILE,
      JSON.stringify({
        chats: [...chats],
        messages: Object.fromEntries(messagesByChat),
        contacts: [...contacts],
        aliases: [...lidToPn],
        groups: [...groups],
        avatars: [...avatarUrls],
        avatarCheckedAt: [...avatarCheckedAt],
        mediaRaw: [...mediaRaw],
      }),
      "utf8",
    );
  } catch { /* best-effort */ }
}
function persistStore() {
  if (persistTimer) return;
  persistTimer = setTimeout(() => {
    persistTimer = null;
    persistStoreNow();
  }, 500);
  persistTimer.unref?.();
}

/**
 * Substitui a lista de mensagens de um chat e, quando a janela de 100
 * mensagens descarta antigas, limpa o índice (waKey + objeto cru Baileys)
 * dessas mensagens. Mantém no índice os ids ainda visíveis e os alvos de
 * citação (replyTo.id) de mensagens visíveis — o suficiente para enviar
 * respostas citando qualquer mensagem mostrada.
 */
function storeChatMessages(externalId, list) {
  if (list.length <= MAX_MESSAGES_PER_CHAT) {
    messagesByChat.set(externalId, list);
    return list;
  }
  const dropped = list.slice(0, list.length - MAX_MESSAGES_PER_CHAT);
  const kept = list.slice(-MAX_MESSAGES_PER_CHAT);
  const keep = new Set(kept.map((m) => m.id));
  for (const m of kept) {
    if (m.replyTo?.id) keep.add(String(m.replyTo.id));
  }
  const candidates = new Set();
  for (const m of dropped) {
    candidates.add(m.id);
    if (m.replyTo?.id) candidates.add(String(m.replyTo.id));
  }
  for (const id of candidates) {
    if (!keep.has(id)) {
      index.delete(id);
      mediaRaw.delete(id);
    }
  }
  messagesByChat.set(externalId, kept);
  return kept;
}


let broadcast = () => {};

function setAuth(state, detail) {
  authState = { state, ...(detail ? { detail } : {}) };
  broadcast({ type: "login.updated", state, ...(detail ? { detail } : {}) });
}

function rememberChat(jid, patch = {}) {
  const chat = chats.get(jid) ?? {
    title: fallbackTitle(jid),
    unread: 0,
    ts: 0,
    preview: "",
    archived: false,
  };
  chats.set(jid, { ...chat, ...patch });
  persistStore();
  return chats.get(jid);
}

/**
 * Liga um LID ao PN correspondente (uma pessoa, um contacto canónico).
 * Se o nome do contacto estava guardado só no LID, passa para o PN.
 * Devolve true se algo mudou (para persistir/avisar a app).
 */
function registerLidAlias(lidJid, pnJid) {
  const lid = bareJid(lidJid);
  const pn = bareJid(pnJid);
  if (!isLidJid(lid) || !isPnJid(pn)) return false;
  let changed = false;
  if (lidToPn.get(lid) !== pn) {
    lidToPn.set(lid, pn);
    changed = true;
  }
  if (pnToLid.get(pn) !== lid) {
    pnToLid.set(pn, lid);
    changed = true;
  }
  const lidName = contacts.get(lid);
  if (lidName) {
    if (!contacts.get(pn)) contacts.set(pn, lidName);
    contacts.delete(lid);
    changed = true;
  }
  // Se já existia um chat LID (criado antes de o alias ser conhecido),
  // funde-o no chat PN para não aparecer a mesma pessoa duas vezes na app.
  if (migrateLidChat(lid, pn)) changed = true;
  return changed;
}

/** Nome de contacto conhecido para um JID (direto ou via alias LID<->PN). */
function contactNameFor(jid) {
  const bare = bareJid(jid);
  if (!bare) return "";
  const direct = contacts.get(bare);
  if (direct) return direct;
  if (isLidJid(bare)) {
    const pn = lidToPn.get(bare);
    return pn ? contacts.get(pn) ?? "" : "";
  }
  if (isPnJid(bare)) {
    const lid = pnToLid.get(bare);
    return lid ? contacts.get(lid) ?? "" : "";
  }
  return "";
}

/**
 * JID canónico para chats DM: um LID é sempre redirecionado para o PN quando
 * o alias é conhecido. Os chats/mensagens LID antigos são migrados para o
 * PN em `migrateLidChat` (o id da conversa fica estável para a app e para
 * os vínculos de pessoa, que apontam para o chat PN).
 */
function canonicalDmJid(jid) {
  const raw = String(jid ?? "");
  const bare = bareJid(raw);
  if (!isLidJid(bare)) return raw;
  return lidToPn.get(bare) || raw;
}

/**
 * Migra um chat LID antigo para o seu PN canónico: move/combina mensagens,
 * índice (waKey/raw), mediaRaw, avatar e dados do chat. Mantém o chat PN
 * existente (com as mensagens antigas e o vínculo da app) e acrescenta-lhe
 * as mensagens que estavam no LID. Devolve true se algo mudou.
 */
function migrateLidChat(lidJid, pnJid) {
  const lid = bareJid(lidJid);
  const pn = bareJid(pnJid);
  if (!isLidJid(lid) || !isPnJid(pn)) return false;
  let touched = false;
  const prefix = `${lid}:`;
  const nextId = (id) => (String(id).startsWith(prefix) ? `${pn}:${String(id).slice(prefix.length)}` : String(id));
  if (
    !chats.has(lid) &&
    !messagesByChat.has(lid) &&
    !avatarUrls.has(lid) &&
    !avatarCheckedAt.has(lid) &&
    ![...index.keys()].some((id) => id.startsWith(prefix)) &&
    ![...mediaRaw.keys()].some((id) => id.startsWith(prefix))
  ) {
    return false;
  }

  // Índice de respostas/reações/edições: o id passa a pertencer ao chat PN.
  for (const [id, rec] of [...index]) {
    if (!id.startsWith(prefix)) continue;
    index.delete(id);
    index.set(nextId(id), { ...rec, externalId: pn });
    touched = true;
  }
  // Mensagens cruas de anexos: reindexar pelo novo id (a chave original do
  // WhatsApp mantém-se, é a que o download precisa).
  for (const [id, entry] of [...mediaRaw]) {
    if (!id.startsWith(prefix)) continue;
    mediaRaw.delete(id);
    mediaRaw.set(nextId(id), entry);
    touched = true;
  }

  // Mensagens: reescrever id/conversação/citação e fundir no chat PN.
  if (messagesByChat.has(lid)) {
    const moved = (messagesByChat.get(lid) ?? []).map((m) => {
      const replyId = m.replyTo?.id ? nextId(m.replyTo.id) : undefined;
      return {
        ...m,
        id: nextId(m.id),
        conversationId: `${PROVIDER_ID}:${pn}`,
        ...(replyId && replyId !== m.replyTo.id ? { replyTo: { ...m.replyTo, id: replyId } } : {}),
        ...(m.authorId === lid ? { authorId: pn } : {}),
      };
    });
    const base = messagesByChat.get(pn) ?? [];
    const byId = new Map(base.map((m) => [m.id, m]));
    for (const m of moved) if (!byId.has(m.id)) byId.set(m.id, m);
    const merged = [...byId.values()].sort(
      (a, b) => (Number(a.ts) || 0) - (Number(b.ts) || 0),
    );
    messagesByChat.delete(lid);
    storeChatMessages(pn, merged);
    touched = true;
  }

  // Dados do chat: se só existia o LID, renomeia; se existiam ambos, fica o
  // PN com a pré-visualização mais recente e as não-lidas somadas.
  const oldChat = chats.get(lid);
  if (oldChat) {
    const baseChat = chats.get(pn);
    if (baseChat) {
      const newest = (oldChat.ts ?? 0) > (baseChat.ts ?? 0) ? oldChat : baseChat;
      chats.set(pn, {
        ...baseChat,
        ts: Math.max(baseChat.ts ?? 0, oldChat.ts ?? 0),
        preview: newest.preview || baseChat.preview || oldChat.preview || "",
        unread: (baseChat.unread ?? 0) + (oldChat.unread ?? 0),
      });
    } else {
      chats.set(pn, { ...oldChat });
    }
    chats.delete(lid);
    touched = true;
  } else if (messagesByChat.has(pn) && !chats.has(pn)) {
    const list = messagesByChat.get(pn) ?? [];
    const last = list[list.length - 1];
    if (last) {
      chats.set(pn, {
        title: fallbackTitle(pn),
        unread: 0,
        ts: Number(last.ts) || 0,
        preview: last.text || "",
        archived: false,
      });
      touched = true;
    }
  }

  // Avatar/verificação do chat LID passam para o PN se o PN ainda não tiver.
  const lidAvatar = avatarUrls.get(lid);
  if (lidAvatar) {
    if (!avatarUrls.has(pn)) avatarUrls.set(pn, lidAvatar);
    avatarUrls.delete(lid);
    touched = true;
  }
  const lidChecked = avatarCheckedAt.get(lid);
  if (lidChecked && !avatarCheckedAt.has(pn)) {
    avatarCheckedAt.set(pn, lidChecked);
    touched = true;
  }
  return touched;
}

/** Migra todos os chats LID cujo alias PN já é conhecido. */
function migrateKnownLidChats() {
  let changed = false;
  for (const [lid, pn] of [...lidToPn]) {
    if (migrateLidChat(lid, pn)) changed = true;
  }
  return changed;
}

/** Título apurado de uma conversa: contacto > nome do chat > fallback. */
function titleForChat(jid) {
  return wellFormed(conversationTitle(jid, chats.get(jid)?.title, contactNameFor(jid)));
}

/**
 * Regista contactos Baileys (agenda/notify/verificados). Não cria chats:
 * `conversations()` deriva placeholders (ts 0, sem não-lidas) para aparecerem
 * em "New Message" sem poluir o Inbox. Devolve o primeiro jid alterado (ou "")
 * para a app poder ressincronizar.
 */
function rememberContacts(list) {
  let firstChanged = "";
  let changed = false;
  for (const c of list ?? []) {
    if (!c || typeof c !== "object") continue;
    const hintJid = bareJid(c.id ?? "");
    if (hintJid && hintJid !== "status@broadcast" && Object.prototype.hasOwnProperty.call(c, "imgUrl")) {
      // `contacts.update` com imgUrl "changed"/"removed": foto de perfil mudou/apagou.
      if (c.imgUrl === "changed") {
        avatarTried.delete(hintJid);
        avatarCheckedAt.delete(hintJid);
        enqueueAvatar(hintJid, { force: true });
      } else if (c.imgUrl === "removed" || c.imgUrl === null) {
        if (clearAvatarFor(hintJid, { keepChecked: true })) broadcastConversationChanged(hintJid);
      }
    }
    const rawId = bareJid(c.id ?? "");
    const rawPn = bareJid(c.phoneNumber ?? "");
    const rawLid = bareJid(c.lid ?? "");
    const pn = isPnJid(rawPn) ? rawPn : isPnJid(rawId) ? rawId : "";
    const lid = isLidJid(rawLid) ? rawLid : isLidJid(rawId) ? rawId : "";
    if (pn && lid && registerLidAlias(lid, pn)) {
      changed = true;
      if (!firstChanged) firstChanged = pn;
    }
    const canonical = pn || lid;
    if (!canonical) continue; // status@broadcast, grupos ou ids sem domínio conhecido
    const name = contactDisplayName(c);
    if (!name) continue; // updates parciais (só username/imgUrl) não apagam o nome
    if (contacts.get(canonical) !== name) {
      contacts.set(canonical, name);
      changed = true;
      if (!firstChanged) firstChanged = canonical;
    }
  }
  if (changed) persistStore();
  return firstChanged;
}

/** JID do próprio utilizador (user do socket), sem sufixo de dispositivo. */
function currentMyJid() {
  return bareJid(sock?.user?.id ?? "");
}

/** Sou eu este JID? Compara também aliases LID<->PN. */
function isSelfJid(jid) {
  const self = currentMyJid();
  const bare = bareJid(jid);
  if (!self || !bare) return false;
  if (bare === self) return true;
  if (isLidJid(bare) && lidToPn.get(bare) === self) return true;
  if (isPnJid(bare) && pnToLid.get(bare) === self) return true;
  if (isLidJid(self) && lidToPn.get(self) === bare) return true;
  if (isPnJid(self) && pnToLid.get(self) === bare) return true;
  return false;
}

/**
 * Id canónico de um autor de grupo / membro: igual ao externalId que a DM
 * teria (LID->PN quando o alias é conhecido e não há chat LID; existindo
 * chat LID, mantém LID). Mantém `Message.authorId` e `members[].id` iguais.
 */
function canonicalGroupAuthor(jid) {
  const bare = bareJid(jid);
  if (!bare) return "";
  if (isLidJid(bare)) return canonicalDmJid(bare);
  return bare;
}

/** Registo cru de um participante de grupo (pn/lid/nome/admin). */
function participantRecord(p) {
  if (!p || typeof p !== "object") return null;
  const rawId = bareJid(p.id ?? "");
  const rawPn = bareJid(p.phoneNumber ?? "");
  const rawLid = bareJid(p.lid ?? "");
  const pn = isPnJid(rawPn) ? rawPn : isPnJid(rawId) ? rawId : "";
  const lid = isLidJid(rawLid) ? rawLid : isLidJid(rawId) ? rawId : "";
  if (!rawId && !pn && !lid) return null;
  if (pn && lid) registerLidAlias(lid, pn);
  const admin =
    p.admin === "superadmin" || p.isSuperAdmin === true
      ? "owner"
      : p.admin === "admin" || p.isAdmin === true
        ? "admin"
        : "member";
  return {
    id: rawId || pn || lid,
    ...(pn ? { pn } : {}),
    ...(lid ? { lid } : {}),
    name: contactDisplayName(p),
    admin,
  };
}

/**
 * Guarda assunto/descrição/participantes de um grupo (`groupFetchAllParticipating`,
 * `groups.upsert`/`groups.update`, `groupMetadata`). Devolve
 * `{ jid, subject, changed }` ou null; `changed` indica título/membros/descrição
 * diferentes do que estava guardado.
 */
function ingestGroupMetadata(group) {
  const jid = bareJid(group?.id ?? "");
  if (!jid || !isGroupJid(jid)) return null;
  const subject = typeof group.subject === "string" ? wellFormed(group.subject.trim()) : "";
  const prev = groups.get(jid);
  let next = prev;
  if (Array.isArray(group.participants)) {
    const participants = [];
    const seen = new Set();
    for (const p of group.participants) {
      const rec = participantRecord(p);
      if (!rec) continue;
      const key = rec.pn || rec.lid || rec.id;
      if (seen.has(key)) continue;
      seen.add(key);
      participants.push(rec);
    }
    const description =
      typeof group.desc === "string" ? wellFormed(group.desc.trim()) : prev?.description ?? "";
    next = { description, participants };
  } else if (typeof group.desc === "string" && prev) {
    next = { ...prev, description: wellFormed(group.desc.trim()) };
  } else if (prev === undefined) {
    // Só assunto (groups.update parcial): sem participantes ainda, mas o
    // grupo fica conhecido para não se perder a descrição quando chegar.
    next = { description: "", participants: [] };
  }
  const changed = !prev || JSON.stringify(next) !== JSON.stringify(prev);
  if (changed) groups.set(jid, next);
  return { jid, subject, changed };
}

/** Membros do grupo prontos para `Conversation.members` (ids canónicos). */
function groupMembersFor(jid) {
  const meta = groups.get(bareJid(jid));
  const out = [];
  const seen = new Set();
  for (const rec of meta?.participants ?? []) {
    const candidate = rec.pn || rec.lid || rec.id || "";
    const id = canonicalGroupAuthor(candidate);
    if (!id || seen.has(id)) continue;
    seen.add(id);
    const name = wellFormed(contactNameFor(id) || rec.name || fallbackTitle(id));
    const role = rec.admin === "owner" || rec.admin === "admin" ? rec.admin : "member";
    const avatarUrl = avatarUrlFor(id);
    out.push({
      id,
      name,
      initials: initialsOf(name),
      tone: toneFor(id),
      role,
      ...(isSelfJid(id) ? { isSelf: true } : {}),
      ...(avatarUrl ? { avatarUrl } : {}),
    });
  }
  return out;
}

/** Nome conhecido de um participante (dos metadados de grupo guardados). */
function groupParticipantNameFor(jid) {
  const bare = bareJid(jid);
  if (!bare) return "";
  const pn = isPnJid(bare) ? bare : isLidJid(bare) ? lidToPn.get(bare) ?? "" : "";
  const lid = isLidJid(bare) ? bare : isPnJid(bare) ? pnToLid.get(bare) ?? "" : "";
  for (const meta of groups.values()) {
    for (const p of meta.participants ?? []) {
      const match =
        (pn && p.pn === pn) || (lid && p.lid === lid) || p.id === bare || p.id === pn || p.id === lid;
      if (match && p.name) return p.name;
    }
  }
  return "";
}

/** Nome de autor para mensagens: contacto (agenda/notify) > participante > "". */
function authorNameForJid(jid) {
  return contactNameFor(jid) || groupParticipantNameFor(jid);
}

// Metadados de grupo em falta: pedido em voo + última tentativa (cooldown).
const groupFetchPending = new Set();
const groupFetchTriedAt = new Map();
const GROUP_FETCH_RETRY_MS = 2 * 60 * 1000;

/**
 * Pede `groupMetadata(jid)` em segundo plano quando um grupo não tem
 * participantes guardados (ex.: `refreshParticipatingGroups` ainda não
 * correu ou falhou). Ao chegar, persiste e avisa a app a ressincronizar.
 */
function ensureGroupMetadata(jid) {
  const key = bareJid(jid);
  const current = sock;
  if (
    !key ||
    !isGroupJid(key) ||
    authState.state !== "logged_in" ||
    !current?.groupMetadata ||
    groupFetchPending.has(key)
  ) {
    return;
  }
  if (groups.get(key)?.participants?.length) return;
  const lastTry = groupFetchTriedAt.get(key) ?? 0;
  if (Date.now() - lastTry < GROUP_FETCH_RETRY_MS) return;
  groupFetchPending.add(key);
  groupFetchTriedAt.set(key, Date.now());
  void current
    .groupMetadata(key)
    .then((group) => {
      if (sock !== current) return;
      const meta = ingestGroupMetadata(group ? { ...group, id: group.id ?? key } : { id: key });
      if (meta?.changed) {
        persistStore();
        broadcastConversationChanged(key);
      }
    })
    .catch(() => {})
    .finally(() => groupFetchPending.delete(key));
}

/** Resolve LID->PN pelos mapeamentos locais do Baileys (sem rede). */
async function resolveLidAlias(lidJid) {
  const lid = bareJid(lidJid);
  if (!isLidJid(lid)) return "";
  const known = lidToPn.get(lid);
  if (known) return known;
  try {
    const mapping = sock?.signalRepository?.lidMapping;
    if (!mapping?.getPNForLID) return "";
    const pn = await mapping.getPNForLID(lid);
    if (pn && registerLidAlias(lid, pn)) persistStore();
  } catch { /* sem mapeamento local */ }
  return lidToPn.get(lid) ?? "";
}

let historyRepairTimer = null;
/** Reaplica a reparação de nomes/anexos quando chegam contactos ou metadados de grupo. */
function scheduleHistoryRepair() {
  if (historyRepairTimer) return;
  historyRepairTimer = setTimeout(() => {
    historyRepairTimer = null;
    repairStoredHistory({ notify: true });
  }, 800);
  historyRepairTimer.unref?.();
}

function broadcastConversationChanged(jid) {
  if (!jid) return;
  broadcast({ type: "conversation.updated", conversationId: `${PROVIDER_ID}:${jid}` });
  scheduleHistoryRepair();
}

// ---- Fotos de perfil (avatares) ----
// O Baileys expõe profilePictureUrl(jid, "preview") -> URL pps.whatsapp.net.
// Descarregamos em segundo plano (fila com concorrência limitada), guardamos
// em session/media/avatar-<jidHash>-<contentHash>.<ext> e anunciamos
// /media/<id> em conversations(). O núcleo resolve /media/* via getMedia e
// mantém o data URL em memória. Sem foto (ou privacidade fechada) => iniciais.

function sanitizeMediaId(id) {
  return /^[A-Za-z0-9._-]+$/.test(String(id ?? "")) ? String(id) : "";
}

function avatarFileFor(mediaId) {
  const safe = sanitizeMediaId(mediaId);
  if (!safe) return null;
  try {
    if (!existsSync(MEDIA_DIR)) return null;
    for (const file of readdirSync(MEDIA_DIR)) {
      if (file.startsWith(`${safe}.`)) return path.join(MEDIA_DIR, file);
    }
  } catch { /* cache ilegível */ }
  return null;
}

function mimeFromExt(file) {
  const ext = String(file ?? "").split(".").pop()?.toLowerCase();
  switch (ext) {
    case "jpg":
    case "jpeg":
      return "image/jpeg";
    case "png":
      return "image/png";
    case "webp":
      return "image/webp";
    case "gif":
      return "image/gif";
    case "mp4":
      return "video/mp4";
    case "3gp":
      return "video/3gpp";
    case "mov":
      return "video/quicktime";
    case "webm":
      return "video/webm";
    case "ogg":
    case "opus":
      return "audio/ogg";
    case "mp3":
      return "audio/mpeg";
    case "m4a":
      return "audio/mp4";
    case "aac":
      return "audio/aac";
    case "amr":
      return "audio/amr";
    case "wav":
      return "audio/wav";
    case "pdf":
      return "application/pdf";
    case "zip":
      return "application/zip";
    case "txt":
      return "text/plain";
    default:
      return "application/octet-stream";
  }
}

/** Lê um avatar da cache de media (usado pelo handler getMedia). */
function readAvatarMedia(mediaId) {
  const file = avatarFileFor(mediaId);
  if (!file) return null;
  try {
    return { buffer: readFileSync(file), contentType: mimeFromExt(file) };
  } catch {
    return null;
  }
}

// ---- Media recebida (anexos de mensagens) ----
// A normalização dá a cada anexo um id estável (wa-<hash>) e
// normalizeAttachment deriva /media/<id>. O getMedia lê primeiro a cache em
// session/media/att-<id>.<ext> e, se faltar, descarrega do WhatsApp via
// Baileys (downloadMediaMessage) e guarda-a para as chamadas seguintes.

function attachmentFileFor(mediaId) {
  const safe = sanitizeMediaId(mediaId);
  if (!safe) return null;
  try {
    if (!existsSync(MEDIA_DIR)) return null;
    for (const file of readdirSync(MEDIA_DIR)) {
      if (file.startsWith(`att-${safe}.`)) return path.join(MEDIA_DIR, file);
    }
  } catch { /* cache ilegível */ }
  return null;
}

function readCachedAttachment(mediaId) {
  const file = attachmentFileFor(mediaId);
  if (!file) return null;
  try {
    return { buffer: readFileSync(file), contentType: mimeFromExt(file) };
  } catch {
    return null;
  }
}

function mediaExtFor(mimeType, name = "") {
  const base = String(mimeType ?? "").split(";")[0].trim().toLowerCase();
  if (MEDIA_EXTS[base]) return MEDIA_EXTS[base];
  const fromName = String(name).includes(".") ? String(name).split(".").pop().toLowerCase() : "";
  if (/^[a-z0-9]{1,5}$/.test(fromName)) return fromName;
  if (base.startsWith("image/")) return "img";
  if (base.startsWith("video/")) return "mp4";
  if (base.startsWith("audio/")) return "ogg";
  return "bin";
}

function cacheAttachmentFile(mediaId, buffer, mimeType, name = "") {
  const safe = sanitizeMediaId(mediaId);
  if (!safe) return null;
  const ext = mediaExtFor(mimeType, name);
  try {
    mkdirSync(MEDIA_DIR, { recursive: true });
    removeAvatarFiles((file) => file.startsWith(`att-${safe}.`) && file !== `att-${safe}.${ext}`);
    const file = path.join(MEDIA_DIR, `att-${safe}.${ext}`);
    writeFileSync(file, buffer);
    return file;
  } catch {
    return null;
  }
}

/** Guarda a mensagem crua (proto) de um anexo para download após reiniciar. */
function rememberMessageMedia(messageId, raw, waKey) {
  if (!messageId || !raw?.message || !waProto?.Message?.encode) return;
  try {
    const bytes = waProto.Message.encode(waProto.Message.fromObject(raw.message)).finish();
    if (!bytes?.length) return;
    const rawKey = raw.key ?? {};
    const remoteJid = String(rawKey.remoteJid ?? waKey?.remoteJid ?? "");
    const id = String(rawKey.id ?? waKey?.id ?? "");
    const fromMe = !!(rawKey.fromMe ?? waKey?.fromMe);
    const participant = rawKey.participant ?? waKey?.participant;
    if (!remoteJid || !id) return;
    mediaRaw.set(messageId, {
      key: { remoteJid, id, fromMe, ...(participant ? { participant: String(participant) } : {}) },
      messageBytes: Buffer.from(bytes).toString("base64"),
    });
  } catch { /* sem bytes crus: media não descarregável após reiniciar */ }
}

function rawMessageForDownload(messageId) {
  const rec = index.get(messageId);
  if (rec?.rawMessage?.message) return rec.rawMessage;
  const stored = mediaRaw.get(messageId);
  if (!stored || !waProto?.Message?.decode) return null;
  try {
    return {
      key: stored.key,
      message: waProto.Message.decode(Buffer.from(stored.messageBytes, "base64")),
    };
  } catch {
    return null;
  }
}

function findAttachment(mediaId) {
  const url = `/media/${encodeURIComponent(mediaId)}`;
  for (const list of messagesByChat.values()) {
    for (const m of list ?? []) {
      for (const attachment of m.attachments ?? []) {
        if (attachment?.id === mediaId || attachment?.url === url) {
          return { messageId: m.id, attachment };
        }
      }
    }
  }
  return null;
}

/** Descarrega um anexo do WhatsApp (com dedupe e cache em disco). */
function downloadAttachment(mediaId) {
  const safe = sanitizeMediaId(mediaId);
  if (!safe) return Promise.resolve(null);
  const cached = readCachedAttachment(safe);
  if (cached) return Promise.resolve(cached);
  const found = findAttachment(safe);
  if (!found) return Promise.resolve(null);
  const failedAt = mediaFailedAt.get(safe) ?? 0;
  if (Date.now() - failedAt < MEDIA_RETRY_MS) return Promise.resolve(null);
  const pending = mediaInflight.get(safe);
  if (pending) return pending;
  const current = sock;
  if (!current?.downloadMediaMessage || authState.state !== "logged_in") return Promise.resolve(null);
  const raw = rawMessageForDownload(found.messageId);
  if (!raw) {
    // Histórico importado antes da versão que guardava o proto cru: não há
    // chaves de media para descarregar. Só um reimport completo (novo QR)
    // volta a trazer os bytes originais do WhatsApp.
    console.error(
      `[whatsapp] sem dados originais para descarregar media ${safe} (${found.messageId}); reimporta o histórico completo`,
    );
    return Promise.resolve(null);
  }
  const task = (async () => {
    try {
      const buffer = await current.downloadMediaMessage(
        raw,
        "buffer",
        {},
        {
          reuploadRequest: (message) =>
            typeof current.updateMediaMessage === "function" ? current.updateMediaMessage(message) : message,
          logger: QUIET_LOGGER,
        },
      );
      if (!buffer?.length) throw new Error("media vazia");
      const mimeType = found.attachment.mimeType || "application/octet-stream";
      cacheAttachmentFile(safe, buffer, mimeType, found.attachment.name);
      mediaFailedAt.delete(safe);
      return {
        buffer,
        contentType: mimeType,
        ...(found.attachment.name ? { filename: found.attachment.name } : {}),
      };
    } catch (err) {
      mediaFailedAt.set(safe, Date.now());
      console.error(`[whatsapp] download de media falhou (${safe}):`, err?.message ?? err);
      return null;
    } finally {
      mediaInflight.delete(safe);
    }
  })();
  mediaInflight.set(safe, task);
  return task;
}

function removeAvatarFiles(predicate) {
  try {
    if (!existsSync(MEDIA_DIR)) return;
    for (const file of readdirSync(MEDIA_DIR)) {
      if (!predicate(file)) continue;
      try {
        rmSync(path.join(MEDIA_DIR, file), { force: true });
      } catch { /* noop */ }
    }
  } catch { /* noop */ }
}

function avatarUrlFor(jid) {
  const key = bareJid(jid);
  return key ? avatarUrls.get(key) : undefined;
}

/** Remove o avatar de um jid (foto apagada) e limpa os ficheiros antigos. */
function clearAvatarFor(jid, { keepChecked = false } = {}) {
  const key = bareJid(jid);
  if (!key) return false;
  const had = avatarUrls.delete(key);
  removeAvatarFiles((file) => file.startsWith(`avatar-${avatarHash(key)}-`));
  if (!keepChecked) avatarCheckedAt.delete(key);
  if (had) persistStore();
  return had;
}

function avatarDue(jid, now = Date.now()) {
  const key = bareJid(jid);
  if (!key || key === "status@broadcast") return false;
  if (!(isPnJid(key) || isLidJid(key) || isGroupJid(key))) return false;
  const checked = avatarCheckedAt.get(key) ?? 0;
  const has = avatarUrls.has(key);
  return now - checked > (has ? AVATAR_REFRESH_MS : AVATAR_RETRY_MISSING_MS);
}

/** Agenda a foto de perfil de um jid (dedupe + TTL; force ignora TTL). */
function enqueueAvatar(jid, { force = false } = {}) {
  if (authState.state !== "logged_in" || !sock) return;
  const key = bareJid(jid);
  if (!key || key === "status@broadcast") return;
  if (!(isPnJid(key) || isLidJid(key) || isGroupJid(key))) return;
  if (avatarQueued.has(key) || (avatarTried.has(key) && !force)) return;
  if (!force && !avatarDue(key)) return;
  avatarQueued.add(key);
  avatarQueue.push(key);
  pumpAvatarQueue();
}

function pumpAvatarQueue() {
  if (avatarQueue.length && Date.now() < avatarPausedUntil) {
    if (!avatarPauseTimer) {
      avatarPauseTimer = setTimeout(() => {
        avatarPauseTimer = null;
        pumpAvatarQueue();
      }, Math.max(1000, avatarPausedUntil - Date.now()));
      avatarPauseTimer.unref?.();
    }
    return;
  }
  while (avatarWorkers < AVATAR_FETCH_CONCURRENCY && avatarQueue.length) {
    const key = avatarQueue.shift();
    avatarWorkers += 1;
    void (async () => {
      let retry = false;
      try {
        retry = (await fetchAvatar(key)) === "retry";
      } catch { /* fetchAvatar não deve lançar */ }
      if (retry) {
        // Devolve à frente da fila sem marcar como tentado: re-tenta após a pausa.
        if (Date.now() >= avatarPausedUntil) avatarPausedUntil = Date.now() + AVATAR_RATE_LIMIT_PAUSE_MS;
        avatarQueue.unshift(key);
      } else {
        avatarQueued.delete(key);
        avatarTried.add(key);
        avatarCheckedAt.set(key, Date.now());
        persistStore();
      }
      const timer = setTimeout(() => {
        avatarWorkers -= 1;
        pumpAvatarQueue();
      }, AVATAR_FETCH_GAP_MS);
      timer.unref?.();
    })();
  }
}

async function fetchAvatar(jid) {
  const current = sock;
  if (!current?.profilePictureUrl || authState.state !== "logged_in") return;
  if (Date.now() < avatarPausedUntil) return "retry";
  let rateLimited = false;
  const lookup = async (target) => {
    try {
      return (await current.profilePictureUrl(target, "preview")) || null;
    } catch (err) {
      const code = err?.output?.statusCode ?? err?.statusCode ?? err?.data?.statusCode;
      if (code === 429 || /rate.?overlimit|too many/i.test(String(err?.message ?? ""))) {
        rateLimited = true;
        avatarPausedUntil = Date.now() + AVATAR_RATE_LIMIT_PAUSE_MS;
      }
      return null;
    }
  };
  let url = await lookup(jid);
  if (!url && !rateLimited) {
    // Foto pode estar indexada no id alterno (LID <-> PN).
    const alt = isLidJid(jid) ? lidToPn.get(jid) : isPnJid(jid) ? pnToLid.get(jid) : "";
    if (alt) url = await lookup(alt);
  }
  if (!url && rateLimited) return "retry";
  if (!url) {
    if (clearAvatarFor(jid, { keepChecked: true })) broadcastConversationChanged(jid);
    return;
  }
  let bytes;
  let contentType = "";
  try {
    const res = await fetch(url, { signal: AbortSignal.timeout(15_000) });
    if (!res.ok) return;
    bytes = Buffer.from(await res.arrayBuffer());
    contentType = res.headers.get("content-type") ?? "";
  } catch {
    return; // rede: mantém o avatar anterior (se existir)
  }
  if (!bytes.length || bytes.length > MAX_AVATAR_BYTES) return;
  const mime = sniffImageMime(bytes) ?? contentType.split(";")[0].trim();
  const ext = AVATAR_EXTS[mime];
  if (!ext) return;
  const jidHash = avatarHash(jid);
  const stem = `avatar-${jidHash}-${avatarHash(bytes)}`;
  const newUrl = `/media/${stem}`;
  if (!avatarFileFor(stem)) {
    try {
      mkdirSync(MEDIA_DIR, { recursive: true });
      removeAvatarFiles((file) => file.startsWith(`avatar-${jidHash}-`) && file !== `${stem}.${ext}`);
      writeFileSync(path.join(MEDIA_DIR, `${stem}.${ext}`), bytes);
    } catch {
      return;
    }
  }
  if (avatarUrls.get(jid) !== newUrl) {
    avatarUrls.set(jid, newUrl);
    persistStore();
    // A app ressincroniza e resolve o novo /media/<id> (URL muda com o conteúdo).
    broadcastConversationChanged(jid);
  }
}

// Coleções de app-state do WhatsApp (inclui os contactAction da agenda).
const WA_APP_STATE_COLLECTIONS = [
  "critical_block",
  "critical_unblock_low",
  "regular_high",
  "regular_low",
  "regular",
];
const CONTACTS_BOOTSTRAP_MARKER = path.join(SESSION_DIR, ".contacts-bootstrap");
const CONTACTS_BOOTSTRAP_MIN_INTERVAL_MS = 6 * 60 * 60 * 1000;

/**
 * Sessões já sincronizadas antes de a bridge guardar contactos não voltam a
 * recebê-los (as versões de app-state locais já estão atuais e não há patches
 * novos). Para essas, apaga só os ficheiros de VERSÃO das coleções — as
 * chaves `app-state-sync-key-*` ficam intactas — para o Baileys pedir um
 * snapshot completo uma vez; o snapshot traz os contactAction que alimentam
 * "New Message". Devolve true quando é preciso pedir o resync no `open`.
 */
function resetAppStateVersionsForContactsBootstrap() {
  if (contacts.size > 0) return false;
  try {
    if (!existsSync(SESSION_DIR)) return false;
    const now = Date.now();
    try {
      const last = Number(readFileSync(CONTACTS_BOOTSTRAP_MARKER, "utf8"));
      if (Number.isFinite(last) && now - last < CONTACTS_BOOTSTRAP_MIN_INTERVAL_MS) return false;
    } catch { /* sem marcador: primeira tentativa */ }
    let removed = 0;
    for (const name of readdirSync(SESSION_DIR)) {
      if (name.startsWith("app-state-sync-version-") && name.endsWith(".json")) {
        try {
          rmSync(path.join(SESSION_DIR, name), { force: true });
          removed += 1;
        } catch { /* best-effort */ }
      }
    }
    try { writeFileSync(CONTACTS_BOOTSTRAP_MARKER, String(now), "utf8"); } catch { /* best-effort */ }
    return removed > 0;
  } catch {
    return false;
  }
}

/** Pede o snapshot das coleções de app-state (só depois de reset às versões). */
async function resyncContactsFromAppState() {
  const current = sock;
  if (!current?.resyncAppState) return;
  try {
    await current.resyncAppState(WA_APP_STATE_COLLECTIONS, true);
    // Os contactAction do snapshot podem chegar logo após o resync resolver;
    // `rememberContacts` persiste e avisa a app sozinho.
    console.error(`[whatsapp] app-state resync concluído (contactos: ${contacts.size})`);
  } catch (err) {
    console.error("[whatsapp] bootstrap de contactos falhou:", err?.message ?? err);
  }
}

// Presença (typing remoto): o WhatsApp só envia presence.update de
// conversas subscritas — sem `presenceSubscribe` por JID, nenhum
// `composing` chega e o indicador de entrada nunca aparece na app.
// Subscrições vivem na ligação: o conjunto esvazia a cada socket novo e
// a renovação acontece no `connection open` (chats conhecidos) e nos
// upserts (conversas novas). Baileys 7: `presenceSubscribe` (fallback
// defensivo ao nome antigo `sendPresenceSubscribe`).
const presenceSubscribed = new Set();
function subscribePresence(jid) {
  if (!sock || !jid || jid === "status@broadcast" || presenceSubscribed.has(jid)) return;
  presenceSubscribed.add(jid);
  const subscribe = sock.presenceSubscribe ?? sock.sendPresenceSubscribe;
  if (!subscribe) return;
  void subscribe.call(sock, jid).catch(() => { presenceSubscribed.delete(jid); });
}

function applyNormalized(norm, { silent = false, fromHistory = false } = {}) {
  const { externalId, message } = norm;
  const list = messagesByChat.get(externalId) ?? [];
  // Reply citado (contextInfo.stanzaId): resolve para preview+id se a
  // mensagem citada já é conhecida; senão fica só o id do outro lado.
  if (norm.replyWaId && !message.replyTo) {
    const targetId = `${externalId}:${norm.replyWaId}`;
    const target = list.find((m) => m.id === targetId);
    if (target) message.replyTo = { id: targetId, author: target.authorName, text: target.text };
  }
  const existingAt = list.findIndex((m) => m.id === message.id);
  let stored = message;
  if (existingAt >= 0) {
    stored = { ...list[existingAt], ...message, reactions: message.reactions ?? list[existingAt].reactions };
    list[existingAt] = stored;
    messagesByChat.set(externalId, list);
    if (!silent) broadcast({ type: "message.updated", conversationId: message.conversationId, message: stored });
  } else {
    list.push(message);
    storeChatMessages(externalId, list);
    const hadChat = chats.has(externalId);
    // Atividade = timestamp real da mensagem (também no histórico importado);
    // nunca `Date.now()`, senão conversas antigas passam por recentes.
    const prevChat = chats.get(externalId) ?? rememberChat(externalId);
    const messageTs = typeof message.ts === "number" && Number.isFinite(message.ts) ? message.ts : 0;
    rememberChat(externalId, {
      ts: Math.max(messageTs, prevChat.ts ?? 0),
      preview: message.text,
      ...(message.side === "in" && !fromHistory ? { unread: (prevChat.unread ?? 0) + 1 } : {}),
    });
    if (!silent) {
      broadcast({
        type: "message.created",
        conversationId: message.conversationId,
        message,
        // Título apurado para a notificação da app mesmo antes do próximo sync.
        conversationTitle: titleForChat(externalId),
      });
    }
    // Conversa nova no WhatsApp (primeira mensagem de um DM/grupo, ou enviada
    // por outro dispositivo): avisa a app a ressincronizar já, para entrar no
    // Inbox sem esperar pelo poll periódico.
    if (!hadChat) broadcast({ type: "conversation.updated", conversationId: message.conversationId });
  }
  index.set(message.id, { waKey: norm.waKey, rawMessage: norm.raw, externalId });
  // Anexos: guarda a mensagem crua para o getMedia poder descarregar os
  // bytes do WhatsApp mais tarde (inclusive depois de reiniciar). Só se a
  // mensagem ficou na janela visível (histórico antigo pode ser logo podado).
  if (
    message.attachments?.length &&
    (messagesByChat.get(externalId) ?? []).some((m) => m.id === message.id)
  ) {
    rememberMessageMedia(message.id, norm.raw, norm.waKey);
  }
  persistStore();
  return stored;
}

function findRecordByReply(externalId, replyTo) {
  if (!replyTo) return null;
  // v1.2: id primeiro (índice direto); fallback preview, da mais recente
  // para trás (antes era a PRIMEIRA com o mesmo texto — duplicados erravam).
  if (replyTo.id) {
    const byId = index.get(String(replyTo.id));
    if (byId) return byId;
  }
  const list = messagesByChat.get(externalId) ?? [];
  const found = [...list].reverse().find((m) => m.text === replyTo.text && m.authorName === replyTo.author);
  return found ? index.get(found.id) : null;
}

function scheduleConnect(delay, { clearSession = false } = {}) {
  if (shuttingDown) return;
  if (reconnectTimer) clearTimeout(reconnectTimer);
  reconnectTimer = setTimeout(async () => {
    reconnectTimer = null;
    if (shuttingDown) return;
    if (clearSession) {
      await rm(SESSION_DIR, { recursive: true, force: true }).catch(() => {});
      if (shuttingDown) return;
    }
    void connect().catch(() => {});
  }, delay);
  reconnectTimer.unref?.();
}

/**
 * Todos os grupos em que a conta participa (mesmo sem histórico no
 * dispositivo): garante que aparecem em "New Message" com o assunto certo.
 * Entram no store como chats com ts 0 (sem atividade) => fora do Inbox.
 */
async function refreshParticipatingGroups() {
  const current = sock;
  if (!current?.groupFetchAllParticipating) return;
  try {
    const fetched = await current.groupFetchAllParticipating();
    if (sock !== current) return;
    let notifyJid = "";
    let anyChanged = false;
    for (const [jid, group] of Object.entries(fetched ?? {})) {
      if (!jid || jid === "status@broadcast") continue;
      // Metadados completos (participantes/descrição) alimentam os membros
      // do grupo e o autor das mensagens na app.
      const meta = ingestGroupMetadata(group ? { ...group, id: group.id ?? jid } : { id: jid });
      const prev = chats.get(jid);
      const subject = meta?.subject ?? "";
      let changed = meta?.changed ?? false;
      if (!prev) {
        rememberChat(jid, { title: subject || fallbackTitle(jid) });
        subscribePresence(jid);
        changed = true;
      } else if (subject && prev.title !== subject) {
        rememberChat(jid, { title: subject });
        subscribePresence(jid);
        changed = true;
      }
      if (changed) {
        anyChanged = true;
        if (!notifyJid) notifyJid = jid;
      }
    }
    if (anyChanged) {
      persistStore();
      broadcastConversationChanged(notifyJid);
    }
  } catch { /* best-effort */ }
}

/** Resolve em segundo plano aliases LID->PN de chats/contactos já guardados. */
async function resolveKnownLidAliases() {
  const lids = new Set();
  for (const jid of chats.keys()) {
    const bare = bareJid(jid);
    if (isLidJid(bare) && !lidToPn.has(bare)) lids.add(bare);
  }
  for (const jid of contacts.keys()) {
    const bare = bareJid(jid);
    if (isLidJid(bare) && !lidToPn.has(bare)) lids.add(bare);
  }
  let changed = "";
  for (const lid of lids) {
    const pn = await resolveLidAlias(lid);
    if (pn && !changed) changed = pn;
  }
  if (changed) broadcastConversationChanged(changed);
}

async function connect() {
  if (shuttingDown) return;
  const baileys = await import("@whiskeysockets/baileys");
  if (shuttingDown) return;
  waProto = baileys.proto ?? null;
  const makeWASocket = baileys.default;
  const { useMultiFileAuthState, DisconnectReason, fetchLatestBaileysVersion } = baileys;
  const QRCode = (await import("qrcode")).default;
  const pino = (await import("pino")).default;

  const { state, saveCreds } = await useMultiFileAuthState(SESSION_DIR);
  // Sessões antigas sem contactos guardados: preparar snapshot de app-state
  // (apaga apenas as versões; ver resetAppStateVersionsForContactsBootstrap).
  const needsContactsBootstrap = resetAppStateVersionsForContactsBootstrap();
  const { version } = await fetchLatestBaileysVersion().catch(() => ({ version: undefined }));
  sock = makeWASocket({
    auth: state,
    version,
    // Identidade mostrada em WhatsApp → Dispositivos ligados (o default do
    // Baileys aparece como "Chrome Mac"). Só muda ao religar (novo pairing).
    browser: ["Strawberry", "Desktop", "1.0"],
    logger: pino({ level: "fatal" }),
    printQRInTerminal: false,
    // Sem isto, reconectar com sessão existente não volta a emitir
    // chats.upsert nem o histórico — a bridge ficava com 0 conversas.
    syncFullHistory: true,
  });
  presenceSubscribed.clear();

  sock.ev.on("creds.update", saveCreds);

  sock.ev.on("connection.update", async ({ connection, qr, lastDisconnect }) => {
    if (qr) {
      qrDataUrl = await QRCode.toDataURL(qr).catch(() => qr);
      setAuth("waiting_qr", "Lê o QR com WhatsApp → Definições → Dispositivos ligados");
    }
    if (connection === "open") {
      qrDataUrl = null;
      setAuth("logged_in");
      // Agora há nome do perfil próprio e contactos: repara nomes/anexos
      // antigos e avisa a app para re-sincronizar as conversas abertas.
      repairStoredHistory({ notify: true });
      // Renovar subscrições de presença (typing remoto) a cada ligação.
      for (const jid of chats.keys()) subscribePresence(jid);
      // Todos os grupos participantes (para "New Message"), mesmo quando já
      // há chats em memória; e aliases LID->PN para nomes/dedupe de contactos.
      void refreshParticipatingGroups();
      void resolveKnownLidAliases();
      if (needsContactsBootstrap) void resyncContactsFromAppState();
    }
    if (connection === "close") {
      const statusCode = lastDisconnect?.error?.output?.statusCode;
      const loggedOut = statusCode === DisconnectReason.loggedOut;
      if (loggedOut || logoutRequested) {
        setAuth("logged_out", "Sessão terminada no WhatsApp");
        // Sem isto a bridge fica presa: as credenciais terminadas voltam a
        // dar 401 a cada arranque e nunca surge um QR novo. Apaga a sessão
        // local e reconecta — o socket novo entra em pairing (QR).
        scheduleConnect(800, { clearSession: true });
      } else {
        setAuth("error", `Ligação caiu (${statusCode ?? "?"}); a reconectar…`);
        scheduleConnect(3000);
      }
    }
  });

  sock.ev.on("chats.upsert", (list) => {
    let firstNew = "";
    for (const chat of list ?? []) {
      if (!chat.id || chat.id === "status@broadcast") continue;
      // LID com alias conhecido entra logo no chat PN canónico.
      const jid = canonicalDmJid(chat.id);
      const isNew = !chats.has(jid);
      rememberChat(jid, {
        ...(chat.name || chat.subject ? { title: chat.name ?? chat.subject } : {}),
        ...(typeof chat.unreadCount === "number" ? { unread: chat.unreadCount } : {}),
        ...(chat.conversationArchived != null ? { archived: !!chat.conversationArchived } : {}),
      });
      subscribePresence(jid);
      if (isNew && !firstNew) firstNew = jid;
    }
    if (firstNew) broadcastConversationChanged(firstNew);
  });

  sock.ev.on("chats.update", (list) => {
    for (const chat of list ?? []) {
      if (!chat.id) continue;
      const jid = canonicalDmJid(chat.id);
      rememberChat(jid, {
        ...(chat.name || chat.subject ? { title: chat.name ?? chat.subject } : {}),
        ...(typeof chat.unreadCount === "number" ? { unread: chat.unreadCount } : {}),
        ...(chat.conversationArchived != null ? { archived: !!chat.conversationArchived } : {}),
      });
      subscribePresence(jid);
    }
  });

  // Contactos (agenda/notify) e aliases LID<->PN: alimentam "New Message"
  // sem criar chats; um nome novo/alterado pede um sync à app.
  sock.ev.on("contacts.upsert", (list) => {
    const changed = rememberContacts(list);
    if (changed) broadcastConversationChanged(changed);
  });

  sock.ev.on("contacts.update", (list) => {
    const changed = rememberContacts(list);
    if (changed) broadcastConversationChanged(changed);
  });

  sock.ev.on("lid-mapping.update", (mapping) => {
    const pairs = Array.isArray(mapping) ? mapping : [mapping];
    let changed = "";
    for (const pair of pairs) {
      if (pair?.lid && pair?.pn && registerLidAlias(pair.lid, pair.pn)) changed = bareJid(pair.pn);
    }
    if (changed) {
      persistStore();
      broadcastConversationChanged(changed);
    }
  });

  // Histórico completo: ao (re)conectar, chats e mensagens antigas chegam
  // aqui em vez de chats.upsert/messages.upsert. Aplicar em silêncio e sem
  // inflar não-lidas (fromHistory) — a app busca via REST no login.updated.
  sock.ev.on(
    "messaging-history.set",
    ({ chats: histChats, messages: histMsgs, contacts: histContacts, lidPnMappings }) => {
      for (const pair of lidPnMappings ?? []) {
        if (pair?.lid && pair?.pn) registerLidAlias(pair.lid, pair.pn);
      }
      rememberContacts(histContacts);
      for (const chat of histChats ?? []) {
        if (!chat.id || chat.id === "status@broadcast") continue;
        const jid = canonicalDmJid(chat.id);
        rememberChat(jid, {
          ...(chat.name || chat.subject ? { title: chat.name ?? chat.subject } : {}),
          ...(typeof chat.unreadCount === "number" ? { unread: chat.unreadCount } : {}),
          ...(chat.conversationArchived != null ? { archived: !!chat.conversationArchived } : {}),
        });
        subscribePresence(jid);
      }
      const sorted = [...(histMsgs ?? [])].sort(
        (a, b) => Number(a.messageTimestamp ?? 0) - Number(b.messageTimestamp ?? 0),
      );
      for (const raw of sorted) {
        const chatJid = canonicalDmJid(raw.key?.remoteJid ?? "");
        const norm = normalizeBaileysMessage(raw, {
          myJid: currentMyJid(),
          chatTitle: titleForChat(chatJid),
          selfName: ownDisplayName(),
          resolveRemoteJid: canonicalDmJid,
          resolveAuthorJid: canonicalGroupAuthor,
          authorNameFor: authorNameForJid,
        });
        if (norm) applyNormalized(norm, { silent: true, fromHistory: true });
      }
    },
  );

  sock.ev.on("messages.upsert", ({ messages, type }) => {
    for (const raw of messages) {
      subscribePresence(raw.key?.remoteJid);
      const reaction = reactionOf(raw);
      if (reaction?.targetId) {
        const chatJid = canonicalDmJid(raw.key.remoteJid);
        const targetId = `${chatJid}:${reaction.targetId}`;
        const record = index.get(targetId);
        const list = messagesByChat.get(chatJid) ?? [];
        const at = list.findIndex((m) => m.id === targetId);
        if (record && at >= 0) {
          const msg = { ...list[at], reactions: [reaction.emoji] };
          list[at] = msg;
          messagesByChat.set(chatJid, list);
          broadcast({ type: "message.updated", conversationId: msg.conversationId, message: msg });
        }
        continue;
      }
      const chatJid = canonicalDmJid(raw.key?.remoteJid ?? "");
      if (isGroupJid(chatJid)) ensureGroupMetadata(chatJid);
      const norm = normalizeBaileysMessage(raw, {
        myJid: currentMyJid(),
        chatTitle: titleForChat(chatJid),
        selfName: ownDisplayName(),
        resolveRemoteJid: canonicalDmJid,
        resolveAuthorJid: canonicalGroupAuthor,
        authorNameFor: authorNameForJid,
      });
      if (!norm) continue;
      if (norm.editedOfId) {
        const list = messagesByChat.get(norm.externalId) ?? [];
        const at = list.findIndex((m) => m.id === norm.editedOfId);
        if (at >= 0) {
          const msg = { ...list[at], text: norm.message.text, edited: true };
          list[at] = msg;
          messagesByChat.set(norm.externalId, list);
          broadcast({ type: "message.updated", conversationId: msg.conversationId, message: msg });
          continue;
        }
      }
      if (type === "append") {
        applyNormalized(norm, { silent: true });
      } else {
        applyNormalized(norm);
      }
    }
  });

  sock.ev.on("messages.update", (updates) => {
    for (const { key, update } of updates) {
      if (!key?.id || !key.remoteJid) continue;
      const chatJid = canonicalDmJid(key.remoteJid);
      const id = `${chatJid}:${key.id}`;
      const list = messagesByChat.get(chatJid) ?? [];
      const at = list.findIndex((m) => m.id === id);
      if (at < 0 || update.status == null) continue;
      const msg = { ...list[at], status: mapStatus(update.status) };
      list[at] = msg;
      messagesByChat.set(chatJid, list);
      broadcast({ type: "message.updated", conversationId: msg.conversationId, message: msg });
    }
  });

  sock.ev.on("presence.update", (update) => {
    const convJid = canonicalDmJid(update?.id ?? "");
    const isGroup = isGroupJid(bareJid(convJid));
    for (const t of presenceTypingOf(update)) {
      const convId = canonicalDmJid(t.externalId);
      // Em grupos a app precisa de saber QUEM escreve: id canónico do membro
      // (o mesmo de Conversation.members[].id) + nome conhecido.
      const authorId = t.authorId ? (isGroup ? canonicalGroupAuthor(t.authorId) : t.authorId) : "";
      const authorName = authorId ? authorNameForJid(authorId) : "";
      broadcast({
        type: "typing",
        conversationId: `${PROVIDER_ID}:${convId}`,
        typing: t.typing,
        ...(authorId ? { authorId } : {}),
        ...(authorName ? { authorName } : {}),
      });
    }
  });

  const applyGroupUpdate = (group) => {
    if (!group?.id || group.id === "status@broadcast") return "";
    const jid = bareJid(group.id);
    const meta = ingestGroupMetadata({ ...group, id: jid });
    const prev = chats.get(jid);
    const subject = meta?.subject ?? "";
    let changed = meta?.changed ?? false;
    if (!prev) {
      rememberChat(jid, { title: subject || fallbackTitle(jid) });
      subscribePresence(jid);
      changed = true;
    } else if (subject && prev.title !== subject) {
      rememberChat(jid, { title: subject });
      subscribePresence(jid);
      changed = true;
    }
    if (changed) persistStore();
    return changed ? jid : "";
  };
  const onGroupsChange = (updates) => {
    let firstChanged = "";
    for (const group of updates ?? []) {
      const changed = applyGroupUpdate(group);
      if (changed && !firstChanged) firstChanged = changed;
    }
    if (firstChanged) broadcastConversationChanged(firstChanged);
  };
  sock.ev.on("groups.update", onGroupsChange);
  sock.ev.on("groups.upsert", onGroupsChange);
}

function requireSock() {
  if (!sock || authState.state !== "logged_in") {
    throw new BridgeError("WhatsApp não está ligado. Liga a conta na app (QR).", 409);
  }
  return sock;
}

// voiceNotes: o handler de envio aceita kind="voice" — ogg/opus vai direto
// como push-to-talk; webm/opus do MediaRecorder (e outros formatos) tentam
// transcodificar para ogg/opus via ffmpeg quando ele existe no PATH; sem
// ffmpeg, ou se a transcodificação falhar, a nota cai para áudio normal
// tocável (ptt:false) em vez de falhar o envio. A lista servida soma a
// capability à de normalize.mjs (com dedupe caso ela já lá esteja).
const SERVER_CAPABILITIES = CAPABILITIES.includes("voiceNotes")
  ? [...CAPABILITIES]
  : [...CAPABILITIES, "voiceNotes"];

let ffmpegCache = null; // null = ainda não sondado; boolean depois da 1.ª sonda
function ffmpegAvailable() {
  if (ffmpegCache !== null) return ffmpegCache;
  try {
    const r = spawnSync("ffmpeg", ["-version"], {
      encoding: "utf8",
      timeout: 5_000,
      windowsHide: true,
      maxBuffer: 64 * 1024,
    });
    ffmpegCache = !r.error && r.status === 0;
  } catch {
    ffmpegCache = false;
  }
  return ffmpegCache;
}

const FFMPEG_TIMEOUT_MS = 30_000;

/** Transcodifica áudio (ex.: webm/opus) para ogg/opus. Buffer ou null — nunca lança. */
async function transcodeVoiceToOggOpus(buffer, mime = "") {
  if (!ffmpegAvailable()) return null;
  const ext = /webm/i.test(mime)
    ? "webm"
    : /mp4|m4a|aac/i.test(mime)
      ? "m4a"
      : /wav/i.test(mime)
        ? "wav"
        : /ogg/i.test(mime)
          ? "ogg"
          : "bin";
  const stamp = `strawberry-voice-${randomUUID()}`;
  const inPath = path.join(tmpdir(), `${stamp}-in.${ext}`);
  const outPath = path.join(tmpdir(), `${stamp}-out.ogg`);
  try {
    writeFileSync(inPath, buffer);
    return await new Promise((resolve) => {
      let settled = false;
      const done = (value) => {
        if (!settled) {
          settled = true;
          resolve(value);
        }
      };
      let child;
      try {
        child = spawn(
          "ffmpeg",
          ["-y", "-i", inPath, "-vn", "-c:a", "libopus", "-b:a", "32k", "-application", "voip", outPath],
          { windowsHide: true, stdio: ["ignore", "ignore", "pipe"] },
        );
      } catch {
        return done(null);
      }
      let stderr = "";
      child.stderr?.on("data", (c) => {
        stderr = `${stderr}${c}`.slice(-2048);
      });
      const timer = setTimeout(() => {
        try {
          child.kill("SIGKILL");
        } catch { /* noop */ }
        console.error(`[whatsapp] voice: ffmpeg excedeu ${FFMPEG_TIMEOUT_MS}ms — a desistir da transcodificação`);
        done(null);
      }, FFMPEG_TIMEOUT_MS);
      child.on("error", () => {
        clearTimeout(timer);
        done(null);
      });
      child.on("close", (code) => {
        clearTimeout(timer);
        if (code !== 0) {
          console.error(`[whatsapp] voice: ffmpeg falhou (código ${code}): ${stderr.trim().split("\n").pop() ?? ""}`);
          return done(null);
        }
        try {
          const out = readFileSync(outPath);
          done(out.length ? out : null);
        } catch {
          done(null);
        }
      });
    });
  } catch {
    return null;
  } finally {
    await rm(inPath, { force: true }).catch(() => {});
    await rm(outPath, { force: true }).catch(() => {});
  }
}

const server = createBridgeServer({
  port: PORT,
  capabilities: SERVER_CAPABILITIES,
  onListen: () => {
    console.log(`[whatsapp] bridge em http://127.0.0.1:${PORT} (sessão: ${SESSION_DIR})`);
  },
  onShutdown: (reason) => {
    shuttingDown = true;
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
    if (persistTimer) {
      clearTimeout(persistTimer);
      persistTimer = null;
    }
    persistStoreNow();
    const current = sock;
    sock = null;
    try { current?.ev?.removeAllListeners?.(); } catch { /* noop */ }
    try { current?.end?.(undefined); } catch { /* noop */ }
    try { current?.ws?.close?.(); } catch { /* noop */ }
    console.error(`[whatsapp] bridge a terminar (${reason})`);
  },
  handlers: {
    auth: {
      status: async () => {
        if (authState.state !== "logged_in") return authState;
        const user = sock?.user;
        const label = user?.name || (user?.id ? String(user.id).split(":")[0].split("@")[0] : "");
        return label ? { ...authState, accountLabel: label } : authState;
      },
      qr: async () => qrDataUrl,
      cookie: async () => {
        throw new BridgeError("O WhatsApp usa QR, não cookies. Usa o fluxo QR.", 400);
      },
      logout: async () => {
        logoutRequested = true;
        try {
          await sock?.logout();
        } catch {
          /* a limpeza abaixo é a fonte de verdade */
        }
        sock = null;
        await rm(SESSION_DIR, { recursive: true, force: true }).catch(() => {});
        chats.clear();
        messagesByChat.clear();
        index.clear();
        contacts.clear();
        lidToPn.clear();
        pnToLid.clear();
        groups.clear();
        groupFetchPending.clear();
        groupFetchTriedAt.clear();
        mediaRaw.clear();
        mediaInflight.clear();
        mediaFailedAt.clear();
        avatarUrls.clear();
        avatarCheckedAt.clear();
        avatarTried.clear();
        avatarQueue.length = 0;
        avatarQueued.clear();
        qrDataUrl = null;
        logoutRequested = false;
        setAuth("logged_out", "Sessão local apagada");
        return authState;
      },
    },
    conversations: async () => {
      if (authState.state !== "logged_in") return [];
      // Resolve LID->PN em falta (mapeamento local do Baileys) para títulos e
      // dedupe entre chats LID e contactos PN da mesma pessoa.
      const pendingLids = new Set();
      for (const jid of chats.keys()) {
        const bare = bareJid(jid);
        if (isLidJid(bare) && !lidToPn.has(bare)) pendingLids.add(bare);
      }
      for (const jid of contacts.keys()) {
        const bare = bareJid(jid);
        if (isLidJid(bare) && !lidToPn.has(bare)) pendingLids.add(bare);
      }
      for (const lid of [...pendingLids].slice(0, 50)) await resolveLidAlias(lid);
      // Garante que nenhum chat LID com alias conhecido fica duplicado face
      // ao chat PN (ex.: alias descoberto por outra via/evento).
      if (migrateKnownLidChats()) persistStore();

      const entries = [];
      const covered = new Set(); // jids/aliases já representados por chats reais
      const seen = new Set();
      const pendingGroupFetches = []; // grupos sem metadados (pedido em background)
      const markCovered = (jid) => {
        const bare = bareJid(jid);
        if (!bare) return;
        seen.add(bare);
        covered.add(bare);
        if (isLidJid(bare)) {
          const pn = lidToPn.get(bare);
          if (pn) covered.add(pn);
        } else if (isPnJid(bare)) {
          const lid = pnToLid.get(bare);
          if (lid) covered.add(lid);
        }
      };
      for (const [jid, chat] of chats) {
        // Atividade real = maior `ts` das mensagens conhecidas; `chat.ts`
        // pode estar inflacionado por importações antigas (ou ser 0 quando
        // ainda não há mensagens). Sem mensagens, vale o que o chat tiver.
        let latestTs = 0;
        for (const m of messagesByChat.get(jid) ?? []) {
          if (typeof m.ts === "number" && Number.isFinite(m.ts) && m.ts > latestTs) latestTs = m.ts;
        }
        // Foto de perfil em segundo plano (TTL); quando chega, conversation.updated
        // faz a app ressincronizar e buscar o /media/<id> via getMedia.
        enqueueAvatar(jid);
        const avatarUrl = avatarUrlFor(jid);
        // Grupos: membros e descrição para a app mostrar quem envia cada
        // mensagem e a lista de membros nos detalhes da conversa.
        const isGroup = isGroupJid(jid);
        const members = isGroup ? groupMembersFor(jid) : [];
        const description = isGroup ? (groups.get(bareJid(jid))?.description ?? "").trim() : "";
        if (isGroup && !(groups.get(bareJid(jid))?.participants?.length)) {
          pendingGroupFetches.push(jid);
        }
        entries.push(
          buildConversation({
            providerId: PROVIDER_ID,
            externalId: jid,
            platformId: "whatsapp",
            platformName: PLATFORM_NAME,
            title: wellFormed(conversationTitle(jid, chat.title, contactNameFor(jid))),
            kind: isGroup ? "group" : "dm",
            unread: chat.unread || 0,
            archived: !!chat.archived,
            ts: latestTs || chat.ts || 0,
            preview: wellFormed(chat.preview),
            ...(avatarUrl ? { avatarUrl } : {}),
            ...(members.length ? { members } : {}),
            ...(description ? { description } : {}),
            encryptionNote: "E2EE WhatsApp",
          }),
        );
        markCovered(jid);
      }
      // Poucos pedidos por chamada: os restantes ficam para o próximo sync.
      for (const jid of pendingGroupFetches.slice(0, 3)) ensureGroupMetadata(jid);
      // Contactos conhecidos (agenda/notify) sem conversa no histórico:
      // placeholders com ts 0 e sem não-lidas — aparecem em "New Message"
      // para iniciar conversa, mas ficam fora do Inbox (que só mostra chats
      // com atividade recente).
      const listedContacts = new Set();
      for (const [jid, name] of contacts) {
        const bare = bareJid(jid);
        if (!name || !bare || covered.has(bare)) continue;
        const pn = isPnJid(bare) ? bare : lidToPn.get(bare) ?? "";
        const lid = isLidJid(bare) ? bare : pnToLid.get(bare) ?? "";
        if ((pn && covered.has(pn)) || (lid && covered.has(lid))) continue;
        const canonical = pn || lid || bare;
        if (listedContacts.has(canonical) || seen.has(canonical)) continue;
        listedContacts.add(canonical);
        enqueueAvatar(canonical);
        const contactAvatar = avatarUrlFor(canonical);
        entries.push(
          buildConversation({
            providerId: PROVIDER_ID,
            externalId: canonical,
            platformId: "whatsapp",
            platformName: PLATFORM_NAME,
            title: wellFormed(conversationTitle(canonical, "", name)),
            kind: "dm",
            unread: 0,
            archived: false,
            ts: 0,
            preview: "",
            ...(contactAvatar ? { avatarUrl: contactAvatar } : {}),
            encryptionNote: "E2EE WhatsApp",
          }),
        );
      }
      return entries.sort((a, b) => b.sortKey - a.sortKey);
    },
    messages: async (externalId) => {
      // Se algum pedido ainda usar o id LID antigo de um chat já migrado,
      // serve as mensagens do chat PN canónico.
      const bareExternal = bareJid(externalId);
      const migratedId = isLidJid(bareExternal) ? lidToPn.get(bareExternal) : "";
      if (migratedId && messagesByChat.has(migratedId) && !messagesByChat.has(externalId)) {
        externalId = migratedId;
      }
      const list = messagesByChat.get(externalId) ?? [];
      if (!isGroupJid(externalId)) return list;
      // Alias LID->PN podem ter sido resolvidos depois de a mensagem chegar:
      // o authorId segue o mesmo id canónico dos membros do grupo.
      return list.map((m) => {
        if (!m.authorId) return m;
        const authorId = canonicalGroupAuthor(m.authorId);
        return authorId && authorId !== m.authorId ? { ...m, authorId } : m;
      });
    },
    // Media: primeiros avatares (avatar-<hash>-<hash>), depois anexos de
    // mensagens (att-<id>, cache em disco ou download lazy do WhatsApp).
    getMedia: async (id) => {
      const mediaId = String(id ?? "");
      if (!mediaId) return null;
      return readAvatarMedia(mediaId) ?? (await downloadAttachment(mediaId));
    },
    send: async ({ conversationId, text, replyTo, attachments }) => {
      const s = requireSock();
      const record = findRecordByReply(conversationId, replyTo);
      const quoteOpts = record?.rawMessage ? { quoted: record.rawMessage } : undefined;
      const sendOne = async (content, opts) => {
        const sent = await s.sendMessage(conversationId, content, opts);
        const norm = normalizeBaileysMessage(
          { key: sent.key, message: sent.message, messageTimestamp: sent.messageTimestamp },
          {
            myJid: currentMyJid(),
            chatTitle: titleForChat(conversationId),
            selfName: ownDisplayName(),
            resolveRemoteJid: canonicalDmJid,
            resolveAuthorJid: canonicalGroupAuthor,
            authorNameFor: authorNameForJid,
          },
        );
        if (!norm) throw new BridgeError("O WhatsApp não devolveu a mensagem enviada.", 502);
        return applyNormalized(norm, { silent: true });
      };
      // Bridge v1.2: anexos com bytes (dataBase64). Legenda (text) vai só na
      // primeira media; sem anexos, comportamento de texto puro mantém-se.
      if (attachments?.length) {
        let stored = null;
        for (const [i, att] of attachments.entries()) {
          if (!att.dataBase64) {
            throw new BridgeError(`Anexo "${att.name}" sem bytes para enviar.`, 501);
          }
          const buffer = Buffer.from(att.dataBase64, "base64");
          const mime = att.mimeType || "application/octet-stream";
          const caption = i === 0 && text ? { caption: text } : {};
          const opts = i === 0 ? quoteOpts : undefined;
          if (
            att.kind === "sticker" &&
            mime === "image/webp" &&
            Number(att.width) === 512 &&
            Number(att.height) === 512
          ) {
            // Sticker nativo do WhatsApp (Baileys): só webp quadrado 512×512
            // (o formato que a própria biblioteca/app normaliza); os outros
            // stickers da biblioteca caem para imagem/vídeo por mime abaixo.
            stored = await sendOne({ sticker: buffer }, opts);
          } else if (att.kind === "image" || mime.startsWith("image/")) {
            stored = await sendOne({ image: buffer, ...caption }, opts);
          } else if (att.kind === "voice" || att.kind === "audio" || mime.startsWith("audio/")) {
            // Nota de voz (kind="voice"): o push-to-talk do WhatsApp exige
            // ogg/opus. ogg/opus nativo vai direto; webm/opus do
            // MediaRecorder e outros formatos tentam transcodificar via
            // ffmpeg; sem ffmpeg ou em caso de falha, a nota sai como áudio
            // normal tocável (ptt:false) — nunca PTT com formato errado.
            // kind="audio" mantém-se áudio normal, sem transcodificar.
            let audioBuffer = buffer;
            let audioMime = mime;
            let ptt = false;
            if (att.kind === "voice") {
              if (/ogg/i.test(mime) && /opus/i.test(mime)) {
                ptt = true;
                console.error(`[whatsapp] voice: push-to-talk nativo (${mime})`);
              } else {
                const transcoded = await transcodeVoiceToOggOpus(buffer, mime);
                if (transcoded?.length) {
                  audioBuffer = transcoded;
                  audioMime = "audio/ogg; codecs=opus";
                  ptt = true;
                  console.error(`[whatsapp] voice: ${mime} transcodificado para ogg/opus via ffmpeg — push-to-talk`);
                } else {
                  console.error(`[whatsapp] voice: sem ffmpeg ou transcodificação falhou para ${mime} — a enviar como áudio normal (ptt:false)`);
                }
              }
            }
            stored = await sendOne(
              {
                audio: audioBuffer,
                mimetype: audioMime,
                ptt,
                ...(att.durationMs ? { seconds: Math.round(att.durationMs / 1000) } : {}),
              },
              opts,
            );
          } else if (mime.startsWith("video/")) {
            stored = await sendOne({ video: buffer, ...caption }, opts);
          } else {
            stored = await sendOne(
              { document: buffer, mimetype: mime, fileName: att.name, ...caption },
              opts,
            );
          }
        }
        return stored;
      }
      return sendOne({ text: text ?? "" }, quoteOpts);
    },
    edit: async ({ messageId, text }) => {
      const s = requireSock();
      const record = index.get(messageId);
      if (!record) throw new BridgeError("Mensagem fora da sessão atual; impossível editar.", 404);
      await s.sendMessage(record.waKey.remoteJid, { text, edit: record.waKey });
    },
    react: async ({ messageId, reaction }) => {
      const s = requireSock();
      const record = index.get(messageId);
      if (!record) throw new BridgeError("Mensagem fora da sessão atual; impossível reagir.", 404);
      await s.sendMessage(record.waKey.remoteJid, {
        react: { text: reaction ?? "", key: record.waKey },
      });
    },
    delete: async ({ messageId }) => {
      const s = requireSock();
      const record = index.get(messageId);
      if (!record) throw new BridgeError("Mensagem fora da sessão atual; impossível apagar.", 404);
      await s.sendMessage(record.waKey.remoteJid, { delete: record.waKey });
    },
    // Bridge v1.4: confirmação de leitura de saída. Baileys 7.x:
    // readMessages(keys: WAMessageKey[]) agrega as keys por chat/participante
    // (grupos incluídos) e respeita as definições de privacidade do
    // utilizador (read vs read-self). As keys vêm do índice — remoteJid e
    // participant já corretos; ids fora da sessão são ignorados em silêncio
    // (a app chama fire-and-forget).
    read: async ({ messageIds }) => {
      const s = requireSock();
      const keys = (Array.isArray(messageIds) ? messageIds : [])
        .map((id) => index.get(String(id))?.waKey)
        .filter(Boolean);
      if (keys.length) await s.readMessages(keys);
    },
    // Bridge v1.2: typing de saída. Baileys `sendPresenceUpdate`:
    // "composing" começa o indicador, "paused" para-o (o indicador
    // upstream expira em ~10s; a app refresca/parar explicitamente).
    // Fire-and-forget por contrato: falha só é registada, nunca
    // transforma escrever numa ação que falha (a app engole de qualquer
    // forma). `conversationId` aqui é o externo (o JID).
    typing: async ({ conversationId, typing }) => {
      const s = requireSock();
      if (!conversationId) return;
      try {
        await s.sendPresenceUpdate(typing ? "composing" : "paused", conversationId);
      } catch (err) {
        console.error("[whatsapp] sendPresenceUpdate falhou:", err?.message ?? err);
      }
    },
  },
});

broadcast = server.broadcast ?? (() => {});
void server.listen();
// A ligação ao WhatsApp arranca já (não no onListen): em modo stdio (M2) o
// harness nunca chama onListen, e sem connect() nunca havia QR nem sessão.
if (!OFFLINE) void connect().catch((error) => setAuth("error", `Falha ao ligar: ${error.message}`));
