// Teste WhatsApp: normalização Baileys (fixtures) + boot offline da bridge.
// Correr: node test.mjs   (não liga ao WhatsApp nem precisa de QR)
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

const {
  normalizeBaileysMessage,
  extractContent,
  attachmentOf,
  reactionOf,
  mapStatus,
  isGroupJid,
  presenceTypingOf,
  CAPABILITIES,
  bareJid,
  contactDisplayName,
  conversationTitle,
  isFallbackTitle,
  isLidJid,
  isPnJid,
  aliasedName,
  memberAliases,
  resolveMemberIdentity,
  isPlaceholderAuthorName,
  extractEditedContent,
  lookupStatusOf,
  placeholderAttachmentOf,
} = await import("./normalize.mjs");
const {
  initialsOf,
  sniffImageMime,
  avatarHash,
  buildConversation,
  buildMessage,
  formatAttachmentMeta,
  kindFromMime,
  normalizeAttachment,
} = await import("./common/normalize.mjs");

const ME = "351910000000@s.whatsapp.net";
const ANA = "351920000000@s.whatsapp.net";
const GROUP = "120207000000000000@g.us";
const ts = 1_700_000_000;

// 1. DM recebida (Ana)
const dm = normalizeBaileysMessage(
  {
    key: { remoteJid: ANA, fromMe: false, id: "W1" },
    pushName: "Ana Martins",
    messageTimestamp: ts,
    message: { conversation: "Olá, viste o desenho?" },
  },
  { myJid: ME },
);
assert.equal(dm.externalId, ANA);
assert.equal(dm.message.side, "in");
assert.equal(dm.message.authorName, "Ana Martins");
assert.equal(dm.message.conversationId, `com.strawberry.whatsapp:${ANA}`);

// 2. Grupo: participante identificado, kind group via jid
assert.equal(isGroupJid(GROUP), true);
const grp = normalizeBaileysMessage(
  {
    key: { remoteJid: GROUP, fromMe: false, id: "W2", participant: ANA },
    pushName: "Ana Martins",
    messageTimestamp: ts + 60,
    message: { extendedTextMessage: { text: "reunião às 15h", contextInfo: { stanzaId: "W1" } } },
  },
  { myJid: ME },
);
assert.equal(grp.message.text, "reunião às 15h");
assert.equal(grp.replyWaId, "W1");
assert.equal(grp.message.authorName, "Ana Martins");
assert.equal(grp.message.authorId, ANA);

// 2b. Grupo sem pushName: nunca usar o título do grupo como nome do autor;
// cai para o nome resolvido (authorNameFor) ou para o número do participante.
const grpNoPush = normalizeBaileysMessage(
  {
    key: { remoteJid: GROUP, fromMe: false, id: "W2b", participant: ANA },
    messageTimestamp: ts + 90,
    message: { conversation: "sem push" },
  },
  { myJid: ME, chatTitle: "Grupo WhatsApp" },
);
assert.equal(grpNoPush.message.authorName, "+351920000000");
const grpSubject = normalizeBaileysMessage(
  {
    key: { remoteJid: GROUP, fromMe: false, id: "W2c", participant: ANA },
    messageTimestamp: ts + 100,
    message: { conversation: "com assunto" },
  },
  { myJid: ME, chatTitle: "Team4Food25" },
);
assert.equal(grpSubject.message.authorName, "+351920000000");
assert.equal(grpSubject.message.authorId, ANA);
assert.equal(grpSubject.message.authorName === "Team4Food25", false);

// 2c. Grupo com LID: resolveAuthorJid + authorNameFor alinham o autor com
// os membros do grupo (authorId = id do membro).
const LID = "90508164620523@lid";
const grpResolved = normalizeBaileysMessage(
  {
    key: { remoteJid: GROUP, fromMe: false, id: "W2d", participant: `${LID.split("@")[0]}:4@lid` },
    messageTimestamp: ts + 110,
    message: { conversation: "com nome resolvido" },
  },
  {
    myJid: ME,
    chatTitle: "Team4Food25",
    resolveAuthorJid: (jid) => (isLidJid(jid) ? ANA : bareJid(jid)),
    authorNameFor: () => "Ana Martins",
  },
);
assert.equal(grpResolved.message.authorId, ANA);
assert.equal(grpResolved.message.authorName, "Ana Martins");

// 2d. Mensagem enviada por mim num grupo: authorId = meu jid canónico.
const grpMe = normalizeBaileysMessage(
  {
    key: { remoteJid: GROUP, fromMe: true, id: "W2e", participant: ME },
    messageTimestamp: ts + 120,
    message: { conversation: "minha" },
  },
  { myJid: ME, chatTitle: "Team4Food25" },
);
assert.equal(grpMe.message.side, "out");
assert.equal(grpMe.message.authorId, ME);

// 2d-bis. Nome próprio vem do perfil (selfName) ou de "Eu" — nunca o nome
// inventado "Marina Silva" que ficou persistido em históricos antigos.
const grpMeNamed = normalizeBaileysMessage(
  {
    key: { remoteJid: GROUP, fromMe: true, id: "W2f", participant: ME },
    messageTimestamp: ts + 125,
    message: { conversation: "minha com nome" },
  },
  { myJid: ME, chatTitle: "Team4Food25", selfName: "Sérgio Gabriel" },
);
assert.equal(grpMeNamed.message.authorName, "Sérgio Gabriel");
assert.equal(grpMe.message.authorName, "Eu");
assert.notEqual(grpMe.message.authorName, "Marina Silva");

// 2d-ter. Sem participante identificado num grupo, nunca atribuir o nome do
// grupo como autor.
const grpUnknownSender = normalizeBaileysMessage(
  {
    key: { remoteJid: GROUP, fromMe: false, id: "W2g" },
    messageTimestamp: ts + 130,
    message: { conversation: "anónimo" },
  },
  { myJid: ME, chatTitle: "Grupo WhatsApp" },
);
assert.notEqual(grpUnknownSender.message.authorName, "Grupo WhatsApp");

// 2e. common/normalize: buildConversation/buildMessage preservam campos de grupo.
const MEMBERS = [
  { id: ANA, name: "Ana Martins", initials: "AM", tone: "peach", role: "member" },
  { id: ME, name: "Eu", initials: "E", tone: "sky", role: "owner", isSelf: true },
];
const convGroup = buildConversation({
  providerId: "com.strawberry.whatsapp",
  externalId: GROUP,
  platformId: "whatsapp",
  platformName: "WhatsApp",
  title: "Team4Food25",
  kind: "group",
  ts: ts * 1000,
  preview: "Ana: olá",
  members: MEMBERS,
  description: "Equipa",
});
assert.deepEqual(convGroup.members, MEMBERS);
assert.equal(convGroup.description, "Equipa");
const convDm = buildConversation({
  providerId: "com.strawberry.whatsapp",
  externalId: ANA,
  platformId: "whatsapp",
  platformName: "WhatsApp",
  title: "Ana Martins",
  ts: ts * 1000,
  preview: "olá",
  members: [],
  description: "",
});
assert.equal("members" in convDm, false);
assert.equal("description" in convDm, false);
assert.equal("space" in convGroup, false);
assert.equal("isSpaceAnnounce" in convGroup, false);
// 2f. normalize: snapshot da comunidade + grupo de comunicados preservados.
const SPACE = { id: "120363000000000001@g.us", title: "TNB", description: "Comunidade TNB" };
const convSub = buildConversation({
  providerId: "com.strawberry.whatsapp",
  externalId: GROUP,
  platformId: "whatsapp",
  platformName: "WhatsApp",
  title: "General",
  kind: "group",
  ts: ts * 1000,
  preview: "Ana: olá",
  members: MEMBERS,
  description: "Conversa geral",
  space: SPACE,
});
assert.deepEqual(convSub.space, SPACE);
assert.equal("isSpaceAnnounce" in convSub, false);
const convAnnounce = buildConversation({
  providerId: "com.strawberry.whatsapp",
  externalId: GROUP,
  platformId: "whatsapp",
  platformName: "WhatsApp",
  title: "Comunicados",
  kind: "group",
  ts: ts * 1000,
  preview: "Novo álbum",
  space: SPACE,
  isSpaceAnnounce: true,
});
assert.deepEqual(convAnnounce.space, SPACE);
assert.equal(convAnnounce.isSpaceAnnounce, true);
const msgAuthor = buildMessage({
  id: `${GROUP}:W2`,
  conversationId: `com.strawberry.whatsapp:${GROUP}`,
  side: "in",
  authorName: "Ana Martins",
  authorId: ANA,
  text: "olá",
  ts: ts * 1000,
  platformName: "WhatsApp",
});
assert.equal(msgAuthor.authorId, ANA);
const msgNoAuthor = buildMessage({
  id: `${ANA}:W1`,
  conversationId: `com.strawberry.whatsapp:${ANA}`,
  side: "in",
  authorName: "Ana Martins",
  text: "olá",
  ts: ts * 1000,
  platformName: "WhatsApp",
});
assert.equal("authorId" in msgNoAuthor, false);

// 3. Enviada por mim (out) com imagem+legenda -> anexo normalizado
const out = normalizeBaileysMessage(
  {
    key: { remoteJid: ANA, fromMe: true, id: "W3" },
    messageTimestamp: ts + 120,
    message: { imageMessage: { caption: "o mockup", mimetype: "image/png", fileLength: 204800, fileName: "mockup.png" } },
  },
  { myJid: ME },
);
assert.equal(out.message.side, "out");
assert.equal(out.message.text, "o mockup");
const outMediaId = `wa-${avatarHash(`${ANA}:W3`)}`;
assert.deepEqual(out.message.attachments, [
  {
    name: "mockup.png",
    meta: "PNG · 200 KB",
    kind: "image",
    mimeType: "image/png",
    sizeBytes: 204800,
    id: outMediaId,
    url: `/media/${outMediaId}`,
  },
]);
assert.match(outMediaId, /^wa-[a-z0-9]+$/, "id de media seguro para URL/RPC");

// 3b. Áudio push-to-talk (ptt) -> kind voice + durationMs (Bridge v1.2)
const ptt = normalizeBaileysMessage(
  {
    key: { remoteJid: ANA, fromMe: false, id: "W4" },
    messageTimestamp: ts + 180,
    message: {
      audioMessage: { mimetype: "audio/ogg; codecs=opus", ptt: true, seconds: 7, fileLength: 12000, fileName: "voz.ogg" },
    },
  },
  { myJid: ME },
);
assert.equal(ptt.message.attachments[0].kind, "voice");
assert.equal(ptt.message.attachments[0].durationMs, 7000);
assert.equal(ptt.message.attachments[0].mimeType, "audio/ogg; codecs=opus");
assert.equal(ptt.message.attachments[0].url, `/media/${encodeURIComponent(ptt.message.attachments[0].id)}`);

// 3d. Sticker (webp -> imagem) e vídeo recebidos: id/url para o getMedia e
// dimensões para a app calcular o aspeto antes de os bytes chegarem.
const sticker = normalizeBaileysMessage(
  {
    key: { remoteJid: GROUP, fromMe: false, id: "W5", participant: ANA },
    messageTimestamp: ts + 200,
    message: { stickerMessage: { mimetype: "image/webp", fileLength: 9999, width: 512, height: 512 } },
  },
  { myJid: ME },
);
assert.equal(sticker.message.attachments[0].kind, "sticker");
assert.equal(sticker.message.attachments[0].mimeType, "image/webp");
assert.equal(sticker.message.attachments[0].width, 512);
assert.equal(sticker.message.attachments[0].height, 512);
const stickerId = `wa-${avatarHash(`${GROUP}:W5`)}`;
assert.equal(sticker.message.attachments[0].id, stickerId);
assert.equal(sticker.message.attachments[0].url, `/media/${stickerId}`);

const video = normalizeBaileysMessage(
  {
    key: { remoteJid: ANA, fromMe: false, id: "W6" },
    messageTimestamp: ts + 240,
    message: {
      videoMessage: { mimetype: "video/mp4", fileLength: 1048576, width: 1280, height: 720, caption: "clipe", seconds: 12 },
    },
  },
  { myJid: ME },
);
assert.equal(video.message.text, "clipe");
assert.equal(video.message.attachments[0].kind, "video");
assert.equal(video.message.attachments[0].mimeType, "video/mp4");
assert.equal(video.message.attachments[0].sizeBytes, 1048576);
assert.equal(video.message.attachments[0].durationMs, 12000);
assert.equal(video.message.attachments[0].width, 1280);
assert.equal(video.message.attachments[0].height, 720);
assert.equal(video.message.attachments[0].id, `wa-${avatarHash(`${ANA}:W6`)}`);
assert.equal(
  video.message.attachments[0].url,
  `/media/${encodeURIComponent(video.message.attachments[0].id)}`,
);

// 3c. Presença -> typing (Bridge v1.6): composing/recording começam,
// paused/available param; em grupo cada participante tem o seu evento (para a
// app atribuir quem está a escrever, sem um STOP alheio apagar outro).
assert.deepEqual(
  presenceTypingOf({ id: ANA, presences: { [ANA]: { lastKnownPresence: "composing" } } }),
  [{ externalId: ANA, typing: true, authorId: ANA }],
);
assert.deepEqual(
  presenceTypingOf({ id: ANA, presences: { [ANA]: { lastKnownPresence: "recording" } } }),
  [{ externalId: ANA, typing: true, authorId: ANA }],
);
assert.deepEqual(
  presenceTypingOf({ id: ANA, presences: { [ANA]: { lastKnownPresence: "available" } } }),
  [{ externalId: ANA, typing: false, authorId: ANA }],
);
assert.deepEqual(
  presenceTypingOf({
    id: GROUP,
    presences: {
      [ANA]: { lastKnownPresence: "paused" },
      [ME]: { lastKnownPresence: "composing" },
    },
  }),
  [
    { externalId: GROUP, typing: false, authorId: ANA },
    { externalId: GROUP, typing: true, authorId: ME },
  ],
);
assert.deepEqual(presenceTypingOf({ id: "status@broadcast", presences: { [ANA]: { lastKnownPresence: "composing" } } }), []);
assert.deepEqual(presenceTypingOf({ id: ANA, presences: { [ANA]: { lastKnownPresence: "unavailable" } } }), []);
assert.ok(CAPABILITIES.includes("voiceNotes"), "capabilities declara voiceNotes");

// 4. Edição (protocolMessage) -> texto novo + editedOfId
const editInner = extractContent({
  protocolMessage: {
    type: 14,
    key: { id: "W3" },
    editedMessage: { conversation: "o mockup final" },
  },
});
assert.equal(editInner.text, "o mockup final");
assert.equal(editInner.editedOfId, "W3");

// 5. Reação
const reaction = reactionOf({
  key: { remoteJid: ANA, fromMe: false, id: "W9" },
  pushName: "Ana Martins",
  message: { reactionMessage: { text: "❤️", key: { id: "W1" } } },
});
assert.equal(reaction.emoji, "❤️");
assert.equal(reaction.targetId, "W1");

// 6. Status broadcast é ignorado; mapping de estados de entrega
assert.equal(
  normalizeBaileysMessage(
    { key: { remoteJid: "status@broadcast", fromMe: false, id: "S1" }, messageTimestamp: ts, message: { conversation: "oi" } },
    {},
  ),
  null,
);
assert.equal(mapStatus(4), "read");
assert.equal(mapStatus(3), "delivered");

// 6b. Iniciais nunca partem emojis em surrogates soltos. O bug real
// ("IT things 😅" -> iniciais "I\uD83D") gerava JSON com \uD83D solto e o
// serde_json do núcleo rejeitava a resposta inteira de /conversations.
for (const title of [
  "IT things 😅",
  "Famélia Lda. 🐧",
  "Vigo 🇺🇬",
  "😅",
  "Casamento 👰🏽‍♀️ Alexandra Azevedo",
  "Team4Food25",
]) {
  const initials = initialsOf(title);
  assert.equal(initials.isWellFormed(), true, `iniciais bem formadas para ${title}`);
  const line = JSON.stringify({ initials });
  assert.equal(/\\ud[89ab][0-9a-f]{2}(?!\\ud[c-f])/i.test(line), false, `sem surrogate solto no JSON: ${line}`);
}
assert.equal(initialsOf("IT things 😅"), "I😅");
assert.equal(initialsOf("Vigo 🇺🇬"), "V🇺🇬");
assert.equal(initialsOf("😅"), "😅");
assert.equal(initialsOf("Sofia Sousa"), "SS");
assert.equal(initialsOf(""), "?");

// 6c. Nomes/títulos para "New Message": contacto > nome do chat > fallback
assert.equal(contactDisplayName({ id: ANA, name: " Ana ", notify: "Ana WhatsApp" }), "Ana");
assert.equal(contactDisplayName({ id: ANA, notify: "Ana WhatsApp" }), "Ana WhatsApp");
assert.equal(contactDisplayName({ id: ANA, verifiedName: "Ana Lda" }), "Ana Lda");
assert.equal(contactDisplayName({ id: ANA }), "");
assert.equal(isFallbackTitle(ANA, "+351920000000"), true);
assert.equal(isFallbackTitle(ANA, "Contacto WhatsApp"), true);
assert.equal(isFallbackTitle(ANA, "Ana Martins"), false);
assert.equal(conversationTitle(ANA, "+351920000000", "Ana Martins"), "Ana Martins");
assert.equal(conversationTitle(ANA, "Ana no WhatsApp", "Ana Martins"), "Ana Martins");
assert.equal(conversationTitle(ANA, "Ana no WhatsApp", ""), "Ana no WhatsApp");
assert.equal(conversationTitle(ANA, "+351920000000", ""), "+351920000000");
assert.equal(conversationTitle(GROUP, "Team4Food25", ""), "Team4Food25");
assert.equal(conversationTitle(GROUP, "Grupo WhatsApp", ""), "Grupo WhatsApp");
assert.equal(conversationTitle("120363429209346203@g.us", "IT things 😅", ""), "IT things 😅");
assert.equal(bareJid("351920000000:12@s.whatsapp.net"), ANA);
assert.equal(bareJid("90508164620523:3@lid"), "90508164620523@lid");
assert.equal(isPnJid(ANA), true);
assert.equal(isLidJid("90508164620523@lid"), true);
assert.equal(isLidJid(ANA), false);

// 6d. normalizeBaileysMessage respeita resolveRemoteJid (canonicalização LID->PN)
const canon = normalizeBaileysMessage(
  {
    key: { remoteJid: "90508164620523@lid", fromMe: false, id: "W7" },
    pushName: "Ana",
    messageTimestamp: ts,
    message: { conversation: "olá" },
  },
  { resolveRemoteJid: () => ANA, chatTitle: "Ana Martins" },
);
assert.equal(canon.externalId, ANA);
assert.equal(canon.message.conversationId, `com.strawberry.whatsapp:${ANA}`);
assert.equal(canon.message.id, `${ANA}:W7`);
// Sem pushName, o autor cai para o título apurado do chat (contacto) e não para o fallback.
const noPush = normalizeBaileysMessage(
  { key: { remoteJid: ANA, fromMe: false, id: "W8" }, messageTimestamp: ts, message: { conversation: "oi" } },
  { chatTitle: "Ana Martins" },
);
assert.equal(noPush.message.authorName, "Ana Martins");

// 6e. Fotos de perfil: assinatura de imagem + ids de media seguros/determinísticos
const PNG_MAGIC = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0, 0, 0, 0]);
const JPG_MAGIC = Buffer.from([0xff, 0xd8, 0xff, 0xe0, 0, 0x10]);
const GIF_MAGIC = Buffer.from("GIF89a", "ascii");
const WEBP_MAGIC = Buffer.from("RIFF\0\0\0\0WEBP", "ascii");
assert.equal(sniffImageMime(PNG_MAGIC), "image/png");
assert.equal(sniffImageMime(JPG_MAGIC), "image/jpeg");
assert.equal(sniffImageMime(GIF_MAGIC), "image/gif");
assert.equal(sniffImageMime(WEBP_MAGIC), "image/webp");
assert.equal(sniffImageMime(Buffer.from("<svg></svg>")), null);
assert.equal(sniffImageMime(Buffer.alloc(0)), null);
assert.equal(sniffImageMime(null), null);
const jidHash = avatarHash(ANA);
assert.match(jidHash, /^[a-z0-9]+$/);
assert.equal(jidHash, avatarHash(ANA), "hash determinístico");
const contentHash = avatarHash(Buffer.from(PNG_MAGIC));
assert.match(contentHash, /^[a-z0-9]+$/);
const avatarId = `avatar-${jidHash}-${contentHash}`;
assert.match(avatarId, /^[A-Za-z0-9._-]+$/, "id de media seguro para URL/RPC");
assert.notEqual(contentHash, avatarHash(Buffer.from(JPG_MAGIC)));
assert.notEqual(jidHash, avatarHash(GROUP));

// 6f. Sem texto real, anexo sem legenda => text vazio (sem placeholder);
// legenda real preservada; sticker nunca ganha caption/placeholder.
const noCaption = extractContent({
  imageMessage: { mimetype: "image/png", fileLength: 204800, fileName: "foto.png" },
});
assert.equal(noCaption.text, "");
assert.equal(noCaption.attachment.name, "foto.png");
assert.equal(noCaption.attachment.kind, "image");
assert.equal(noCaption.text.includes("["), false);
const withCaption = extractContent({
  videoMessage: { mimetype: "video/mp4", caption: "clipe real", fileName: "clipe.mp4" },
});
assert.equal(withCaption.text, "clipe real");
assert.equal(withCaption.attachment.kind, "video");
const stickerOnly = extractContent({
  stickerMessage: { mimetype: "image/webp", caption: "não deve aparecer" },
});
assert.equal(stickerOnly.text, "");
assert.equal(stickerOnly.attachment.kind, "sticker");
assert.equal(
  normalizeBaileysMessage(
    {
      key: { remoteJid: ANA, fromMe: false, id: "W10" },
      messageTimestamp: ts,
      message: { documentMessage: { mimetype: "application/pdf", fileName: "a.pdf" } },
    },
    { myJid: ME },
  ).message.text,
  "",
);

// 6g. Metadados de anexo: extensão do nome > mapa MIME curto > fallback,
// tamanho legível (B/KB/MB/GB). Nunca o subtipo MIME comprido.
assert.equal(formatAttachmentMeta("application/zip", 4096, "tabs.gp"), "GP · 4 KB");
assert.equal(
  formatAttachmentMeta(
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    2048,
    "contrato.docx",
  ),
  "DOCX · 2 KB",
);
assert.equal(
  formatAttachmentMeta(
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    2048,
  ),
  "DOCX · 2 KB",
);
assert.equal(formatAttachmentMeta("application/octet-stream", 1024 * 1024), "FILE · 1 MB");
assert.equal(formatAttachmentMeta("image/jpeg", 512), "JPG · 512 B");
assert.equal(formatAttachmentMeta("audio/ogg; codecs=opus", 7000, "voz.ogg"), "OGG · 7 KB");
assert.equal(formatAttachmentMeta("application/pdf", 0, "x.pdf"), "PDF");
assert.equal(formatAttachmentMeta(undefined, undefined, "notas.gp"), "GP");
assert.equal(
  normalizeAttachment({ name: "tabs.gp", contentType: "application/zip", sizeBytes: 4096 }).meta,
  "GP · 4 KB",
);
assert.equal(kindFromMime("audio/wav", "nota.wav"), "audio");
assert.equal(kindFromMime("image/webp", "sticker.webp"), "image");
assert.equal(kindFromMime("application/octet-stream", "nota.mp3"), "audio");
assert.equal(kindFromMime("application/pdf", "a.pdf"), undefined);

// 6h. Classificação por MIME/extensão em documentos/áudio/sticker.
const docWav = attachmentOf({
  documentMessage: { mimetype: "audio/wav", fileName: "nota.wav", fileLength: 1024 },
});
assert.equal(docWav.kind, "audio");
assert.equal(docWav.meta, "WAV · 1 KB");
assert.equal(
  attachmentOf({ documentMessage: { mimetype: "image/jpeg", fileName: "foto.jpg" } }).kind,
  "image",
);
assert.equal(
  attachmentOf({ documentMessage: { mimetype: "application/pdf", fileName: "a.pdf" } }).kind,
  "file",
);
assert.equal(
  attachmentOf({ audioMessage: { mimetype: "audio/ogg; codecs=opus", ptt: true } }).kind,
  "voice",
);
assert.equal(
  attachmentOf({ audioMessage: { mimetype: "audio/mpeg", ptt: false } }).kind,
  "audio",
);
assert.equal(attachmentOf({ stickerMessage: { mimetype: "image/webp" } }).kind, "sticker");
assert.equal(
  attachmentOf({ documentMessage: { mimetype: "application/octet-stream", fileName: "x.mp3" } })
    .kind,
  "audio",
);

// 6i. Resolução de nomes/aliases (contacto > pushName > participante > fallback).
const LID2 = "90508164620523@lid";
const l2p = new Map([[LID2, ANA]]);
const p2l = new Map([[ANA, LID2]]);
const pushMap = new Map([[ANA, "Nome Escolhido"]]);
assert.equal(aliasedName(pushMap, LID2, l2p, p2l), "Nome Escolhido");
assert.equal(aliasedName(pushMap, ANA, l2p, p2l), "Nome Escolhido");
const aliases = memberAliases({ id: LID2, pn: ANA, lid: LID2 }, ANA, l2p, p2l);
assert.deepEqual(aliases, [LID2]);
assert.deepEqual(
  resolveMemberIdentity({ id: ANA, contactName: "Ana", pushName: "X", participantName: "Y" }),
  { name: "Ana", nameSource: "contact" },
);
assert.deepEqual(
  resolveMemberIdentity({ id: LID2, pushName: "Nome Escolhido", participantName: "Y" }),
  { name: "Nome Escolhido", nameSource: "profile" },
);
assert.deepEqual(
  resolveMemberIdentity({ id: LID2, participantName: "Participante" }),
  { name: "Participante", nameSource: "profile" },
);
assert.deepEqual(resolveMemberIdentity({ id: ANA }), {
  name: "+351920000000",
  nameSource: "fallback",
});
assert.equal(isPlaceholderAuthorName("Participante WhatsApp"), true);
assert.equal(isPlaceholderAuthorName("+351920000000"), true);
assert.equal(isPlaceholderAuthorName("90508164620523@lid"), true);
assert.equal(isPlaceholderAuthorName("Grupo WhatsApp(t)"), true);
assert.equal(isPlaceholderAuthorName("Ana Martins"), false);
assert.equal(isPlaceholderAuthorName("@nihhiu"), false, "nome escolhido com @ não é JID");
assert.equal(isPlaceholderAuthorName("351917290919@s.whatsapp.net"), true);
assert.equal(placeholderAttachmentOf("[foto.png]", [{ name: "foto.png" }])?.name, "foto.png");
assert.equal(placeholderAttachmentOf("FOTO.PNG", [{ name: "foto.png" }])?.name, "foto.png");
assert.equal(placeholderAttachmentOf("texto real", [{ name: "foto.png" }]), null);
assert.equal(lookupStatusOf({ status: { status: "Disponível", setAt: new Date() } }), "Disponível");
assert.equal(lookupStatusOf({ status: { status: null, setAt: new Date() } }), "");
assert.equal(lookupStatusOf({ status: "  " }), "");
assert.equal(lookupStatusOf(null), "");
assert.equal(
  extractEditedContent({ message: { editedMessage: { message: { conversation: "novo" } } } })?.text,
  "novo",
);
assert.equal(
  extractEditedContent({
    message: { editedMessage: { message: { extendedTextMessage: { text: "editado" } } } },
  })?.text,
  "editado",
);
assert.equal(extractEditedContent({ status: 4 }), null);

// 7. Boot offline: health + auth logged_out + conversas vazias (sem QR real)
const PORT = 18791;
const child = spawn("node", ["server.mjs"], {
  cwd: new URL(".", import.meta.url).pathname.replace(/^\/([A-Za-z]:)/, "$1"),
  env: { ...process.env, PORT: String(PORT), STRAWBERRY_OFFLINE: "1" },
  stdio: ["ignore", "pipe", "pipe"],
});
try {
  const base = `http://127.0.0.1:${PORT}`;
  let up = false;
  for (let i = 0; i < 40 && !up; i++) {
    try {
      up = (await fetch(`${base}/health`)).ok;
    } catch {
      await new Promise((r) => setTimeout(r, 150));
    }
  }
  assert.equal(up, true, "bridge offline não arrancou");
  const health = await (await fetch(`${base}/health`)).json();
  assert.equal(health.ok, true);
  const auth = await (await fetch(`${base}/auth/status`)).json();
  assert.equal(auth.state, "logged_out");
  const convs = await (await fetch(`${base}/conversations`)).json();
  assert.deepEqual(convs, []);
  const caps = await (await fetch(`${base}/capabilities`)).json();
  assert.ok(caps.capabilities.includes("sendText") && caps.capabilities.includes("edit"));
  assert.ok(caps.capabilities.includes("delete"), "capabilities inclui delete (v1.2)");
  assert.ok(caps.capabilities.includes("readReceipts"), "capabilities inclui readReceipts (v1.4)");
  assert.ok(caps.capabilities.includes("typing"), "capabilities inclui typing (v1.2)");
  assert.ok(caps.capabilities.includes("voiceNotes"), "capabilities inclui voiceNotes (v1.6)");
  // Delete remoto roteado até ao handler: offline deve falhar no handler (409
  // "não está ligado"), não 404/501 de rota ausente.
  const delRes = await fetch(`${base}/messages/delete`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ messageId: "com.strawberry.whatsapp:offline:1" }),
  });
  assert.equal(delRes.status, 409);
  // v1.4: read roteado até ao handler: offline deve falhar no handler (409
  // "não está ligado"), não 404/501 de rota ausente.
  const readRes = await fetch(`${base}/messages/read`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      conversationId: "com.strawberry.whatsapp:offline@s.whatsapp.net",
      messageIds: ["com.strawberry.whatsapp:offline@s.whatsapp.net:1"],
    }),
  });
  assert.equal(readRes.status, 409);
  // v1.6: typing de saída roteado até ao handler (409 offline, não 501).
  const typingRes = await fetch(`${base}/messages/typing`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ conversationId: ANA, typing: true }),
  });
  assert.equal(typingRes.status, 409);
  // Media desconhecida: 404 (o getMedia tenta cache/descarga e desiste).
  const missingMedia = await fetch(`${base}/media/wa-inexistente-000`);
  assert.equal(missingMedia.status, 404);
} finally {
  child.kill();
}

// 8. Migração de chats LID antigos para o PN canónico: a mesma pessoa não
// pode aparecer duas vezes (chat antigo PN vinculado + chat LID novo). O
// arranque funde mensagens/índice/media do LID no chat PN e renomeia LIDs
// sem chat PN para o respetivo PN.
const MIG_LID = "218472135053370@lid";
const MIG_PN = "351930000000@s.whatsapp.net";
const MIG_PN2 = "351940000000@s.whatsapp.net";
const onlyLid = "218472135053371@lid";
const migDir = mkdtempSync(path.join(tmpdir(), "strawberry-wa-mig-"));
const migFile = path.join(migDir, "bridge-store.json");
const fixture = {
  chats: [
    [MIG_PN, { title: "+351930000000", unread: 1, ts: 1000, preview: "antiga", archived: false }],
    [MIG_LID, { title: "Contacto WhatsApp", unread: 2, ts: 2000, preview: "[video WhatsApp]", archived: false }],
    [onlyLid, { title: "Contacto WhatsApp", unread: 0, ts: 3000, preview: "só lid", archived: false }],
  ],
  messages: {
    [MIG_PN]: [
      {
        id: `${MIG_PN}:M1`,
        conversationId: `com.strawberry.whatsapp:${MIG_PN}`,
        side: "in",
        authorName: "Sofia",
        authorId: MIG_PN,
        text: "antiga",
        ts: 1000,
        atLabel: "10:00",
        status: "read",
      },
    ],
    [MIG_LID]: [
      {
        id: `${MIG_LID}:M2`,
        conversationId: `com.strawberry.whatsapp:${MIG_LID}`,
        side: "in",
        authorName: "Sofia",
        authorId: MIG_LID,
        text: "[video WhatsApp]",
        ts: 2000,
        atLabel: "11:00",
        status: "read",
        replyTo: { id: `${MIG_LID}:M1`, author: "Sofia", text: "antiga" },
      },
    ],
    [onlyLid]: [
      {
        id: `${onlyLid}:M3`,
        conversationId: `com.strawberry.whatsapp:${onlyLid}`,
        side: "in",
        authorName: "Outra",
        authorId: onlyLid,
        text: "só lid",
        ts: 3000,
        atLabel: "12:00",
        status: "read",
      },
    ],
  },
  contacts: [[MIG_PN, "Sofia"]],
  aliases: [
    [MIG_LID, MIG_PN],
    [onlyLid, MIG_PN2],
  ],
  mediaRaw: [
    [
      `${MIG_LID}:M2`,
      { key: { remoteJid: MIG_LID, id: "M2", fromMe: false }, messageBytes: "AA==" },
    ],
  ],
};
writeFileSync(migFile, JSON.stringify(fixture), "utf8");
const MIG_PORT = 18792;
const migChild = spawn("node", ["server.mjs"], {
  cwd: new URL(".", import.meta.url).pathname.replace(/^\/([A-Za-z]:)/, "$1"),
  env: {
    ...process.env,
    PORT: String(MIG_PORT),
    STRAWBERRY_OFFLINE: "1",
    STRAWBERRY_SESSION_DIR: migDir,
  },
  stdio: ["ignore", "pipe", "pipe"],
});
try {
  const migBase = `http://127.0.0.1:${MIG_PORT}`;
  let up = false;
  for (let i = 0; i < 40 && !up; i++) {
    try {
      up = (await fetch(`${migBase}/health`)).ok;
    } catch {
      await new Promise((r) => setTimeout(r, 150));
    }
  }
  assert.equal(up, true, "bridge offline de migração não arrancou");
  const migrated = JSON.parse(readFileSync(migFile, "utf8"));
  const migratedChats = new Map(migrated.chats);
  assert.equal(migratedChats.has(MIG_LID), false, "chat LID fundido deixa de existir");
  assert.equal(migratedChats.has(onlyLid), false, "chat LID sem PN é renomeado");
  const pnChat = migratedChats.get(MIG_PN);
  assert.equal(pnChat.preview, "[video WhatsApp]", "pré-visualização do chat LID mais recente");
  assert.equal(pnChat.ts, 2000);
  assert.equal(pnChat.unread, 3, "não-lidas dos dois chats somadas");
  assert.equal(migratedChats.get(MIG_PN2).preview, "só lid");
  assert.equal(migratedChats.get(MIG_PN2).ts, 3000);

  assert.equal(MIG_LID in migrated.messages, false);
  assert.equal(onlyLid in migrated.messages, false);
  const pnMsgs = migrated.messages[MIG_PN];
  assert.deepEqual(
    pnMsgs.map((m) => m.id),
    [`${MIG_PN}:M1`, `${MIG_PN}:M2`],
    "mensagens ordenadas por ts e com id do chat PN",
  );
  const moved = pnMsgs[1];
  assert.equal(moved.conversationId, `com.strawberry.whatsapp:${MIG_PN}`);
  assert.equal(moved.authorId, MIG_PN, "authorId LID passa a PN");
  assert.equal(moved.replyTo.id, `${MIG_PN}:M1`, "citação reescrita para o id PN");
  assert.deepEqual(
    migrated.messages[MIG_PN2].map((m) => m.id),
    [`${MIG_PN2}:M3`],
  );
  const mediaKeys = new Map(migrated.mediaRaw);
  assert.equal(mediaKeys.has(`${MIG_PN}:M2`), true, "mediaRaw reindexado para o id PN");
  assert.equal(mediaKeys.has(`${MIG_LID}:M2`), false);
  assert.equal(Array.isArray(migrated.pushNames), true, "store antigo sem pushNames ganha campo");
} finally {
  migChild.kill();
  rmSync(migDir, { recursive: true, force: true });
}

// 9. Reparação de histórico legado + persistência de pushNames: remove
// placeholders de anexos, corrige meta/kind, autores fallback -> nome real
// (pushName/contacto) e replyTo.
const LEG_DM = "351950000000@s.whatsapp.net";
const LEG_GROUP = "120363000000000001@g.us";
const LEG_MEMBER_LID = "123456789012345@lid";
const LEG_MEMBER_PN = "351960000000@s.whatsapp.net";
const LEG_SELF = "351970000000@s.whatsapp.net";
const legDir = mkdtempSync(path.join(tmpdir(), "strawberry-wa-repair-"));
const legFile = path.join(legDir, "bridge-store.json");
const legFixture = {
  chats: [
    [LEG_DM, { title: "+351950000000", unread: 0, ts: 4000, preview: "[foto.png]", archived: false }],
    [LEG_GROUP, { title: "Equipa", unread: 0, ts: 5000, preview: "olá", archived: false }],
  ],
  messages: {
    [LEG_DM]: [
      {
        id: `${LEG_DM}:L1`,
        conversationId: `com.strawberry.whatsapp:${LEG_DM}`,
        side: "in",
        authorName: "+351950000000",
        authorId: LEG_DM,
        text: "[foto.png]",
        ts: 1000,
        atLabel: "10:00",
        status: "read",
        attachments: [
          {
            name: "foto.png",
            meta: "PNG · 200 KB",
            kind: "file",
            mimeType: "image/png",
            sizeBytes: 204800,
          },
        ],
      },
      {
        id: `${LEG_DM}:L2`,
        conversationId: `com.strawberry.whatsapp:${LEG_DM}`,
        side: "in",
        authorName: "Marina Silva",
        authorId: LEG_DM,
        text: "recebido",
        ts: 2000,
        atLabel: "10:01",
        status: "read",
        replyTo: { id: `${LEG_DM}:L1`, author: "Marina Silva", text: "[foto.png]" },
      },
      {
        id: `${LEG_DM}:L3`,
        conversationId: `com.strawberry.whatsapp:${LEG_DM}`,
        side: "out",
        authorName: "Marina Silva",
        authorId: LEG_SELF,
        text: "ok",
        ts: 2500,
        atLabel: "10:02",
        status: "delivered",
      },
    ],
    [LEG_GROUP]: [
      {
        id: `${LEG_GROUP}:G1`,
        conversationId: `com.strawberry.whatsapp:${LEG_GROUP}`,
        side: "in",
        authorName: "Participante WhatsApp",
        authorId: LEG_MEMBER_LID,
        text: "",
        ts: 3000,
        atLabel: "10:03",
        status: "read",
        attachments: [
          { name: "tabs.gp", mimeType: "application/zip", sizeBytes: 4096, kind: "file" },
          { name: "nota.wav", mimeType: "audio/wav", sizeBytes: 1024, kind: "file" },
        ],
      },
      {
        id: `${LEG_GROUP}:G2`,
        conversationId: `com.strawberry.whatsapp:${LEG_GROUP}`,
        side: "in",
        authorName: "Contacto WhatsApp",
        authorId: LEG_MEMBER_LID,
        text: "[nota.wav]",
        ts: 3500,
        atLabel: "10:04",
        status: "read",
        attachments: [
          { name: "nota.wav", mimeType: "audio/wav", sizeBytes: 1024, kind: "file" },
        ],
      },
      {
        id: `${LEG_GROUP}:G3`,
        conversationId: `com.strawberry.whatsapp:${LEG_GROUP}`,
        side: "in",
        authorName: "Participante WhatsApp",
        authorId: "",
        text: "sem remetente recuperável",
        ts: 3600,
        atLabel: "10:05",
        status: "read",
      },
      {
        id: `${LEG_GROUP}:G4`,
        conversationId: `com.strawberry.whatsapp:${LEG_GROUP}`,
        side: "in",
        authorName: "Sofia",
        authorId: "",
        text: "nome real mantido",
        ts: 3700,
        atLabel: "10:06",
        status: "read",
      },
    ],
  },
  contacts: [[LEG_DM, "Ana Martins"]],
  pushNames: [
    [LEG_MEMBER_PN, "Rita Perfil"],
    [LEG_SELF, "Sérgio"],
  ],
  aliases: [[LEG_MEMBER_LID, LEG_MEMBER_PN]],
  groups: [
    [
      LEG_GROUP,
      {
        description: "",
        participants: [
          {
            id: LEG_MEMBER_LID,
            pn: LEG_MEMBER_PN,
            lid: LEG_MEMBER_LID,
            name: "Rita Participante",
            admin: "member",
          },
        ],
      },
    ],
  ],
};
writeFileSync(legFile, JSON.stringify(legFixture), "utf8");
const LEG_PORT = 18793;
const legChild = spawn("node", ["server.mjs"], {
  cwd: new URL(".", import.meta.url).pathname.replace(/^\/([A-Za-z]:)/, "$1"),
  env: {
    ...process.env,
    PORT: String(LEG_PORT),
    STRAWBERRY_OFFLINE: "1",
    STRAWBERRY_SESSION_DIR: legDir,
  },
  stdio: ["ignore", "pipe", "pipe"],
});
try {
  const legBase = `http://127.0.0.1:${LEG_PORT}`;
  let up = false;
  for (let i = 0; i < 40 && !up; i++) {
    try {
      up = (await fetch(`${legBase}/health`)).ok;
    } catch {
      await new Promise((r) => setTimeout(r, 150));
    }
  }
  assert.equal(up, true, "bridge offline de reparação não arrancou");
  const repaired = JSON.parse(readFileSync(legFile, "utf8"));
  const repairedChats = new Map(repaired.chats);
  assert.equal(repairedChats.get(LEG_DM).preview, "📎 foto.png", "preview deixa de ser placeholder");
  assert.equal(repairedChats.get(LEG_GROUP).preview, "olá", "preview real preservado");

  const dmMsgs = new Map(repaired.messages[LEG_DM].map((m) => [m.id, m]));
  const l1 = dmMsgs.get(`${LEG_DM}:L1`);
  assert.equal(l1.text, "", "placeholder [foto.png] removido");
  assert.equal(l1.authorName, "Ana Martins", "contacto tem prioridade");
  assert.equal(l1.attachments[0].kind, "image", "kind reclassificado por mime");
  assert.equal(l1.attachments[0].meta, "PNG · 200 KB");
  assert.ok(l1.attachments[0].id?.startsWith("wa-"), "id de media derivado");
  assert.equal(l1.attachments[0].url, `/media/${l1.attachments[0].id}`);

  const l2 = dmMsgs.get(`${LEG_DM}:L2`);
  assert.equal(l2.authorName, "Ana Martins", "fallback numérico -> contacto");
  assert.equal(l2.replyTo.author, "Ana Martins", "replyTo fallback -> autor real");
  const l3 = dmMsgs.get(`${LEG_DM}:L3`);
  assert.equal(l3.authorName, "Eu", "out usa nome próprio resolvido (offline: Eu)");

  const gMsgs = new Map(repaired.messages[LEG_GROUP].map((m) => [m.id, m]));
  const g1 = gMsgs.get(`${LEG_GROUP}:G1`);
  assert.equal(g1.authorName, "Rita Perfil", "pushName via alias LID->PN");
  const gp = g1.attachments.find((a) => a.name === "tabs.gp");
  assert.equal(gp.meta, "GP · 4 KB");
  assert.equal(gp.kind, "file");
  const wav = g1.attachments.find((a) => a.name === "nota.wav");
  assert.equal(wav.meta, "WAV · 1 KB");
  assert.equal(wav.kind, "audio", "documento wav -> audio");
  const g2 = gMsgs.get(`${LEG_GROUP}:G2`);
  assert.equal(g2.text, "", "placeholder [nota.wav] removido");
  assert.equal(g2.authorName, "Rita Perfil", "Contacto WhatsApp -> pushName");
  assert.equal(gMsgs.has(`${LEG_GROUP}:G3`), false, "placeholder sem authorId é eliminado");
  assert.equal(gMsgs.get(`${LEG_GROUP}:G4`)?.text, "nome real mantido");

  const persistedPush = new Map(repaired.pushNames);
  assert.equal(persistedPush.get(LEG_MEMBER_PN), "Rita Perfil");
  assert.equal(persistedPush.get(LEG_SELF), "Sérgio");
} finally {
  legChild.kill();
  rmSync(legDir, { recursive: true, force: true });
}

console.log("whatsapp bridge: OK (normalização + boot offline + migração LID->PN + reparação)");
