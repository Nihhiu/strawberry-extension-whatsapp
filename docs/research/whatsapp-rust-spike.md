# Fase 0 — Spike `whatsapp-rust` (oxidezap) v0.9.x

Investigação de compilação Windows + mapeamento de API. **Nenhum pair foi
executado** (sem número de teste): todos os itens de rede estão marcados
**NÃO TESTADO COM REDE** — validados só por compilação/leitura de fonte.

## 1. Identificação da revisão pinada

| Fonte | Resultado |
|---|---|
| `git ls-remote https://github.com/oxidezap/whatsapp-rust.git` | tag `v0.9.0` → `8574c261646cdfce780f0bb8a67dd592291852d2` |
| crates.io (`max_version`) | `0.9.0` (confere com a tag) |
| `main`/`HEAD` no momento | `ad29d96f…` (não usado; spike pina a tag) |

Rev pinada na spike: **`8574c261646cdfce780f0bb8a67dd592291852d2`**.

Pacote: `whatsapp-rust` v0.9.0, MIT (`Cargo.toml:3-9` do checkout),
`rust-version = "1.95"`, edition 2024 (`Cargo.toml:67-71`).

## 2. Crate spike (descartável, fora do repo)

Local: `C:\Users\Gabriel\AppData\Local\Temp\opencode\wa-spike`
(fora do repo `strawberry-extension-whatsapp`).

```toml
[dependencies]
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
whatsapp-rust = { git = "https://github.com/oxidezap/whatsapp-rust",
                  rev = "8574c261646cdfce780f0bb8a67dd592291852d2",
                  default-features = false,
                  features = ["sqlite-storage", "sqlite-storage-bundled",
                              "tokio-transport", "tokio-runtime",
                              "ureq-client", "tokio-native", "signal", "ring"] }
```

- `default-features = false` + lista explícita equivalente ao `default` da
  lib (`Cargo.toml:222-231` do checkout). **`voip`, `plugins` e `metrics`
  ficam fora** — confirmado: `cargo tree -e features -i whatsapp-rust`
  não lista `voip`/`plugin`/`metrics`/`tracing`.
- `main.rs` exercita só tipos (sem rede/pair): parse de `Jid`,
  `SendRequest::new(...).with_options(SendOptions::default().with_message_id(...))`,
  `MessageRef::new(...)`, `PairCodeOptions`, `SqliteStore` (tamanho via
  `size_of`). Padrões copiados do doctest `src/send/requests.rs:20-21`,
  de `src/bot.rs:269` e de `examples/demo.rs:136-140`.

## 3. Build Windows x86_64-msvc — resultado

Ambiente: `rustc 1.95.0 (59807616e 2026-04-14)`, `cargo 1.95.0`,
Windows x86_64-msvc (toolchain local; MSRV da lib é exatamente 1.95).

```
$ cargo build --release
   Locking 239 packages to latest Rust 1.95.0 compatible versions
   …
   Compiling whatsapp-rust v0.9.0 (https://github.com/oxidezap/whatsapp-rust?rev=8574c261…)
   Compiling wa-spike v0.1.0
    Finished `release` profile [optimized] target(s) in 2m 23s
EXIT=0  ELAPSED=143.6s
BIN: target\release\wa-spike.exe = 736768 bytes (0.70 MiB)
```

- **Exit 0, zero erros.** Incluíu `libsqlite3-sys` (C via `cc`/MSVC),
  `ring`, `diesel`, crypto `libsignal`/`noise`, `wasmtime`-free build
  (sem features voip/plugins) — tudo compilou no MSVC local.
- Tempo (frio, com download de 239 crates): **143,6 s**.
- Tamanho do binário: 736 768 B — **não representativo** de um bot completo:
  o `main` da spike referencia poucos símbolos e o linker faz GC da maior
  parte da lib. O rlib inteiro foi compilado/linkado; o tamanho real de um
  binário que chame `Bot::run()` **não foi medido** nesta spike.
- Execução da spike: exit 0, imprime JID/`MessageRef` construídos (sem rede).

Ressalva do upstream (honesta): o `README.md:19` do checkout diz que
Windows/macOS são **unqualified** ("a Linux build does not establish
support on those platforms"). Esta spike prova que compila+linka hoje no
rustc 1.95 local; não há compromisso upstream de suporte Windows.

## 4. Mapa de API — evidência `ficheiro:linha`

Base: checkout da tag em
`%TEMP%\opencode\wa-spike-lib` (mesma rev `8574c261…`) e o `Cargo.lock`
gerado na spike. Todos os itens abaixo são **NÃO TESTADO COM REDE**,
salvo indicação contrária.

### 4.1 Pair — QR e código (pairing code)

- QR via builder: `BotBuilder::on_qr_code(handler(code, timeout))` —
  `src/bot.rs:1222`; evento `Event::PairingQrCode` despachado em
  `src/pair.rs:248` (fixação em `EventKind::PairingQrCode`, `src/bot.rs:1227-1229`).
  Esgotamento: `Event::PairingQrCodesExhausted` (`src/pair.rs:333`).
- Pairing code: `BotBuilder::on_pair_code` — `src/bot.rs:1242`;
  `BotBuilder::with_pair_code(PairCodeOptions)` — `src/bot.rs:1611`;
  `Client::pair_with_code` — `src/pair_code.rs:233`; erros/refresh:
  `on_pair_code_error` (`src/bot.rs:1272`), `on_pair_code_refresh`
  (`src/bot.rs:1294`). Uso completo em `examples/demo.rs:91-141`.
- **NÃO TESTADO COM REDE** (sem número real).

### 4.2 Enviar DM / grupo

- Unificado por `Jid` (DM `s.whatsapp.net` vs grupo `g.us` — mesma API):
  `Client::send_message(jid, wa::Message)` — `src/send/mod.rs:2195`
  (uso em `examples/demo.rs:254`); pipeline canónico
  `Client::send(SendRequest)` com `SendRequest::new(&Jid, wa::Message)`
  — `src/send/requests.rs:26-36`.
- Atalhos de contexto: `MessageContext::send_message/reply/reply_quoting`
  — `src/bot.rs:179,195,203`.
- **NÃO TESTADO COM REDE.**

### 4.3 Imagem — enviar / descarregar (media ref tipada)

- **Upload tipado**: `UploadResponse { url, direct_path, media_key,
  file_enc_sha256, file_sha256, file_length, media_key_timestamp,
  streaming_sidecar }` — `src/upload.rs:413-425`;
  `Client::upload`/`upload_stream` — `src/upload.rs:529,599`;
  `UploadOptions` — `src/upload.rs:466`.
- **Download tipado**: `download()` — `src/download.rs:1210`;
  `download_to_writer()` — `src/download.rs:1254`;
  `DownloadParams` — `src/download.rs:49`.
- Enviar = montar `wa::Message.image_message` a partir dos campos do
  `UploadResponse` (o host monta o proto; padrão de clone em
  `examples/demo.rs:277-292`). Não há helper único tipo
  `send_image_bytes` — diferença face ao `sock.sendMessage(jid,{image})`
  do Baileys; requer código de montagem no adaptador.
- **NÃO TESTADO COM REDE.**

### 4.4 Edit / react / delete / reply por referência tipada

- Referência canónica: `MessageRef<'a> { chat, id, sender, from_me, source,
  ephemeral_expiration, comment_target }` —
  `wacore/src/types/message_ref.rs:191`; construtores `new` (`:204`,
  devolve `Result<_, MessageRefError>`) e `from_info` (`:231`);
  `MessageContext::message_ref()` — `src/bot.rs:226`;
  chave proto `MessageContext::message_key()` — `src/bot.rs:249`.
  Re-export público em `src/lib.rs:435-437` (`MessageId`, `MessageRef`).
- Edit: `Client::edit_message` — `src/client/messaging.rs:360`;
  `EditRequest<'a>` — `src/send/requests.rs:62` (com `with_secret` para
  edit encriptada, `:93`); atalho `MessageContext::edit_message`
  — `src/bot.rs:263`.
- React: `send_reaction` — `src/features/reaction.rs:22`;
  `MessageContext::react` (uso em `examples/demo.rs:199`).
- Delete/revoke: `revoke_message` — `src/send/actions.rs:30`;
  `MessageContext::revoke_message` — `src/bot.rs:285`.
- Reply com quote: `MessageContext::reply_quoting` — `src/bot.rs:203`
  (`build_quote_context`, `:211`).
- **NÃO TESTADO COM REDE.**

### 4.5 Read receipt

- Envio: `mark_message_read` — `src/receipt.rs:1294`;
  `mark_as_read` — `src/receipt.rs:1357`; variantes com visibilidade
  `:1304,1378`; `ReceiptVisibility` — `src/receipt.rs:49`;
  `mark_message_played` (áudio/vídeo) — `src/receipt.rs:1323`.
- Receção: `Event::Receipt` — `wacore/src/types/events.rs:1096`.
- **NÃO TESTADO COM REDE.**

### 4.6 Typing (chatstate) + presence (subscribe)

- Typing: `Client::chatstate()` — `src/features/chatstate.rs:67` →
  `Chatstate::send/send_composing/send_recording/send_paused`
  — `src/features/chatstate.rs:37,45,49,53` (`ChatActivity`).
- Presence própria: `Client::presence()` — `src/features/presence.rs:313`
  → `set(PresenceStatus)` `:83`, `set_available` `:119`,
  `set_unavailable` `:124`.
- Subscribe a outro JID: `subscribe(jid)` — `src/features/presence.rs:139`;
  `unsubscribe` — `:195`.
- Receção: `Event::ChatPresence`/`Event::Presence` —
  `wacore/src/types/events.rs:1109-1110`; `ChatStateEvent` re-exportado
  em `src/lib.rs:537`.
- **NÃO TESTADO COM REDE.**

### 4.7 Profile picture (lookup)

- `Client::pictures()` — `src/features/pictures.rs:63` →
  `Pictures::lookup` — `src/features/pictures.rs:53`;
  `ProfilePictureRequest` — `src/features/pictures.rs:95`;
  tipos `ProfilePictureLookup`/`ProfilePictureTarget` — `src/lib.rs:661,679`.
- Grupos: `Groups::get_profile_pictures` — `src/features/groups.rs:6396`.
- **NÃO TESTADO COM REDE.**

### 4.8 USync — about/status

- `Client::contacts()` — `src/features/contacts.rs:310` →
  `Contacts::get_user_info(&[Jid]) -> HashMap<Jid, UserInfo>` —
  `src/features/contacts.rs:231`. Comentário no código (`:245-246`):
  anexa tc-tokens "so the status/about of privacy-restricted contacts is
  returned, matching WA Web's USyncStatusProtocol.getUserElement".
- `is_on_whatsapp` (USync PN+LID em paralelo) — `src/features/contacts.rs:200-228`.
- **NÃO TESTADO COM REDE.**

### 4.9 Group metadata / participants

- `Client::groups()` — `src/features/groups.rs:6652` →
  `Groups::fetch_metadata(&Jid) -> GroupMetadata` —
  `src/features/groups.rs:4575`; batch em `:6317`.
- `GroupMetadata { id, subject, participants: Vec<GroupParticipant>,
  addressing_mode, creator, creator_pn, … }` —
  `src/features/groups.rs:1101-1109`; `GroupParticipant` — `:1293`.
- **NÃO TESTADO COM REDE.**

### 4.10 History-sync — forma do evento

- `Event::HistorySync(Box<LazyHistorySync>)` —
  `wacore/src/types/events.rs:1177`.
- `LazyHistorySync` — `wacore/src/types/events.rs:40`: guarda os bytes
  zlib (`compressed`), `decompressed_size`, `sync_type`, `chunk_order`,
  `progress`, `peer_data_request_session_id`; decode lazy com
  `get()`/`decompress()` (doc em `:30-39`).
- Hooks de durabilidade/captura independentes:
  `HistorySyncCaptureHook` — `src/types/durability_hook.rs:137`;
  `HistorySyncDurabilityHook` — `src/types/history_sync_durability.rs:70`;
  admissão `HistorySyncAdmission` — `src/types/history_sync_admission.rs:31`.
- Diferença face ao Baileys (`messaging-history.set` com mensagens já
  descodificadas): aqui o evento entrega o payload comprimido e o host
  descodifica (`get()` → `wa::HistorySync`). Adaptador tem de iterar
  chunks e mapear para o modelo próprio.
- **NÃO TESTADO COM REDE.**

### 4.11 Modelo LID/PN

- Equivalentes tipados de `participantAlt`/`remoteJidAlt`:
  `MessageSource.sender_alt: Option<Jid>` e
  `recipient_alt: Option<Jid>` — `wacore/src/types/message.rs:191,196`
  (com serialização validada em `:903-924`).
- Cache de mapeamento LID↔PN: `LidPnEntry`/`LearningSource` —
  `wacore/src/types/lid_pn.rs` (re-export `wacore/src/types/mod.rs:17`);
  módulo `lid_pn_cache` público — `src/lib.rs:686`.
- Modo de endereçamento do grupo: `AddressingMode::Lid` —
  `wacore/src/types/message.rs:62-63`; `GroupMetadata.creator_pn:
  Option<Jid>` — `src/features/groups.rs:1109`.
- **NÃO TESTADO COM REDE.**

### 4.12 Logout

- `Client::logout(&Arc<Self>) -> LogoutReport` —
  `src/client/lifecycle.rs:2014`; `LogoutReport` re-exportado em
  `src/lib.rs:508`. Evento `Event::LoggedOut` —
  `wacore/src/types/events.rs:1063`; callback do builder
  `on_logged_out` (uso em `examples/demo.rs:105-107`).
- Semântica: logout explícito devolve relatório tipado; logout remoto
  chega como evento. Não é um simples `sock.logout()` void do Baileys —
  o adaptador mapeia `LogoutReport` → resultado próprio.
- **NÃO TESTADO COM REDE.**

### 4.13 Sessão — SqliteStore

- `SqliteStore::open(database_url)` —
  `storages/sqlite-storage/src/sqlite_store.rs:1921` (impl em `:1636`).
- Features `sqlite-storage` / `sqlite-storage-bundled` —
  `Cargo.toml:249-250` do checkout; re-export no prelude —
  `src/lib.rs:736` (`SqliteStore`, `StoredDeviceSummary`).
- No build Windows da spike, `diesel` + `libsqlite3-sys` (SQLite C
  amalgamado via `cc`) compilaram e linkaram com MSVC — **prova de
  build**; `open()` **não foi executado** nesta spike (sem pair/rede).
- **NÃO TESTADO COM REDE** (runtime da sessão por testar).

## 5. Checklist Baileys → lib / gaps

| Capacidade (Baileys) | Estado na lib | Nota |
|---|---|---|
| Pair QR (`connection.update qr`) | OK (API) | `on_qr_code` callback + `Event::PairingQrCode` |
| Pairing code (`requestPairingCode`) | OK (API) | `with_pair_code` + `on_pair_code/_error/_refresh` |
| `sock.sendMessage` DM | OK (API) | `Client::send_message(Jid, Message)` |
| `sock.sendMessage` grupo | OK (API) | mesmo método; JID `g.us` |
| Imagem send | OK c/ adaptação | upload tipado; host monta `image_message` proto |
| Imagem download | OK (API) | `download()` / `download_to_writer()` |
| Edit message | OK (API) | `EditRequest`/`edit_message` por `MessageRef` |
| React | OK (API) | `send_reaction` / `ctx.react` |
| Delete (revoke) | OK (API) | `revoke_message` |
| Reply/quoting | OK (API) | `reply_quoting` / `build_quote_context` |
| Read receipt (`readMessages`) | OK (API) | `mark_message_read`/`mark_as_read` |
| Typing (`sendPresenceUpdate composing`) | OK (API) | `chatstate().send_composing()` |
| Presence subscribe | OK (API) | `presence().subscribe(jid)` |
| Profile picture (`profilePictureUrl`) | OK (API) | `pictures().lookup()` |
| USync about/status (`fetchStatus`) | OK (API) | `contacts().get_user_info()` |
| Group metadata/participants | OK (API) | `groups().fetch_metadata()` → `GroupMetadata` |
| History sync (`messaging-history.set`) | OK c/ adaptação | evento `LazyHistorySync` comprimido; host descodifica |
| LID/PN (`participantAlt`/`remoteJidAlt`) | OK (API) | `sender_alt`/`recipient_alt` + `LidPnCache` |
| Logout (`sock.logout`) | OK c/ adaptação | `logout() -> LogoutReport` + evento `LoggedOut` |
| Sessão/auth (`useMultiFileAuthState` equiv.) | OK (build) | `SqliteStore::open`; runtime não testado |
| VoIP/chamadas | **fora de âmbito** | requer feature `voip`; desativada por instrução da spike |

Gaps de adaptação (não bloqueantes, mas custo real de port):
1. **Não é drop-in do Baileys**: API por handles
   (`client.groups()`, `client.chatstate()`, `client.presence()`, …)
   e protos `waproto` em vez de objetos planos — é preciso uma camada
   adaptadora `sock.*` → lib.
2. **Media**: sem helper único de envio por bytes/URL; o host faz
   upload + montagem do proto `image_message`.
3. **History-sync**: payload lazy/comprimido; o host descodifica e
   traduz o modelo (≠ `messaging-history.set` já descodificado).
4. **`MessageRef` com lifetimes**: a ref empresta `&Jid`/`&MessageSource`
   — o adaptador deve guardar `(chat, id, sender)` próprios e
   reconstruir a ref por operação.
5. **MSRV apertado**: `rust-version = "1.95"` = toolchain local exato;
   downgrade de rustc parte o build (edition 2024).
6. **Windows "unqualified"** no upstream (`README.md:19`): esta spike
   compila, mas atualizações futuras podem regredir no Windows sem
   compromisso de suporte.

## 6. Veredicto

**GO** — pelos critérios definidos (compila em Windows x86_64-msvc +
API cobre o checklist): `cargo build --release` da crate pinada
(`8574c261…`, sem `voip`/`plugins`/`metrics`) terminou com **exit 0 em
143,6 s** no rustc 1.95.0 local, binário executável gerado, e a API
pública cobre pair QR/código, DM/grupo, media tipada, edit/react/
revoke/reply por `MessageRef`, receipts, typing/presence, profile
picture, USync, grupos, history-sync, LID/PN, logout e `SqliteStore`.

Condições honestas do GO:

- **Nada foi testado com rede** (sem número de teste): pair, envio,
  receção, history-sync real e `SqliteStore::open` em runtime estão
  por validar na Fase 1 com um número descartável.
- Tamanho/tempo do binário final de um bot completo não medidos
  (spike com GC de símbolos: 0,70 MiB não é representativo).
- Aceitar o custo da camada adaptadora (handles + protos + media +
  history-sync lazy) e o risco "Windows unqualified" do upstream.

Artefactos da spike (descartáveis, fora do repo):
`%TEMP%\opencode\wa-spike\` (crate + `target\`),
`%TEMP%\opencode\wa-spike-lib\` (checkout da tag para leitura de fonte).
