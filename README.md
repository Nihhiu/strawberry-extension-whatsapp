# WhatsApp extension for Strawberry

> **0.4.0 (Rust sidecar):** the Node/Baileys bridge has been replaced by a
> single Rust sidecar binary (`sidecar/`, built on the
> [whatsapp-rust](https://github.com/oxidezap/whatsapp-rust) library, MIT).
> **Upgrading from 0.3.x requires linking again with the QR code** — the old
> Baileys session is incompatible with the new session store. Your locally
> stored history, contacts and cached media files are imported and kept.
> The Node implementation (`server.mjs`) is retained in this repository and
> its release workflow remains available as the rollback path during the
> transition. Media received under 0.3.x that was never downloaded to the
> local cache cannot be re-downloaded by the Rust sidecar (the old Baileys
> raw references are not reusable); cached files keep working.

Official experimental extension that connects your personal WhatsApp account to
[Strawberry](https://github.com/Nihhiu/Strawberry) using the multi-device
WhatsApp Web protocol (formerly via **Baileys**, now via the Rust
whatsapp-rust library). It exposes the Strawberry Bridge v1.7 contract on
`http://127.0.0.1:8791` (or over stdio when the host launches it with
`STRAWBERRY_TRANSPORT=stdio`). The unofficial-automation account risk is
unchanged.

Strawberry was originally created by [Nihhiu](https://github.com/Nihhiu) and
this extension was extracted from the
[Nihhiu/Strawberry](https://github.com/Nihhiu/Strawberry) repository. It is
licensed under **GPL-3.0** (see `LICENSE`).

## Features and honest limits

- Chats and groups, real-time messages, text sending, attachments with bytes
  (image, audio/voice, video, document), edit, delete, reactions, replies,
  typing and read receipts, per the bridge protocol.
- Contacts and groups in **New Message**: address-book contacts
  (`contacts.upsert`/`contacts.update`, app-state snapshot) and all
  participating groups are listed as zero-activity conversations (never in the
  Inbox), so a chat can be started with anyone without cluttering the Inbox.
  LID↔PN aliases are resolved locally to avoid duplicates and show real names.
- Profile photos: fetched in the background via the protocol library's
  profile-picture lookup (preview), cached under `session/media/` and served through `/media/avatar-…`
  (`getMedia`). Contacts/groups without a visible photo (privacy or none) fall
  back to initials. LID↔PN aliases are tried before giving up.
- History: whatever WhatsApp syncs on login (`messaging-history.set`);
  no deep per-conversation backfill.
- Unofficial client: there is a low but real risk that WhatsApp restricts your
  account for automation. Use it for personal use at human volume.
- The extension is removable: the Strawberry core does not depend on it.

## Install via Strawberry catalog

1. Open Strawberry and go to **Extensions**.
2. Find **WhatsApp** in the official catalog and install it. Strawberry
   downloads the release zip (`manifest.json`, the `server` binary,
   `LICENSE`), which runs without Node or `node_modules` on the host.
3. Open **Extensions → WhatsApp → Connect** and scan the QR code with your
   phone (**WhatsApp → Settings → Linked devices**).

## Local development

Rust sidecar (primary implementation):

```bash
cd sidecar
cargo test --locked                          # contract/normalize/store tests (offline backend)
cargo test --locked --features whatsapp      # + real whatsapp-rust backend compiles/tests
cargo run --release --features whatsapp      # HTTP bridge on http://127.0.0.1:8791
```

Offline boot without touching WhatsApp:

```bash
STRAWBERRY_OFFLINE=1 cargo run --release --features whatsapp
```

Legacy Node bridge (rollback, kept intact):

```bash
npm install
npm start          # HTTP bridge on http://127.0.0.1:8791
npm test           # normalization fixtures + offline boot test
npm run bundle     # self-contained build/server.mjs via esbuild
```

Offline boot of the Node bridge: `STRAWBERRY_OFFLINE=1 npm start`.

Environment variables:

- `PORT` — HTTP port (default `8791`).
- `STRAWBERRY_TRANSPORT=stdio` — expose the bridge as NDJSON on stdin/stdout.
- `STRAWBERRY_ACCOUNT_ID` — account identifier passed by the host.
- `STRAWBERRY_SESSION_DIR` / `WHATSAPP_SESSION_DIR` — override the session
  directory (default is `./session` next to `server.mjs`).
- `STRAWBERRY_OFFLINE=1` — test mode without connecting to WhatsApp.

Smoke-test over stdio (PowerShell):

```powershell
$env:STRAWBERRY_TRANSPORT = "stdio"
$env:STRAWBERRY_ACCOUNT_ID = "test"
$env:STRAWBERRY_OFFLINE = "1"
'{"id":1,"method":"health","params":{}}' | .\sidecar\target\release\server.exe
# legacy Node bundle: '{"id":1,"method":"health","params":{}}' | node build/server.mjs
```

The bridge answers with `{"id":1,"result":{"ok":true}}` on stdout.

## Releasing / versioning

Releases are built by GitHub Actions when a `v*` tag is pushed. Two workflows
run on the same tag:

- `.github/workflows/rust-sidecar.yml` — tests (`cargo test --locked`, with and
  without `--features whatsapp`), builds the Rust sidecar for Windows x64,
  Linux x64/arm64 and macOS x64/arm64, and publishes per-target zips
  `whatsapp-<version>-<target>.zip` (manifest + `server`/`server.exe` +
  LICENSE) plus `SHA256SUMS`.
- `.github/workflows/release.yml` — the legacy Node bundle
  `whatsapp-<version>.zip` (`server.mjs`), kept as the documented rollback
  path during the transition.

> Known gap: the Strawberry core catalog currently references a single
> `packageUrl` per extension, with no per-OS/arch asset selection. Until the
> core gains target-based asset selection, only one per-target zip can be
> referenced from the catalog at a time.

Zip layout at the root:

```
manifest.json
server        (or server.exe on Windows)
LICENSE
```

To cut a release:

1. Bump the version in both `manifest.json` and `package.json` (e.g. `0.1.0`
   → `0.1.1`).
2. Commit the change.
3. Tag and push:

   ```bash
   git tag v0.1.1
   git push origin v0.1.1
   ```

4. The GitHub Actions workflow creates the GitHub Release with the zip asset
   attached.

## Security and session notes

- The WhatsApp session is stored in `./session/` (or
  `$STRAWBERRY_SESSION_DIR`): the Rust sidecar keeps its protocol session in
  a SQLite file there and the bridge history in `bridge-store.sqlite3`
  (with a `bridge-store.json` mirror for rollback compatibility).
  **Treat the session folder as a secret and never commit it.** It is
  ignored by `.gitignore`.
- On logout or when WhatsApp invalidates the session (401), the sidecar
  clears the protocol session and starts pairing again with a fresh QR
  code. Locally stored history is kept on 401; explicit logout clears the
  bridge store as well.
- The HTTP bridge binds to `127.0.0.1` only. Set `STRAWBERRY_BRIDGE_TOKEN` to
  require a bearer token on HTTP endpoints (stdio mode uses the host's local
  pipe instead). The token does not provide TLS.
- The store keeps cached chats/messages locally; media files live under
  `session/media/` (same layout as the Node bridge).

## Provenance and license

Extracted from [Nihhiu/Strawberry](https://github.com/Nihhiu/Strawberry)
(`bridges/whatsapp` and shared `bridges/common` harness files). Licensed under
the GNU General Public License v3.0 — see `LICENSE`.
