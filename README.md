# WhatsApp extension for Strawberry

Official experimental extension that connects your personal WhatsApp account to
[Strawberry](https://github.com/Nihhiu/Strawberry) using **Baileys** (the
multi-device WhatsApp Web protocol). It exposes the Strawberry Bridge v1.1
contract on `http://127.0.0.1:8791` (or over stdio when the host launches it
with `STRAWBERRY_TRANSPORT=stdio`).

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
- Profile photos: fetched in the background via Baileys `profilePictureUrl`
  (preview URL), cached under `session/media/` and served through `/media/avatar-…`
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
   downloads the release zip (`manifest.json`, bundled `server.mjs`,
   `LICENSE`), which runs without `node_modules` on the host.
3. Open **Extensions → WhatsApp → Connect** and scan the QR code with your
   phone (**WhatsApp → Settings → Linked devices**).

## Local development

```bash
npm install
npm start          # HTTP bridge on http://127.0.0.1:8791
npm test           # normalization fixtures + offline boot test
npm run bundle     # self-contained build/server.mjs via esbuild
```

Offline boot without touching WhatsApp:

```bash
STRAWBERRY_OFFLINE=1 npm start
```

Environment variables:

- `PORT` — HTTP port (default `8791`).
- `STRAWBERRY_TRANSPORT=stdio` — expose the bridge as NDJSON on stdin/stdout.
- `STRAWBERRY_ACCOUNT_ID` — account identifier passed by the host.
- `STRAWBERRY_SESSION_DIR` / `WHATSAPP_SESSION_DIR` — override the session
  directory (default is `./session` next to `server.mjs`).
- `STRAWBERRY_OFFLINE=1` — test mode without connecting to WhatsApp.

Smoke-test the bundle over stdio (PowerShell):

```powershell
$env:STRAWBERRY_TRANSPORT = "stdio"
$env:STRAWBERRY_ACCOUNT_ID = "test"
'{"id":1,"method":"health","params":{}}' | node build/server.mjs
```

The bridge answers with `{"id":1,"result":{"ok":true}}` on stdout.

## Releasing / versioning

Releases are built by GitHub Actions (`.github/workflows/release.yml`) when a
`v*` tag is pushed. The workflow runs the tests, bundles `server.mjs` with
esbuild, checks that the tag matches `manifest.json`'s `version`, and publishes
`whatsapp-<version>.zip` with this layout at the zip root:

```
manifest.json
server.mjs   (bundled)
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

- The WhatsApp session (Baileys credentials) is stored in `./session/` (or
  `$STRAWBERRY_SESSION_DIR`). **Treat it as a secret and never commit it.**
  It is ignored by `.gitignore`.
- On logout or when WhatsApp invalidates the session, the bridge clears the
  local session folder and starts pairing again with a fresh QR code.
- The HTTP bridge binds to `127.0.0.1` only. Set `STRAWBERRY_BRIDGE_TOKEN` to
  require a bearer token on HTTP endpoints (stdio mode uses the host's local
  pipe instead). The token does not provide TLS.
- The store (`session/bridge-store.json`) keeps cached chats/messages locally.

## Provenance and license

Extracted from [Nihhiu/Strawberry](https://github.com/Nihhiu/Strawberry)
(`bridges/whatsapp` and shared `bridges/common` harness files). Licensed under
the GNU General Public License v3.0 — see `LICENSE`.
