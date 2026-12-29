# cwa-discord

Lightweight, single-binary Rust Discord bot designed to run alongside **Calibre-Web Automated (CWA)** on a Synology NAS (Container Manager / Docker Compose).

Configure an upload channel with `/set-channel` in an approved Discord server: any member can upload `.epub` (or other allowed) files to that channel. The bot downloads the attachment to a staging folder, validates size and magic bytes, reads EPUB OPF metadata (`title`, `author`, `ISBN`), atomically moves it into CWA's ingest folder, watches for CWA pickup, deletes the user's original message containing the ebook attachment, and retains a clean confirmation message (`✅ This book was uploaded successfully.`) in the channel.

---

## Features

- **Tiny Footprint:** Pure-Rust dependencies (`tokio`, `twilight` + `rustls`, `zip` + `zlib-rs`, `roxmltree`) compiled into a single static `musl` binary inside a minimal Alpine runtime image with a built-in `--healthcheck` Docker probe. No inbound ports or webhooks needed.
- **Strict Server Allowlist with Auto-Leave:** Only Discord server (guild) IDs listed in `ALLOWED_SERVER_IDS` are permitted. If the bot is in or invited to any unapproved server, it **immediately leaves** that server.
- **Per-Server Upload Channel (`/set-channel`):** Server admins (`Manage Channels` permission) run `/set-channel` (optionally picking a channel, defaulting to the current channel). Any member of the server can then upload ebooks to that channel. Channel assignments are persisted to JSON across restarts.
- **Clean Channel History:** Once CWA picks up the file from `INGEST_DIR`, the bot deletes the user's original message with the `.epub` attachment and updates its status message to `✅ This book was uploaded successfully.` (plus `📚 Appeared in library: Author/Title (ID)` if `CALIBRE_LIBRARY_DIR` is mounted).
- **Atomic Ingest Safety:**
  - Streams uploads into `STAGING_DIR/.part-*.tmp` with hard byte-cap enforcement and `fsync`.
  - Verifies magic bytes and structure (`.epub`/`.kepub` ZIP + `META-INF/container.xml` + OPF package, `.pdf`, `.mobi`/`.azw3`, `.cbz`, `.cbr`).
  - Sanitizes filenames (strips path traversal and SMB-illegal characters, normalizes whitespace, caps length to 140 bytes for Synology eCryptfs compatibility).
  - Atomically places files into `INGEST_DIR` using Linux `renameat2(..., RENAME_NOREPLACE)` with numeric/timestamp collision suffixes (`Book_1.epub`) so existing files are never overwritten and CWA's `inotify` watcher never sees partial downloads.
- **EPUB Quick Inspection:** Extracts `dc:title`, `dc:creator`, and `dc:identifier`/ISBN (EPUB 2 & EPUB 3) with zip-bomb and XML entity-expansion guards.
- **Zero Token Leakage:** Custom `Debug` redaction plus a token-scrubbing `tracing` stdout writer ensure `DISCORD_BOT_TOKEN` never appears in container logs.

---

## Discord Bot Setup

1. Go to the [Discord Developer Portal](https://discord.com/developers/applications) and create a new application.
2. Under **Bot**:
   - Copy the **Bot Token** for `DISCORD_BOT_TOKEN`.
   - Enable **Message Content Intent** under *Privileged Gateway Intents* (required so the bot can read file attachments on messages in the configured channel).
3. Under **OAuth2 → URL Generator**:
   - Scopes: `bot`, `applications.commands`
   - Bot Permissions:
     - **View Channels**
     - **Send Messages**
     - **Manage Messages** *(required to delete the original user message containing the `.epub` attachment once ingested)*
     - **Read Message History**
4. Copy your Discord server's numeric ID (enable **Developer Mode** in Discord settings, right-click the server icon → **Copy Server ID**) and set `ALLOWED_SERVER_IDS` in `.env`.
5. Invite the bot to your approved server using the generated OAuth2 URL, then run `/set-channel` in the desired upload channel.

---

## Synology NAS Setup (DSM 7 / Container Manager)

### 1. Shared Folder Layout & Why One Parent Mount Matters

In Linux Docker, if you bind-mount two separate folders (e.g. `/volume1/books/staging:/data/staging` and `/volume1/books/cwa-book-ingest:/data/ingest`), the Linux kernel treats them as separate mount points and fails `rename(2)` with `EXDEV` (`Invalid cross-device link`)—even when both live on `/volume1`!

Instead, keep your directories under one shared parent folder on your NAS and **mount the parent folder once** as `/data`:

```text
/volume1/books/
├── staging/            <-- cwa-discord writes partial downloads & state JSON here (/data/staging)
├── cwa-book-ingest/    <-- cwa-discord atomically renames here (/data/cwa-book-ingest)
│                           AND CWA mounts /volume1/books/cwa-book-ingest:/cwa-book-ingest
└── calibre-library/    <-- CWA's library (optional :ro mount for folder confirmation)
```

Create the directories via DSM File Station or SSH:

```bash
mkdir -p /volume1/books/staging /volume1/books/cwa-book-ingest
```

### 2. Synology `PUID`, `PGID`, and Shared Folder Permissions

Calibre-Web Automated must be able to **read and delete** files moved into `cwa-book-ingest`.

1. Find the `PUID` and `PGID` used by your CWA container (or run `id` over SSH on your Synology NAS — typically `uid=1026(admin)` and `gid=100(users)`).
2. Set the same `PUID`, `PGID`, and `UMASK=002` in `.env`.
   - `UMASK=002` creates ingested files with `rw-rw-r--` (`0664`), ensuring both the user (`PUID`) and Synology's `users` group (`PGID=100`) have read/write/delete permissions.
3. On DSM Shared Folders using Synology ACLs (**Control Panel → Shared Folder → books → Edit → Permissions**), ensure the user matching `PUID` has **Read/Write** access to `/volume1/books`.

At startup, `cwa-discord` automatically checks that `STAGING_DIR` and `INGEST_DIR` exist, are writable (without creating spurious `inotify` probe files inside `INGEST_DIR`), and sit on the same filesystem mount.

### 3. Deploy from GitHub Container Registry (`ghcr.io`)

GitHub Actions automatically builds and publishes multi-arch (`linux/amd64` and `linux/arm64`) images to:

```text
ghcr.io/notswedishbacon/cwa-discord:latest
```

Copy `docker-compose.yml` and `.env.example` (as `.env`) onto your NAS (e.g. `/volume1/docker/cwa-discord/`), fill in `DISCORD_BOT_TOKEN` and `ALLOWED_SERVER_IDS`, and start the container:

```bash
sudo docker compose pull && sudo docker compose up -d
```

*(To build locally on-host instead of pulling from GHCR, uncomment `build: .` in `docker-compose.yml` and run `docker compose up -d --build`.)*

---

## Bot Usage

- **`/set-channel [channel]`:** *(Requires `Manage Channels`)* Sets the channel where members can upload ebooks (defaults to the current channel if omitted).
- **Upload an Ebook:** Any member of the server can post an allowed file (`.epub` by default) as an attachment in the configured channel.
  - Immediate status message: `📖 **Dune** by Frank Herbert` + `⏳ Waiting for CWA ingest...`
  - Once CWA ingests it: the user's original message with the attachment is **deleted**, and the status message is updated to `✅ This book was uploaded successfully.` (plus `📚 Appeared in library: Frank Herbert/Dune (42)` if `CALIBRE_LIBRARY_DIR` is mounted).
  - Timeout warning if CWA hasn't picked it up: `⚠️ Still in ingest after 5m — check CWA logs` (the original message is kept).
- **`/status`:** Displays bot uptime, configured upload channel, `STAGING_DIR`/`INGEST_DIR` writable & same-mount health, optional `CALIBRE_LIBRARY_DIR` readability, and currently watched files.
- **`/help`:** Displays the configured upload channel, allowed extensions, and maximum upload size.

---

## Configuration Reference

| Variable | Required | Default | Description |
| --- | :---: | --- | --- |
| `DISCORD_BOT_TOKEN` | **Yes** | — | Bot token from the Discord Developer Portal (fallback: `DISCORD_TOKEN`). Never logged. |
| `ALLOWED_SERVER_IDS` | **Yes** | — | Comma-separated numeric Discord server (guild) IDs (fallback: `ALLOWED_GUILD_IDS`). Bot immediately leaves any unapproved server. |
| `CWA_INGEST_IMAGE` | No | `ghcr.io/notswedishbacon/cwa-discord:latest` | Image pulled by `docker-compose.yml` (pin `:v0.1.0` or override for forks). |
| `ALLOWED_EXTENSIONS` | No | `epub` | Comma-separated formats (e.g. `epub,kepub,mobi,azw3,pdf,cbz,cbr`). |
| `MAX_FILE_MB` | No | `25` | Max upload size in MiB. |
| `STAGING_DIR` | No | `/data/staging` | Directory for partial downloads; must share mount with `INGEST_DIR`. |
| `INGEST_DIR` | No | `/data/ingest` | CWA ingest folder inside the container (`/data/cwa-book-ingest` in Compose). |
| `CALIBRE_LIBRARY_DIR` | No | *(unset)* | Optional read-only Calibre library path for folder appearance confirmation. |
| `WATCH_POLL_SECS` | No | `5` | Poll interval (seconds) checking whether CWA picked up queued files. |
| `WATCH_TIMEOUT_SECS` | No | `300` | Timeout (seconds) before sending a stuck-in-ingest notice. |
| `WATCH_STATE_FILE` | No | `${STAGING_DIR}/.cwa-watch-state.json` | Crash/restart persistence file for active watches (`none` to disable; must not reside inside `INGEST_DIR`). |
| `CHANNEL_STATE_FILE` | No | `${STAGING_DIR}/.cwa-channels.json` | Persistence file for `/set-channel` mappings (must not reside inside `INGEST_DIR`). |
| `PUID` / `PGID` | No | `1026` / `100` (Compose) | Effective UID/GID (used by Compose `user:` or dropped at startup if UID 0). |
| `UMASK` | No | `002` | Octal process umask applied at startup (`002` or `022`). |
| `TZ` | No | `UTC` | IANA timezone for local container log timestamps (e.g. `Europe/Stockholm`). |
| `RUST_LOG` | No | `cwa_discord=info,twilight_gateway=warn,twilight_http=warn` | `tracing` log filter. |

---

## Local Development & Testing

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```