# cwa-telegram-ingest

Lightweight, single-binary Rust Telegram bot designed to run alongside **Calibre-Web Automated (CWA)** on a Synology NAS (Container Manager / Docker Compose).

Send an ebook to your Telegram bot from an authorized account: the bot downloads it to a staging folder, validates size and magic bytes, reads EPUB OPF metadata (`title`, `author`, `ISBN`), atomically moves it into CWA's ingest folder, and edits your Telegram message with `✅ Picked up by CWA` once CWA ingests it.

---

## Features

- **Tiny Footprint:** Pure-Rust dependencies (`tokio`, `teloxide` + `rustls`, `zip` + `zlib-rs`, `roxmltree`) compiled into a single static `musl` binary inside a minimal Alpine runtime image (~22 MB image, <10 MB idle RAM) with a built-in `--healthcheck` Docker probe. No inbound ports or webhooks needed.
- **Strict User Allowlist:** Only numeric Telegram user IDs listed in `ALLOWED_USER_IDS` can run commands or upload files. Unknown senders are silently ignored by default.
- **Atomic Ingest Safety:**
  - Streams uploads into `STAGING_DIR/.part-*.tmp` with hard byte-cap enforcement and `fsync`.
  - Verifies magic bytes and structure (`.epub`/`.kepub` ZIP + `META-INF/container.xml` + OPF package, `.pdf`, `.mobi`/`.azw3`, `.cbz`, `.cbr`).
  - Sanitizes filenames (strips path traversal and SMB-illegal characters, normalizes whitespace, caps length to 140 bytes for Synology eCryptfs compatibility).
  - Atomically places files into `INGEST_DIR` using Linux `renameat2(..., RENAME_NOREPLACE)` with numeric/timestamp collision suffixes (`Book_1.epub`) so existing files are never overwritten and CWA's `inotify` watcher never sees partial downloads.
- **EPUB Quick Inspection:** Extracts `dc:title`, `dc:creator`, and `dc:identifier`/ISBN (EPUB 2 & EPUB 3) with zip-bomb and XML entity-expansion guards, replying immediately with `Queued: *Title* by Author`.
- **Ingest Confirmation Watcher:** Polls `INGEST_DIR` until CWA picks up the file (or warns on timeout), persisting active watches to JSON across restarts. Optional read-only `CALIBRE_LIBRARY_DIR` scan notes the newly created `Author/Title (ID)` folder without ever opening or touching `metadata.db`.
- **Zero Token Leakage:** Custom `Debug` redaction plus a token-scrubbing `tracing` stdout writer ensure `TELEGRAM_BOT_TOKEN` never appears in container logs.

---

## Synology NAS Setup (DSM 7 / Container Manager)

### 1. Shared Folder Layout & Why One Parent Mount Matters

In Linux Docker, if you bind-mount two separate folders (e.g. `/volume1/books/staging:/data/staging` and `/volume1/books/cwa-book-ingest:/data/ingest`), the Linux kernel treats them as separate mount points and fails `rename(2)` with `EXDEV` (`Invalid cross-device link`)—even when both live on `/volume1`!

Instead, keep your directories under one shared parent folder on your NAS and **mount the parent folder once** as `/data`:

```text
/volume1/books/
├── staging/            <-- cwa-telegram-ingest writes partial downloads here (/data/staging)
├── cwa-book-ingest/    <-- cwa-telegram-ingest atomically renames here (/data/cwa-book-ingest)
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

At startup, `cwa-telegram-ingest` automatically checks that `STAGING_DIR` and `INGEST_DIR` exist, are writable (without creating spurious `inotify` probe files inside `INGEST_DIR`), and sit on the same filesystem mount.

### 3. Deploy from GitHub Container Registry (`ghcr.io`)

GitHub Actions automatically builds and publishes multi-arch (`linux/amd64` and `linux/arm64`) images to:

```text
ghcr.io/notswedishbacon/cwa-telegram-ingest:latest
```

#### Package Visibility & Private Pull Authentication

New GHCR packages inherit repository visibility (or default to private on first push):

- **Option A — Make the package public (no login required on NAS):**
  1. Open your GitHub profile → **Packages** → **`cwa-telegram-ingest`** → **Package settings**.
  2. Scroll to **Danger Zone → Change visibility** and select **Public**.
- **Option B — Keep the package private (authenticate with a PAT):**
  1. On GitHub, go to **Settings → Developer settings → Personal access tokens → Tokens (classic)** and generate a token with ONLY the **`read:packages`** scope.
  2. SSH into your Synology NAS (or add `https://ghcr.io` under **Container Manager → Registry → Add → Edit**) and log in:
     ```bash
     echo "ghp_YOUR_READ_PACKAGES_PAT" | sudo docker login ghcr.io -u notswedishbacon --password-stdin
     ```
     *(Tip: Run `sudo docker login` as `root` if DSM Task Scheduler or Container Manager pulls images as root.)*

#### Pull & Start with Docker Compose

1. Create a Telegram bot via [@BotFather](https://t.me/BotFather) to get `TELEGRAM_BOT_TOKEN`.
2. Message [@userinfobot](https://t.me/userinfobot) to get your numeric Telegram user ID for `ALLOWED_USER_IDS`.
3. Copy `docker-compose.yml` and `.env.example` (as `.env`) onto your NAS (e.g. `/volume1/docker/cwa-telegram-ingest/`):
   ```bash
   mkdir -p /volume1/docker/cwa-telegram-ingest
   cd /volume1/docker/cwa-telegram-ingest
   # Copy docker-compose.yml and .env.example here, then edit .env:
   cp .env.example .env
   ```
4. Pull the prebuilt image and start the container (via SSH or **Container Manager → Project**):
   ```bash
   sudo docker compose pull && sudo docker compose up -d
   ```
   *(To build locally on-host instead of pulling from GHCR, uncomment `build: .` in `docker-compose.yml` and run `docker compose up -d --build`.)*

#### Optional: Automated Updates via DSM Task Scheduler

To keep `cwa-telegram-ingest` updated automatically on Synology DSM:

1. Open **Control Panel → Task Scheduler → Create → Scheduled Task → User-defined script**.
2. **General:** Task name `Update cwa-telegram-ingest`, User `root`.
3. **Schedule:** e.g. Weekly or Daily at `04:30`.
4. **Task Settings → Run command:**
   ```bash
   #!/bin/sh
   set -eu
   cd /volume1/docker/cwa-telegram-ingest
   /usr/local/bin/docker compose pull -q
   /usr/local/bin/docker compose up -d --remove-orphans
   /usr/local/bin/docker image prune -f
   ```

---

## Bot Usage

- **Upload an Ebook:** Send any allowed file (`.epub` by default) as a **Document/File attachment** in Telegram.
  - Immediate reply: `Queued: *Dune* by Frank Herbert`
  - Follow-up edit when CWA ingests it: `✅ Picked up by CWA` (plus `📚 Appeared in library: Frank Herbert/Dune (42)` if `CALIBRE_LIBRARY_DIR` is mounted).
  - Timeout warning if CWA hasn't picked it up: `⚠️ Still in ingest after 5m — check CWA logs`.
- **`/status`:** Displays bot uptime, `STAGING_DIR`/`INGEST_DIR` writable & same-mount health, optional `CALIBRE_LIBRARY_DIR` readability, and currently watched files.
- **`/help`:** Displays allowed extensions and maximum upload size.

---

## Configuration Reference

| Variable | Required | Default | Description |
| --- | :---: | --- | --- |
| `TELEGRAM_BOT_TOKEN` | **Yes** | — | Bot token from `@BotFather` (fallback: `TELOXIDE_TOKEN`). Never logged. |
| `ALLOWED_USER_IDS` | **Yes** | — | Comma-separated numeric Telegram `i64` user IDs (e.g. `12345678,87654321`). |
| `TELEGRAM_API_URL` | No | *(official API)* | Optional custom `http://` or `https://` Telegram Bot API base URL (e.g. local Bot API server for >20 MB files). |
| `CWA_INGEST_IMAGE` | No | `ghcr.io/notswedishbacon/cwa-telegram-ingest:latest` | Image pulled by `docker-compose.yml` (pin `:v0.1.0` or override for forks). |
| `ALLOWED_EXTENSIONS` | No | `epub` | Comma-separated formats (e.g. `epub,kepub,mobi,azw3,pdf,cbz,cbr`). |
| `MAX_FILE_MB` | No | `20` | Max upload size in MiB (standard cloud Telegram Bot API limit is `20`). |
| `STAGING_DIR` | No | `/data/staging` | Directory for partial downloads; must share mount with `INGEST_DIR`. |
| `INGEST_DIR` | No | `/data/ingest` | CWA ingest folder inside the container (`/data/cwa-book-ingest` in Compose). |
| `CALIBRE_LIBRARY_DIR` | No | *(unset)* | Optional read-only Calibre library path for folder appearance confirmation. |
| `WATCH_POLL_SECS` | No | `5` | Poll interval (seconds) checking whether CWA picked up queued files. |
| `WATCH_TIMEOUT_SECS` | No | `300` | Timeout (seconds) before sending a stuck-in-ingest notice. |
| `WATCH_STATE_FILE` | No | `${STAGING_DIR}/.cwa-watch-state.json` | Crash/restart persistence file for active watches (`none` to disable; must not reside inside `INGEST_DIR`). |
| `REJECT_UNAUTHORIZED` | No | `false` | Reply `⛔ Unauthorized.` instead of silently ignoring unknown users. |
| `PUID` / `PGID` | No | `1026` / `100` (Compose) | Effective UID/GID (used by Compose `user:` or dropped at startup if UID 0). |
| `UMASK` | No | `002` | Octal process umask applied at startup (`002` or `022`). |
| `TZ` | No | `UTC` | IANA timezone for local container log timestamps (e.g. `Europe/Stockholm`). |
| `RUST_LOG` | No | `cwa_telegram_ingest=info,teloxide=warn` | `tracing` log filter. |

---

## Local Development & Testing

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```