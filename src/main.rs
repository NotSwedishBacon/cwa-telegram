mod bot;
mod config;
mod epub;
mod ingest;
mod watcher;

use std::env;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{Local, SecondsFormat};
use teloxide::prelude::*;
use teloxide::utils::command::BotCommands;
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::watch;
use tracing::{error, info, warn};
use tracing_subscriber::fmt::format::Writer as FmtWriter;
use tracing_subscriber::fmt::time::FormatTime;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::EnvFilter;

use crate::bot::{build_dispatcher, AppState, Command};
use crate::config::{Config, SecretString, DEFAULT_INGEST_DIR, DEFAULT_STAGING_DIR};
use crate::ingest::{check_directories_sync, startup_directory_check, IngestManager};
use crate::watcher::{redact_error, redact_secret, TeloxideNotifier, WatcherManager};

const DOWNLOAD_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const DOWNLOAD_READ_TIMEOUT: Duration = Duration::from_secs(30);

fn main() -> ExitCode {
    if env::args().nth(1).as_deref() == Some("--healthcheck") {
        return run_healthcheck();
    }

    let config = match Config::from_env() {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("Configuration error: {err}");
            return ExitCode::from(2);
        }
    };

    apply_umask(config.umask);

    let privilege_warning = match maybe_drop_privileges(config.puid, config.pgid) {
        Ok(warning) => warning,
        Err(err) => {
            eprintln!("Privilege drop error: {err}");
            return ExitCode::from(3);
        }
    };

    init_tracing(config.bot_token.clone());

    if let Some(warning) = privilege_warning {
        warn!("{warning}");
    }

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            error!(error = %err, "Failed to initialize Tokio async runtime");
            return ExitCode::from(1);
        }
    };

    runtime.block_on(async_main(config))
}

/// Lightweight container health probe (`cwa-telegram-ingest --healthcheck`).
/// Verifies `STAGING_DIR` and `INGEST_DIR` writability and shared mount without creating
/// files inside `INGEST_DIR` or requiring Telegram credentials.
fn run_healthcheck() -> ExitCode {
    let staging_dir = env::var("STAGING_DIR")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_STAGING_DIR));
    let ingest_dir = env::var("INGEST_DIR")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_INGEST_DIR));
    let library_dir = env::var("CALIBRE_LIBRARY_DIR")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);

    let health = check_directories_sync(&staging_dir, &ingest_dir, library_dir.as_deref(), false);
    if health.is_healthy() && health.same_filesystem {
        ExitCode::SUCCESS
    } else {
        if let Err(err) = &health.staging_writable {
            eprintln!("healthcheck: staging_dir failed: {err}");
        }
        if let Err(err) = &health.ingest_writable {
            eprintln!("healthcheck: ingest_dir failed: {err}");
        }
        if !health.same_filesystem {
            eprintln!(
                "healthcheck: mount check failed: {}",
                health.filesystem_note
            );
        }
        ExitCode::from(1)
    }
}

async fn async_main(config: Config) -> ExitCode {
    let (euid, egid) = current_uid_gid();
    info!(
        version = env!("CARGO_PKG_VERSION"),
        euid,
        egid,
        config = ?config,
        "Starting cwa-telegram-ingest"
    );

    let health = startup_directory_check(
        &config.staging_dir,
        &config.ingest_dir,
        config.calibre_library_dir.as_deref(),
    );
    if health.same_directory_alias {
        error!(
            staging_dir = %config.staging_dir.display(),
            ingest_dir = %config.ingest_dir.display(),
            "STAGING_DIR and INGEST_DIR resolve to the exact same directory (inode); configure separate directories."
        );
        return ExitCode::from(4);
    }
    if let Err(ref err) = health.staging_writable {
        error!(
            staging_dir = %config.staging_dir.display(),
            euid,
            egid,
            error = %err,
            "STAGING_DIR failed startup check. Ensure volume is mounted and writable by PUID:PGID."
        );
        return ExitCode::from(4);
    }
    if let Err(ref err) = health.ingest_writable {
        error!(
            ingest_dir = %config.ingest_dir.display(),
            euid,
            egid,
            error = %err,
            "INGEST_DIR failed startup check. Ensure volume exists, is mounted, and is writable by PUID:PGID."
        );
        return ExitCode::from(4);
    }
    if health.same_filesystem {
        info!(
            staging_dir = %config.staging_dir.display(),
            ingest_dir = %config.ingest_dir.display(),
            detail = %health.filesystem_note,
            "Startup filesystem check passed (STAGING_DIR and INGEST_DIR are writable and share a mount)"
        );
    }

    let mut bot = Bot::new(config.bot_token.expose());
    if let Some(ref api_url) = config.telegram_api_url {
        bot = bot.set_api_url(api_url.clone());
    }

    let download_bot = match build_download_bot(&config) {
        Ok(b) => b,
        Err(err) => {
            error!(error = %err, "Failed to initialize HTTP download client");
            return ExitCode::from(1);
        }
    };

    // Install SIGINT/SIGTERM handlers once so no shutdown signal can be missed between phases.
    let mut shutdown_rx = spawn_shutdown_listener();

    let bot_username =
        match wait_for_telegram_ready(&bot, &config.bot_token, &mut shutdown_rx).await {
            TelegramReadyOutcome::Connected { username } => username,
            TelegramReadyOutcome::ShutdownRequested => {
                info!("cwa-telegram-ingest shut down cleanly before polling started");
                return ExitCode::SUCCESS;
            }
            TelegramReadyOutcome::FatalAuthError => {
                return ExitCode::from(5);
            }
        };

    if let Err(err) = bot.set_my_commands(Command::bot_commands()).await {
        let safe_err = redact_error(&err, config.bot_token.expose());
        warn!(
            error = %safe_err,
            "Failed to register Telegram bot command menu (commands still work manually)"
        );
    }

    let notifier = Arc::new(TeloxideNotifier::new(bot.clone(), config.bot_token.clone()));
    let watcher = WatcherManager::new(
        config.ingest_dir.clone(),
        config.calibre_library_dir.clone(),
        config.watch_state_file.clone(),
        config.watch_poll_interval,
        config.watch_timeout,
        notifier,
    );
    watcher.restore_persisted_watches().await;

    let ingest = IngestManager::new(
        config.staging_dir.clone(),
        config.ingest_dir.clone(),
        config.calibre_library_dir.clone(),
        config.allowed_extensions.clone(),
        config.max_file_bytes,
    );

    let state = Arc::new(AppState {
        config,
        bot_username,
        download_bot,
        ingest,
        watcher: Arc::clone(&watcher),
        started_at: Instant::now(),
    });

    if *shutdown_rx.borrow() {
        info!("Shutdown requested during startup; skipping polling");
        watcher.shutdown().await;
        return ExitCode::SUCCESS;
    }

    let mut dispatcher = build_dispatcher(bot, state);
    let shutdown_token = dispatcher.shutdown_token();

    tokio::spawn(async move {
        if wait_for_shutdown_flag(&mut shutdown_rx).await {
            info!("Shutdown signal received; stopping Telegram long-polling...");
            if let Ok(fut) = shutdown_token.shutdown() {
                fut.await;
            }
        }
    });

    dispatcher.dispatch().await;
    watcher.shutdown().await;
    info!("cwa-telegram-ingest shut down cleanly");
    ExitCode::SUCCESS
}

/// Build a dedicated `Bot` instance for file downloads with `connect_timeout` + `read_timeout`
/// (idle chunk timeout) instead of `teloxide`'s default 17-second total request timeout, which
/// can prematurely abort large/slow ebook downloads.
fn build_download_bot(config: &Config) -> Result<Bot, String> {
    let mut builder = reqwest::Client::builder()
        .connect_timeout(DOWNLOAD_CONNECT_TIMEOUT)
        .read_timeout(DOWNLOAD_READ_TIMEOUT)
        .tcp_nodelay(true);

    if let Ok(proxy_url) = env::var("TELOXIDE_PROXY") {
        let trimmed = proxy_url.trim();
        if !trimmed.is_empty() {
            let proxy = reqwest::Proxy::all(trimmed)
                .map_err(|e| format!("invalid TELOXIDE_PROXY `{trimmed}`: {e}"))?;
            builder = builder.proxy(proxy);
        }
    }

    let client = builder
        .build()
        .map_err(|e| format!("failed to construct reqwest download client: {e}"))?;

    let mut bot = Bot::with_client(config.bot_token.expose(), client);
    if let Some(ref api_url) = config.telegram_api_url {
        bot = bot.set_api_url(api_url.clone());
    }
    Ok(bot)
}

enum TelegramReadyOutcome {
    Connected { username: Option<String> },
    ShutdownRequested,
    FatalAuthError,
}

async fn wait_for_telegram_ready(
    bot: &Bot,
    secret_token: &SecretString,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> TelegramReadyOutcome {
    let mut backoff_secs = 2u64;
    loop {
        if *shutdown_rx.borrow() {
            return TelegramReadyOutcome::ShutdownRequested;
        }

        tokio::select! {
            _ = wait_for_shutdown_flag(shutdown_rx) => {
                return TelegramReadyOutcome::ShutdownRequested;
            }
            res = bot.get_me() => {
                match res {
                    Ok(me) => {
                        let username = me.user.username.clone();
                        info!(
                            bot_username = ?username,
                            bot_id = me.user.id.0,
                            "Authenticated with Telegram Bot API; starting long-polling"
                        );
                        return TelegramReadyOutcome::Connected { username };
                    }
                    Err(teloxide::RequestError::Api(teloxide::ApiError::InvalidToken)) => {
                        error!("Telegram API rejected TELEGRAM_BOT_TOKEN (401 InvalidToken)");
                        return TelegramReadyOutcome::FatalAuthError;
                    }
                    Err(err) => {
                        let safe_err = redact_error(&err, secret_token.expose());
                        warn!(
                            retry_in_secs = backoff_secs,
                            error = %safe_err,
                            "Telegram API not reachable yet (NAS/WAN may still be starting); retrying"
                        );
                    }
                }
            }
        }

        tokio::select! {
            _ = wait_for_shutdown_flag(shutdown_rx) => {
                return TelegramReadyOutcome::ShutdownRequested;
            }
            _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
        }
        backoff_secs = (backoff_secs * 2).min(30);
    }
}

fn spawn_shutdown_listener() -> watch::Receiver<bool> {
    let (tx, rx) = watch::channel(false);
    tokio::spawn(async move {
        let mut sigterm =
            signal(SignalKind::terminate()).expect("failed to install SIGTERM signal handler");

        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("Received SIGINT");
            }
            _ = sigterm.recv() => {
                info!("Received SIGTERM");
            }
        }
        let _ = tx.send(true);
    });
    rx
}

async fn wait_for_shutdown_flag(shutdown_rx: &mut watch::Receiver<bool>) -> bool {
    if *shutdown_rx.borrow() {
        return true;
    }
    while shutdown_rx.changed().await.is_ok() {
        if *shutdown_rx.borrow() {
            return true;
        }
    }
    false
}

fn apply_umask(mask: u32) {
    // SAFETY: `umask(2)` is always thread-safe at single-threaded process startup and cannot fail.
    unsafe {
        libc::umask(mask as libc::mode_t);
    }
}

fn current_uid_gid() -> (u32, u32) {
    // SAFETY: `geteuid` and `getegid` have no preconditions.
    unsafe { (libc::geteuid(), libc::getegid()) }
}

/// If the process was started as `root` (`euid == 0`) and `PUID` / `PGID` were configured,
/// drop privileges before spawning any Tokio worker threads.
/// Returns an optional non-fatal warning message when `PUID`/`PGID` cannot be applied because
/// the process was already started unprivileged with a different UID/GID.
fn maybe_drop_privileges(puid: Option<u32>, pgid: Option<u32>) -> Result<Option<String>, String> {
    if puid.is_none() && pgid.is_none() {
        return Ok(None);
    }

    let (euid, egid) = current_uid_gid();
    if euid != 0 {
        let uid_mismatch = puid.is_some_and(|u| u != euid);
        let gid_mismatch = pgid.is_some_and(|g| g != egid);
        if uid_mismatch || gid_mismatch {
            return Ok(Some(format!(
                "PUID={puid:?}/PGID={pgid:?} were configured, but the process is already running unprivileged as {euid}:{egid} and cannot change UID/GID; set Docker `user: \"PUID:PGID\"` or `--user` instead"
            )));
        }
        return Ok(None);
    }

    if let Some(gid) = pgid {
        // Clear supplementary root groups before dropping GID/UID.
        // SAFETY: Valid empty group list pointer when started as UID 0 before multi-threading.
        let grp_rc = unsafe { libc::setgroups(0, std::ptr::null()) };
        if grp_rc != 0 {
            return Err(format!(
                "setgroups([]) failed: {}",
                io::Error::last_os_error()
            ));
        }
        // SAFETY: Called single-threaded before Tokio starts.
        if unsafe { libc::setgid(gid) } != 0 {
            return Err(format!(
                "setgid({gid}) failed: {}",
                io::Error::last_os_error()
            ));
        }
    } else if egid == 0 {
        return Err(
            "PUID was set while running as root without PGID; set PGID as well".to_string(),
        );
    }

    if let Some(uid) = puid {
        if uid == 0 {
            return Ok(None);
        }
        // SAFETY: Called single-threaded after dropping GID, before Tokio starts.
        if unsafe { libc::setuid(uid) } != 0 {
            return Err(format!(
                "setuid({uid}) failed: {}",
                io::Error::last_os_error()
            ));
        }
    } else {
        return Ok(Some(
            "PGID was dropped while running as root, but PUID was unset; process remains UID 0"
                .to_string(),
        ));
    }

    Ok(None)
}

/// Formats log timestamps in the process's configured local timezone (`TZ` + `tzdata`).
struct LocalTimer;

impl FormatTime for LocalTimer {
    fn format_time(&self, w: &mut FmtWriter<'_>) -> std::fmt::Result {
        write!(
            w,
            "{}",
            Local::now().to_rfc3339_opts(SecondsFormat::Millis, false)
        )
    }
}

/// Initialize `tracing-subscriber` using `RUST_LOG` (defaulting to `cwa_telegram_ingest=info,teloxide=warn`)
/// with local timezone timestamps and `RedactingMakeWriter` so the bot token can NEVER be logged.
fn init_tracing(secret_token: SecretString) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("cwa_telegram_ingest=info,teloxide=warn"));

    let writer = RedactingMakeWriter {
        secret: Arc::new(secret_token),
    };

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_timer(LocalTimer)
        .with_target(true)
        .with_writer(writer)
        .init();
}

#[derive(Clone)]
struct RedactingMakeWriter {
    secret: Arc<SecretString>,
}

struct RedactingWriter<W: Write> {
    secret: Arc<SecretString>,
    buf: Vec<u8>,
    sink: W,
}

impl<'a> MakeWriter<'a> for RedactingMakeWriter {
    type Writer = RedactingWriter<io::Stdout>;

    fn make_writer(&'a self) -> Self::Writer {
        RedactingWriter {
            secret: Arc::clone(&self.secret),
            buf: Vec::with_capacity(256),
            sink: io::stdout(),
        }
    }
}

impl<W: Write> Write for RedactingWriter<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            let text = String::from_utf8_lossy(&self.buf);
            let clean = redact_secret(&text, self.secret.expose());
            self.sink.write_all(clean.as_bytes())?;
            self.sink.flush()?;
            self.buf.clear();
        }
        Ok(())
    }
}

impl<W: Write> Drop for RedactingWriter<W> {
    fn drop(&mut self) {
        let _ = self.flush();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacting_writer_scrubs_tokens_split_across_writes_and_url_encoded() {
        let secret = Arc::new(SecretString::new("987654:AAH_top_secret"));
        let mut sink = Vec::new();
        {
            let mut writer = RedactingWriter {
                secret: Arc::clone(&secret),
                buf: Vec::new(),
                sink: &mut sink,
            };
            // Split the token across multiple `write` calls to verify buffering handles boundaries.
            writer
                .write_all(b"GET https://api.telegram.org/bot987654:")
                .unwrap();
            writer
                .write_all(b"AAH_top_secret/getFile?alt=987654%3AAAH_top_secret\n")
                .unwrap();
        }
        let output = String::from_utf8(sink).unwrap();
        assert!(!output.contains("987654:AAH_top_secret"));
        assert!(!output.contains("AAH_top_secret"));
        assert_eq!(
            output,
            "GET https://api.telegram.org/bot[REDACTED]/getFile?alt=[REDACTED]\n"
        );
    }
}
