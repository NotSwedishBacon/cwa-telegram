mod bot;
mod config;
mod epub;
mod ingest;
mod watcher;

use std::io::{self, Write};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Instant;

use teloxide::prelude::*;
use tokio::signal::unix::{signal, SignalKind};
use tracing::{error, info};
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::EnvFilter;

use crate::bot::{build_dispatcher, AppState};
use crate::config::Config;
use crate::ingest::{startup_directory_check, IngestManager};
use crate::watcher::{redact_secret, TeloxideNotifier, WatcherManager};

fn main() -> ExitCode {
    let config = match Config::from_env() {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("Configuration error: {err}");
            return ExitCode::from(2);
        }
    };

    apply_umask(config.umask);

    if let Err(err) = maybe_drop_privileges(config.puid, config.pgid) {
        eprintln!("Privilege drop error: {err}");
        return ExitCode::from(3);
    }

    init_tracing(config.bot_token.clone());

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

async fn async_main(config: Config) -> ExitCode {
    let (euid, egid) = current_uid_gid();
    info!(
        version = env!("CARGO_PKG_VERSION"),
        euid,
        egid,
        config = ?config,
        "Starting cwa-telegram-ingest"
    );

    let health = startup_directory_check(&config.staging_dir, &config.ingest_dir);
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

    let mut bot = Bot::new(&config.bot_token);
    if let Some(ref api_url) = config.telegram_api_url {
        bot = bot.set_api_url(api_url.clone());
    }

    match wait_for_telegram_ready(&bot, &config.bot_token).await {
        TelegramReadyOutcome::Connected => {}
        TelegramReadyOutcome::ShutdownRequested => {
            info!("cwa-telegram-ingest shut down cleanly before polling started");
            return ExitCode::SUCCESS;
        }
        TelegramReadyOutcome::FatalAuthError => {
            return ExitCode::from(5);
        }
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
        config.allowed_extensions.clone(),
        config.max_file_bytes,
    );

    let state = Arc::new(AppState {
        config,
        ingest,
        watcher: Arc::clone(&watcher),
        started_at: Instant::now(),
    });

    let mut dispatcher = build_dispatcher(bot, state);
    let shutdown_token = dispatcher.shutdown_token();

    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        info!("Shutdown signal received; stopping Telegram long-polling...");
        if let Ok(fut) = shutdown_token.shutdown() {
            fut.await;
        }
    });

    dispatcher.dispatch().await;
    watcher.shutdown().await;
    info!("cwa-telegram-ingest shut down cleanly");
    ExitCode::SUCCESS
}

enum TelegramReadyOutcome {
    Connected,
    ShutdownRequested,
    FatalAuthError,
}

async fn wait_for_telegram_ready(bot: &Bot, secret_token: &str) -> TelegramReadyOutcome {
    let mut backoff_secs = 2u64;
    loop {
        tokio::select! {
            _ = wait_for_shutdown_signal() => {
                return TelegramReadyOutcome::ShutdownRequested;
            }
            res = bot.get_me() => {
                match res {
                    Ok(me) => {
                        info!(
                            bot_username = ?me.user.username,
                            bot_id = me.user.id.0,
                            "Authenticated with Telegram Bot API; starting long-polling"
                        );
                        return TelegramReadyOutcome::Connected;
                    }
                    Err(teloxide::RequestError::Api(teloxide::ApiError::InvalidToken)) => {
                        error!("Telegram API rejected TELEGRAM_BOT_TOKEN (401 InvalidToken)");
                        return TelegramReadyOutcome::FatalAuthError;
                    }
                    Err(err) => {
                        let safe_err = redact_secret(&err.to_string(), secret_token);
                        tracing::warn!(
                            retry_in_secs = backoff_secs,
                            error = %safe_err,
                            "Telegram API not reachable yet (NAS/WAN may still be starting); retrying"
                        );
                    }
                }
            }
        }

        tokio::select! {
            _ = wait_for_shutdown_signal() => {
                return TelegramReadyOutcome::ShutdownRequested;
            }
            _ = tokio::time::sleep(std::time::Duration::from_secs(backoff_secs)) => {}
        }
        backoff_secs = (backoff_secs * 2).min(30);
    }
}

async fn wait_for_shutdown_signal() {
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
/// (When `user: "${PUID}:${PGID}"` is set in Docker Compose, the kernel already starts us
/// unprivileged, so this becomes a no-op verification.)
fn maybe_drop_privileges(puid: Option<u32>, pgid: Option<u32>) -> Result<(), String> {
    if puid.is_none() && pgid.is_none() {
        return Ok(());
    }

    let (euid, egid) = current_uid_gid();
    if euid != 0 {
        return Ok(());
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
            return Ok(());
        }
        // SAFETY: Called single-threaded after dropping GID, before Tokio starts.
        if unsafe { libc::setuid(uid) } != 0 {
            return Err(format!(
                "setuid({uid}) failed: {}",
                io::Error::last_os_error()
            ));
        }
    }

    Ok(())
}

/// Initialize `tracing-subscriber` using `RUST_LOG` (defaulting to `cwa_telegram_ingest=info,teloxide=warn`)
/// and wrapping stdout in `RedactingMakeWriter` so the Telegram bot token can NEVER be logged.
fn init_tracing(secret_token: String) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("cwa_telegram_ingest=info,teloxide=warn"));

    let writer = RedactingMakeWriter {
        secret: Arc::new(secret_token),
    };

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .with_writer(writer)
        .init();
}

#[derive(Clone)]
struct RedactingMakeWriter {
    secret: Arc<String>,
}

struct RedactingStdoutWriter {
    secret: Arc<String>,
    buf: Vec<u8>,
}

impl<'a> MakeWriter<'a> for RedactingMakeWriter {
    type Writer = RedactingStdoutWriter;

    fn make_writer(&'a self) -> Self::Writer {
        RedactingStdoutWriter {
            secret: Arc::clone(&self.secret),
            buf: Vec::with_capacity(256),
        }
    }
}

impl Write for RedactingStdoutWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            let text = String::from_utf8_lossy(&self.buf);
            let clean = redact_secret(&text, &self.secret);
            let mut out = io::stdout().lock();
            out.write_all(clean.as_bytes())?;
            out.flush()?;
            self.buf.clear();
        }
        Ok(())
    }
}

impl Drop for RedactingStdoutWriter {
    fn drop(&mut self) {
        let _ = self.flush();
    }
}
