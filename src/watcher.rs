use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use teloxide::prelude::*;
use teloxide::types::{ChatId, MessageId, ParseMode};
use teloxide::{ApiError, RequestError};
use tokio::sync::{watch, Mutex, Semaphore};
use tokio_util::task::TaskTracker;
use tracing::{debug, error, info, warn};

use crate::config::SecretString;

const NOTIFY_MAX_ATTEMPTS: usize = 3;
const MAX_RETRY_AFTER_SECS: u64 = 30;
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// Persistent record for an active watched file inside `INGEST_DIR`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WatchEntry {
    /// Final filename inside `INGEST_DIR` (unique while the file sits in `INGEST_DIR`).
    pub filename: String,
    /// Pre-formatted MarkdownV2 header lines (e.g. `Queued: *Dune* by Frank Herbert\n📄 ...`).
    pub message_header_md: String,
    /// Plain-text book title (if known) for optional read-only `CALIBRE_LIBRARY_DIR` matching.
    pub search_title: Option<String>,
    /// Plain-text primary author (if known) for optional read-only `CALIBRE_LIBRARY_DIR` matching.
    pub search_author: Option<String>,
    /// Target Telegram chat ID.
    pub chat_id: i64,
    /// Message ID of the bot's initial `Queued:` reply so we can edit it in-place.
    pub reply_message_id: i32,
    /// Unix epoch timestamp (seconds) when the file was moved into `INGEST_DIR`.
    pub queued_at_unix_secs: u64,
    /// Timeout window in seconds for this watch.
    pub timeout_secs: u64,
    /// Filesystem device ID of the ingested file (prevents confusing a re-uploaded same-name file).
    #[serde(default)]
    pub file_dev: Option<u64>,
    /// Filesystem inode of the ingested file (prevents confusing a re-uploaded same-name file).
    #[serde(default)]
    pub file_ino: Option<u64>,
}

impl WatchEntry {
    /// Unique identifier for this watch (every queued reply message in a chat has a distinct ID).
    pub fn watch_key(&self) -> (i64, i32) {
        (self.chat_id, self.reply_message_id)
    }

    pub fn elapsed_secs(&self) -> u64 {
        now_unix_secs().saturating_sub(self.queued_at_unix_secs)
    }

    pub fn deadline_unix_secs(&self) -> u64 {
        self.queued_at_unix_secs.saturating_add(self.timeout_secs)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchResolution {
    PickedUp { library_match: Option<String> },
    TimedOut { timeout_secs: u64 },
}

/// Abstraction over Telegram notification delivery so watcher polling can be unit-tested cleanly.
pub trait WatchNotifier: Send + Sync + 'static {
    fn notify<'a>(
        &'a self,
        entry: &'a WatchEntry,
        resolution: &'a WatchResolution,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
}

pub struct TeloxideNotifier {
    bot: Bot,
    bot_token_for_redaction: SecretString,
}

impl TeloxideNotifier {
    pub fn new(bot: Bot, bot_token_for_redaction: SecretString) -> Self {
        Self {
            bot,
            bot_token_for_redaction,
        }
    }
}

fn transient_retry_delay(err: &RequestError, attempt: usize) -> Option<Duration> {
    match err {
        RequestError::RetryAfter(secs) => Some(
            secs.duration()
                .min(Duration::from_secs(MAX_RETRY_AFTER_SECS)),
        ),
        RequestError::Network(_) | RequestError::Io(_) => {
            Some(Duration::from_secs(1u64 << attempt.min(3)))
        }
        _ => None,
    }
}

impl WatchNotifier for TeloxideNotifier {
    fn notify<'a>(
        &'a self,
        entry: &'a WatchEntry,
        resolution: &'a WatchResolution,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let status_md = format_resolution_markdown(resolution);
            let full_md = format!("{}\n{}", entry.message_header_md, status_md);

            let chat_id = ChatId(entry.chat_id);
            let msg_id = MessageId(entry.reply_message_id);
            let secret = self.bot_token_for_redaction.expose();

            // Attempt to edit the original `Queued:` reply in-place with bounded transient retries.
            let mut last_edit_err: Option<RequestError> = None;
            for attempt in 0..NOTIFY_MAX_ATTEMPTS {
                match self
                    .bot
                    .edit_message_text(chat_id, msg_id, &full_md)
                    .parse_mode(ParseMode::MarkdownV2)
                    .await
                {
                    Ok(_) => return,
                    Err(RequestError::Api(ApiError::MessageNotModified)) => return,
                    Err(err) => {
                        if let Some(delay) = transient_retry_delay(&err, attempt) {
                            if attempt + 1 < NOTIFY_MAX_ATTEMPTS {
                                let safe_err = redact_error(&err, secret);
                                debug!(
                                    filename = %entry.filename,
                                    attempt = attempt + 1,
                                    retry_ms = delay.as_millis() as u64,
                                    error = %safe_err,
                                    "Transient error editing queued message; retrying"
                                );
                                tokio::time::sleep(delay).await;
                                continue;
                            }
                        }
                        last_edit_err = Some(err);
                        break;
                    }
                }
            }

            if let Some(err) = last_edit_err {
                let safe_err = redact_error(&err, secret);
                debug!(
                    filename = %entry.filename,
                    chat_id = entry.chat_id,
                    error = %safe_err,
                    "Could not edit original queued message; sending follow-up message instead"
                );
            }

            // Fallback: send a standalone follow-up message with bounded transient retries.
            for attempt in 0..NOTIFY_MAX_ATTEMPTS {
                match self
                    .bot
                    .send_message(chat_id, &full_md)
                    .parse_mode(ParseMode::MarkdownV2)
                    .await
                {
                    Ok(_) => return,
                    Err(send_err) => {
                        if let Some(delay) = transient_retry_delay(&send_err, attempt) {
                            if attempt + 1 < NOTIFY_MAX_ATTEMPTS {
                                tokio::time::sleep(delay).await;
                                continue;
                            }
                        }
                        let safe_send_err = redact_error(&send_err, secret);
                        warn!(
                            filename = %entry.filename,
                            chat_id = entry.chat_id,
                            error = %safe_send_err,
                            "Failed to deliver watch confirmation message"
                        );
                        return;
                    }
                }
            }
        })
    }
}

pub struct WatcherManager {
    ingest_dir: PathBuf,
    calibre_library_dir: Option<PathBuf>,
    state_file: Option<PathBuf>,
    poll_interval: Duration,
    default_timeout: Duration,
    active: Mutex<HashMap<(i64, i32), WatchEntry>>,
    notifier: Arc<dyn WatchNotifier>,
    tasks: TaskTracker,
    library_scan_sem: Arc<Semaphore>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
}

impl WatcherManager {
    pub fn new(
        ingest_dir: PathBuf,
        calibre_library_dir: Option<PathBuf>,
        state_file: Option<PathBuf>,
        poll_interval: Duration,
        default_timeout: Duration,
        notifier: Arc<dyn WatchNotifier>,
    ) -> Arc<Self> {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        Arc::new(Self {
            ingest_dir,
            calibre_library_dir,
            state_file,
            poll_interval,
            default_timeout,
            active: Mutex::new(HashMap::new()),
            notifier,
            tasks: TaskTracker::new(),
            library_scan_sem: Arc::new(Semaphore::new(1)),
            shutdown_tx,
            shutdown_rx,
        })
    }

    pub fn default_timeout_secs(&self) -> u64 {
        self.default_timeout.as_secs()
    }

    /// Restore any unfinished watches from the optional JSON state file at startup.
    pub async fn restore_persisted_watches(self: &Arc<Self>) {
        let Some(ref path) = self.state_file else {
            return;
        };

        let raw = match tokio::fs::read_to_string(path).await {
            Ok(content) => content,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
            Err(e) => {
                warn!(
                    state_file = %path.display(),
                    error = %e,
                    "Failed to read watch state file"
                );
                return;
            }
        };

        let entries = match serde_json::from_str::<Vec<WatchEntry>>(&raw) {
            Ok(list) => list,
            Err(e) => {
                warn!(
                    state_file = %path.display(),
                    error = %e,
                    "Ignoring unreadable watch state file"
                );
                return;
            }
        };

        if entries.is_empty() {
            return;
        }

        info!(
            count = entries.len(),
            state_file = %path.display(),
            "Restoring active ingest watches from state file"
        );

        {
            let mut guard = self.active.lock().await;
            for entry in &entries {
                guard.insert(entry.watch_key(), entry.clone());
            }
        }

        for entry in entries {
            self.spawn_watch_task(entry);
        }
    }

    /// Register a newly ingested file and spawn a lightweight async polling task for it.
    pub async fn register_watch(self: &Arc<Self>, entry: WatchEntry) {
        {
            let mut guard = self.active.lock().await;
            guard.insert(entry.watch_key(), entry.clone());
            self.persist_locked(&guard).await;
        }
        self.spawn_watch_task(entry);
    }

    fn spawn_watch_task(self: &Arc<Self>, entry: WatchEntry) {
        let mgr = Arc::clone(self);
        let mut shutdown_rx = self.shutdown_rx.clone();
        self.tasks.spawn(async move {
            mgr.run_single_watch(entry, &mut shutdown_rx).await;
        });
    }

    /// Snapshot currently active watched items sorted by queued timestamp for `/status`.
    pub async fn active_watches(&self) -> Vec<WatchEntry> {
        let guard = self.active.lock().await;
        let mut items: Vec<WatchEntry> = guard.values().cloned().collect();
        items.sort_by_key(|e| (e.queued_at_unix_secs, e.reply_message_id));
        items
    }

    /// Signal background watch tasks to stop cleanly, drain in-flight notifications, and flush state.
    pub async fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        self.tasks.close();
        if tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, self.tasks.wait())
            .await
            .is_err()
        {
            warn!(
                timeout_secs = SHUTDOWN_DRAIN_TIMEOUT.as_secs(),
                "Timed out waiting for background watch tasks to drain during shutdown"
            );
        }
        let guard = self.active.lock().await;
        self.persist_locked(&guard).await;
        info!(
            remaining_watches = guard.len(),
            "Watcher manager flushed state for shutdown"
        );
    }

    async fn run_single_watch(
        self: &Arc<Self>,
        entry: WatchEntry,
        shutdown_rx: &mut watch::Receiver<bool>,
    ) {
        let target_path = self.ingest_dir.join(&entry.filename);
        debug!(
            filename = %entry.filename,
            timeout_secs = entry.timeout_secs,
            "Started polling ingest directory for CWA pickup"
        );

        loop {
            if *shutdown_rx.borrow() {
                debug!(filename = %entry.filename, "Stopping watch loop on shutdown; preserved in state file");
                return;
            }

            let picked_up = match tokio::fs::symlink_metadata(&target_path).await {
                Ok(meta) => {
                    if let (Some(expected_dev), Some(expected_ino)) =
                        (entry.file_dev, entry.file_ino)
                    {
                        meta.dev() != expected_dev || meta.ino() != expected_ino
                    } else {
                        false
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => true,
                Err(err) => {
                    warn!(
                        filename = %entry.filename,
                        path = %target_path.display(),
                        error = %err,
                        "Transient error checking INGEST_DIR for watched file; will retry"
                    );
                    false
                }
            };

            if picked_up {
                let library_match = self.lookup_calibre_library_match(&entry, shutdown_rx).await;
                info!(
                    filename = %entry.filename,
                    library_match = ?library_match,
                    "File picked up from INGEST_DIR by CWA"
                );
                let resolution = WatchResolution::PickedUp { library_match };
                self.finish_and_notify(&entry, &resolution).await;
                return;
            }

            if now_unix_secs() >= entry.deadline_unix_secs() {
                warn!(
                    filename = %entry.filename,
                    timeout_secs = entry.timeout_secs,
                    "File still sitting in INGEST_DIR after timeout"
                );
                let resolution = WatchResolution::TimedOut {
                    timeout_secs: entry.timeout_secs,
                };
                self.finish_and_notify(&entry, &resolution).await;
                return;
            }

            tokio::select! {
                _ = tokio::time::sleep(self.poll_interval) => {}
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        debug!(filename = %entry.filename, "Watch interrupted by shutdown signal");
                        return;
                    }
                }
            }
        }
    }

    async fn finish_and_notify(&self, entry: &WatchEntry, resolution: &WatchResolution) {
        self.notifier.notify(entry, resolution).await;
        let mut guard = self.active.lock().await;
        guard.remove(&entry.watch_key());
        self.persist_locked(&guard).await;
    }

    async fn lookup_calibre_library_match(
        &self,
        entry: &WatchEntry,
        shutdown_rx: &mut watch::Receiver<bool>,
    ) -> Option<String> {
        let lib_dir = self.calibre_library_dir.clone()?;
        let search_title = entry.search_title.clone().or_else(|| {
            Path::new(&entry.filename)
                .file_stem()
                .map(|s| s.to_string_lossy().into_owned())
        })?;
        let search_author = entry.search_author.clone();
        let min_mtime =
            UNIX_EPOCH + Duration::from_secs(entry.queued_at_unix_secs.saturating_sub(120));

        // CWA moves the file to a temporary conversion directory before `calibredb add` writes
        // into the library. Scan immediately, then retry with short shutdown-interruptible delays
        // while serializing scans so batch uploads do not thrash NAS disks.
        let retry_delays = [
            Duration::ZERO,
            self.poll_interval.min(Duration::from_secs(2)),
            self.poll_interval.min(Duration::from_secs(4)),
        ];

        for delay in retry_delays {
            if !delay.is_zero() {
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {}
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            return None;
                        }
                    }
                }
            }
            if *shutdown_rx.borrow() {
                return None;
            }

            let Ok(_permit) = self.library_scan_sem.acquire().await else {
                return None;
            };
            let lib_dir_scan = lib_dir.clone();
            let title_scan = search_title.clone();
            let author_scan = search_author.clone();
            let found = tokio::task::spawn_blocking(move || {
                find_matching_library_folder(
                    &lib_dir_scan,
                    &title_scan,
                    author_scan.as_deref(),
                    min_mtime,
                )
            })
            .await
            .ok()
            .flatten();

            if found.is_some() {
                return found;
            }
        }

        None
    }

    async fn persist_locked(&self, map: &HashMap<(i64, i32), WatchEntry>) {
        let Some(ref path) = self.state_file else {
            return;
        };

        let list: Vec<&WatchEntry> = map.values().collect();
        if list.is_empty() {
            let _ = tokio::fs::remove_file(path).await;
            return;
        }

        let payload = match serde_json::to_vec_pretty(&list) {
            Ok(bytes) => bytes,
            Err(e) => {
                error!(error = %e, "Failed to serialize active watches");
                return;
            }
        };

        let tmp_path = path.with_extension("json.tmp");
        if let Some(parent) = path.parent() {
            let _ = tokio::fs::create_dir_all(parent).await;
        }

        if let Err(e) = tokio::fs::write(&tmp_path, &payload).await {
            warn!(
                state_file = %path.display(),
                error = %e,
                "Failed to write temporary watch state file"
            );
            return;
        }

        if let Err(e) = tokio::fs::rename(&tmp_path, path).await {
            warn!(
                state_file = %path.display(),
                error = %e,
                "Failed to atomically update watch state file"
            );
            let _ = tokio::fs::remove_file(&tmp_path).await;
        }
    }
}

/// Strictly read-only directory scan of `CALIBRE_LIBRARY_DIR` (`<Author>/<Book Title (ID)>`).
/// Requires the matched folder's modification time to be at or after `recent_threshold` so stale
/// pre-existing library folders are never falsely reported as newly ingested.
/// NEVER opens, stats, or touches `metadata.db` or any hidden/database file.
pub fn find_matching_library_folder(
    library_dir: &Path,
    target_title: &str,
    target_author: Option<&str>,
    recent_threshold: SystemTime,
) -> Option<String> {
    let norm_title = normalize_for_match(target_title);
    if norm_title.is_empty() {
        return None;
    }
    let norm_author = target_author
        .map(normalize_for_match)
        .filter(|s| !s.is_empty());
    let author_tokens: Option<HashSet<String>> = target_author
        .map(normalize_tokens)
        .filter(|set| !set.is_empty());

    let author_entries = std::fs::read_dir(library_dir).ok()?;
    let mut best_match: Option<(u8, SystemTime, String)> = None;

    for author_entry in author_entries.flatten() {
        let author_name_os = author_entry.file_name();
        let author_name = author_name_os.to_string_lossy();

        // Skip dotfiles (`.caltrash`, `.calnotes`) and NEVER touch `metadata.db*`.
        if author_name.starts_with('.')
            || author_name.to_ascii_lowercase().starts_with("metadata.db")
        {
            continue;
        }

        let Ok(ft) = author_entry.file_type() else {
            continue;
        };
        if !ft.is_dir() {
            continue;
        }

        let author_matches = norm_author.as_ref().is_some_and(|na| {
            let folder_a = normalize_for_match(&author_name);
            if !folder_a.is_empty() && (folder_a.contains(na) || na.contains(&folder_a)) {
                return true;
            }
            author_tokens.as_ref().is_some_and(|target_toks| {
                let folder_toks = normalize_tokens(&author_name);
                !folder_toks.is_empty()
                    && (target_toks.is_subset(&folder_toks) || folder_toks.is_subset(target_toks))
            })
        });

        let Ok(book_entries) = std::fs::read_dir(author_entry.path()) else {
            continue;
        };

        for book_entry in book_entries.flatten() {
            let book_name_os = book_entry.file_name();
            let book_name = book_name_os.to_string_lossy();
            if book_name.starts_with('.')
                || book_name.to_ascii_lowercase().starts_with("metadata.db")
            {
                continue;
            }
            let Ok(b_ft) = book_entry.file_type() else {
                continue;
            };
            if !b_ft.is_dir() {
                continue;
            }

            let stripped_book = strip_calibre_id_suffix(&book_name);
            let norm_book = normalize_for_match(stripped_book);
            if norm_book.is_empty() {
                continue;
            }

            let exact_title = norm_book == norm_title;
            let partial_title = norm_title.len() >= 4
                && norm_book.len() >= 4
                && (norm_book.starts_with(&norm_title) || norm_title.starts_with(&norm_book));

            if !exact_title && !partial_title {
                continue;
            }

            let mtime = book_entry
                .metadata()
                .and_then(|m| m.modified())
                .unwrap_or(UNIX_EPOCH);
            if mtime < recent_threshold {
                continue;
            }

            // Score recent matches so exact title + matching author wins cleanly.
            let mut score: u8 = if exact_title { 4 } else { 2 };
            if author_matches {
                score += 2;
            }

            let rel_display = format!("{author_name}/{book_name}");
            let replace = match &best_match {
                None => true,
                Some((best_score, best_time, _)) => {
                    score > *best_score || (score == *best_score && mtime > *best_time)
                }
            };
            if replace {
                best_match = Some((score, mtime, rel_display));
            }
        }
    }

    best_match.map(|(_, _, rel)| rel)
}

fn strip_calibre_id_suffix(folder_name: &str) -> &str {
    if let Some(open_idx) = folder_name.rfind(" (") {
        if folder_name.ends_with(')') {
            let inside = &folder_name[open_idx + 2..folder_name.len() - 1];
            if !inside.is_empty() && inside.chars().all(|c| c.is_ascii_digit()) {
                return &folder_name[..open_idx];
            }
        }
    }
    folder_name
}

fn normalize_for_match(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(|c| c.to_lowercase())
        .collect()
}

fn normalize_tokens(s: &str) -> HashSet<String> {
    let mut tokens = HashSet::new();
    let mut current = String::new();
    for ch in s.chars() {
        if ch.is_alphanumeric() {
            for lower in ch.to_lowercase() {
                current.push(lower);
            }
        } else if !current.is_empty() {
            tokens.insert(std::mem::take(&mut current));
        }
    }
    if !current.is_empty() {
        tokens.insert(current);
    }
    tokens
}

pub fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Escape arbitrary dynamic text for Telegram `ParseMode::MarkdownV2`.
pub fn escape_markdown_v2(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 8);
    for ch in input.chars() {
        if matches!(
            ch,
            '\\' | '_'
                | '*'
                | '['
                | ']'
                | '('
                | ')'
                | '~'
                | '`'
                | '>'
                | '#'
                | '+'
                | '-'
                | '='
                | '|'
                | '{'
                | '}'
                | '.'
                | '!'
        ) {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

/// Escape text appearing inside a Telegram `MarkdownV2` inline code span (`` `...` ``).
pub fn escape_markdown_v2_code(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 4);
    for ch in input.chars() {
        if matches!(ch, '\\' | '`') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

pub fn format_resolution_markdown(resolution: &WatchResolution) -> String {
    match resolution {
        WatchResolution::PickedUp { library_match } => match library_match {
            Some(folder) => format!(
                "✅ Picked up by CWA\n📚 Appeared in library: `{}`",
                escape_markdown_v2_code(folder)
            ),
            None => "✅ Picked up by CWA".to_string(),
        },
        WatchResolution::TimedOut { timeout_secs } => {
            let human = format_duration_compact(*timeout_secs);
            escape_markdown_v2(&format!(
                "⚠️ Still in ingest after {human} — check CWA logs"
            ))
        }
    }
}

pub fn format_duration_compact(total_secs: u64) -> String {
    if total_secs == 0 {
        return "0s".to_string();
    }
    let days = total_secs / 86_400;
    let hours = (total_secs % 86_400) / 3_600;
    let mins = (total_secs % 3_600) / 60;
    let secs = total_secs % 60;

    let mut parts = Vec::new();
    if days > 0 {
        parts.push(format!("{days}d"));
    }
    if hours > 0 {
        parts.push(format!("{hours}h"));
    }
    if mins > 0 {
        parts.push(format!("{mins}m"));
    }
    if secs > 0 {
        parts.push(format!("{secs}s"));
    }
    parts.join(" ")
}

/// Scrub any accidental appearance of a secret token (including URL-encoded `:` variants)
/// from an error or log string without allocating in the common clean case.
pub fn redact_secret<'a>(text: &'a str, secret: &str) -> Cow<'a, str> {
    if secret.is_empty() {
        return Cow::Borrowed(text);
    }

    let mut current: Cow<'a, str> = if text.contains(secret) {
        Cow::Owned(text.replace(secret, "[REDACTED]"))
    } else {
        Cow::Borrowed(text)
    };

    if secret.contains(':') && (current.contains("%3A") || current.contains("%3a")) {
        let upper_enc = secret.replace(':', "%3A");
        if current.contains(&upper_enc) {
            current = Cow::Owned(current.replace(&upper_enc, "[REDACTED]"));
        }
        let lower_enc = secret.replace(':', "%3a");
        if current.contains(&lower_enc) {
            current = Cow::Owned(current.replace(&lower_enc, "[REDACTED]"));
        }
    }

    current
}

/// Format an error via `Display` and scrub any accidental appearance of `secret`.
pub fn redact_error(err: &impl std::fmt::Display, secret: &str) -> String {
    let raw = err.to_string();
    redact_secret(&raw, secret).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    struct RecordingNotifier {
        events: Arc<Mutex<Vec<(i32, String, WatchResolution)>>>,
        delay: Duration,
    }

    impl RecordingNotifier {
        fn new(events: Arc<Mutex<Vec<(i32, String, WatchResolution)>>>) -> Self {
            Self {
                events,
                delay: Duration::ZERO,
            }
        }
    }

    impl WatchNotifier for RecordingNotifier {
        fn notify<'a>(
            &'a self,
            entry: &'a WatchEntry,
            resolution: &'a WatchResolution,
        ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
            let events = Arc::clone(&self.events);
            let msg_id = entry.reply_message_id;
            let fname = entry.filename.clone();
            let res = resolution.clone();
            let delay = self.delay;
            Box::pin(async move {
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                events.lock().await.push((msg_id, fname, res));
            })
        }
    }

    #[tokio::test]
    async fn notifies_when_file_picked_up_and_matches_calibre_library_folder() {
        let root = tempdir().unwrap();
        let ingest = root.path().join("ingest");
        let library = root.path().join("calibre-library");
        let state_file = root.path().join("staging").join(".watch-state.json");
        std::fs::create_dir_all(&ingest).unwrap();
        std::fs::create_dir_all(&library).unwrap();

        // Plant a fake metadata.db file (unreadable bytes) to verify we never touch it
        std::fs::write(library.join("metadata.db"), b"DO_NOT_OPEN_SQLITE").unwrap();

        let book_file = ingest.join("Dune.epub");
        std::fs::write(&book_file, b"epub-bytes").unwrap();
        let meta = std::fs::metadata(&book_file).unwrap();

        let events = Arc::new(Mutex::new(Vec::new()));
        let notifier = Arc::new(RecordingNotifier::new(Arc::clone(&events)));

        let mgr = WatcherManager::new(
            ingest.clone(),
            Some(library.clone()),
            Some(state_file.clone()),
            Duration::from_millis(40),
            Duration::from_secs(10),
            notifier,
        );

        mgr.register_watch(WatchEntry {
            filename: "Dune.epub".to_string(),
            message_header_md: "Queued: *Dune* by Frank Herbert".to_string(),
            search_title: Some("Dune".to_string()),
            search_author: Some("Herbert, Frank".to_string()),
            chat_id: 100,
            reply_message_id: 1,
            queued_at_unix_secs: now_unix_secs(),
            timeout_secs: 10,
            file_dev: Some(meta.dev()),
            file_ino: Some(meta.ino()),
        })
        .await;

        assert_eq!(mgr.active_watches().await.len(), 1);
        assert!(state_file.exists());

        // Simulate CWA ingesting the file into `<library>/Frank Herbert/Dune (42)/`
        tokio::time::sleep(Duration::from_millis(60)).await;
        std::fs::create_dir_all(library.join("Frank Herbert").join("Dune (42)")).unwrap();
        std::fs::remove_file(&book_file).unwrap();

        tokio::time::sleep(Duration::from_millis(200)).await;

        assert!(mgr.active_watches().await.is_empty());
        assert!(!state_file.exists(), "state file removed once queue drains");

        let recorded = events.lock().await;
        assert_eq!(recorded.len(), 1);
        assert_eq!(
            recorded[0],
            (
                1,
                "Dune.epub".to_string(),
                WatchResolution::PickedUp {
                    library_match: Some("Frank Herbert/Dune (42)".to_string())
                }
            )
        );
    }

    #[tokio::test]
    async fn rapid_reupload_of_same_filename_does_not_clobber_active_watches() {
        let root = tempdir().unwrap();
        let ingest = root.path().join("ingest");
        let state_file = root.path().join("staging").join(".watch-state.json");
        std::fs::create_dir_all(&ingest).unwrap();

        let book_path = ingest.join("Dune.epub");
        std::fs::write(&book_path, b"first-copy").unwrap();
        let meta1 = std::fs::metadata(&book_path).unwrap();

        let events = Arc::new(Mutex::new(Vec::new()));
        let mgr = WatcherManager::new(
            ingest.clone(),
            None,
            Some(state_file.clone()),
            Duration::from_millis(50),
            Duration::from_secs(10),
            Arc::new(RecordingNotifier::new(Arc::clone(&events))),
        );

        // Register first watch (msg_id = 10)
        mgr.register_watch(WatchEntry {
            filename: "Dune.epub".to_string(),
            message_header_md: "Queued: *Dune*".to_string(),
            search_title: Some("Dune".to_string()),
            search_author: None,
            chat_id: 100,
            reply_message_id: 10,
            queued_at_unix_secs: now_unix_secs(),
            timeout_secs: 10,
            file_dev: Some(meta1.dev()),
            file_ino: Some(meta1.ino()),
        })
        .await;

        // Stage replacement file BEFORE CWA removes file #1 (guaranteeing a fresh inode rather
        // than immediate inode reuse by tmpfs/ext4), then rename it into the same filename.
        let temp_second = root.path().join("second.tmp");
        std::fs::write(&temp_second, b"second-copy").unwrap();
        std::fs::remove_file(&book_path).unwrap();
        std::fs::rename(&temp_second, &book_path).unwrap();
        let meta2 = std::fs::metadata(&book_path).unwrap();
        assert_ne!(meta1.ino(), meta2.ino());

        // Register second watch (msg_id = 11) before watch #1 has even polled again.
        mgr.register_watch(WatchEntry {
            filename: "Dune.epub".to_string(),
            message_header_md: "Queued: *Dune*".to_string(),
            search_title: Some("Dune".to_string()),
            search_author: None,
            chat_id: 100,
            reply_message_id: 11,
            queued_at_unix_secs: now_unix_secs(),
            timeout_secs: 10,
            file_dev: Some(meta2.dev()),
            file_ino: Some(meta2.ino()),
        })
        .await;

        // Watch #1 sees inode changed -> PickedUp; Watch #2 stays active!
        tokio::time::sleep(Duration::from_millis(150)).await;
        {
            let recorded = events.lock().await;
            assert_eq!(recorded.len(), 1);
            assert_eq!(recorded[0].0, 10);
            assert_eq!(
                recorded[0].2,
                WatchResolution::PickedUp {
                    library_match: None
                }
            );
        }
        let active = mgr.active_watches().await;
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].reply_message_id, 11);

        // Now CWA picks up file #2 -> Watch #2 completes cleanly.
        std::fs::remove_file(&book_path).unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(mgr.active_watches().await.is_empty());
        assert!(!state_file.exists());
        assert_eq!(events.lock().await.len(), 2);
    }

    #[tokio::test]
    async fn notifies_timeout_when_file_remains_in_ingest() {
        let root = tempdir().unwrap();
        let ingest = root.path().join("ingest");
        std::fs::create_dir_all(&ingest).unwrap();

        let stuck_file = ingest.join("Stuck.epub");
        std::fs::write(&stuck_file, b"still-here").unwrap();
        let meta = std::fs::metadata(&stuck_file).unwrap();

        let events = Arc::new(Mutex::new(Vec::new()));
        let notifier = Arc::new(RecordingNotifier::new(Arc::clone(&events)));

        let mgr = WatcherManager::new(
            ingest,
            None,
            None,
            Duration::from_millis(30),
            Duration::from_secs(1),
            notifier,
        );

        mgr.register_watch(WatchEntry {
            filename: "Stuck.epub".to_string(),
            message_header_md: "Queued: *Stuck*".to_string(),
            search_title: Some("Stuck".to_string()),
            search_author: None,
            chat_id: 100,
            reply_message_id: 2,
            queued_at_unix_secs: now_unix_secs().saturating_sub(300),
            timeout_secs: 300,
            file_dev: Some(meta.dev()),
            file_ino: Some(meta.ino()),
        })
        .await;

        tokio::time::sleep(Duration::from_millis(100)).await;

        let recorded = events.lock().await;
        assert_eq!(recorded.len(), 1);
        assert_eq!(
            recorded[0],
            (
                2,
                "Stuck.epub".to_string(),
                WatchResolution::TimedOut { timeout_secs: 300 }
            )
        );
        let msg = format_resolution_markdown(&recorded[0].2);
        assert!(msg.contains("Still in ingest after 5m"));
    }

    #[tokio::test]
    async fn restores_persisted_watches_across_restart() {
        let root = tempdir().unwrap();
        let ingest = root.path().join("ingest");
        let state_file = root.path().join("staging").join(".watch-state.json");
        std::fs::create_dir_all(&ingest).unwrap();

        let book_file = ingest.join("Foundation.epub");
        std::fs::write(&book_file, b"epub-bytes").unwrap();
        let meta = std::fs::metadata(&book_file).unwrap();

        // First instance registers watch and shuts down while file is still in INGEST_DIR
        let events1 = Arc::new(Mutex::new(Vec::new()));
        let mgr1 = WatcherManager::new(
            ingest.clone(),
            None,
            Some(state_file.clone()),
            Duration::from_secs(60),
            Duration::from_secs(300),
            Arc::new(RecordingNotifier::new(Arc::clone(&events1))),
        );
        mgr1.register_watch(WatchEntry {
            filename: "Foundation.epub".to_string(),
            message_header_md: "Queued: *Foundation* by Isaac Asimov".to_string(),
            search_title: Some("Foundation".to_string()),
            search_author: Some("Isaac Asimov".to_string()),
            chat_id: 777,
            reply_message_id: 9,
            queued_at_unix_secs: now_unix_secs(),
            timeout_secs: 300,
            file_dev: Some(meta.dev()),
            file_ino: Some(meta.ino()),
        })
        .await;
        mgr1.shutdown().await;
        assert!(state_file.exists());

        // Simulate CWA picking up the file while container was restarting
        std::fs::remove_file(&book_file).unwrap();

        // Second instance restores state file and immediately confirms pickup
        let events2 = Arc::new(Mutex::new(Vec::new()));
        let mgr2 = WatcherManager::new(
            ingest,
            None,
            Some(state_file.clone()),
            Duration::from_millis(30),
            Duration::from_secs(300),
            Arc::new(RecordingNotifier::new(Arc::clone(&events2))),
        );
        mgr2.restore_persisted_watches().await;
        tokio::time::sleep(Duration::from_millis(80)).await;

        let recorded = events2.lock().await;
        assert_eq!(recorded.len(), 1);
        assert_eq!(
            recorded[0],
            (
                9,
                "Foundation.epub".to_string(),
                WatchResolution::PickedUp {
                    library_match: None
                }
            )
        );
        assert!(!state_file.exists());
    }

    #[tokio::test]
    async fn shutdown_drains_in_flight_notification_cleanly() {
        let root = tempdir().unwrap();
        let ingest = root.path().join("ingest");
        std::fs::create_dir_all(&ingest).unwrap();

        let events = Arc::new(Mutex::new(Vec::new()));
        let notifier = Arc::new(RecordingNotifier {
            events: Arc::clone(&events),
            delay: Duration::from_millis(120),
        });

        let mgr = WatcherManager::new(
            ingest,
            None,
            None,
            Duration::from_millis(20),
            Duration::from_secs(10),
            notifier,
        );

        // File is already absent so task immediately enters in-flight `notify()`.
        mgr.register_watch(WatchEntry {
            filename: "FastPickup.epub".to_string(),
            message_header_md: "Queued: *FastPickup*".to_string(),
            search_title: None,
            search_author: None,
            chat_id: 1,
            reply_message_id: 42,
            queued_at_unix_secs: now_unix_secs(),
            timeout_secs: 10,
            file_dev: None,
            file_ino: None,
        })
        .await;

        tokio::time::sleep(Duration::from_millis(30)).await;
        mgr.shutdown().await;

        assert_eq!(events.lock().await.len(), 1);
        assert!(mgr.active_watches().await.is_empty());
    }

    #[test]
    fn library_scan_ignores_stale_folders_and_matches_recent_ones() {
        let root = tempdir().unwrap();
        let library = root.path();
        std::fs::create_dir_all(library.join("Frank Herbert").join("Dune (42)")).unwrap();

        // Threshold in the future simulates a pre-existing stale library folder -> must NOT match.
        let future_threshold = SystemTime::now() + Duration::from_secs(3600);
        assert_eq!(
            find_matching_library_folder(library, "Dune", Some("Frank Herbert"), future_threshold),
            None
        );

        // Threshold in the recent past -> matches cleanly (including "Last, First" author order).
        let recent_threshold = SystemTime::now() - Duration::from_secs(60);
        assert_eq!(
            find_matching_library_folder(library, "Dune", Some("Herbert, Frank"), recent_threshold),
            Some("Frank Herbert/Dune (42)".to_string())
        );
    }

    #[test]
    fn redacts_plain_and_url_encoded_secrets_without_allocating_when_clean() {
        let secret = "123456789:AAH_secret_token";

        let clean = redact_secret("normal log line without secrets", secret);
        assert!(matches!(clean, Cow::Borrowed(_)));
        assert_eq!(clean, "normal log line without secrets");

        let plain = redact_secret(
            "https://api.telegram.org/bot123456789:AAH_secret_token/getMe",
            secret,
        );
        assert!(!plain.contains(secret));
        assert!(plain.contains("[REDACTED]"));

        let encoded = redact_secret(
            "url=https://api.telegram.org/bot123456789%3AAAH_secret_token/file",
            secret,
        );
        assert!(!encoded.contains("AAH_secret_token"));
        assert!(encoded.contains("[REDACTED]"));
    }

    #[test]
    fn escapes_markdown_v2_special_characters() {
        let escaped = escape_markdown_v2("C++ Primer (5th Ed.) - Vol. 1!");
        assert_eq!(escaped, r"C\+\+ Primer \(5th Ed\.\) \- Vol\. 1\!");
        assert_eq!(format_duration_compact(300), "5m");
        assert_eq!(format_duration_compact(3665), "1h 1m 5s");
    }
}
