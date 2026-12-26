use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use teloxide::prelude::*;
use teloxide::types::{ChatId, MessageId, ParseMode};
use tokio::sync::{watch, Mutex};
use tracing::{debug, error, info, warn};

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
}

impl WatchEntry {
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
    bot_token_for_redaction: String,
}

impl TeloxideNotifier {
    pub fn new(bot: Bot, bot_token_for_redaction: String) -> Self {
        Self {
            bot,
            bot_token_for_redaction,
        }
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

            let edit_res = self
                .bot
                .edit_message_text(chat_id, msg_id, &full_md)
                .parse_mode(ParseMode::MarkdownV2)
                .await;

            if let Err(err) = edit_res {
                let safe_err = redact_secret(&err.to_string(), &self.bot_token_for_redaction);
                debug!(
                    filename = %entry.filename,
                    chat_id = entry.chat_id,
                    error = %safe_err,
                    "Could not edit original queued message; sending follow-up message instead"
                );
                if let Err(send_err) = self
                    .bot
                    .send_message(chat_id, &full_md)
                    .parse_mode(ParseMode::MarkdownV2)
                    .await
                {
                    let safe_send_err =
                        redact_secret(&send_err.to_string(), &self.bot_token_for_redaction);
                    warn!(
                        filename = %entry.filename,
                        chat_id = entry.chat_id,
                        error = %safe_send_err,
                        "Failed to deliver watch confirmation message"
                    );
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
    active: Mutex<HashMap<String, WatchEntry>>,
    notifier: Arc<dyn WatchNotifier>,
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
        if !path.exists() {
            return;
        }

        let entries = match tokio::fs::read_to_string(path).await {
            Ok(raw) => match serde_json::from_str::<Vec<WatchEntry>>(&raw) {
                Ok(list) => list,
                Err(e) => {
                    warn!(
                        state_file = %path.display(),
                        error = %e,
                        "Ignoring unreadable watch state file"
                    );
                    return;
                }
            },
            Err(e) => {
                warn!(
                    state_file = %path.display(),
                    error = %e,
                    "Failed to read watch state file"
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

        for entry in entries {
            self.register_watch(entry).await;
        }
    }

    /// Register a newly ingested file and spawn a lightweight async polling task for it.
    pub async fn register_watch(self: &Arc<Self>, entry: WatchEntry) {
        let filename = entry.filename.clone();
        {
            let mut guard = self.active.lock().await;
            guard.insert(filename.clone(), entry.clone());
            self.persist_locked(&guard).await;
        }

        let mgr = Arc::clone(self);
        let mut shutdown_rx = self.shutdown_rx.clone();

        tokio::spawn(async move {
            mgr.run_single_watch(entry, &mut shutdown_rx).await;
        });
    }

    /// Snapshot currently active watched items sorted by queued timestamp for `/status`.
    pub async fn active_watches(&self) -> Vec<WatchEntry> {
        let guard = self.active.lock().await;
        let mut items: Vec<WatchEntry> = guard.values().cloned().collect();
        items.sort_by_key(|e| e.queued_at_unix_secs);
        items
    }

    /// Signal background watch tasks to stop cleanly and flush remaining state to disk.
    pub async fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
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

            let exists_in_ingest = tokio::fs::try_exists(&target_path).await.unwrap_or(false);

            if !exists_in_ingest {
                let library_match = self.lookup_calibre_library_match(&entry).await;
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
        {
            let mut guard = self.active.lock().await;
            guard.remove(&entry.filename);
            self.persist_locked(&guard).await;
        }
        self.notifier.notify(entry, resolution).await;
    }

    async fn lookup_calibre_library_match(&self, entry: &WatchEntry) -> Option<String> {
        let lib_dir = self.calibre_library_dir.clone()?;
        let search_title = entry.search_title.clone().or_else(|| {
            Path::new(&entry.filename)
                .file_stem()
                .map(|s| s.to_string_lossy().into_owned())
        })?;
        let search_author = entry.search_author.clone();
        let min_mtime =
            UNIX_EPOCH + Duration::from_secs(entry.queued_at_unix_secs.saturating_sub(120));

        // First scan right when file disappears from INGEST_DIR.
        let lib_dir_first = lib_dir.clone();
        let title_first = search_title.clone();
        let author_first = search_author.clone();
        if let Ok(Some(found)) = tokio::task::spawn_blocking(move || {
            find_matching_library_folder(
                &lib_dir_first,
                &title_first,
                author_first.as_deref(),
                min_mtime,
            )
        })
        .await
        {
            return Some(found);
        }

        // CWA moves the file to a temp conversion directory just before `calibredb add` writes
        // to the library; pause briefly once so freshly created folders are caught cleanly.
        let retry_delay = self.poll_interval.min(Duration::from_secs(2));
        tokio::time::sleep(retry_delay).await;

        tokio::task::spawn_blocking(move || {
            find_matching_library_folder(
                &lib_dir,
                &search_title,
                search_author.as_deref(),
                min_mtime,
            )
        })
        .await
        .ok()
        .flatten()
    }

    async fn persist_locked(&self, map: &HashMap<String, WatchEntry>) {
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
            !folder_a.is_empty() && (folder_a.contains(na) || na.contains(&folder_a))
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
            let is_recent = mtime >= recent_threshold;

            // Score matches so exact + recent + matching-author wins cleanly.
            let mut score: u8 = if exact_title { 4 } else { 2 };
            if is_recent {
                score += 4;
            }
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

/// Scrub any accidental appearance of a secret token from an error or log string.
pub fn redact_secret(text: &str, secret: &str) -> String {
    if secret.is_empty() || !text.contains(secret) {
        text.to_string()
    } else {
        text.replace(secret, "[REDACTED]")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    struct RecordingNotifier {
        events: Arc<Mutex<Vec<(String, WatchResolution)>>>,
    }

    impl WatchNotifier for RecordingNotifier {
        fn notify<'a>(
            &'a self,
            entry: &'a WatchEntry,
            resolution: &'a WatchResolution,
        ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
            let events = Arc::clone(&self.events);
            let fname = entry.filename.clone();
            let res = resolution.clone();
            Box::pin(async move {
                events.lock().await.push((fname, res));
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

        let events = Arc::new(Mutex::new(Vec::new()));
        let notifier = Arc::new(RecordingNotifier {
            events: Arc::clone(&events),
        });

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
            search_author: Some("Frank Herbert".to_string()),
            chat_id: 100,
            reply_message_id: 1,
            queued_at_unix_secs: now_unix_secs(),
            timeout_secs: 10,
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
                "Dune.epub".to_string(),
                WatchResolution::PickedUp {
                    library_match: Some("Frank Herbert/Dune (42)".to_string())
                }
            )
        );
    }

    #[tokio::test]
    async fn notifies_timeout_when_file_remains_in_ingest() {
        let root = tempdir().unwrap();
        let ingest = root.path().join("ingest");
        std::fs::create_dir_all(&ingest).unwrap();

        let stuck_file = ingest.join("Stuck.epub");
        std::fs::write(&stuck_file, b"still-here").unwrap();

        let events = Arc::new(Mutex::new(Vec::new()));
        let notifier = Arc::new(RecordingNotifier {
            events: Arc::clone(&events),
        });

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
        })
        .await;

        tokio::time::sleep(Duration::from_millis(100)).await;

        let recorded = events.lock().await;
        assert_eq!(recorded.len(), 1);
        assert_eq!(
            recorded[0],
            (
                "Stuck.epub".to_string(),
                WatchResolution::TimedOut { timeout_secs: 300 }
            )
        );
        let msg = format_resolution_markdown(&recorded[0].1);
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

        // First instance registers watch and shuts down while file is still in INGEST_DIR
        let events1 = Arc::new(Mutex::new(Vec::new()));
        let mgr1 = WatcherManager::new(
            ingest.clone(),
            None,
            Some(state_file.clone()),
            Duration::from_secs(60),
            Duration::from_secs(300),
            Arc::new(RecordingNotifier {
                events: Arc::clone(&events1),
            }),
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
            Arc::new(RecordingNotifier {
                events: Arc::clone(&events2),
            }),
        );
        mgr2.restore_persisted_watches().await;
        tokio::time::sleep(Duration::from_millis(80)).await;

        let recorded = events2.lock().await;
        assert_eq!(recorded.len(), 1);
        assert_eq!(
            recorded[0],
            (
                "Foundation.epub".to_string(),
                WatchResolution::PickedUp {
                    library_match: None
                }
            )
        );
        assert!(!state_file.exists());
    }

    #[test]
    fn escapes_markdown_v2_special_characters() {
        let escaped = escape_markdown_v2("C++ Primer (5th Ed.) - Vol. 1!");
        assert_eq!(escaped, r"C\+\+ Primer \(5th Ed\.\) \- Vol\. 1\!");
        assert_eq!(format_duration_compact(300), "5m");
        assert_eq!(format_duration_compact(3665), "1h 1m 5s");
    }
}
