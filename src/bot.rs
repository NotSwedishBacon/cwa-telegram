use std::sync::Arc;
use std::time::Instant;

use teloxide::dispatching::{Dispatcher, UpdateFilterExt};
use teloxide::net::Download;
use teloxide::prelude::*;
use teloxide::types::{Document, ParseMode, ReplyParameters};
use teloxide::utils::command::BotCommands;
use teloxide::{ApiError, RequestError};
use tracing::{debug, error, info, warn};

use crate::config::Config;
use crate::epub::EpubMetadata;
use crate::ingest::{IngestError, IngestManager};
use crate::watcher::{
    escape_markdown_v2, escape_markdown_v2_code, format_duration_compact, now_unix_secs,
    redact_error, redact_secret, WatchEntry, WatcherManager,
};

const MAX_DISPLAY_TITLE_CHARS: usize = 256;
const MAX_DISPLAY_AUTHOR_CHARS: usize = 256;
const MAX_DISPLAY_ISBN_CHARS: usize = 64;

#[derive(BotCommands, Clone, Debug, PartialEq, Eq)]
#[command(rename_rule = "lowercase", description = "Available commands:")]
pub enum Command {
    #[command(description = "Show bot usage and allowed formats")]
    Start,
    #[command(description = "Show bot usage and allowed formats")]
    Help,
    #[command(description = "Show uptime, active watches, and directory health")]
    Status,
}

pub struct AppState {
    pub config: Config,
    pub bot_username: Option<String>,
    pub download_bot: Bot,
    pub ingest: IngestManager,
    pub watcher: Arc<WatcherManager>,
    pub started_at: Instant,
}

pub fn build_dispatcher(
    bot: Bot,
    state: Arc<AppState>,
) -> Dispatcher<Bot, teloxide::RequestError, teloxide::dispatching::DefaultKey> {
    let handler = Update::filter_message().endpoint(handle_message);

    Dispatcher::builder(bot, handler)
        .dependencies(dptree::deps![state])
        .default_handler(|_upd| async {})
        .error_handler(
            teloxide::error_handlers::LoggingErrorHandler::with_custom_text(
                "Error in update dispatcher",
            ),
        )
        .build()
}

async fn handle_message(bot: Bot, msg: Message, state: Arc<AppState>) -> ResponseResult<()> {
    let sender_id = msg
        .from
        .as_ref()
        .and_then(|user| i64::try_from(user.id.0).ok());

    let Some(user_id) = sender_id else {
        debug!(
            chat_id = msg.chat.id.0,
            "Ignoring message without sender user ID"
        );
        return Ok(());
    };

    if !state.config.is_user_allowed(user_id) {
        warn!(
            user_id,
            chat_id = msg.chat.id.0,
            "Blocked message from unauthorized Telegram user"
        );
        if state.config.reject_unauthorized {
            let _ = bot
                .send_message(msg.chat.id, "⛔ Unauthorized.")
                .reply_parameters(ReplyParameters::new(msg.id))
                .await;
        }
        return Ok(());
    }

    if let Some(text) = msg.text() {
        let me_name = state.bot_username.as_deref().unwrap_or("");
        if let Ok(cmd) = Command::parse(text, me_name) {
            return handle_command(&bot, &msg, &state, cmd).await;
        }
    }

    if let Some(doc) = msg.document() {
        return handle_document_upload(&bot, &msg, doc, &state, user_id).await;
    }

    if msg.text().is_some() {
        let hint = format!(
            "📎 Send an ebook as a Document attachment (allowed: {}, max {} MiB).\nUse /status to check ingest health.",
            state.config.allowed_extensions_display(),
            state.config.max_file_mb
        );
        bot.send_message(msg.chat.id, hint)
            .reply_parameters(ReplyParameters::new(msg.id))
            .await?;
    }

    Ok(())
}

async fn handle_command(
    bot: &Bot,
    msg: &Message,
    state: &Arc<AppState>,
    cmd: Command,
) -> ResponseResult<()> {
    match cmd {
        Command::Start | Command::Help => {
            let text = format!(
                "📚 *cwa\\-telegram\\-ingest*\n\
                 Send an ebook file as a Telegram *Document* attachment to queue it for Calibre\\-Web Automated\\.\n\n\
                 • *Allowed formats:* `{}`\n\
                 • *Max file size:* `{}`\n\
                 • *Commands:* `/status`, `/help`",
                escape_markdown_v2_code(&state.config.allowed_extensions_display()),
                escape_markdown_v2_code(&format!("{} MiB", state.config.max_file_mb)),
            );
            bot.send_message(msg.chat.id, text)
                .parse_mode(ParseMode::MarkdownV2)
                .reply_parameters(ReplyParameters::new(msg.id))
                .await?;
        }
        Command::Status => {
            let uptime = format_duration_compact(state.started_at.elapsed().as_secs());
            let health = state.ingest.check_health().await;
            let active = state.watcher.active_watches().await;

            let staging_status = match &health.staging_writable {
                Ok(()) => "✅ writable".to_string(),
                Err(e) => format!("❌ {e}"),
            };
            let ingest_status = match &health.ingest_writable {
                Ok(()) => "✅ writable".to_string(),
                Err(e) => format!("❌ {e}"),
            };
            let mount_status = if health.same_filesystem {
                format!("✅ {}", health.filesystem_note)
            } else {
                format!("⚠️ {}", health.filesystem_note)
            };

            let library_ok = health
                .library_readable
                .as_ref()
                .is_none_or(|res| res.is_ok());
            let overall_badge = if health.is_healthy() && health.same_filesystem && library_ok {
                "✅"
            } else {
                "⚠️"
            };

            let mut lines = vec![
                format!("📊 *cwa\\-telegram\\-ingest status* {overall_badge}"),
                format!("• *Uptime:* `{}`", escape_markdown_v2_code(&uptime)),
                format!(
                    "• *Staging* \\(`{}`\\): {}",
                    escape_markdown_v2_code(&health.staging_dir.display().to_string()),
                    escape_markdown_v2(&staging_status)
                ),
                format!(
                    "• *Ingest* \\(`{}`\\): {}",
                    escape_markdown_v2_code(&health.ingest_dir.display().to_string()),
                    escape_markdown_v2(&ingest_status)
                ),
            ];

            if let (Some(lib_dir), Some(lib_res)) = (&health.library_dir, &health.library_readable)
            {
                let lib_status = match lib_res {
                    Ok(()) => "✅ readable (read-only)".to_string(),
                    Err(e) => format!("⚠️ {e}"),
                };
                lines.push(format!(
                    "• *Library* \\(`{}`\\): {}",
                    escape_markdown_v2_code(&lib_dir.display().to_string()),
                    escape_markdown_v2(&lib_status)
                ));
            }

            lines.push(format!(
                "• *Mount check:* {}",
                escape_markdown_v2(&mount_status)
            ));
            lines.push(format!("• *Active watched items:* `{}`", active.len()));

            for item in active.iter().take(15) {
                let elapsed = format_duration_compact(item.elapsed_secs());
                lines.push(format!(
                    "  \\- `{}` \\({} elapsed\\)",
                    escape_markdown_v2_code(&item.filename),
                    escape_markdown_v2(&elapsed)
                ));
            }
            if active.len() > 15 {
                lines.push(format!("  _\\.\\.\\.and {} more_", active.len() - 15));
            }

            bot.send_message(msg.chat.id, lines.join("\n"))
                .parse_mode(ParseMode::MarkdownV2)
                .reply_parameters(ReplyParameters::new(msg.id))
                .await?;
        }
    }

    Ok(())
}

/// Convert `teloxide`'s `FileMeta::size` into `Option<u64>`, treating `u32::MAX` (teloxide's
/// fallback sentinel when Telegram omits `file_size`) as unknown (`None`).
fn known_declared_size(raw_size: u32) -> Option<u64> {
    if raw_size == u32::MAX {
        None
    } else {
        Some(u64::from(raw_size))
    }
}

async fn handle_document_upload(
    bot: &Bot,
    msg: &Message,
    doc: &Document,
    state: &Arc<AppState>,
    user_id: i64,
) -> ResponseResult<()> {
    let raw_name = doc.file_name.as_deref();
    let sanitized = match state.ingest.validate_filename(raw_name) {
        Ok(s) => s,
        Err(err) => {
            info!(user_id, raw_name = ?raw_name, error = %err, "Rejected upload filename/extension");
            bot.send_message(msg.chat.id, format!("❌ Rejected upload: {err}"))
                .reply_parameters(ReplyParameters::new(msg.id))
                .await?;
            return Ok(());
        }
    };

    let declared_size = known_declared_size(doc.file.size);
    if let Err(err) = state.ingest.validate_declared_size(declared_size) {
        info!(
            user_id,
            filename = %sanitized.file_name(),
            declared_size = ?declared_size,
            error = %err,
            "Rejected upload size before download"
        );
        bot.send_message(
            msg.chat.id,
            format_user_ingest_error(&err, state.config.max_file_mb),
        )
        .reply_parameters(ReplyParameters::new(msg.id))
        .await?;
        return Ok(());
    }

    let secret = state.config.bot_token.expose();

    let tg_file = match bot.get_file(doc.file.id.clone()).await {
        Ok(f) => f,
        Err(err) => {
            let safe_err = redact_error(&err, secret);
            warn!(
                user_id,
                filename = %sanitized.file_name(),
                error = %safe_err,
                "Telegram getFile failed"
            );
            let user_msg = format_get_file_error(&err, state.config.telegram_api_url.is_some());
            bot.send_message(msg.chat.id, user_msg)
                .reply_parameters(ReplyParameters::new(msg.id))
                .await?;
            return Ok(());
        }
    };

    if let Err(err) = state
        .ingest
        .validate_declared_size(known_declared_size(tg_file.meta.size))
    {
        bot.send_message(
            msg.chat.id,
            format_user_ingest_error(&err, state.config.max_file_mb),
        )
        .reply_parameters(ReplyParameters::new(msg.id))
        .await?;
        return Ok(());
    }

    let download_stream = state.download_bot.download_file_stream(&tg_file.path);
    let outcome = match state
        .ingest
        .stage_validate_and_ingest(&sanitized, download_stream)
        .await
    {
        Ok(out) => out,
        Err(err) => {
            let safe_err = redact_error(&err, secret);
            warn!(
                user_id,
                filename = %sanitized.file_name(),
                error = %safe_err,
                "Staging/validation/ingest failed"
            );
            bot.send_message(
                msg.chat.id,
                format_user_ingest_error_redacted(&err, state.config.max_file_mb, secret),
            )
            .reply_parameters(ReplyParameters::new(msg.id))
            .await?;
            return Ok(());
        }
    };

    info!(
        user_id,
        final_filename = %outcome.final_filename,
        final_path = %outcome.final_path.display(),
        bytes = outcome.bytes_written,
        title = ?outcome.epub_metadata.as_ref().and_then(|m| m.title.as_deref()),
        "Ebook atomically placed into INGEST_DIR"
    );

    let header_md =
        format_queued_header_markdown(&outcome.final_filename, outcome.epub_metadata.as_ref());
    let initial_reply_md = format!(
        "{header_md}\n{}",
        escape_markdown_v2("⏳ Waiting for CWA ingest...")
    );

    let (sent, used_header_md) = match bot
        .send_message(msg.chat.id, &initial_reply_md)
        .parse_mode(ParseMode::MarkdownV2)
        .reply_parameters(ReplyParameters::new(msg.id))
        .await
    {
        Ok(sent_msg) => (sent_msg, header_md),
        Err(first_err) => {
            let safe_err = redact_error(&first_err, secret);
            warn!(
                user_id,
                final_filename = %outcome.final_filename,
                error = %safe_err,
                "Initial Queued reply failed after ingest; retrying standalone confirmation without reply link"
            );
            let fallback_header = format_queued_header_markdown(&outcome.final_filename, None);
            let fallback_md = format!(
                "{fallback_header}\n{}",
                escape_markdown_v2("⏳ Waiting for CWA ingest...")
            );
            match bot
                .send_message(msg.chat.id, fallback_md)
                .parse_mode(ParseMode::MarkdownV2)
                .await
            {
                Ok(sent_msg) => (sent_msg, fallback_header),
                Err(second_err) => {
                    let safe_err2 = redact_error(&second_err, secret);
                    error!(
                        user_id,
                        final_filename = %outcome.final_filename,
                        error = %safe_err2,
                        "File was placed in INGEST_DIR, but failed to deliver Telegram queued confirmation"
                    );
                    return Err(second_err);
                }
            }
        }
    };

    let search_title = outcome
        .epub_metadata
        .as_ref()
        .and_then(|m| m.title.clone())
        .or_else(|| Some(sanitized.stem.clone()));
    let search_author = outcome
        .epub_metadata
        .as_ref()
        .and_then(|m| m.authors.first().cloned());

    state
        .watcher
        .register_watch(WatchEntry {
            filename: outcome.final_filename,
            message_header_md: used_header_md,
            search_title,
            search_author,
            chat_id: msg.chat.id.0,
            reply_message_id: sent.id.0,
            queued_at_unix_secs: now_unix_secs(),
            timeout_secs: state.watcher.default_timeout_secs(),
            file_dev: Some(outcome.file_dev),
            file_ino: Some(outcome.file_ino),
        })
        .await;

    Ok(())
}

/// Format the immediate drop reply header in Telegram `MarkdownV2`:
/// e.g. `Queued: *Title* by Author` (with filename fallback if metadata is absent).
/// Long metadata values are truncated to stay well within Telegram's 4096-character message limit.
pub fn format_queued_header_markdown(
    final_filename: &str,
    epub_meta: Option<&EpubMetadata>,
) -> String {
    let title = epub_meta
        .and_then(|m| m.title.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| truncate_chars(s, MAX_DISPLAY_TITLE_CHARS));
    let author = epub_meta
        .and_then(|m| m.author_display())
        .filter(|s| !s.trim().is_empty())
        .map(|s| truncate_chars(s.trim(), MAX_DISPLAY_AUTHOR_CHARS));
    let isbn = epub_meta
        .and_then(|m| m.isbn.as_deref().or(m.identifier.as_deref()))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| truncate_chars(s, MAX_DISPLAY_ISBN_CHARS));

    let headline = match (title.as_deref(), author.as_deref()) {
        (Some(t), Some(a)) => format!(
            "Queued: *{}* by {}",
            escape_markdown_v2(t),
            escape_markdown_v2(a)
        ),
        (Some(t), None) => format!("Queued: *{}*", escape_markdown_v2(t)),
        (None, _) => format!("Queued: *{}*", escape_markdown_v2(final_filename)),
    };

    let mut details = vec![format!("📄 `{}`", escape_markdown_v2_code(final_filename))];
    if let Some(id_val) = isbn {
        details.push(format!("🔖 `{}`", escape_markdown_v2_code(&id_val)));
    }

    format!("{headline}\n{}", details.join(" • "))
}

fn truncate_chars(input: &str, max_chars: usize) -> String {
    let mut chars = input.chars();
    let prefix: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{}…", prefix.trim_end())
    } else {
        prefix
    }
}

fn format_get_file_error(err: &RequestError, custom_api_url: bool) -> &'static str {
    let is_too_big = matches!(
        err,
        RequestError::Api(ApiError::Unknown(msg)) if msg.to_ascii_lowercase().contains("file is too big")
    );
    if is_too_big {
        if custom_api_url {
            "❌ File exceeds the Telegram Bot API server's maximum download size."
        } else {
            "❌ File is too large for the standard Telegram Bot API (20 MB download limit)."
        }
    } else if custom_api_url {
        "❌ Could not fetch file from Telegram Bot API server; please try again."
    } else {
        "❌ Could not fetch file from Telegram (temporary API error, or file exceeds Telegram's 20 MB limit)."
    }
}

fn format_user_ingest_error(err: &IngestError, max_mb: u64) -> String {
    match err {
        IngestError::FileTooLarge { .. } => {
            format!("❌ Rejected upload: file exceeds maximum allowed size ({max_mb} MiB).")
        }
        _ => format!("❌ Rejected upload: {err}"),
    }
}

fn format_user_ingest_error_redacted(err: &IngestError, max_mb: u64, secret: &str) -> String {
    redact_secret(&format_user_ingest_error(err, max_mb), secret).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_queued_reply_with_metadata_fallback_and_length_caps() {
        let meta = EpubMetadata {
            title: Some("Dune".to_string()),
            authors: vec!["Frank Herbert".to_string()],
            isbn: Some("9780441172719".to_string()),
            identifier: Some("9780441172719".to_string()),
        };

        let md = format_queued_header_markdown("Dune.epub", Some(&meta));
        assert!(md.starts_with("Queued: *Dune* by Frank Herbert\n"));
        assert!(md.contains("`Dune.epub`"));
        assert!(md.contains("`9780441172719`"));

        // Filename fallback when metadata is absent
        let fallback = format_queued_header_markdown("My_Scan (2025).pdf", None);
        assert!(fallback.starts_with(r"Queued: *My\_Scan \(2025\)\.pdf*"));

        // Huge metadata stays well under Telegram's 4096-character limit
        let huge = EpubMetadata {
            title: Some("A".repeat(5000)),
            authors: vec!["B".repeat(5000)],
            isbn: Some("9".repeat(500)),
            identifier: None,
        };
        let capped = format_queued_header_markdown("Huge.epub", Some(&huge));
        assert!(capped.chars().count() < 1000);
        assert!(capped.contains('…'));
    }

    #[test]
    fn handles_missing_file_size_sentinel_and_bot_username_commands() {
        assert_eq!(known_declared_size(u32::MAX), None);
        assert_eq!(known_declared_size(0), Some(0));
        assert_eq!(known_declared_size(12_345), Some(12_345));

        assert_eq!(
            Command::parse("/status@MyBookBot", "MyBookBot").unwrap(),
            Command::Status
        );
        assert_eq!(
            Command::parse("/help@MyBookBot", "MyBookBot").unwrap(),
            Command::Help
        );
        assert!(Command::parse("/status@OtherBot", "MyBookBot").is_err());
    }

    #[test]
    fn distinguishes_get_file_too_big_errors_from_generic_errors() {
        let too_big = RequestError::Api(ApiError::Unknown(
            "Bad Request: file is too big".to_string(),
        ));
        assert!(format_get_file_error(&too_big, false).contains("20 MB"));
        assert!(!format_get_file_error(&too_big, true).contains("20 MB"));

        let other = RequestError::Api(ApiError::Unknown("Internal error".to_string()));
        assert!(format_get_file_error(&other, true).contains("try again"));
    }
}
