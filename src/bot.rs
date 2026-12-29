use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use tokio::sync::RwLock;
use tracing::{debug, error, info, warn};
use twilight_gateway::Event;
use twilight_http::Client as HttpClient;
use twilight_model::application::command::{
    Command, CommandOption, CommandOptionType, CommandType,
};
use twilight_model::application::interaction::application_command::{
    CommandData, CommandOptionValue,
};
use twilight_model::application::interaction::{Interaction, InteractionData, InteractionType};
use twilight_model::channel::message::MessageFlags;
use twilight_model::channel::{Attachment, ChannelType, Message};
use twilight_model::gateway::payload::incoming::GuildCreate;
use twilight_model::guild::Permissions;
use twilight_model::http::interaction::{
    InteractionResponse, InteractionResponseData, InteractionResponseType,
};
use twilight_model::id::marker::{ApplicationMarker, ChannelMarker, GuildMarker};
use twilight_model::id::Id;

use crate::config::Config;
use crate::epub::EpubMetadata;
use crate::ingest::{IngestError, IngestManager};
use crate::watcher::{
    escape_discord_markdown, format_duration_compact, now_unix_secs, redact_error, redact_secret,
    sanitize_discord_code, WatchEntry, WatcherManager,
};

const MAX_DISPLAY_TITLE_CHARS: usize = 256;
const MAX_DISPLAY_AUTHOR_CHARS: usize = 256;
const MAX_DISPLAY_ISBN_CHARS: usize = 64;

const CMD_SET_CHANNEL: &str = "set-channel";
const CMD_STATUS: &str = "status";
const CMD_HELP: &str = "help";

/// Persistent store mapping Discord server (guild) ID -> configured upload channel ID.
pub struct ChannelStore {
    state_file: PathBuf,
    channels: RwLock<HashMap<u64, u64>>,
}

impl ChannelStore {
    pub fn load(state_file: PathBuf) -> Self {
        let initial = match std::fs::read_to_string(&state_file) {
            Ok(raw) => match serde_json::from_str::<HashMap<u64, u64>>(&raw) {
                Ok(map) => {
                    info!(
                        count = map.len(),
                        state_file = %state_file.display(),
                        "Loaded configured Discord upload channels"
                    );
                    map
                }
                Err(err) => {
                    warn!(
                        state_file = %state_file.display(),
                        error = %err,
                        "Ignoring unreadable channel state file"
                    );
                    HashMap::new()
                }
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
            Err(err) => {
                warn!(
                    state_file = %state_file.display(),
                    error = %err,
                    "Failed to read channel state file"
                );
                HashMap::new()
            }
        };

        Self {
            state_file,
            channels: RwLock::new(initial),
        }
    }

    pub async fn get(&self, guild_id: u64) -> Option<u64> {
        self.channels.read().await.get(&guild_id).copied()
    }

    pub async fn set(&self, guild_id: u64, channel_id: u64) -> Result<(), std::io::Error> {
        let snapshot = {
            let mut guard = self.channels.write().await;
            guard.insert(guild_id, channel_id);
            guard.clone()
        };
        self.persist(&snapshot).await
    }

    async fn persist(&self, map: &HashMap<u64, u64>) -> Result<(), std::io::Error> {
        let payload = serde_json::to_vec_pretty(map)
            .map_err(|e| std::io::Error::other(format!("failed to serialize channel map: {e}")))?;

        if let Some(parent) = self.state_file.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }

        let tmp_path = self.state_file.with_extension("json.tmp");
        tokio::fs::write(&tmp_path, &payload).await?;
        if let Err(err) = tokio::fs::rename(&tmp_path, &self.state_file).await {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(err);
        }
        Ok(())
    }
}

pub struct AppState {
    pub config: Config,
    pub discord_http: Arc<HttpClient>,
    pub application_id: OnceLock<Id<ApplicationMarker>>,
    pub http_client: reqwest::Client,
    pub ingest: IngestManager,
    pub watcher: Arc<WatcherManager>,
    pub channels: ChannelStore,
    pub started_at: Instant,
}

impl AppState {
    async fn resolve_application_id(&self) -> Option<Id<ApplicationMarker>> {
        if let Some(id) = self.application_id.get().copied() {
            return Some(id);
        }
        match self.discord_http.current_user_application().await {
            Ok(resp) => match resp.model().await {
                Ok(app) => {
                    let _ = self.application_id.set(app.id);
                    Some(app.id)
                }
                Err(err) => {
                    warn!(error = %err, "Failed to deserialize current Discord application");
                    None
                }
            },
            Err(err) => {
                let safe_err = redact_error(&err, self.config.bot_token.expose());
                warn!(error = %safe_err, "Failed to fetch current Discord application ID");
                None
            }
        }
    }
}

pub async fn handle_event(event: Event, state: Arc<AppState>) {
    match event {
        Event::Ready(ready) => {
            let _ = state.application_id.set(ready.application.id);
            info!(
                bot_username = %ready.user.name,
                bot_id = ready.user.id.get(),
                guild_count = ready.guilds.len(),
                "Connected to Discord gateway"
            );

            // Immediately leave any unapproved servers we are already in at startup.
            for unavailable in &ready.guilds {
                if !state.config.is_server_allowed(unavailable.id.get()) {
                    leave_unapproved_guild(&state, unavailable.id, None).await;
                }
            }
        }
        Event::GuildCreate(guild_create) => {
            let (guild_id, guild_name) = match guild_create.as_ref() {
                GuildCreate::Available(guild) => (guild.id, Some(guild.name.as_str())),
                GuildCreate::Unavailable(unavail) => (unavail.id, None),
            };

            if !state.config.is_server_allowed(guild_id.get()) {
                leave_unapproved_guild(&state, guild_id, guild_name).await;
                return;
            }

            info!(
                guild_id = guild_id.get(),
                guild_name = ?guild_name,
                "Approved Discord server connected; registering slash commands"
            );

            if let Some(app_id) = state.resolve_application_id().await {
                let commands = build_guild_commands();
                if let Err(err) = state
                    .discord_http
                    .interaction(app_id)
                    .set_guild_commands(guild_id, &commands)
                    .await
                {
                    let safe_err = redact_error(&err, state.config.bot_token.expose());
                    warn!(
                        guild_id = guild_id.get(),
                        guild_name = ?guild_name,
                        error = %safe_err,
                        "Failed to register Discord slash commands for server"
                    );
                }
            }
        }
        Event::InteractionCreate(interaction_create) => {
            handle_interaction(interaction_create.0, &state).await;
        }
        Event::MessageCreate(msg) => {
            if msg.author.bot {
                return;
            }

            let Some(guild_id) = msg.guild_id else {
                return;
            };

            if !state.config.is_server_allowed(guild_id.get()) {
                leave_unapproved_guild(&state, guild_id, None).await;
                return;
            }

            let configured_channel = state.channels.get(guild_id.get()).await;
            if configured_channel != Some(msg.channel_id.get()) {
                return;
            }

            if msg.attachments.is_empty() {
                return;
            }

            handle_message_attachments(&msg.message, guild_id, &state).await;
        }
        _ => {}
    }
}

pub fn build_guild_commands() -> Vec<Command> {
    vec![
        Command {
            application_id: None,
            contexts: None,
            default_member_permissions: Some(Permissions::MANAGE_CHANNELS),
            description: "Set the channel where users can upload ebooks for CWA ingestion"
                .to_string(),
            description_localizations: None,
            #[allow(deprecated)]
            dm_permission: Some(false),
            guild_id: None,
            id: None,
            integration_types: None,
            kind: CommandType::ChatInput,
            name: CMD_SET_CHANNEL.to_string(),
            name_localizations: None,
            nsfw: None,
            options: vec![CommandOption {
                autocomplete: None,
                channel_types: Some(vec![
                    ChannelType::GuildText,
                    ChannelType::GuildAnnouncement,
                    ChannelType::PublicThread,
                    ChannelType::PrivateThread,
                ]),
                choices: None,
                description: "Target channel for ebook uploads (defaults to the current channel)"
                    .to_string(),
                description_localizations: None,
                file_types: None,
                kind: CommandOptionType::Channel,
                max_length: None,
                max_value: None,
                min_length: None,
                min_value: None,
                name: "channel".to_string(),
                name_localizations: None,
                options: None,
                required: Some(false),
            }],
            version: Id::new(1),
        },
        Command {
            application_id: None,
            contexts: None,
            default_member_permissions: None,
            description: "Show uptime, configured channel, active watches, and directory health"
                .to_string(),
            description_localizations: None,
            #[allow(deprecated)]
            dm_permission: Some(false),
            guild_id: None,
            id: None,
            integration_types: None,
            kind: CommandType::ChatInput,
            name: CMD_STATUS.to_string(),
            name_localizations: None,
            nsfw: None,
            options: Vec::new(),
            version: Id::new(1),
        },
        Command {
            application_id: None,
            contexts: None,
            default_member_permissions: None,
            description: "Show bot usage, configured upload channel, and allowed formats"
                .to_string(),
            description_localizations: None,
            #[allow(deprecated)]
            dm_permission: Some(false),
            guild_id: None,
            id: None,
            integration_types: None,
            kind: CommandType::ChatInput,
            name: CMD_HELP.to_string(),
            name_localizations: None,
            nsfw: None,
            options: Vec::new(),
            version: Id::new(1),
        },
    ]
}

async fn leave_unapproved_guild(
    state: &AppState,
    guild_id: Id<GuildMarker>,
    guild_name: Option<&str>,
) {
    warn!(
        guild_id = guild_id.get(),
        guild_name = ?guild_name,
        "Server is not in ALLOWED_SERVER_IDS; leaving immediately"
    );
    if let Err(err) = state.discord_http.leave_guild(guild_id).await {
        let safe_err = redact_error(&err, state.config.bot_token.expose());
        error!(
            guild_id = guild_id.get(),
            guild_name = ?guild_name,
            error = %safe_err,
            "Failed to leave unapproved Discord server"
        );
    } else {
        info!(
            guild_id = guild_id.get(),
            guild_name = ?guild_name,
            "Left unapproved Discord server"
        );
    }
}

async fn handle_interaction(interaction: Interaction, state: &Arc<AppState>) {
    if interaction.kind != InteractionType::ApplicationCommand {
        return;
    }
    let Some(InteractionData::ApplicationCommand(cmd_data)) = interaction.data.as_ref() else {
        return;
    };

    let Some(guild_id) = interaction.guild_id else {
        respond_ephemeral(
            state,
            &interaction,
            "⛔ This bot can only be used inside an approved Discord server.",
        )
        .await;
        return;
    };

    if !state.config.is_server_allowed(guild_id.get()) {
        leave_unapproved_guild(state, guild_id, None).await;
        return;
    }

    match cmd_data.name.as_str() {
        CMD_SET_CHANNEL => handle_set_channel(&interaction, cmd_data, guild_id, state).await,
        CMD_STATUS => handle_status(&interaction, guild_id, state).await,
        CMD_HELP => handle_help(&interaction, guild_id, state).await,
        other => {
            debug!(command = other, "Ignoring unknown slash command");
        }
    }
}

async fn handle_set_channel(
    interaction: &Interaction,
    cmd_data: &CommandData,
    guild_id: Id<GuildMarker>,
    state: &Arc<AppState>,
) {
    let option_channel: Option<Id<ChannelMarker>> = cmd_data
        .options
        .iter()
        .find(|opt| opt.name == "channel")
        .and_then(|opt| match opt.value {
            CommandOptionValue::Channel(id) => Some(id),
            _ => None,
        });

    let target_channel = match option_channel.or_else(|| interaction.channel.as_ref().map(|c| c.id))
    {
        Some(ch) => ch,
        None => {
            respond_ephemeral(
                state,
                interaction,
                "❌ Could not determine target channel. Specify the `channel` option explicitly.",
            )
            .await;
            return;
        }
    };

    let caller_id = interaction.author_id().map(|id| id.get());
    match state
        .channels
        .set(guild_id.get(), target_channel.get())
        .await
    {
        Ok(()) => {
            info!(
                guild_id = guild_id.get(),
                channel_id = target_channel.get(),
                user_id = ?caller_id,
                "Configured Discord upload channel"
            );
            let reply = format!(
                "✅ Upload channel set to <#{}>.\nAny user in this server can now upload `{}` files there (max `{} MiB`).",
                target_channel.get(),
                state.config.allowed_extensions_display(),
                state.config.max_file_mb,
            );
            respond_ephemeral(state, interaction, &reply).await;
        }
        Err(err) => {
            error!(
                guild_id = guild_id.get(),
                channel_id = target_channel.get(),
                error = %err,
                "Failed to persist configured upload channel"
            );
            respond_ephemeral(
                state,
                interaction,
                "❌ Failed to save the upload channel configuration. Check bot logs.",
            )
            .await;
        }
    }
}

async fn handle_help(interaction: &Interaction, guild_id: Id<GuildMarker>, state: &Arc<AppState>) {
    let channel_display = match state.channels.get(guild_id.get()).await {
        Some(ch_id) => format!("<#{ch_id}>"),
        None => "Not configured yet (an admin must run `/set-channel`)".to_string(),
    };

    let text = format!(
        "📚 **cwa-discord**\n\
         Upload an ebook file as an attachment in the configured channel to queue it for Calibre-Web Automated.\n\n\
         • **Upload channel:** {channel_display}\n\
         • **Allowed formats:** `{}`\n\
         • **Max file size:** `{} MiB`\n\
         • **Commands:** `/set-channel`, `/status`, `/help`",
        state.config.allowed_extensions_display(),
        state.config.max_file_mb,
    );

    respond_ephemeral(state, interaction, &text).await;
}

async fn handle_status(
    interaction: &Interaction,
    guild_id: Id<GuildMarker>,
    state: &Arc<AppState>,
) {
    let uptime = format_duration_compact(state.started_at.elapsed().as_secs());
    let health = state.ingest.check_health().await;
    let active = state.watcher.active_watches().await;
    let channel_display = match state.channels.get(guild_id.get()).await {
        Some(ch_id) => format!("<#{ch_id}>"),
        None => "Not set (run `/set-channel`)".to_string(),
    };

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
        format!("📊 **cwa-discord status** {overall_badge}"),
        format!("• **Uptime:** `{uptime}`"),
        format!("• **Upload channel:** {channel_display}"),
        format!(
            "• **Staging** (`{}`): {staging_status}",
            sanitize_discord_code(&health.staging_dir.display().to_string()),
        ),
        format!(
            "• **Ingest** (`{}`): {ingest_status}",
            sanitize_discord_code(&health.ingest_dir.display().to_string()),
        ),
    ];

    if let (Some(lib_dir), Some(lib_res)) = (&health.library_dir, &health.library_readable) {
        let lib_status = match lib_res {
            Ok(()) => "✅ readable (read-only)".to_string(),
            Err(e) => format!("⚠️ {e}"),
        };
        lines.push(format!(
            "• **Library** (`{}`): {lib_status}",
            sanitize_discord_code(&lib_dir.display().to_string()),
        ));
    }

    lines.push(format!("• **Mount check:** {mount_status}"));
    lines.push(format!("• **Active watched items:** `{}`", active.len()));

    for item in active.iter().take(15) {
        let elapsed = format_duration_compact(item.elapsed_secs());
        lines.push(format!(
            "  - `{}` ({elapsed} elapsed)",
            sanitize_discord_code(&item.filename),
        ));
    }
    if active.len() > 15 {
        lines.push(format!("  *...and {} more*", active.len() - 15));
    }

    respond_ephemeral(state, interaction, &lines.join("\n")).await;
}

async fn respond_ephemeral(state: &AppState, interaction: &Interaction, content: &str) {
    let response = InteractionResponse {
        kind: InteractionResponseType::ChannelMessageWithSource,
        data: Some(InteractionResponseData {
            content: Some(content.to_string()),
            flags: Some(MessageFlags::EPHEMERAL),
            ..InteractionResponseData::default()
        }),
    };

    if let Err(err) = state
        .discord_http
        .interaction(interaction.application_id)
        .create_response(interaction.id, &interaction.token, &response)
        .await
    {
        let safe_err = redact_error(&err, state.config.bot_token.expose());
        warn!(
            interaction_id = interaction.id.get(),
            error = %safe_err,
            "Failed to send slash command response"
        );
    }
}

async fn handle_message_attachments(
    msg: &Message,
    guild_id: Id<GuildMarker>,
    state: &Arc<AppState>,
) {
    // Process all attachments before registering watches so the original user message is never
    // deleted while a sibling attachment on the same message is still downloading.
    let mut pending_watches = Vec::new();

    for attachment in &msg.attachments {
        if let Some(entry) = process_single_attachment(msg, guild_id, attachment, state).await {
            pending_watches.push(entry);
        }
    }

    for entry in pending_watches {
        state.watcher.register_watch(entry).await;
    }
}

async fn reply_to_message(state: &AppState, msg: &Message, text: &str) {
    if let Err(err) = state
        .discord_http
        .create_message(msg.channel_id)
        .reply(msg.id)
        .content(text)
        .await
    {
        let safe_err = redact_error(&err, state.config.bot_token.expose());
        warn!(
            channel_id = msg.channel_id.get(),
            message_id = msg.id.get(),
            error = %safe_err,
            "Failed to reply to upload message"
        );
    }
}

async fn process_single_attachment(
    msg: &Message,
    guild_id: Id<GuildMarker>,
    attachment: &Attachment,
    state: &Arc<AppState>,
) -> Option<WatchEntry> {
    let user_id = msg.author.id.get();
    let sanitized = match state.ingest.validate_filename(Some(&attachment.filename)) {
        Ok(s) => s,
        Err(err) => {
            info!(
                guild_id = guild_id.get(),
                user_id,
                raw_name = %attachment.filename,
                error = %err,
                "Rejected upload filename/extension"
            );
            reply_to_message(
                state,
                msg,
                &format!(
                    "❌ Rejected upload `{}`: {err}",
                    sanitize_discord_code(&attachment.filename)
                ),
            )
            .await;
            return None;
        }
    };

    let declared_size = Some(attachment.size);
    if let Err(err) = state.ingest.validate_declared_size(declared_size) {
        info!(
            guild_id = guild_id.get(),
            user_id,
            filename = %sanitized.file_name(),
            declared_size = ?declared_size,
            error = %err,
            "Rejected upload size before download"
        );
        reply_to_message(
            state,
            msg,
            &format_user_ingest_error(&err, state.config.max_file_mb),
        )
        .await;
        return None;
    }

    let secret = state.config.bot_token.expose();

    let response = match state.http_client.get(&attachment.url).send().await {
        Ok(resp) => match resp.error_for_status() {
            Ok(ok_resp) => ok_resp,
            Err(err) => {
                let safe_err = redact_error(&err, secret);
                warn!(
                    guild_id = guild_id.get(),
                    user_id,
                    filename = %sanitized.file_name(),
                    error = %safe_err,
                    "Discord CDN returned HTTP error for attachment"
                );
                reply_to_message(
                    state,
                    msg,
                    "❌ Could not download attachment from Discord; please try again.",
                )
                .await;
                return None;
            }
        },
        Err(err) => {
            let safe_err = redact_error(&err, secret);
            warn!(
                guild_id = guild_id.get(),
                user_id,
                filename = %sanitized.file_name(),
                error = %safe_err,
                "Failed to download attachment from Discord CDN"
            );
            reply_to_message(
                state,
                msg,
                "❌ Could not download attachment from Discord; please try again.",
            )
            .await;
            return None;
        }
    };

    let download_stream = Box::pin(response.bytes_stream());
    let outcome = match state
        .ingest
        .stage_validate_and_ingest(&sanitized, download_stream)
        .await
    {
        Ok(out) => out,
        Err(err) => {
            let safe_err = redact_error(&err, secret);
            warn!(
                guild_id = guild_id.get(),
                user_id,
                filename = %sanitized.file_name(),
                error = %safe_err,
                "Staging/validation/ingest failed"
            );
            reply_to_message(
                state,
                msg,
                &format_user_ingest_error_redacted(&err, state.config.max_file_mb, secret),
            )
            .await;
            return None;
        }
    };

    info!(
        guild_id = guild_id.get(),
        user_id,
        final_filename = %outcome.final_filename,
        final_path = %outcome.final_path.display(),
        bytes = outcome.bytes_written,
        title = ?outcome.epub_metadata.as_ref().and_then(|m| m.title.as_deref()),
        "Ebook atomically placed into INGEST_DIR"
    );

    let header = format_book_header(&outcome.final_filename, outcome.epub_metadata.as_ref());
    let initial_status = format!("{header}\n⏳ Waiting for CWA ingest...");

    // Post as a standalone channel message (not a reply to the user's message) so that when the
    // user's original message with the epub attachment is deleted on success, this confirmation
    // message remains clean without a "Original message was deleted" banner.
    let sent_msg = match state
        .discord_http
        .create_message(msg.channel_id)
        .content(&initial_status)
        .await
    {
        Ok(resp) => match resp.model().await {
            Ok(m) => m,
            Err(err) => {
                error!(
                    guild_id = guild_id.get(),
                    user_id,
                    final_filename = %outcome.final_filename,
                    error = %err,
                    "File was placed in INGEST_DIR, but failed to parse Discord queued status response"
                );
                return None;
            }
        },
        Err(err) => {
            let safe_err = redact_error(&err, secret);
            error!(
                guild_id = guild_id.get(),
                user_id,
                final_filename = %outcome.final_filename,
                error = %safe_err,
                "File was placed in INGEST_DIR, but failed to post Discord queued status message"
            );
            return None;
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

    Some(WatchEntry {
        filename: outcome.final_filename,
        message_header: header,
        search_title,
        search_author,
        channel_id: msg.channel_id.get(),
        status_message_id: sent_msg.id.get(),
        original_message_id: Some(msg.id.get()),
        queued_at_unix_secs: now_unix_secs(),
        timeout_secs: state.watcher.default_timeout_secs(),
        file_dev: Some(outcome.file_dev),
        file_ino: Some(outcome.file_ino),
    })
}

/// Format the book header in Discord Markdown:
/// e.g. `**Dune** by Frank Herbert` (with filename fallback if metadata is absent).
/// Long metadata values are truncated to stay well within Discord's 2000-character message limit.
pub fn format_book_header(final_filename: &str, epub_meta: Option<&EpubMetadata>) -> String {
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
            "📖 **{}** by {}",
            escape_discord_markdown(t),
            escape_discord_markdown(a)
        ),
        (Some(t), None) => format!("📖 **{}**", escape_discord_markdown(t)),
        (None, _) => format!("📖 **{}**", escape_discord_markdown(final_filename)),
    };

    let mut details = vec![format!("📄 `{}`", sanitize_discord_code(final_filename))];
    if let Some(id_val) = isbn {
        details.push(format!("🔖 `{}`", sanitize_discord_code(&id_val)));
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
    use tempfile::tempdir;

    #[test]
    fn formats_book_header_with_metadata_fallback_and_length_caps() {
        let meta = EpubMetadata {
            title: Some("Dune".to_string()),
            authors: vec!["Frank Herbert".to_string()],
            isbn: Some("9780441172719".to_string()),
            identifier: Some("9780441172719".to_string()),
        };

        let md = format_book_header("Dune.epub", Some(&meta));
        assert!(md.starts_with("📖 **Dune** by Frank Herbert\n"));
        assert!(md.contains("`Dune.epub`"));
        assert!(md.contains("`9780441172719`"));

        // Filename fallback when metadata is absent
        let fallback = format_book_header("My_Scan (2025).epub", None);
        assert!(fallback.starts_with(r"📖 **My\_Scan (2025).epub**"));

        // Huge metadata stays well under Discord's 2000-character limit
        let huge = EpubMetadata {
            title: Some("A".repeat(5000)),
            authors: vec!["B".repeat(5000)],
            isbn: Some("9".repeat(500)),
            identifier: None,
        };
        let capped = format_book_header("Huge.epub", Some(&huge));
        assert!(capped.chars().count() < 1000);
        assert!(capped.contains('…'));
    }

    #[tokio::test]
    async fn channel_store_persists_and_reloads_channel_mappings() {
        let dir = tempdir().unwrap();
        let state_file = dir.path().join(".cwa-channels.json");

        let store1 = ChannelStore::load(state_file.clone());
        assert_eq!(store1.get(111).await, None);

        store1.set(111, 222).await.unwrap();
        store1.set(333, 444).await.unwrap();
        assert_eq!(store1.get(111).await, Some(222));
        assert_eq!(store1.get(333).await, Some(444));
        assert!(state_file.exists());

        // Reload in a fresh instance
        let store2 = ChannelStore::load(state_file);
        assert_eq!(store2.get(111).await, Some(222));
        assert_eq!(store2.get(333).await, Some(444));
        assert_eq!(store2.get(999).await, None);
    }
}
