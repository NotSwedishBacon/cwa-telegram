use std::collections::{BTreeSet, HashSet};
use std::env;
use std::fmt;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use thiserror::Error;
use zeroize::Zeroize;

pub const DEFAULT_STAGING_DIR: &str = "/data/staging";
pub const DEFAULT_INGEST_DIR: &str = "/data/ingest";
const DEFAULT_ALLOWED_EXTENSIONS: &str = "epub";
const DEFAULT_MAX_FILE_MB: u64 = 25;
const DEFAULT_WATCH_POLL_SECS: u64 = 5;
const DEFAULT_WATCH_TIMEOUT_SECS: u64 = 300;
const DEFAULT_UMASK: u32 = 0o002;
const DEFAULT_WATCH_STATE_FILENAME: &str = ".cwa-watch-state.json";
const DEFAULT_CHANNEL_STATE_FILENAME: &str = ".cwa-channels.json";

/// Wrapper for sensitive tokens that prevents accidental logging via `Debug`/`Display`
/// and zeroizes its backing buffer on drop.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretString(String);

impl SecretString {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl Drop for SecretString {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("missing required environment variable `{0}`")]
    MissingVar(&'static str),

    #[error("invalid value for `{var}`: {reason}")]
    InvalidValue { var: &'static str, reason: String },
}

#[derive(Clone)]
pub struct Config {
    pub bot_token: SecretString,
    pub allowed_server_ids: HashSet<u64>,
    pub allowed_extensions: BTreeSet<String>,
    pub max_file_mb: u64,
    pub max_file_bytes: u64,
    pub staging_dir: PathBuf,
    pub ingest_dir: PathBuf,
    pub calibre_library_dir: Option<PathBuf>,
    pub watch_state_file: Option<PathBuf>,
    pub channel_state_file: PathBuf,
    pub watch_poll_interval: Duration,
    pub watch_timeout: Duration,
    pub puid: Option<u32>,
    pub pgid: Option<u32>,
    pub umask: u32,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("bot_token", &self.bot_token)
            .field("allowed_server_ids_count", &self.allowed_server_ids.len())
            .field("allowed_extensions", &self.allowed_extensions)
            .field("max_file_mb", &self.max_file_mb)
            .field("staging_dir", &self.staging_dir)
            .field("ingest_dir", &self.ingest_dir)
            .field("calibre_library_dir", &self.calibre_library_dir)
            .field("watch_state_file", &self.watch_state_file)
            .field("channel_state_file", &self.channel_state_file)
            .field("watch_poll_interval", &self.watch_poll_interval)
            .field("watch_timeout", &self.watch_timeout)
            .field("puid", &self.puid)
            .field("pgid", &self.pgid)
            .field("umask", &format_args!("{:04o}", self.umask))
            .finish()
    }
}

impl Config {
    /// Load configuration from process environment variables.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|key| env::var(key).ok())
    }

    /// Load configuration using a custom lookup closure (enables isolated unit testing).
    pub fn from_lookup<F>(mut get_var: F) -> Result<Self, ConfigError>
    where
        F: FnMut(&str) -> Option<String>,
    {
        let bot_token = get_non_empty(&mut get_var, "DISCORD_BOT_TOKEN")
            .or_else(|| get_non_empty(&mut get_var, "DISCORD_TOKEN"))
            .map(SecretString::new)
            .ok_or(ConfigError::MissingVar("DISCORD_BOT_TOKEN"))?;

        let raw_servers = get_non_empty(&mut get_var, "ALLOWED_SERVER_IDS")
            .or_else(|| get_non_empty(&mut get_var, "ALLOWED_GUILD_IDS"))
            .ok_or(ConfigError::MissingVar("ALLOWED_SERVER_IDS"))?;
        let allowed_server_ids = parse_allowed_server_ids(&raw_servers)?;

        let raw_exts = get_non_empty(&mut get_var, "ALLOWED_EXTENSIONS")
            .unwrap_or_else(|| DEFAULT_ALLOWED_EXTENSIONS.to_string());
        let allowed_extensions = parse_allowed_extensions(&raw_exts)?;

        let max_file_mb = match get_non_empty(&mut get_var, "MAX_FILE_MB") {
            Some(val) => parse_positive_u64("MAX_FILE_MB", &val)?,
            None => DEFAULT_MAX_FILE_MB,
        };
        let max_file_bytes =
            max_file_mb
                .checked_mul(1024 * 1024)
                .ok_or_else(|| ConfigError::InvalidValue {
                    var: "MAX_FILE_MB",
                    reason: "size overflows u64 bytes".to_string(),
                })?;

        let staging_dir = get_non_empty(&mut get_var, "STAGING_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(DEFAULT_STAGING_DIR));

        let ingest_dir = get_non_empty(&mut get_var, "INGEST_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(DEFAULT_INGEST_DIR));

        if normalize_lexical_path(&staging_dir) == normalize_lexical_path(&ingest_dir) {
            return Err(ConfigError::InvalidValue {
                var: "STAGING_DIR",
                reason: "STAGING_DIR and INGEST_DIR must not be the exact same directory"
                    .to_string(),
            });
        }

        let calibre_library_dir =
            get_non_empty(&mut get_var, "CALIBRE_LIBRARY_DIR").map(PathBuf::from);

        let watch_state_file = match get_non_empty(&mut get_var, "WATCH_STATE_FILE") {
            Some(trimmed) => {
                if trimmed.eq_ignore_ascii_case("none")
                    || trimmed.eq_ignore_ascii_case("off")
                    || trimmed.eq_ignore_ascii_case("false")
                {
                    None
                } else {
                    let candidate = PathBuf::from(trimmed);
                    if path_is_within(&candidate, &ingest_dir) {
                        return Err(ConfigError::InvalidValue {
                            var: "WATCH_STATE_FILE",
                            reason:
                                "must not be located inside INGEST_DIR (would trigger CWA inotify watcher)"
                                    .to_string(),
                        });
                    }
                    Some(candidate)
                }
            }
            None => Some(staging_dir.join(DEFAULT_WATCH_STATE_FILENAME)),
        };

        let channel_state_file = match get_non_empty(&mut get_var, "CHANNEL_STATE_FILE") {
            Some(trimmed) => {
                let candidate = PathBuf::from(trimmed);
                if path_is_within(&candidate, &ingest_dir) {
                    return Err(ConfigError::InvalidValue {
                        var: "CHANNEL_STATE_FILE",
                        reason:
                            "must not be located inside INGEST_DIR (would trigger CWA inotify watcher)"
                                .to_string(),
                    });
                }
                candidate
            }
            None => staging_dir.join(DEFAULT_CHANNEL_STATE_FILENAME),
        };

        let watch_poll_secs = match get_non_empty(&mut get_var, "WATCH_POLL_SECS") {
            Some(val) => parse_positive_u64("WATCH_POLL_SECS", &val)?,
            None => DEFAULT_WATCH_POLL_SECS,
        };

        let watch_timeout_secs = match get_non_empty(&mut get_var, "WATCH_TIMEOUT_SECS") {
            Some(val) => parse_positive_u64("WATCH_TIMEOUT_SECS", &val)?,
            None => DEFAULT_WATCH_TIMEOUT_SECS,
        };

        if watch_timeout_secs < watch_poll_secs {
            return Err(ConfigError::InvalidValue {
                var: "WATCH_TIMEOUT_SECS",
                reason: format!(
                    "must be >= WATCH_POLL_SECS ({watch_poll_secs}s), got {watch_timeout_secs}s"
                ),
            });
        }

        let puid = match get_non_empty(&mut get_var, "PUID") {
            Some(val) => Some(val.parse::<u32>().map_err(|e| ConfigError::InvalidValue {
                var: "PUID",
                reason: format!("expected unsigned integer UID: {e}"),
            })?),
            None => None,
        };

        let pgid = match get_non_empty(&mut get_var, "PGID") {
            Some(val) => Some(val.parse::<u32>().map_err(|e| ConfigError::InvalidValue {
                var: "PGID",
                reason: format!("expected unsigned integer GID: {e}"),
            })?),
            None => None,
        };

        let umask = match get_non_empty(&mut get_var, "UMASK") {
            Some(val) => parse_umask(&val)?,
            None => DEFAULT_UMASK,
        };

        Ok(Self {
            bot_token,
            allowed_server_ids,
            allowed_extensions,
            max_file_mb,
            max_file_bytes,
            staging_dir,
            ingest_dir,
            calibre_library_dir,
            watch_state_file,
            channel_state_file,
            watch_poll_interval: Duration::from_secs(watch_poll_secs),
            watch_timeout: Duration::from_secs(watch_timeout_secs),
            puid,
            pgid,
            umask,
        })
    }

    pub fn is_server_allowed(&self, server_id: u64) -> bool {
        self.allowed_server_ids.contains(&server_id)
    }

    #[cfg(test)]
    pub fn is_extension_allowed(&self, ext: &str) -> bool {
        let normalized = ext.trim_start_matches('.').to_ascii_lowercase();
        self.allowed_extensions.contains(&normalized)
    }

    pub fn allowed_extensions_display(&self) -> String {
        self.allowed_extensions
            .iter()
            .map(|e| format!(".{e}"))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

fn get_non_empty<F>(get_var: &mut F, key: &str) -> Option<String>
where
    F: FnMut(&str) -> Option<String>,
{
    get_var(key)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

pub fn parse_allowed_server_ids(raw: &str) -> Result<HashSet<u64>, ConfigError> {
    let mut ids = HashSet::new();
    for part in raw.split(',') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        let id = trimmed
            .parse::<u64>()
            .map_err(|e| ConfigError::InvalidValue {
                var: "ALLOWED_SERVER_IDS",
                reason: format!("invalid Discord server ID `{trimmed}`: {e}"),
            })?;
        if id == 0 {
            return Err(ConfigError::InvalidValue {
                var: "ALLOWED_SERVER_IDS",
                reason: "Discord server ID must be greater than 0".to_string(),
            });
        }
        ids.insert(id);
    }

    if ids.is_empty() {
        return Err(ConfigError::InvalidValue {
            var: "ALLOWED_SERVER_IDS",
            reason: "allowlist cannot be empty".to_string(),
        });
    }

    Ok(ids)
}

pub fn parse_allowed_extensions(raw: &str) -> Result<BTreeSet<String>, ConfigError> {
    let mut exts = BTreeSet::new();
    for part in raw.split(',') {
        let cleaned = part.trim().trim_start_matches('.').to_ascii_lowercase();
        if cleaned.is_empty() {
            continue;
        }
        if !cleaned.chars().all(|c| c.is_ascii_alphanumeric()) {
            return Err(ConfigError::InvalidValue {
                var: "ALLOWED_EXTENSIONS",
                reason: format!("invalid extension `{part}`: must be alphanumeric"),
            });
        }
        exts.insert(cleaned);
    }

    if exts.is_empty() {
        return Err(ConfigError::InvalidValue {
            var: "ALLOWED_EXTENSIONS",
            reason: "extension allowlist cannot be empty".to_string(),
        });
    }

    Ok(exts)
}

fn parse_positive_u64(var: &'static str, raw: &str) -> Result<u64, ConfigError> {
    let value = raw.parse::<u64>().map_err(|e| ConfigError::InvalidValue {
        var,
        reason: format!("expected positive integer: {e}"),
    })?;
    if value == 0 {
        return Err(ConfigError::InvalidValue {
            var,
            reason: "must be greater than 0".to_string(),
        });
    }
    Ok(value)
}

pub fn parse_umask(raw: &str) -> Result<u32, ConfigError> {
    let trimmed = raw.trim().trim_start_matches("0o").trim_start_matches("0O");
    let mask = u32::from_str_radix(trimmed, 8).map_err(|e| ConfigError::InvalidValue {
        var: "UMASK",
        reason: format!("expected octal umask (e.g. 002 or 022), got `{raw}`: {e}"),
    })?;
    if mask > 0o777 {
        return Err(ConfigError::InvalidValue {
            var: "UMASK",
            reason: format!("umask `{raw}` exceeds 0777"),
        });
    }
    Ok(mask)
}

fn normalize_lexical_path(path: &Path) -> PathBuf {
    let mut comps: Vec<Component<'_>> = Vec::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => match comps.last() {
                Some(Component::Normal(_)) => {
                    comps.pop();
                }
                Some(Component::RootDir) => {}
                _ => comps.push(comp),
            },
            other => comps.push(other),
        }
    }
    comps.into_iter().collect()
}

fn path_is_within(child: &Path, parent: &Path) -> bool {
    let norm_child = normalize_lexical_path(child);
    let norm_parent = normalize_lexical_path(parent);
    norm_child.starts_with(&norm_parent)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn make_lookup(pairs: &[(&str, &str)]) -> impl FnMut(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        move |key: &str| map.get(key).cloned()
    }

    #[test]
    fn loads_minimal_defaults_and_redacts_token() {
        let secret = "MTIzNDU2Nzg5MDEyMzQ1Njc4.GhIjKl.super_secret_discord_token";
        let cfg = Config::from_lookup(make_lookup(&[
            ("DISCORD_BOT_TOKEN", secret),
            (
                "ALLOWED_SERVER_IDS",
                "111222333444555666, 777888999000111222 ",
            ),
        ]))
        .expect("config should parse");

        assert!(cfg.is_server_allowed(111222333444555666));
        assert!(cfg.is_server_allowed(777888999000111222));
        assert!(!cfg.is_server_allowed(999999999999999999));

        assert!(cfg.is_extension_allowed("epub"));
        assert!(cfg.is_extension_allowed(".EPUB"));
        assert!(!cfg.is_extension_allowed("pdf"));

        assert_eq!(cfg.max_file_mb, 25);
        assert_eq!(cfg.max_file_bytes, 25 * 1024 * 1024);
        assert_eq!(cfg.staging_dir, PathBuf::from("/data/staging"));
        assert_eq!(cfg.ingest_dir, PathBuf::from("/data/ingest"));
        assert_eq!(
            cfg.watch_state_file,
            Some(PathBuf::from("/data/staging/.cwa-watch-state.json"))
        );
        assert_eq!(
            cfg.channel_state_file,
            PathBuf::from("/data/staging/.cwa-channels.json")
        );
        assert_eq!(cfg.watch_poll_interval, Duration::from_secs(5));
        assert_eq!(cfg.watch_timeout, Duration::from_secs(300));
        assert_eq!(cfg.umask, 0o002);

        let debug_str = format!("{cfg:?}");
        assert!(!debug_str.contains(secret), "bot token leaked in Debug!");
        assert!(debug_str.contains("[REDACTED]"));

        assert_eq!(format!("{}", cfg.bot_token), "[REDACTED]");
        assert_eq!(format!("{:?}", cfg.bot_token), "[REDACTED]");
        assert_eq!(cfg.bot_token.expose(), secret);
    }

    #[test]
    fn parses_custom_extensions_and_options() {
        let cfg = Config::from_lookup(make_lookup(&[
            ("DISCORD_TOKEN", "tok"),
            ("ALLOWED_GUILD_IDS", "42"),
            (
                "ALLOWED_EXTENSIONS",
                " .EPUB, kepub , mobi, azw3, PDF, cbz, cbr ",
            ),
            ("MAX_FILE_MB", "50"),
            ("STAGING_DIR", "/mnt/books/staging"),
            ("INGEST_DIR", "/mnt/books/ingest"),
            ("CALIBRE_LIBRARY_DIR", "/mnt/books/library"),
            ("WATCH_STATE_FILE", "none"),
            ("CHANNEL_STATE_FILE", "/mnt/books/staging/channels.json"),
            ("WATCH_POLL_SECS", "3"),
            ("WATCH_TIMEOUT_SECS", "120"),
            ("PUID", "1026"),
            ("PGID", "100"),
            ("UMASK", "022"),
        ]))
        .expect("custom config should parse");

        for ext in ["epub", "kepub", "mobi", "azw3", "pdf", "cbz", "cbr"] {
            assert!(cfg.is_extension_allowed(ext), "missing {ext}");
        }
        assert_eq!(cfg.max_file_bytes, 50 * 1024 * 1024);
        assert_eq!(cfg.watch_state_file, None);
        assert_eq!(
            cfg.channel_state_file,
            PathBuf::from("/mnt/books/staging/channels.json")
        );
        assert_eq!(cfg.puid, Some(1026));
        assert_eq!(cfg.pgid, Some(100));
        assert_eq!(cfg.umask, 0o022);
    }

    #[test]
    fn rejects_invalid_server_ids_and_zero_limits() {
        assert!(parse_allowed_server_ids("").is_err());
        assert!(parse_allowed_server_ids(" , , ").is_err());
        assert!(parse_allowed_server_ids("123,abc").is_err());
        assert!(parse_allowed_server_ids("-55").is_err());
        assert!(parse_allowed_server_ids("0").is_err());

        let same_dir = Config::from_lookup(make_lookup(&[
            ("DISCORD_BOT_TOKEN", "tok"),
            ("ALLOWED_SERVER_IDS", "1"),
            ("STAGING_DIR", "/data/./same"),
            ("INGEST_DIR", "/data/same/"),
        ]));
        assert!(same_dir.is_err());

        let state_in_ingest = Config::from_lookup(make_lookup(&[
            ("DISCORD_BOT_TOKEN", "tok"),
            ("ALLOWED_SERVER_IDS", "1"),
            ("STAGING_DIR", "/data/staging"),
            ("INGEST_DIR", "/data/ingest"),
            ("WATCH_STATE_FILE", "/data/ingest/./.watch.json"),
        ]));
        assert!(state_in_ingest.is_err());

        let channel_state_in_ingest = Config::from_lookup(make_lookup(&[
            ("DISCORD_BOT_TOKEN", "tok"),
            ("ALLOWED_SERVER_IDS", "1"),
            ("STAGING_DIR", "/data/staging"),
            ("INGEST_DIR", "/data/ingest"),
            ("CHANNEL_STATE_FILE", "/data/ingest/.cwa-channels.json"),
        ]));
        assert!(channel_state_in_ingest.is_err());

        let zero_mb = Config::from_lookup(make_lookup(&[
            ("DISCORD_BOT_TOKEN", "tok"),
            ("ALLOWED_SERVER_IDS", "1"),
            ("MAX_FILE_MB", "0"),
        ]));
        assert!(zero_mb.is_err());

        let bad_timeout = Config::from_lookup(make_lookup(&[
            ("DISCORD_BOT_TOKEN", "tok"),
            ("ALLOWED_SERVER_IDS", "1"),
            ("WATCH_POLL_SECS", "10"),
            ("WATCH_TIMEOUT_SECS", "5"),
        ]));
        assert!(bad_timeout.is_err());
    }

    #[test]
    fn parses_octal_umasks() {
        assert_eq!(parse_umask("002").unwrap(), 0o002);
        assert_eq!(parse_umask("0022").unwrap(), 0o022);
        assert_eq!(parse_umask("0o077").unwrap(), 0o077);
        assert!(parse_umask("999").is_err());
        assert!(parse_umask("1000").is_err());
    }
}
