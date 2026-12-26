use std::collections::BTreeSet;
use std::ffi::CString;
use std::io::Read;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use futures::{Stream, StreamExt};
use thiserror::Error;
use tokio::fs::{self, OpenOptions};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

use crate::epub::{self, EpubError, EpubMetadata};

/// Safe maximum total filename length in bytes (compatible with Synology eCryptfs 143-byte limit).
const MAX_FILENAME_BYTES: usize = 140;
/// Maximum collision retries with numeric suffix `_1`..`_99` before falling back to timestamp.
const MAX_NUMERIC_COLLISIONS: u32 = 99;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Error)]
pub enum IngestError {
    #[error("missing filename on uploaded document")]
    MissingFilename,

    #[error("unsupported file extension (allowed: {allowed})")]
    UnsupportedExtension { allowed: String },

    #[error("zero-byte files are not allowed")]
    EmptyFile,

    #[error("file size ({size_bytes} bytes) exceeds maximum allowed ({max_bytes} bytes)")]
    FileTooLarge { size_bytes: u64, max_bytes: u64 },

    #[error("file content validation failed for `.{ext}`: {reason}")]
    InvalidMagicOrCorrupt { ext: String, reason: String },

    #[error("EPUB validation failed: {0}")]
    InvalidEpub(#[from] EpubError),

    #[error("download failed: {0}")]
    Download(String),

    #[error(
        "atomic move across filesystems/mounts failed (EXDEV): STAGING_DIR and INGEST_DIR must share the same volume mount"
    )]
    CrossDeviceRename,

    #[error("filesystem I/O error: {0}")]
    Io(#[from] std::io::Error),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SanitizedFilename {
    /// Clean filename stem without extension (e.g. `"Dune"`).
    pub stem: String,
    /// Full preserved extension suffix without leading dot, lowercase (e.g. `"epub"` or `"kepub.epub"`).
    pub extension_suffix: String,
    /// Primary format key used for allowlist & magic-byte validation (e.g. `"epub"`, `"pdf"`).
    pub primary_ext: String,
}

impl SanitizedFilename {
    pub fn file_name(&self) -> String {
        format!("{}.{}", self.stem, self.extension_suffix)
    }

    pub fn with_collision_suffix(&self, suffix: &str) -> String {
        let tail = format!("_{}.{}", suffix, self.extension_suffix);
        let max_stem_bytes = MAX_FILENAME_BYTES.saturating_sub(tail.len()).max(8);
        let truncated_stem = truncate_utf8_bytes(&self.stem, max_stem_bytes);
        format!("{truncated_stem}{tail}")
    }
}

#[derive(Debug, Clone)]
pub struct DirectoryHealth {
    pub staging_dir: PathBuf,
    pub ingest_dir: PathBuf,
    pub staging_writable: Result<(), String>,
    pub ingest_writable: Result<(), String>,
    pub same_filesystem: bool,
    pub filesystem_note: String,
}

impl DirectoryHealth {
    pub fn is_healthy(&self) -> bool {
        self.staging_writable.is_ok() && self.ingest_writable.is_ok()
    }
}

#[derive(Debug, Clone)]
pub struct IngestOutcome {
    pub final_filename: String,
    pub final_path: PathBuf,
    pub bytes_written: u64,
    pub epub_metadata: Option<EpubMetadata>,
}

/// RAII guard for a partial/staged file inside `STAGING_DIR`.
/// Automatically unlinks the temporary file on drop unless `defuse()` is called after rename.
pub struct StagedTempFile {
    path: PathBuf,
    armed: bool,
}

impl StagedTempFile {
    pub fn new_in(staging_dir: &Path) -> Self {
        let pid = std::process::id();
        let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let tmp_name = format!(".part-{pid}-{seq}-{nanos}.tmp");
        Self {
            path: staging_dir.join(tmp_name),
            armed: true,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn defuse(mut self) -> PathBuf {
        self.armed = false;
        std::mem::take(&mut self.path)
    }
}

impl Drop for StagedTempFile {
    fn drop(&mut self) {
        if self.armed && !self.path.as_os_str().is_empty() {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

pub struct IngestManager {
    staging_dir: PathBuf,
    ingest_dir: PathBuf,
    allowed_extensions: BTreeSet<String>,
    max_file_bytes: u64,
    move_lock: Mutex<()>,
}

impl IngestManager {
    pub fn new(
        staging_dir: PathBuf,
        ingest_dir: PathBuf,
        allowed_extensions: BTreeSet<String>,
        max_file_bytes: u64,
    ) -> Self {
        Self {
            staging_dir,
            ingest_dir,
            allowed_extensions,
            max_file_bytes,
            move_lock: Mutex::new(()),
        }
    }

    pub fn validate_filename(
        &self,
        raw_name: Option<&str>,
    ) -> Result<SanitizedFilename, IngestError> {
        let raw = raw_name
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or(IngestError::MissingFilename)?;
        sanitize_and_validate_filename(raw, &self.allowed_extensions)
    }

    pub fn validate_declared_size(&self, declared_size: Option<u64>) -> Result<(), IngestError> {
        validate_declared_size(declared_size, self.max_file_bytes)
    }

    /// Stream chunks into a temporary file inside `STAGING_DIR`, enforcing non-zero and `max_file_bytes`,
    /// `fsync`ing the file, validating magic bytes / EPUB structure, and atomically renaming into `INGEST_DIR`.
    pub async fn stage_validate_and_ingest<S, B, E>(
        &self,
        sanitized: &SanitizedFilename,
        stream: S,
    ) -> Result<IngestOutcome, IngestError>
    where
        S: Stream<Item = Result<B, E>> + Unpin,
        B: AsRef<[u8]>,
        E: std::fmt::Display,
    {
        let staged = self.stream_to_staging(stream).await?;
        let bytes_written = fs::metadata(staged.path()).await?.len();
        if bytes_written == 0 {
            return Err(IngestError::EmptyFile);
        }
        if bytes_written > self.max_file_bytes {
            return Err(IngestError::FileTooLarge {
                size_bytes: bytes_written,
                max_bytes: self.max_file_bytes,
            });
        }

        let epub_metadata =
            verify_magic_and_integrity(staged.path(), &sanitized.primary_ext).await?;

        let (final_filename, final_path) = self.atomic_move_to_ingest(staged, sanitized).await?;

        Ok(IngestOutcome {
            final_filename,
            final_path,
            bytes_written,
            epub_metadata,
        })
    }

    async fn stream_to_staging<S, B, E>(&self, mut stream: S) -> Result<StagedTempFile, IngestError>
    where
        S: Stream<Item = Result<B, E>> + Unpin,
        B: AsRef<[u8]>,
        E: std::fmt::Display,
    {
        let staged = StagedTempFile::new_in(&self.staging_dir);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(staged.path())
            .await?;

        let mut total_bytes: u64 = 0;

        while let Some(chunk_res) = stream.next().await {
            let chunk = chunk_res.map_err(|e| IngestError::Download(e.to_string()))?;
            let slice = chunk.as_ref();
            total_bytes = total_bytes.saturating_add(slice.len() as u64);
            if total_bytes > self.max_file_bytes {
                drop(file);
                return Err(IngestError::FileTooLarge {
                    size_bytes: total_bytes,
                    max_bytes: self.max_file_bytes,
                });
            }
            file.write_all(slice).await?;
        }

        if total_bytes == 0 {
            drop(file);
            return Err(IngestError::EmptyFile);
        }

        file.flush().await?;
        file.sync_all().await?;
        drop(file);

        Ok(staged)
    }

    /// Atomically move a validated staged file into `INGEST_DIR`, never overwriting existing files.
    pub async fn atomic_move_to_ingest(
        &self,
        staged: StagedTempFile,
        sanitized: &SanitizedFilename,
    ) -> Result<(String, PathBuf), IngestError> {
        let _guard = self.move_lock.lock().await;

        let mut candidate_names = Vec::with_capacity((MAX_NUMERIC_COLLISIONS as usize) + 2);
        candidate_names.push(sanitized.file_name());
        for i in 1..=MAX_NUMERIC_COLLISIONS {
            candidate_names.push(sanitized.with_collision_suffix(&i.to_string()));
        }
        let ts_millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        candidate_names.push(sanitized.with_collision_suffix(&ts_millis.to_string()));

        let src_path = staged.path().to_path_buf();
        let ingest_dir = self.ingest_dir.clone();

        let (chosen_name, dest_path) = tokio::task::spawn_blocking(move || {
            for candidate in candidate_names {
                let dst = ingest_dir.join(&candidate);
                match rename_noreplace(&src_path, &dst) {
                    Ok(()) => return Ok((candidate, dst)),
                    Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                    Err(err) if is_exdev(&err) => return Err(IngestError::CrossDeviceRename),
                    Err(err) => return Err(IngestError::Io(err)),
                }
            }
            Err(IngestError::Io(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "exhausted all collision suffix candidates",
            )))
        })
        .await
        .map_err(|join_err| {
            IngestError::Io(std::io::Error::other(format!(
                "atomic rename worker panicked: {join_err}"
            )))
        })??;

        staged.defuse();
        debug!(
            final_filename = %chosen_name,
            dest = %dest_path.display(),
            "Atomically moved ebook into ingest directory"
        );
        Ok((chosen_name, dest_path))
    }

    pub async fn check_health(&self) -> DirectoryHealth {
        let staging = self.staging_dir.clone();
        let ingest = self.ingest_dir.clone();
        tokio::task::spawn_blocking(move || check_directories_sync(&staging, &ingest, false))
            .await
            .unwrap_or_else(|e| DirectoryHealth {
                staging_dir: self.staging_dir.clone(),
                ingest_dir: self.ingest_dir.clone(),
                staging_writable: Err(format!("health check task error: {e}")),
                ingest_writable: Err(format!("health check task error: {e}")),
                same_filesystem: false,
                filesystem_note: "check failed".to_string(),
            })
    }
}

/// Startup self-check: prepares `STAGING_DIR` (if its parent exists), removes leftover `.part-*.tmp`
/// artifacts from previous crashes, checks writability of both directories without triggering
/// spurious `inotify` file events in `INGEST_DIR`, and verifies both sit on the same device & mount.
pub fn startup_directory_check(staging_dir: &Path, ingest_dir: &Path) -> DirectoryHealth {
    let health = check_directories_sync(staging_dir, ingest_dir, true);

    if let Ok(entries) = std::fs::read_dir(staging_dir) {
        let mut cleaned = 0usize;
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            if name_str.starts_with(".part-")
                && name_str.ends_with(".tmp")
                && std::fs::remove_file(entry.path()).is_ok()
            {
                cleaned += 1;
            }
        }
        if cleaned > 0 {
            info!(
                count = cleaned,
                "Cleaned up stale partial staging downloads from previous run"
            );
        }
    }

    if !health.same_filesystem {
        warn!(
            staging_dir = %staging_dir.display(),
            ingest_dir = %ingest_dir.display(),
            detail = %health.filesystem_note,
            "CROSS-DEVICE / SEPARATE MOUNT DETECTED! Atomic rename(2) between STAGING_DIR and INGEST_DIR will fail with EXDEV. Mount a single shared parent volume (e.g. /volume1/books:/data) so both directories share one mount."
        );
    }

    health
}

pub fn check_directories_sync(
    staging_dir: &Path,
    ingest_dir: &Path,
    create_staging_if_missing: bool,
) -> DirectoryHealth {
    if create_staging_if_missing && !staging_dir.exists() {
        if let Some(parent) = staging_dir.parent() {
            if parent.is_dir() {
                if let Err(e) = std::fs::create_dir_all(staging_dir) {
                    warn!(
                        staging_dir = %staging_dir.display(),
                        error = %e,
                        "Failed to auto-create STAGING_DIR"
                    );
                }
            }
        }
    }

    let staging_writable = probe_staging_writable(staging_dir);
    let ingest_writable = probe_dir_wx_access(ingest_dir);

    let (same_filesystem, filesystem_note) = check_same_mount_and_device(staging_dir, ingest_dir);

    DirectoryHealth {
        staging_dir: staging_dir.to_path_buf(),
        ingest_dir: ingest_dir.to_path_buf(),
        staging_writable,
        ingest_writable,
        same_filesystem,
        filesystem_note,
    }
}

fn probe_staging_writable(dir: &Path) -> Result<(), String> {
    let meta =
        std::fs::metadata(dir).map_err(|e| format!("cannot stat `{}`: {e}", dir.display()))?;
    if !meta.is_dir() {
        return Err(format!("`{}` is not a directory", dir.display()));
    }

    let pid = std::process::id();
    let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let probe = dir.join(format!(".probe-{pid}-{seq}.tmp"));

    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe)
    {
        Ok(file) => {
            drop(file);
            let _ = std::fs::remove_file(&probe);
            Ok(())
        }
        Err(e) => Err(format!("not writable: {e}")),
    }
}

/// Checks directory write + search (`W_OK | X_OK`) permission via `access(2)` WITHOUT creating
/// probe files inside `INGEST_DIR` (which would trigger CWA's `inotify` watcher).
fn probe_dir_wx_access(dir: &Path) -> Result<(), String> {
    let meta =
        std::fs::metadata(dir).map_err(|e| format!("cannot stat `{}`: {e}", dir.display()))?;
    if !meta.is_dir() {
        return Err(format!("`{}` is not a directory", dir.display()));
    }

    let c_path = CString::new(dir.as_os_str().as_bytes())
        .map_err(|_| "directory path contains interior NUL byte".to_string())?;
    // SAFETY: `c_path` is a valid NUL-terminated C string; `libc::access` only reads it.
    let rc = unsafe { libc::access(c_path.as_ptr(), libc::W_OK | libc::X_OK) };
    if rc == 0 {
        Ok(())
    } else {
        let err = std::io::Error::last_os_error();
        Err(format!("not writable: {err}"))
    }
}

fn check_same_mount_and_device(staging_dir: &Path, ingest_dir: &Path) -> (bool, String) {
    let (Ok(s_meta), Ok(i_meta)) = (
        std::fs::metadata(staging_dir),
        std::fs::metadata(ingest_dir),
    ) else {
        return (
            false,
            "unable to stat both directories to compare filesystem device".to_string(),
        );
    };

    if s_meta.dev() != i_meta.dev() {
        return (
            false,
            format!(
                "different device IDs (staging dev={}, ingest dev={})",
                s_meta.dev(),
                i_meta.dev()
            ),
        );
    }

    // On Linux Docker containers, two separate bind mounts from the same underlying Btrfs/ext4
    // volume share `st_dev` yet still fail `rename(2)` with `EXDEV` because `mnt_id` differs.
    if let (Ok(s_canon), Ok(i_canon)) = (
        std::fs::canonicalize(staging_dir),
        std::fs::canonicalize(ingest_dir),
    ) {
        if let Ok(mountinfo) = std::fs::read_to_string("/proc/self/mountinfo") {
            let s_mnt = find_mount_id(&mountinfo, &s_canon);
            let i_mnt = find_mount_id(&mountinfo, &i_canon);
            if let (Some((s_id, s_mp)), Some((i_id, i_mp))) = (s_mnt, i_mnt) {
                if s_id != i_id {
                    return (
                        false,
                        format!(
                            "separate bind mounts detected (`{s_mp}` vs `{i_mp}`); mount a single shared parent folder instead"
                        ),
                    );
                }
            }
        }
    }

    (true, format!("same filesystem (dev={})", s_meta.dev()))
}

fn find_mount_id(mountinfo: &str, target: &Path) -> Option<(u64, String)> {
    let mut best: Option<(usize, u64, String)> = None;
    for line in mountinfo.lines() {
        let mut parts = line.split_whitespace();
        let Some(mnt_id_str) = parts.next() else {
            continue;
        };
        let Ok(mnt_id) = mnt_id_str.parse::<u64>() else {
            continue;
        };
        let _parent_id = parts.next()?;
        let _major_minor = parts.next()?;
        let _root = parts.next()?;
        let mount_point_raw = parts.next()?;
        let mount_point = unescape_mountinfo_path(mount_point_raw);
        let mp_path = Path::new(&mount_point);

        if target.starts_with(mp_path) {
            let depth = mp_path.components().count();
            if best
                .as_ref()
                .is_none_or(|(best_depth, _, _)| depth >= *best_depth)
            {
                best = Some((depth, mnt_id, mount_point));
            }
        }
    }
    best.map(|(_, id, mp)| (id, mp))
}

fn unescape_mountinfo_path(raw: &str) -> String {
    raw.replace("\\040", " ")
        .replace("\\011", "\t")
        .replace("\\012", "\n")
        .replace("\\134", "\\")
}

/// Atomically rename `src` to `dst` WITHOUT overwriting an existing `dst`.
/// Uses Linux `renameat2(..., RENAME_NOREPLACE)` and gracefully falls back if the kernel/FS
/// returns `EINVAL`/`ENOSYS` (caller already holds `move_lock`).
fn rename_noreplace(src: &Path, dst: &Path) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        let c_src = CString::new(src.as_os_str().as_bytes()).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "NUL byte in source path")
        })?;
        let c_dst = CString::new(dst.as_os_str().as_bytes()).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "NUL byte in dest path")
        })?;

        // Invoke `SYS_renameat2` via `syscall(2)` because musl libc omits a C wrapper for `renameat2`.
        // SAFETY: `c_src` and `c_dst` are valid NUL-terminated strings; `AT_FDCWD` is valid.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_renameat2,
                libc::AT_FDCWD,
                c_src.as_ptr(),
                libc::AT_FDCWD,
                c_dst.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };
        if rc == 0 {
            return Ok(());
        }
        let err = std::io::Error::last_os_error();
        match err.raw_os_error() {
            Some(libc::EINVAL) | Some(libc::ENOSYS) => {
                // Filesystem doesn't support RENAME_NOREPLACE; fall through to lstat + rename.
            }
            _ => return Err(err),
        }
    }

    match std::fs::symlink_metadata(dst) {
        Ok(_) => Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "destination file already exists",
        )),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => std::fs::rename(src, dst),
        Err(e) => Err(e),
    }
}

fn is_exdev(err: &std::io::Error) -> bool {
    err.raw_os_error() == Some(libc::EXDEV) || err.kind() == std::io::ErrorKind::CrossesDevices
}

pub fn validate_declared_size(
    declared_size: Option<u64>,
    max_file_bytes: u64,
) -> Result<(), IngestError> {
    if let Some(size) = declared_size {
        if size == 0 {
            return Err(IngestError::EmptyFile);
        }
        if size > max_file_bytes {
            return Err(IngestError::FileTooLarge {
                size_bytes: size,
                max_bytes: max_file_bytes,
            });
        }
    }
    Ok(())
}

pub fn sanitize_and_validate_filename(
    raw_name: &str,
    allowed_extensions: &BTreeSet<String>,
) -> Result<SanitizedFilename, IngestError> {
    // Strip any UNIX or Windows directory components (`../../foo/bar.epub` -> `bar.epub`).
    let leaf = raw_name
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(raw_name)
        .trim();

    let allowed_display = allowed_extensions
        .iter()
        .map(|e| format!(".{e}"))
        .collect::<Vec<_>>()
        .join(", ");

    if leaf.is_empty() {
        return Err(IngestError::MissingFilename);
    }

    let lower_leaf = leaf.to_ascii_lowercase();

    // Special handling for compound `.kepub.epub` so collision suffixes land before `.kepub.epub`.
    let (raw_stem, extension_suffix, primary_ext) = if lower_leaf.ends_with(".kepub.epub")
        && (allowed_extensions.contains("epub") || allowed_extensions.contains("kepub"))
    {
        let stem_end = leaf.len() - ".kepub.epub".len();
        (
            &leaf[..stem_end],
            "kepub.epub".to_string(),
            "epub".to_string(),
        )
    } else {
        let Some((stem_part, ext_part)) = leaf.rsplit_once('.') else {
            return Err(IngestError::UnsupportedExtension {
                allowed: allowed_display,
            });
        };
        let ext_lower = ext_part.trim().to_ascii_lowercase();
        if ext_lower.is_empty() || !allowed_extensions.contains(&ext_lower) {
            return Err(IngestError::UnsupportedExtension {
                allowed: allowed_display,
            });
        }
        (stem_part, ext_lower.clone(), ext_lower)
    };

    // Strip control characters and SMB/POSIX unsafe characters, normalize whitespace.
    let filtered: String = raw_stem
        .chars()
        .map(|c| {
            if c.is_control() || matches!(c, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') {
                ' '
            } else {
                c
            }
        })
        .collect();

    let collapsed = filtered.split_whitespace().collect::<Vec<_>>().join(" ");
    let trimmed = collapsed
        .trim_matches(|c: char| c.is_whitespace() || c == '.')
        .trim();

    let base_stem = if trimmed.is_empty() {
        "ebook".to_string()
    } else {
        trimmed.to_string()
    };

    // Reserve room for `.<extension_suffix>` so base filename never exceeds `MAX_FILENAME_BYTES`.
    let max_stem_bytes = MAX_FILENAME_BYTES
        .saturating_sub(extension_suffix.len() + 1)
        .max(8);
    let final_stem = truncate_utf8_bytes(&base_stem, max_stem_bytes)
        .trim_end_matches([' ', '.'])
        .to_string();

    let stem = if final_stem.is_empty() {
        "ebook".to_string()
    } else {
        final_stem
    };

    Ok(SanitizedFilename {
        stem,
        extension_suffix,
        primary_ext,
    })
}

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Verify magic bytes and format integrity on the staged file before moving into `INGEST_DIR`.
pub async fn verify_magic_and_integrity(
    path: &Path,
    primary_ext: &str,
) -> Result<Option<EpubMetadata>, IngestError> {
    let owned_path = path.to_path_buf();
    let ext = primary_ext.to_ascii_lowercase();

    match ext.as_str() {
        "epub" | "kepub" => {
            verify_header_sync(&owned_path, &ext, |header| {
                if header.len() >= 4 && &header[..4] == b"PK\x03\x04" {
                    Ok(())
                } else {
                    Err("missing ZIP (`PK\\x03\\x04`) magic header".to_string())
                }
            })
            .await?;

            let metadata = epub::inspect_epub_file(&owned_path).await?;
            Ok(Some(metadata))
        }
        "cbz" => {
            tokio::task::spawn_blocking(move || -> Result<(), IngestError> {
                let mut file = std::fs::File::open(&owned_path)?;
                let mut sig = [0u8; 4];
                if file.read(&mut sig)? < 4 || &sig != b"PK\x03\x04" {
                    return Err(IngestError::InvalidMagicOrCorrupt {
                        ext,
                        reason: "missing ZIP (`PK\\x03\\x04`) magic header".to_string(),
                    });
                }
                let archive =
                    zip::ZipArchive::new(file).map_err(|e| IngestError::InvalidMagicOrCorrupt {
                        ext: "cbz".to_string(),
                        reason: format!("corrupt CBZ archive: {e}"),
                    })?;
                if archive.is_empty() {
                    return Err(IngestError::InvalidMagicOrCorrupt {
                        ext: "cbz".to_string(),
                        reason: "CBZ archive contains zero entries".to_string(),
                    });
                }
                Ok(())
            })
            .await
            .map_err(|e| IngestError::Io(std::io::Error::other(e.to_string())))??;
            Ok(None)
        }
        "pdf" => {
            verify_header_sync(&owned_path, &ext, |header| {
                if header.windows(5).any(|w| w == b"%PDF-") {
                    Ok(())
                } else {
                    Err("missing `%PDF-` signature in file header".to_string())
                }
            })
            .await?;
            Ok(None)
        }
        "mobi" | "azw3" => {
            verify_header_sync(&owned_path, &ext, |header| {
                let is_palm_mobi = header.len() >= 68
                    && (&header[60..68] == b"BOOKMOBI" || &header[60..68] == b"TEXtREAd");
                let is_topaz = header.starts_with(b"TPZ");
                if is_palm_mobi || is_topaz {
                    Ok(())
                } else {
                    Err("missing PalmDOC/MOBI (`BOOKMOBI`) header signature".to_string())
                }
            })
            .await?;
            Ok(None)
        }
        "cbr" => {
            verify_header_sync(&owned_path, &ext, |header| {
                if header.starts_with(b"Rar!\x1a\x07") {
                    Ok(())
                } else {
                    Err("missing RAR (`Rar!\\x1a\\x07`) archive signature".to_string())
                }
            })
            .await?;
            Ok(None)
        }
        _ => Ok(None),
    }
}

async fn verify_header_sync<F>(path: &Path, ext: &str, check: F) -> Result<(), IngestError>
where
    F: FnOnce(&[u8]) -> Result<(), String> + Send + 'static,
{
    let owned_path = path.to_path_buf();
    let owned_ext = ext.to_string();
    tokio::task::spawn_blocking(move || {
        let mut file = std::fs::File::open(&owned_path)?;
        let mut buf = [0u8; 1024];
        let n = file.read(&mut buf)?;
        if n == 0 {
            return Err(IngestError::EmptyFile);
        }
        check(&buf[..n]).map_err(|reason| IngestError::InvalidMagicOrCorrupt {
            ext: owned_ext,
            reason,
        })
    })
    .await
    .map_err(|e| IngestError::Io(std::io::Error::other(e.to_string())))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Cursor, Write};
    use tempfile::tempdir;
    use zip::write::SimpleFileOptions;
    use zip::CompressionMethod;

    fn allowed(exts: &[&str]) -> BTreeSet<String> {
        exts.iter().map(|s| (*s).to_string()).collect()
    }

    fn build_minimal_valid_epub(title: &str, author: &str) -> Vec<u8> {
        let container = br#"<?xml version="1.0"?>
<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container">
  <rootfiles><rootfile full-path="content.opf" media-type="application/oebps-package+xml"/></rootfiles>
</container>"#;
        let opf = format!(
            r#"<?xml version="1.0"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:title>{title}</dc:title>
    <dc:creator>{author}</dc:creator>
  </metadata>
</package>"#
        );

        let mut cursor = Cursor::new(Vec::new());
        {
            let mut zip = zip::ZipWriter::new(&mut cursor);
            zip.start_file(
                "mimetype",
                SimpleFileOptions::default().compression_method(CompressionMethod::Stored),
            )
            .unwrap();
            zip.write_all(b"application/epub+zip").unwrap();
            zip.start_file("META-INF/container.xml", SimpleFileOptions::default())
                .unwrap();
            zip.write_all(container).unwrap();
            zip.start_file("content.opf", SimpleFileOptions::default())
                .unwrap();
            zip.write_all(opf.as_bytes()).unwrap();
            zip.finish().unwrap();
        }
        cursor.into_inner()
    }

    #[test]
    fn sanitizes_traversal_whitespace_special_chars_and_extensions() {
        let exts = allowed(&["epub", "pdf", "kepub"]);

        let s1 =
            sanitize_and_validate_filename("../../etc/passwd/..My    Messy:Book?*.EPUB", &exts)
                .unwrap();
        assert_eq!(s1.file_name(), "My Messy Book.epub");
        assert_eq!(s1.primary_ext, "epub");

        let s2 = sanitize_and_validate_filename(
            r"C:\Users\Reader\Project   Hail Mary.kepub.epub",
            &exts,
        )
        .unwrap();
        assert_eq!(s2.file_name(), "Project Hail Mary.kepub.epub");
        assert_eq!(
            s2.with_collision_suffix("1"),
            "Project Hail Mary_1.kepub.epub"
        );

        // Dotfile / empty stem falls back to `ebook.pdf`
        let s3 = sanitize_and_validate_filename("...pdf", &exts).unwrap();
        assert_eq!(s3.file_name(), "ebook.pdf");

        // Very long UTF-8 stem truncates cleanly on char boundary <= 140 bytes
        let long_title = format!("{}.epub", "Åäö📚".repeat(60));
        let s4 = sanitize_and_validate_filename(&long_title, &exts).unwrap();
        assert!(s4.file_name().len() <= MAX_FILENAME_BYTES);
        assert!(s4.file_name().ends_with(".epub"));

        // Unsupported extension rejected
        assert!(matches!(
            sanitize_and_validate_filename("malware.exe", &exts),
            Err(IngestError::UnsupportedExtension { .. })
        ));
    }

    #[tokio::test]
    async fn atomic_ingest_handles_collisions_without_overwriting() {
        let root = tempdir().unwrap();
        let staging = root.path().join("staging");
        let ingest = root.path().join("ingest");
        std::fs::create_dir_all(&staging).unwrap();
        std::fs::create_dir_all(&ingest).unwrap();

        let health = startup_directory_check(&staging, &ingest);
        assert!(health.is_healthy());
        assert!(health.same_filesystem);

        let mgr = IngestManager::new(
            staging.clone(),
            ingest.clone(),
            allowed(&["epub"]),
            1024 * 1024,
        );
        let sanitized = mgr.validate_filename(Some("Dune.epub")).unwrap();

        let epub_v1 = build_minimal_valid_epub("Dune First Upload", "Frank Herbert");
        let epub_v2 = build_minimal_valid_epub("Dune Second Upload", "Frank Herbert");

        let stream1 = futures::stream::iter(vec![Ok::<_, std::io::Error>(epub_v1.clone())]);
        let out1 = mgr
            .stage_validate_and_ingest(&sanitized, stream1)
            .await
            .unwrap();
        assert_eq!(out1.final_filename, "Dune.epub");
        assert_eq!(
            out1.epub_metadata.as_ref().and_then(|m| m.title.as_deref()),
            Some("Dune First Upload")
        );

        let stream2 = futures::stream::iter(vec![Ok::<_, std::io::Error>(epub_v2.clone())]);
        let out2 = mgr
            .stage_validate_and_ingest(&sanitized, stream2)
            .await
            .unwrap();
        assert_eq!(out2.final_filename, "Dune_1.epub");

        // Verify original file was NOT overwritten and staging dir is completely clean
        assert_eq!(std::fs::read(ingest.join("Dune.epub")).unwrap(), epub_v1);
        assert_eq!(std::fs::read(ingest.join("Dune_1.epub")).unwrap(), epub_v2);
        assert_eq!(std::fs::read_dir(&staging).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn rejects_empty_oversized_and_bad_magic_and_cleans_staging() {
        let root = tempdir().unwrap();
        let staging = root.path().join("staging");
        let ingest = root.path().join("ingest");
        std::fs::create_dir_all(&staging).unwrap();
        std::fs::create_dir_all(&ingest).unwrap();

        let mgr = IngestManager::new(
            staging.clone(),
            ingest.clone(),
            allowed(&["epub", "pdf"]),
            100,
        );
        let epub_name = mgr.validate_filename(Some("fake.epub")).unwrap();

        // 1. Zero-byte stream rejected
        let empty_stream = futures::stream::iter(Vec::<Result<Vec<u8>, std::io::Error>>::new());
        assert!(matches!(
            mgr.stage_validate_and_ingest(&epub_name, empty_stream)
                .await,
            Err(IngestError::EmptyFile)
        ));

        // 2. Oversized stream rejected mid-stream
        let big_stream = futures::stream::iter(vec![Ok::<_, std::io::Error>(vec![b'x'; 250])]);
        assert!(matches!(
            mgr.stage_validate_and_ingest(&epub_name, big_stream).await,
            Err(IngestError::FileTooLarge { .. })
        ));

        // 3. Bad magic bytes rejected before ever reaching INGEST_DIR
        let bad_magic_stream =
            futures::stream::iter(vec![Ok::<_, std::io::Error>(b"not a zip archive".to_vec())]);
        assert!(matches!(
            mgr.stage_validate_and_ingest(&epub_name, bad_magic_stream)
                .await,
            Err(IngestError::InvalidMagicOrCorrupt { .. })
        ));

        // Staging & ingest directories remain completely empty
        assert_eq!(std::fs::read_dir(&staging).unwrap().count(), 0);
        assert_eq!(std::fs::read_dir(&ingest).unwrap().count(), 0);
    }
}
