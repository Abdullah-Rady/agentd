use anyhow::Result;
use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub fn data_dir() -> PathBuf {
    if let Ok(d) = std::env::var("AGENTD_DATA_DIR") {
        return PathBuf::from(d);
    }
    dirs_home().join(".agentd")
}

fn dirs_home() -> PathBuf {
    std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

pub fn lock_path(dir: &Path) -> PathBuf {
    dir.join("agentd.lock")
}
pub fn config_path(dir: &Path) -> PathBuf {
    dir.join("config.toml")
}
pub fn port_file_path(dir: &Path) -> PathBuf {
    dir.join("port")
}

/// Exclusive single-instance lock.
///
/// Deliberately NEVER unlinks the lock file (no `Drop` removing the path).
/// Rationale: if a holder dropped and unlinked the file, a new contender could
/// open a *fresh* inode and lock it while the old holder's fd still holds the
/// lock on the orphaned inode — two processes both believing they are the only
/// instance. By keeping the path stable, every contender locks the same inode
/// for the file's whole lifetime, so mutual exclusion is airtight.
///
/// The file is therefore a permanent marker containing the last holder's
/// `pid started_at` (informational only — stale can only be proven by
/// attempting the lock yourself). Cleanup tooling should lock-then-remove, not
/// blind-unlink (see `experiments/lockfile-race`).
pub struct LockGuard {
    // Keep the handle alive so the OS maintains the lock; the lock is released
    // when the fd closes on drop of this struct.
    _file: File,
}

impl LockGuard {
    pub fn acquire(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false) // never clobber a live holder's marker before locking
            .open(path)?;
        match file.try_lock() {
            Ok(_) => {
                // Write pid + start time. The marker is informational: readers
                // cannot distinguish a live lock from a stale one without trying
                // to acquire it themselves.
                let stamp = format!(
                    "{} {}",
                    std::process::id(),
                    chrono::Utc::now().to_rfc3339()
                );
                let _ = file.seek(SeekFrom::Start(0));
                let _ = file.set_len(0);
                let _ = file.write_all(stamp.as_bytes());
                let _ = file.flush();
                Ok(Self { _file: file })
            }
            Err(_) => anyhow::bail!(
                "another agentd is already running (lock held on {})",
                path.display()
            ),
        }
    }
}

impl Drop for LockGuard {
    fn drop(&mut self) {
        // No unlink. See the struct-level comment for why.
        // The OS releases the lock when `_file` closes.
    }
}
