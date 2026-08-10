use anyhow::Result;
use std::fs::File;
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

pub struct LockGuard {
    path: PathBuf,
    _file: File,
}

impl LockGuard {
    pub fn acquire(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(path)?;
        match file.try_lock() {
            Ok(_) => Ok(Self {
                path: path.to_path_buf(),
                _file: file,
            }),
            Err(_) => anyhow::bail!(
                "another agentd is already running (lock held on {})",
                path.display()
            ),
        }
    }
}

impl Drop for LockGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}
