use std::path::PathBuf;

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

pub fn lock_path() -> PathBuf {
    data_dir().join("agentd.lock")
}
pub fn config_path() -> PathBuf {
    data_dir().join("config.toml")
}
pub fn port_file_path() -> PathBuf {
    data_dir().join("port")
}
