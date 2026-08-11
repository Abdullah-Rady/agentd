use agentd_core::SessionMeta;
use anyhow::Result;
use std::path::Path;

pub fn sessions_path(dir: &Path) -> std::path::PathBuf {
    dir.join("sessions.json")
}

pub fn load_sessions(dir: &Path) -> Vec<SessionMeta> {
    let path = sessions_path(dir);
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

pub fn save_sessions(dir: &Path, sessions: &[SessionMeta]) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    let path = sessions_path(dir);
    let tmp = dir.join("sessions.json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(sessions)?)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}
