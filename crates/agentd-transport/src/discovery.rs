//! Endpoint discovery: where the data dir lives, where the endpoint file is
//! written, and how the default endpoint is chosen. Shared by the daemon (which
//! writes the file) and the client (which reads it) so the two can never drift.

use crate::Endpoint;
use std::path::{Path, PathBuf};

/// Resolve the agentd data dir from `AGENTD_DATA_DIR` or the user's home
/// (`~/.agentd`).
pub fn data_dir() -> PathBuf {
    if let Ok(d) = std::env::var("AGENTD_DATA_DIR") {
        return PathBuf::from(d);
    }
    home_dir().join(".agentd")
}

fn home_dir() -> PathBuf {
    std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

/// Discovery file that records the running daemon's endpoint, so clients can
/// find it. Replaces the old `port` file: it now carries a full endpoint
/// string (`tcp://…`, `unix://…`, or `pipe://…`) instead of just a port.
pub fn endpoint_file_path(dir: &Path) -> PathBuf {
    dir.join("endpoint")
}

/// The platform-default endpoint for a data dir: UDS on Unix, named pipe on
/// Windows, TCP never by default.
pub fn default_endpoint(dir: &Path) -> Endpoint {
    Endpoint::default_for_dir(dir)
}

/// Read and parse the endpoint file from a data dir.
pub fn load_endpoint(dir: &Path) -> anyhow::Result<Endpoint> {
    let path = endpoint_file_path(dir);
    let text = std::fs::read_to_string(&path)?;
    Endpoint::parse(text.trim()).map_err(anyhow::Error::msg)
}

/// Write the running daemon's endpoint to the discovery file.
///
/// Written atomically (temp file + rename) so a crash mid-write can never
/// leave a truncated discovery file behind.
pub fn save_endpoint(dir: &Path, endpoint: &Endpoint) -> std::io::Result<()> {
    let path = endpoint_file_path(dir);
    let tmp = path.with_extension("endpoint.tmp");
    std::fs::write(&tmp, endpoint.to_string())?;
    std::fs::rename(&tmp, &path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discovery_file_roundtrips() {
        let dir = std::env::temp_dir().join(format!("agentd-discovery-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();

        let ep = Endpoint::tcp_ephemeral();
        save_endpoint(&dir, &ep).unwrap();
        assert_eq!(load_endpoint(&dir).unwrap(), ep);

        std::fs::remove_dir_all(&dir).ok();
    }
}
