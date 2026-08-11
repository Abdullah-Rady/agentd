use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

/// Where a server binds or a client connects.
///
/// Serializes to a single string for the discovery file (`to_string()` /
/// [`Endpoint::parse`]), so the daemon writes its endpoint and clients read it
/// back without sharing code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Endpoint {
    Tcp(SocketAddr),
    #[cfg(unix)]
    Unix(PathBuf),
    #[cfg(windows)]
    WindowsPipe(PathBuf),
}

impl Endpoint {
    /// `127.0.0.1:0` — the OS picks a free port. Convenience for tests.
    pub fn tcp_ephemeral() -> Self {
        Endpoint::Tcp(SocketAddr::from(([127, 0, 0, 1], 0)))
    }

    /// The platform-default endpoint for a data dir:
    /// `Unix(<dir>/agentd.sock)` on Unix, `WindowsPipe(<dir>/agentd.sock)` on
    /// Windows. TCP is never the default.
    pub fn default_for_dir(dir: &Path) -> Self {
        #[cfg(unix)]
        {
            Endpoint::Unix(dir.join("agentd.sock"))
        }
        #[cfg(windows)]
        {
            Endpoint::WindowsPipe(dir.join("agentd.sock"))
        }
    }

    /// Parse an endpoint string.
    ///
    /// Accepts `tcp://ADDR`, `unix:///path`, `pipe://PATH`, a bare
    /// `127.0.0.1:PORT` (legacy TCP), and — on the matching platform — a bare
    /// filesystem path (UDS path on Unix, pipe path on Windows).
    pub fn parse(spec: &str) -> Result<Self, String> {
        let spec = spec.trim();
        if let Some(rest) = spec.strip_prefix("tcp://") {
            return rest
                .parse::<SocketAddr>()
                .map(Endpoint::Tcp)
                .map_err(|e| format!("invalid tcp endpoint `{rest}`: {e}"));
        }
        #[cfg(unix)]
        if let Some(rest) = spec.strip_prefix("unix://") {
            return Ok(Endpoint::Unix(PathBuf::from(rest)));
        }
        #[cfg(windows)]
        if let Some(rest) = spec.strip_prefix("pipe://") {
            return Ok(Endpoint::WindowsPipe(PathBuf::from(rest)));
        }
        // Legacy bare TCP (`127.0.0.1:0`). Try a real SocketAddr parse first so
        // a bare filesystem path containing `:` (legal on Unix) still resolves
        // to the platform's socket backend instead of erroring as a bad addr.
        if let Ok(addr) = spec.parse::<SocketAddr>() {
            return Ok(Endpoint::Tcp(addr));
        }
        #[cfg(unix)]
        {
            Ok(Endpoint::Unix(PathBuf::from(spec)))
        }
        #[cfg(windows)]
        {
            Ok(Endpoint::WindowsPipe(PathBuf::from(spec)))
        }
    }

    /// Whether this endpoint is TCP (explicitly requested). Used to decide
    /// whether a discovery value carries a port vs. a path.
    pub fn is_tcp(&self) -> bool {
        matches!(self, Endpoint::Tcp(_))
    }

    /// Filesystem-ish path for owner-only permission hardening on Unix.
    /// TCP endpoints have no path.
    pub fn path_name(&self) -> Option<&Path> {
        match self {
            Endpoint::Tcp(_) => None,
            #[cfg(unix)]
            Endpoint::Unix(p) => Some(p),
            #[cfg(windows)]
            Endpoint::WindowsPipe(p) => Some(p),
        }
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Endpoint::Tcp(addr) => write!(f, "tcp://{addr}"),
            #[cfg(unix)]
            Endpoint::Unix(p) => write!(f, "unix://{}", p.display()),
            #[cfg(windows)]
            Endpoint::WindowsPipe(p) => write!(f, "pipe://{}", p.display()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tcp_parse_and_display_roundtrip() {
        let ep = Endpoint::parse("tcp://127.0.0.1:8123").unwrap();
        assert!(matches!(ep, Endpoint::Tcp(_)));
        assert_eq!(ep.to_string(), "tcp://127.0.0.1:8123");
        assert_eq!(Endpoint::parse(&ep.to_string()).unwrap(), ep);
    }

    #[test]
    fn legacy_bare_tcp_string_parses() {
        assert!(matches!(
            Endpoint::parse("127.0.0.1:0").unwrap(),
            Endpoint::Tcp(_)
        ));
    }

    #[test]
    fn bad_tcp_is_an_error() {
        assert!(Endpoint::parse("tcp://not-an-addr").is_err());
    }

    #[test]
    fn bare_path_with_colon_is_not_a_tcp_error() {
        // A colon is legal in a filesystem path; it must not be misread as a
        // bare `addr:port` TCP string and rejected.
        assert!(Endpoint::parse("/tmp/foo:bar.sock").is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn unix_parse_and_display_roundtrip() {
        let ep = Endpoint::parse("unix:///tmp/agentd.sock").unwrap();
        assert_eq!(
            ep,
            Endpoint::Unix(std::path::PathBuf::from("/tmp/agentd.sock"))
        );
        assert_eq!(ep.to_string(), "unix:///tmp/agentd.sock");
    }

    #[cfg(windows)]
    #[test]
    fn pipe_parse_and_display_roundtrip() {
        let ep = Endpoint::parse("pipe://C:\\Users\\me\\.agentd\\agentd.sock").unwrap();
        assert_eq!(ep.to_string(), "pipe://C:\\Users\\me\\.agentd\\agentd.sock");
        assert_eq!(Endpoint::parse(&ep.to_string()).unwrap(), ep);
    }

    #[cfg(unix)]
    #[test]
    fn default_endpoint_is_unix_socket() {
        let ep = Endpoint::default_for_dir(Path::new("/tmp"));
        assert!(matches!(ep, Endpoint::Unix(_)));
    }

    #[cfg(windows)]
    #[test]
    fn default_endpoint_is_windows_pipe() {
        let ep = Endpoint::default_for_dir(Path::new("C:\\Users\\me\\.agentd"));
        assert!(matches!(ep, Endpoint::WindowsPipe(_)));
    }

    #[test]
    fn tcp_ephemeral_is_tcp() {
        assert!(Endpoint::tcp_ephemeral().is_tcp());
    }
}
