//! Blocking client for apps driving an agentd daemon.
pub mod client;
pub use client::AgentdClient;

/// Transport re-export so client callers can name `Endpoint` without a direct
/// dependency.
pub mod transport {
    pub use agentd_transport::*;
}
