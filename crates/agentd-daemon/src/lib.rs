pub mod agent;
pub mod config;
pub mod coordinator;
pub mod embedding;
pub mod memory;
pub mod paths;
pub mod persistence;
pub mod provider;
pub mod server;
pub mod session;
pub mod state;
pub mod tools;

/// Transport re-export so integration tests and binaries can name
/// `Endpoint`/`Stream`/`ClientStream` without adding a direct dependency.
pub mod transport {
    pub use agentd_transport::*;
}

#[cfg(test)]
pub mod testutil;
pub mod tool_callbacks;

pub use server::Daemon;
