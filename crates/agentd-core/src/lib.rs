//! Agentd shared data contracts. DTO-only: no tokio, no reqwest, no daemon deps.

pub mod graph;
pub use graph::*;
