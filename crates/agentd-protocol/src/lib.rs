//! Wire protocol: NDJSON request/reply/event codecs over a stream.
pub mod codec;
pub mod error;
pub use codec::*;
pub use error::*;
