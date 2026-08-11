//! Wire protocol: NDJSON request/reply/event codecs over a stream.
pub mod codec;
pub mod error;
pub mod events;
pub use codec::*;
pub use error::*;
pub use events::*;
