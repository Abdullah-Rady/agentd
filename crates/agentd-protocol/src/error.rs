use thiserror::Error;

#[derive(Debug, Error)]
pub enum CodecError {
    #[error("invalid json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("unsupported protocol version")]
    BadVersion,
    #[error("missing id field")]
    MissingId,
}
