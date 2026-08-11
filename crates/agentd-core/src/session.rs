use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};

/// Per-process suffix so session ids stay unique across rapid concurrent
/// creation in the same millisecond.
static NEXT_SESSION_ID: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionMeta {
    pub id: String,
    pub name: String,
    pub project: String,
    pub created_at: DateTime<Utc>,
}

impl SessionMeta {
    pub fn new(name: String, project: String) -> Self {
        Self {
            id: format!(
                "s-{}-{}",
                Utc::now().timestamp_millis(),
                NEXT_SESSION_ID.fetch_add(1, Ordering::Relaxed)
            ),
            name,
            project,
            created_at: Utc::now(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_ids_unique_across_rapid_creation() {
        let mut ids = std::collections::HashSet::new();
        for _ in 0..50 {
            let m = SessionMeta::new("n".into(), "p".into());
            assert!(ids.insert(m.id.clone()), "duplicate session id: {}", m.id);
        }
    }

    #[test]
    fn session_meta_roundtrips_serde() {
        let m = SessionMeta {
            id: "s1".into(),
            name: "build".into(),
            project: "proj".into(),
            created_at: chrono::Utc::now(),
        };
        let json = serde_json::to_string(&m).unwrap();
        let back: SessionMeta = serde_json::from_str(&json).unwrap();
        assert_eq!(back.id, "s1");
    }
}
