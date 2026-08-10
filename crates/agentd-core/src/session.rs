use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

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
            id: format!("s-{}", Utc::now().timestamp_millis()),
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
