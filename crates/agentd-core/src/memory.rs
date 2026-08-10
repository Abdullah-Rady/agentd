use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryKind {
    Fact,
    Preference,
    Learned,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryScope {
    Global,
    Project(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemoryEntry {
    pub id: String,
    pub content: String,
    pub kind: MemoryKind,
    pub scope: MemoryScope,
    #[serde(default)]
    pub tags: Vec<String>,
    pub created_at: DateTime<Utc>,
}

impl MemoryEntry {
    pub fn new(content: String, kind: MemoryKind, scope: MemoryScope, tags: Vec<String>) -> Self {
        Self {
            id: format!("mem-{}", Utc::now().timestamp_micros()),
            content,
            kind,
            scope,
            tags,
            created_at: Utc::now(),
        }
    }

    pub fn kind_short(&self) -> &'static str {
        match self.kind {
            MemoryKind::Fact => "fact",
            MemoryKind::Preference => "pref",
            MemoryKind::Learned => "learned",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_entry_scopes_roundtrip() {
        let e = MemoryEntry::new(
            "content".into(),
            MemoryKind::Fact,
            MemoryScope::Project("proj".into()),
            vec!["x".into()],
        );
        let json = serde_json::to_string(&e).unwrap();
        let back: MemoryEntry = serde_json::from_str(&json).unwrap();
        assert_eq!(back.scope, MemoryScope::Project("proj".into()));
        assert!(!back.id.is_empty());
    }
}
