use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolDef {
    pub name: String,
    pub description: String,
    #[serde(default)]
    pub params_schema: Value,
}

impl ToolDef {
    pub fn new(name: &str, description: &str, params_schema: Value) -> Self {
        Self {
            name: name.into(),
            description: description.into(),
            params_schema,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolCall {
    pub id: u64,
    pub name: String,
    pub input: Value,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_call_serializes_input() {
        let call = ToolCall {
            id: 7,
            name: "read_file".into(),
            input: serde_json::json!({"path": "a.txt"}),
        };
        let json = serde_json::to_string(&call).unwrap();
        let back: ToolCall = serde_json::from_str(&json).unwrap();
        assert_eq!(back.name, "read_file");
    }
}
