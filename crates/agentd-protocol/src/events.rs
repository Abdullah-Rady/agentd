use crate::codec::VERSION;
use crate::error::CodecError;
use agentd_core::NodeState;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeDelta {
    pub task_id: String,
    pub from: NodeState,
    pub to: NodeState,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Event {
    GraphUpdated {
        graph_id: String,
        node_deltas: Vec<NodeDelta>,
    },
    WorkerTurn {
        session_id: String,
        worker_id: String,
        text_delta: String,
    },
    ToolCallRequest {
        call_id: u64,
        tool: String,
        input: Value,
    },
    MemoryInjected {
        session_id: String,
        memory_ids: Vec<String>,
    },
    #[serde(other)]
    Unknown,
}

fn with_version(v: serde_json::Value) -> Value {
    let mut v = v;
    if let Some(o) = v.as_object_mut() {
        o.insert("v".into(), Value::from(VERSION));
    }
    v
}

fn check_version(v: &Value) -> Result<(), CodecError> {
    if v.get("v").and_then(Value::as_u64) == Some(VERSION as u64) {
        Ok(())
    } else {
        Err(CodecError::BadVersion)
    }
}

pub fn encode_event(ev: &Event) -> Result<String, CodecError> {
    let v = serde_json::to_value(ev)?;
    Ok(serde_json::to_string(&with_version(v))? + "\n")
}

pub fn decode_event(line: &str) -> Result<Event, CodecError> {
    let v: Value = serde_json::from_str(line)?;
    check_version(&v)?;
    Ok(serde_json::from_value(v)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use agentd_core::NodeState;

    #[test]
    fn graph_updated_roundtrips() {
        let ev = Event::GraphUpdated {
            graph_id: "g1".into(),
            node_deltas: vec![NodeDelta {
                task_id: "a".into(),
                from: NodeState::Queued,
                to: NodeState::Running,
            }],
        };
        let line = encode_event(&ev).unwrap();
        let back = decode_event(&line).unwrap();
        match back {
            Event::GraphUpdated {
                graph_id,
                node_deltas,
            } => {
                assert_eq!(graph_id, "g1");
                assert_eq!(node_deltas[0].to, NodeState::Running);
            }
            _ => panic!("wrong event"),
        }
    }

    #[test]
    fn tool_call_request_roundtrips() {
        let ev = Event::ToolCallRequest {
            call_id: 42,
            tool: "bash".into(),
            input: serde_json::json!({"cmd":"ls"}),
        };
        let line = encode_event(&ev).unwrap();
        let back = decode_event(&line).unwrap();
        match back {
            Event::ToolCallRequest {
                call_id,
                tool,
                input,
            } => {
                assert_eq!(call_id, 42);
                assert_eq!(tool, "bash");
                assert_eq!(input["cmd"], "ls");
            }
            _ => panic!("wrong event"),
        }
    }

    #[test]
    fn unknown_event_decodes_as_unknown() {
        let line = r#"{"v":1,"kind":"future_event","x":1}"#;
        let back = decode_event(line).unwrap();
        assert!(matches!(back, Event::Unknown));
    }

    #[test]
    fn missing_version_is_error() {
        assert!(decode_event(r#"{"kind":"ping"}"#).is_err());
    }
}
