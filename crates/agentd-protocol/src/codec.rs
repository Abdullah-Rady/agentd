use crate::error::CodecError;
use agentd_core::{MemoryEntry, SessionMeta, Task, ToolDef};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const VERSION: u8 = 1;

#[derive(Debug, Clone, PartialEq)]
pub struct Request {
    pub id: u64,
    pub kind: RequestKind,
}

impl Serialize for Request {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let mut value = serde_json::to_value(&self.kind).map_err(serde::ser::Error::custom)?;
        if let Some(obj) = value.as_object_mut() {
            obj.insert("id".into(), serde_json::Value::from(self.id));
        }
        value.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Request {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = serde_json::Value::deserialize(deserializer)?;
        let id = value
            .get("id")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| serde::de::Error::custom(CodecError::MissingId))?;
        let kind = serde_json::from_value(value).map_err(serde::de::Error::custom)?;
        Ok(Request { id, kind })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RequestKind {
    Ping,
    CreateSession {
        name: String,
        project: String,
    },
    ListSessions,
    OpenSession {
        session_id: String,
    },
    SubmitTaskGraph {
        session_id: String,
        tasks: Vec<Task>,
    },
    GraphStatus {
        graph_id: String,
    },
    CancelGraph {
        graph_id: String,
    },
    CancelTask {
        graph_id: String,
        task_id: String,
    },
    SendMessage {
        session_id: String,
        worker_id: String,
        text: String,
    },
    RegisterTool {
        def: ToolDef,
    },
    ToolCallResult {
        call_id: u64,
        output: String,
    },
    MemoryStore {
        session_id: String,
        entry: MemoryEntry,
    },
    MemoryQuery {
        session_id: String,
        text: String,
        limit: usize,
    },
    Stats,
    Shutdown,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Reply {
    pub id: u64,
    pub kind: ReplyKind,
}

impl Serialize for Reply {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let mut value = serde_json::to_value(&self.kind).map_err(serde::ser::Error::custom)?;
        if let Some(obj) = value.as_object_mut() {
            obj.insert("id".into(), serde_json::Value::from(self.id));
        }
        value.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Reply {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = serde_json::Value::deserialize(deserializer)?;
        let id = value
            .get("id")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| serde::de::Error::custom(CodecError::MissingId))?;
        let kind = serde_json::from_value(value).map_err(serde::de::Error::custom)?;
        Ok(Reply { id, kind })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReplyKind {
    Pong,
    SessionCreated {
        meta: SessionMeta,
    },
    SessionList {
        sessions: Vec<SessionMeta>,
    },
    SessionOpened {
        meta: SessionMeta,
    },
    GraphAccepted {
        graph_id: String,
    },
    GraphStatus {
        graph_id: String,
        status: agentd_core::GraphStatus,
        nodes: Vec<NodeStatus>,
    },
    CancelAck {
        graph_id: String,
    },
    SendMessageAck {
        session_id: String,
    },
    ToolRegistered {
        name: String,
    },
    ToolCallResultAck {
        call_id: u64,
    },
    MemoryStored {
        memory_id: String,
    },
    MemoryResults {
        entries: Vec<MemoryEntry>,
    },
    Stats {
        running_graphs: usize,
        done_graphs: usize,
        peak_in_flight: usize,
    },
    ShutdownAck,
    Err {
        code: ErrorCode,
        message: String,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeStatus {
    pub task_id: String,
    pub state: agentd_core::NodeState,
    pub report: Option<String>,
    pub failure_reason: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    NotFound,
    InvalidGraph,
    TaskFailed,
    ToolError,
    ProviderError,
    Unsupported,
    Busy,
    InvalidRequest,
}

impl ErrorCode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::NotFound => "not_found",
            Self::InvalidGraph => "invalid_graph",
            Self::TaskFailed => "task_failed",
            Self::ToolError => "tool_error",
            Self::ProviderError => "provider_error",
            Self::Unsupported => "unsupported",
            Self::Busy => "busy",
            Self::InvalidRequest => "invalid_request",
        }
    }
}

// ----- framing helpers -----

fn with_version(mut v: serde_json::Value) -> Value {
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

fn require_id(v: &Value) -> Result<u64, CodecError> {
    v.get("id")
        .and_then(Value::as_u64)
        .ok_or(CodecError::MissingId)
}

pub fn encode_request(req: &Request) -> Result<String, CodecError> {
    let v = serde_json::to_value(req)?;
    Ok(serde_json::to_string(&with_version(v))? + "\n")
}

pub fn decode_request(line: &str) -> Result<Request, CodecError> {
    let v: Value = serde_json::from_str(line)?;
    check_version(&v)?;
    require_id(&v)?;
    Ok(serde_json::from_value(v)?)
}

pub fn encode_reply(reply: &Reply) -> Result<String, CodecError> {
    let v = serde_json::to_value(reply)?;
    Ok(serde_json::to_string(&with_version(v))? + "\n")
}

pub fn decode_reply(line: &str) -> Result<Reply, CodecError> {
    let v: Value = serde_json::from_str(line)?;
    check_version(&v)?;
    require_id(&v)?;
    Ok(serde_json::from_value(v)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use agentd_core::{Task, ToolDef};

    fn task(id: &str) -> Task {
        Task::new(id, id, vec![], 2)
    }

    #[test]
    fn ping_roundtrips() {
        let req = Request {
            id: 1,
            kind: RequestKind::Ping,
        };
        let line = encode_request(&req).unwrap();
        let back = decode_request(&line).unwrap();
        assert_eq!(back.id, 1);
        assert!(matches!(back.kind, RequestKind::Ping));
    }

    #[test]
    fn submit_graph_roundtrips() {
        let kind = RequestKind::SubmitTaskGraph {
            session_id: "s1".into(),
            tasks: vec![task("a")],
        };
        let line = encode_request(&Request { id: 5, kind }).unwrap();
        let back = decode_request(&line).unwrap();
        match back.kind {
            RequestKind::SubmitTaskGraph { session_id, tasks } => {
                assert_eq!(session_id, "s1");
                assert_eq!(tasks[0].id, "a");
            }
            _ => panic!("wrong kind"),
        }
    }

    #[test]
    fn unknown_kind_decodes_without_error() {
        let back = decode_request(r#"{"v": 1, "id": 9, "kind": "future_thing"}"#).unwrap();
        assert!(matches!(back.kind, RequestKind::Unknown));
    }

    #[test]
    fn missing_version_is_error() {
        assert!(decode_request(r#"{"id": 1, "kind": "ping"}"#).is_err());
    }

    #[test]
    fn reply_err_roundtrips() {
        let reply = Reply {
            id: 3,
            kind: ReplyKind::Err {
                code: ErrorCode::NotFound,
                message: "nope".into(),
            },
        };
        let line = encode_reply(&reply).unwrap();
        let back = decode_reply(&line).unwrap();
        match back.kind {
            ReplyKind::Err { code, message } => {
                assert_eq!(code.as_str(), "not_found");
                assert_eq!(message, "nope");
            }
            _ => panic!("wrong kind"),
        }
    }

    #[test]
    fn register_tool_roundtrips() {
        let kind = RequestKind::RegisterTool {
            def: ToolDef::new("bash", "run", serde_json::json!({"type":"object"})),
        };
        let line = encode_request(&Request { id: 2, kind }).unwrap();
        let back = decode_request(&line).unwrap();
        match back.kind {
            RequestKind::RegisterTool { def } => assert_eq!(def.name, "bash"),
            _ => panic!("wrong kind"),
        }
    }
}
