use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};

/// Per-process suffix so graph ids stay unique when two graphs are created in
/// the same millisecond. `timestamp_millis()` alone collides under rapid
/// submissions, silently overwriting the earlier entry in the map and on disk.
static NEXT_GRAPH_ID: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeState {
    Queued,
    Ready,
    Running,
    Done,
    Failed,
    Blocked,
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GraphStatus {
    Pending,
    Running,
    Finished,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Task {
    pub id: String,
    pub title: String,
    pub prompt: String,
    pub depends_on: Vec<String>,
    #[serde(default = "default_retries")]
    pub max_retries: u32,
}

fn default_retries() -> u32 {
    2
}

impl Task {
    pub fn new(id: &str, title: &str, depends_on: Vec<String>, max_retries: u32) -> Self {
        Self {
            id: id.into(),
            title: title.into(),
            prompt: String::new(),
            depends_on,
            max_retries,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Node {
    pub task_id: String,
    pub state: NodeState,
    pub retries: u32,
    pub report: Option<String>,
    pub failure_reason: Option<String>,
}

impl Node {
    pub fn new(task_id: String) -> Self {
        Self {
            task_id,
            state: NodeState::Queued,
            retries: 0,
            report: None,
            failure_reason: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskGraph {
    pub id: String,
    pub session_id: String,
    pub nodes: Vec<Node>,
    pub status: GraphStatus,
    pub tasks: Vec<Task>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GraphValidationError {
    #[error("graph contains a dependency cycle")]
    Cyclic,
    #[error("task depends on unknown task `{0}`")]
    MissingDependency(String),
}

impl TaskGraph {
    pub fn new(session_id: String, tasks: Vec<Task>) -> Result<Self, GraphValidationError> {
        validate_graph(&tasks)?;
        let nodes = tasks.iter().map(|t| Node::new(t.id.clone())).collect();
        Ok(Self {
            id: format!(
                "g-{}-{}",
                chrono::Utc::now().timestamp_millis(),
                NEXT_GRAPH_ID.fetch_add(1, Ordering::Relaxed)
            ),
            session_id,
            nodes,
            status: GraphStatus::Pending,
            tasks,
        })
    }

    pub fn node(&self, task_id: &str) -> Option<&Node> {
        self.nodes.iter().find(|n| n.task_id == task_id)
    }

    pub fn node_mut(&mut self, task_id: &str) -> Option<&mut Node> {
        self.nodes.iter_mut().find(|n| n.task_id == task_id)
    }

    pub fn task(&self, task_id: &str) -> Option<&Task> {
        self.tasks.iter().find(|t| t.id == task_id)
    }

    pub fn deps_of(&self, task_id: &str) -> Vec<String> {
        self.task(task_id)
            .map(|t| t.depends_on.clone())
            .unwrap_or_default()
    }
}

pub fn validate_graph(tasks: &[Task]) -> Result<(), GraphValidationError> {
    let ids: HashSet<&str> = tasks.iter().map(|t| t.id.as_str()).collect();
    for t in tasks {
        for dep in &t.depends_on {
            if !ids.contains(dep.as_str()) {
                return Err(GraphValidationError::MissingDependency(dep.clone()));
            }
        }
    }
    // Kahn's algorithm: detect cycle.
    let mut indegree: HashMap<&str, usize> = HashMap::new();
    let mut adj: HashMap<&str, Vec<&str>> = HashMap::new();
    for t in tasks {
        indegree.entry(t.id.as_str()).or_insert(0);
        for dep in &t.depends_on {
            adj.entry(dep.as_str()).or_default().push(t.id.as_str());
        }
    }
    for t in tasks {
        for dep in &t.depends_on {
            *indegree.entry(t.id.as_str()).or_insert(0) += 1;
            let _ = dep;
        }
    }
    let mut queue: VecDeque<&str> = indegree
        .iter()
        .filter(|(_, d)| **d == 0)
        .map(|(k, _)| *k)
        .collect();
    let mut seen = 0usize;
    while let Some(node) = queue.pop_front() {
        seen += 1;
        for next in adj.get(node).into_iter().flatten() {
            if let Some(d) = indegree.get_mut(next) {
                *d -= 1;
                if *d == 0 {
                    queue.push_back(next);
                }
            }
        }
    }
    if seen != ids.len() {
        return Err(GraphValidationError::Cyclic);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_valid_dag() {
        let tasks = vec![
            Task::new("a", "A", vec![], 2),
            Task::new("b", "B", vec!["a".into()], 2),
            Task::new("c", "C", vec!["a".into()], 2),
        ];
        assert!(validate_graph(&tasks).is_ok());
    }

    #[test]
    fn rejects_self_dependency() {
        let tasks = vec![Task::new("a", "A", vec!["a".into()], 2)];
        assert!(matches!(
            validate_graph(&tasks),
            Err(GraphValidationError::Cyclic)
        ));
    }

    #[test]
    fn rejects_cycle() {
        let tasks = vec![
            Task::new("a", "A", vec!["b".into()], 2),
            Task::new("b", "B", vec!["a".into()], 2),
        ];
        assert!(matches!(
            validate_graph(&tasks),
            Err(GraphValidationError::Cyclic)
        ));
    }

    #[test]
    fn rejects_missing_dependency() {
        let tasks = vec![Task::new("a", "A", vec!["ghost".into()], 2)];
        assert!(matches!(
            validate_graph(&tasks),
            Err(GraphValidationError::MissingDependency(id)) if id == "ghost"
        ));
    }

    #[test]
    fn graph_ids_unique_across_rapid_creation() {
        let mut ids = std::collections::HashSet::new();
        for _ in 0..50 {
            let g = TaskGraph::new("s".into(), vec![Task::new("a", "A", vec![], 0)]).unwrap();
            assert!(ids.insert(g.id.clone()), "duplicate graph id: {}", g.id);
        }
    }

    #[test]
    fn new_builds_queued_nodes() {
        let tasks = vec![
            Task::new("a", "A", vec![], 2),
            Task::new("b", "B", vec!["a".into()], 2),
        ];
        let g = TaskGraph::new("sess-1".into(), tasks).unwrap();
        assert_eq!(g.status, GraphStatus::Pending);
        assert_eq!(g.nodes.len(), 2);
        assert!(g.nodes.iter().all(|n| n.state == NodeState::Queued));
        assert_eq!(g.node("a").unwrap().task_id, "a");
    }
}
