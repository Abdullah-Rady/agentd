# agentd — Multi-Agent Task Harness with Persistent Hybrid Memory

Date: 2026-08-10
Status: Approved design (pending spec review)

## Purpose

A small, single-user, local Rust daemon that runs multi-agent DAG tasks and
persists knowledge across runs, with an app-facing JSON-over-socket API. Apps
(web, mobile, CLI, other languages) drive it through a thin client; agents
learn from structured facts + vector recall. Modelled on jcode's architecture,
stripped to essentials, with additive seams to grow.

## Non-goals (v1)

- No TUI, no client reconnect/resilience machinery, no hot-reload via exec
- No multi-user auth (single-user local; data model is multi-user-ready)
- No streaming protocol yet beyond push events (request/reply is primary)
- No local ONNX embeddings (remote OpenAI-compatible backend only)
- No automatic memory extraction (explicit writes only)
- No multiple providers (single provider config; trait seam for later)

## Architecture

### Process model

One daemon binary (`agentd`) on one tokio runtime, one Unix socket. All state
lives in the daemon; apps are thin clients. State survives restarts; active
execution does not.

### Crate layout (workspace, dependencies flow downward)

```
agentd (binary — composition root)
  ├─ agentd-daemon    (server: accept loop, sessions, coordinator/scheduler,
  │                    tool registry, memory, persistence)
  │    └─ agentd-core  (shared types: Task, Node, Session, Message, ToolDef,
  │                     MemoryEntry — serde-only)
  ├─ agentd-protocol  (Request/Reply/Event enums, NDJSON codec — depends on core)
  └─ agentd-client    (Rust client crate for apps)
```

Rules borrowed from jcode:
- `agentd-core` is DTO-only (serde + chrono, no tokio, no daemon deps)
- `agentd-protocol` = framing + message semantics
- `agentd-daemon` owns all orchestration
- `agentd-core` must never depend on daemon/protocol/client

### Data model

- `TaskGraph` — submitted by an app. Nodes (`Task`) with `depends_on` edges.
  A task = one agent turn: `{id, title, prompt, depends_on, max_retries}`.
- Node states: `queued → ready → running → done | failed`, plus `blocked`
  (a dependency failed), plus `cancelled`.
- `Worker` — a session slot that runs one task at a time. Shared worker pool
  with per-session quotas so many concurrent graphs don't starve each other.
- `Session` — an app's long-lived handle. Owns workers + coordinator context.
  Apps submit many graphs over a session's lifetime; sessions persist.
- Messages are per-worker conversation logs. A task's completion report = its
  final assistant message; stored and injected into dependent tasks' prompts.

### Scheduling rule

A node becomes `ready` when all `depends_on` are `done`. Coordinator assigns
ready nodes to idle workers FIFO. Dependents of a `failed` parent → `blocked`.

## Protocol (v1)

- Framing: newline-delimited JSON (one JSON line per frame), numeric `id`
  correlation, `"v": 1`, additive versioning. Unknown request tags → typed
  `Unsupported` error, never a parse failure.
- Two message kinds: Request→Reply (primary) and Events (daemon→app, pushed).

### Requests

| Request | Purpose |
|---|---|
| `Ping` | health / readiness |
| `CreateSession {name}` / `ListSessions` / `OpenSession` | session lifecycle |
| `SubmitTaskGraph {tasks, deps}` | give the coordinator a DAG |
| `GraphStatus {graph_id}` | snapshot: node states, ready/blocked/failed, reports |
| `CancelGraph` / `CancelTask` | stop work |
| `SendMessage {session, worker, text}` | talk to coordinator or a worker mid-run |
| `RegisterTool {name, description, params_schema}` | app exposes a custom capability |
| `MemoryStore {entry}` / `MemoryQuery {text}` | hybrid memory read/write |
| `Shutdown` | graceful daemon exit |

### Events

| Event | Purpose |
|---|---|
| `GraphUpdated {graph_id, node_deltas}` | any node transition |
| `WorkerTurn {session, worker, text_delta}` | live agent output streaming |
| `ToolCallRequest {tool, input, call_id}` | daemon asks app to run a registered tool |
| `MemoryInjected {session, memory_ids}` | what memory was surfaced into context |

### App-registered tool execution (ToolCallRequest)

When a worker's agent calls an app-registered tool, the daemon cannot run it
itself. It sends `ToolCallRequest` back over the same connection the app
registered from; the app executes, replies `ToolCallResult {call_id, output}`;
the daemon feeds it to the agent. App is both client and tool-provider over one
socket. A tool runs only for the app that registered it.

## Coordinator & DAG execution

### Submit flow

App `SubmitTaskGraph` → daemon validates (cycles, missing deps, unknown ids) →
persist graph (queued) → start scheduler tick.

### Scheduler loop (tokio task owned by session coordinator)

1. Scan for nodes with all deps `done` and state `queued` → `ready`
2. Assign next `ready` node to an idle worker
3. Node → `running`, emit `GraphUpdated`
4. Worker builds prompt: task prompt + parent completion reports + memory hits
5. Agent turn runs (model call → tool loop → final report)
6. Final report → persist, node `done`, emit `GraphUpdated`, free worker
7. Failure → retry up to `max_retries`, then `failed`; dependents → `blocked`
8. All nodes terminal → graph `finished`, emit `GraphUpdated`

### Worker agent turn (minimal, jcode-inspired)

```
prompt = build_prompt(task, parent_reports, memory_hits)
loop:
  resp = provider.complete(prompt + conversation)
  if resp has tool_calls:
     for each call:
       builtin      → execute in daemon (bash/read/write/http, confirmation gate)
       app-registered → ToolCallRequest → wait ToolCallResult
       memory tool  → MemoryStore / MemoryQuery internally
     append results → continue loop
  else:
     final report = resp.text → persist, done
```

### Concurrency

- Shared worker pool, default `max_concurrency = 4`, configurable
- Per-session quota so one busy session can't starve another
- Multiple sessions × multiple graphs run concurrently

### Mid-run interaction

- `SendMessage` → soft interrupt: injected into the running agent at a safe
  point (between tool calls), not a new turn.
- `CancelTask` → interrupt signal, node `cancelled`, dependents `blocked`.

## Hybrid memory

### Structured store

```rust
struct MemoryEntry {
    id: String,
    content: String,
    kind: Fact | Preference | Learned,
    scope: Global | Project(String),
    tags: Vec<String>,
    source: { session_id, task_id?, message_idx? },
    created_at: DateTime,
}
```

- JSON on disk (`~/.agentd/memory/facts.json`)
- Query: tag, keyword/substring, scope

### Vector store

- `EmbeddingBackend` trait: `embed(texts) -> Vec<Vec<f32>>`
- v1 backend: remote OpenAI-compatible endpoint. Local ONNX = future swap-in.
- Vectors persisted to `~/.agentd/memory/vectors.json`
- Search: cosine similarity over loaded vectors; swap in HNSW crate behind the
  same trait if it grows past ~10k entries.

### Retrieval (injected into task prompts)

```
build_prompt(task):
  facts  = structured_query(tags=task.tags, scope=session.project)
  memory = hybrid_search(task.prompt_text)   // embed + cosine, top-k
  return "Relevant knowledge:" + merge(facts, memory) + task prompt + parent reports
```

- Hybrid fusion: cosine hits ranked; tag/lexical hits always included; dedupe
- `MemoryInjected` event surfaces exactly what memory was used

### Extraction

v1: explicit-only (the `memory` tool writes; nothing automatic). Automatic
summarization-extraction is a phase-2 per-session flag.

### Isolation

Every entry carries a `scope`; a session only queries its own
`Project(project_id)` + `Global`. This is the multi-user-ready seam.

## Persistence

On-disk layout (`~/.agentd/`, overridable via env):

```
~/.agentd/
  agentd.sock
  agentd.lock            # single-instance flock
  config.toml            # provider, model, max_concurrency
  state/
    sessions.json
    graphs/<graph_id>.json
  memory/
    facts.json
    vectors.json
```

Write discipline:
- Atomic: `<file>.tmp` + `rename()` — crash never corrupts state
- Node transitions appended/rewritten in graph file; reports flushed on task
  completion (not per token)
- Single-writer: all mutations behind a lock in the daemon

Restart behavior:
1. Acquire flock (refuse if another daemon runs, or reconnect to it)
2. Load sessions
3. Load graphs; any node `running` at crash → reset to `queued`/`ready`;
   deps intact via persisted reports
4. Auto-resume scheduling — no manual resume call

## Errors

- Typed protocol errors: `Err{code, message}`. Codes: `NotFound`,
  `InvalidGraph` (cycle/missing dep), `TaskFailed`, `ToolError`,
  `ProviderError`, `Unsupported`, `Busy` (retry-able).
- Provider/tool transient failures → per-node `max_retries` (default 2);
  permanent errors → immediate `failed`.
- Daemon never panics on client input; malformed JSON → typed error, connection
  stays open. Worker turn panics caught → `TaskFailed`, not daemon death.

## Logging

`~/.agentd/logs/agentd.log`, structured lines, `RUST_LOG`-style levels.

## Testing

- Unit: core data-model invariants; protocol NDJSON round-trip; scheduler
  (topological completion, failure→blocked, retries, quota fairness); memory
  (hybrid ranking, tag/lexical always included, scope isolation, dedupe);
  persistence (crash-sim reload + resume).
- Integration: real daemon on temp socket + mock provider (canned tool
  calls/texts — no real network/model). Full path: SubmitTaskGraph → tool call
  → ToolCallRequest → app replies → GraphUpdated → done. Restart test: kill
  mid-graph, restart, auto-resume, memory survives. Concurrency: 3 sessions ×
  multiple graphs, assert isolation + no starvation.

## Open follow-ups (deferred)

- Streaming request/reply (mid-turn deltas as first-class replies)
- Automatic memory extraction flag
- Local ONNX embedding backend
- Second provider + per-task model choice
- Multi-user auth + isolation (data model already scoped)
