# Rust backend

OPENVISION's local backend uses Axum, Tokio and SQLite. See the [project README](../README.md) for setup and the no-chat demo.

## HTTP API

The demo listens on `127.0.0.1`. With an explicitly configured database, the ingress and owner roles use separate bearer tokens. Ingress submits events and the owner reads project state and works with the local inbox. The review service and workers have separate persisted authority.

| Request | Purpose |
| --- | --- |
| `GET /health` | Loopback liveness |
| `POST /v1/events` | Ingest a typed goal or build event from an authorized source |
| `GET /v1/projects/{project}/state` | Read authoritative facts, optionally at an observation cutoff |
| `GET /v1/projects/{project}/inbox` | Read published local incident cards |
| `POST /v1/projects/{project}/inbox/{incident}/open` | Acknowledge a specific current card version as the owner |
| `GET /v1/projects/{project}/reviews` | Read permitted semantic review cards when the queue is enabled |

## Processing and recovery

The backend validates source, scope, and schema before adding an event and an evaluation job in one SQLite transaction. The deterministic worker processes both incoming events and deadline timers. Claims are bounded and leased, and workers verify the current version before committing an effect.

Review processing uses a separate queue. Owner and source grants constrain context retrieval. The broker can run a stub or a supervised process, while Rust independently checks the response against the active lease, authority, and latest source facts. An unverified suggestion stays in its review card.

The portable suites are `.\dev.ps1 test`, `.\dev.ps1 smoke`, `.\dev.ps1 review-smoke`, and `.\dev.ps1 review-runtime-smoke`. The historical `recovery-smoke` harness additionally requires two archived lab databases. The Rust tests in [worker_recovery.rs](tests/worker_recovery.rs) generate their own recovery and migration fixtures.