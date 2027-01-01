# OPENVISION

[English](README.md) · [Tiếng Việt](README.vi.md)

**A local-first AI assistant prototype that detects deadline blockers from events and shows the evidence behind each alert.**

Most assistants start with a prompt. VISION starts with a goal, a deadline, and signals from authorized sources. It checks whether a new event affects the goal, records what it found in a local inbox, and updates the same card when the situation changes. The first prototype focuses on build failures that could block a software delivery.

## What it does

A team needs a working installer for a submission. A rehearsal build can fail without affecting that goal. When the required installer fails close to the deadline, VISION creates one inbox card with the build revision, deadline, and supporting events. When a newer authoritative build passes, VISION resolves the same card. Replayed events do not create duplicate cards.

If a Vietnamese handoff note mentions the required artifact without a verified mapping, the semantic review path can propose a candidate or request clarification. The suggestion stays in the review queue until the underlying relationship can be verified. Only the deterministic policy can issue a blocker alert.

| Capability | Prototype status |
| --- | --- |
| Event ingestion and state | Rust API accepts scoped synthetic goal and build events. SQLite stores source identity, revisions, occurrence and observation timestamps, pending work, and audit records. |
| Proactive monitoring | A durable worker evaluates events and deadline timers. The local inbox records new and resolved incidents and preserves state across restarts. |
| Semantic review | An opt-in queue retrieves bounded evidence, checks grants, and revalidates facts when committing a review result. Stub and fake subprocess paths are reproducible with synthetic data. |
| Local model runtime | Experimental supervised Python adapter for Qwen 4B. The Windows RPC v2 path was exercised with a fake child. The latest live 4B checkpoint reached resource preflight and deferred before generation. |
| Vietnamese voice | Optional local HUD prototype. It can open a synthetic inbox card by voice with the experimental voice setup. The static HUD can be opened without model files. |

This is an early research and capstone prototype. The supported demo uses loopback and synthetic data. Production connectors, external notifications, and actions in other applications are roadmap work.

## Architecture

```mermaid
flowchart TD
    E["Build and goal events"] --> A["Rust API · validate scope and source"]
    A --> L["SQLite · event ledger, jobs and audit"]
    L --> W["Durable worker · goals, timers and revisions"]
    W -->|Verified artifact mapping| I["Incident and local inbox"]
    W -->|Ambiguous relationship| Q["Scoped semantic review queue"]
    Q --> R["Stub or supervised local runtime"]
    R --> V["Rust verifier · current scope and facts"]
    V --> C["Review card or clarification"]
```

- **Keep authority in the backend.** Source and project mappings, grant epochs, deadlines, and version checks live in Rust and SQLite. The model receives a bounded snapshot and can only return a candidate from the supplied IDs.
- **Keep work durable.** Ingestion records the event and its pending job in one transaction. Worker leases and version checks protect commits during retries and restarts. Publication rechecks the current source evidence.
- **Run locally by default.** The demo API binds to loopback, and the default worker needs no inference. Model processes are opt-in and subject to local resource checks.

## Quick start on Windows

Use PowerShell with Git, Python 3.13, and Rust stable with the MSVC C++ build tools. The first Cargo build downloads its dependencies. Both of the demos below run without a GPU, model weights, or an API account.

```powershell
git clone https://github.com/dat101-chill/OPENVISION.git
Set-Location OPENVISION
py -3 -B core/replay.py
```

The Python replay should print `REPLAY PASS`. It feeds synthetic events into SQLite and verifies one alert and one resolution using a mock linker.

For the Rust backend and the no-chat review flow:

```powershell
Set-Location backend
.\dev.ps1 test
.\dev.ps1 smoke
.\dev.ps1 review-smoke
.\dev.ps1 review-runtime-smoke
```

The smoke scripts launch temporary loopback services and save their results under `backend/data/`. The review-runtime tests use a fake subprocess to exercise the broker and RPC path. From the repository root, run `py -3 -B -m unittest discover -s core -p 'test_*.py'` for the Python tests.

## Repository layout

| Path | Contents |
| --- | --- |
| [backend/](backend/) | Rust/Axum API, SQLite migrations, worker, authority and verifier logic, and integration tests |
| [core/](core/) | Python replay and policy reference, local-runtime adapters, and voice experiments |
| [training/](training/) | Synthetic scenarios and scoring scripts, including [the Astra dataset card](training/astra/DATASET_CARD.md) |
| [demos/](demos/) | Browser demos, including the [voice HUD](demos/voice-demo/hud.html) |
| [benchmarks/](benchmarks/) | Frozen input fixtures for the candidate-ranking experiments |

To contribute, open a [GitHub issue](https://github.com/dat101-chill/OPENVISION/issues) with a synthetic example, the observed behavior, and the expected result. For code changes, run the relevant Rust or Python suite and include the result with your pull request.

## License

OPENVISION source code and included project fixtures are released under the [MIT License](LICENSE). [Third-party references](NOTICE.md) lists the upstream projects and optional runtimes. Model weights and third-party tools are obtained separately under their respective terms.