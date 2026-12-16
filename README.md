# Distributed Grep

A fault-tolerant MapReduce text-search engine in Rust, inspired by MIT 6.5840 (Lab 1).

A coordinator splits input files into tasks, distributes them over TCP to independent worker processes, monitors liveness and progress via leases and heartbeats, and merges intermediate results into a single deterministic `output/final.json`.

---

## Architecture & Design

```text
  Input Files ──(stat + 16 MiB chunks)──▶ Coordinator (Registry + TCP :7878)
                                              │          ▲
                    AssignTask (attempt_id)   │          │ Heartbeat (bytes, lines, matches, phase)
                    Wait / Shutdown           ▼          │ TaskCompleted (output_path, lines_scanned)
                                          Worker(s) ─────┘
                                              │
                         streaming regex      │  .bin.tmp ─▶ sync_all ─▶ atomic rename
                         search (O(1) RAM)    ▼
                                     output/task-<id>-attempt-<n>.bin (DGRP v1)
                                              │
                         k-way min-heap merge │  prefix-sum line_offset
                         (O(K) RAM)           ▼
                                       output/final.json
```

### Workspace Layout
- [`crates/protocol`](crates/protocol) — Newline-delimited JSON framing over Tokio TCP (`RegisterWorker`, `RequestTask`, `AssignTask`, `Heartbeat`, `TaskCompleted`, `TaskFailed`, `Wait`, `JobFinished`, `Shutdown`).
- [`crates/grep-engine`](crates/grep-engine) — Streaming regex search (`BufReader`), byte-range chunk scanner, `DGRP` v1 binary codec, and `BinaryHeap` k-way merge.
- [`crates/coordinator`](crates/coordinator) — In-memory `Registry` state machine (`Pending` → `Running` → `Done`), lease/progress monitoring, chunk planning, and `spawn_blocking` aggregation.
- [`crates/worker`](crates/worker) — Pull-based worker process with background heartbeat reporter and atomic intermediate commits.

### Key Engineering Decisions

1. **Attempt-Fenced Fault Tolerance**
   - Every task assignment carries a monotonically increasing `attempt_id` and a `10s` lease (`LEASE_DURATION`).
   - Workers write to `output/task-<id>-attempt-<n>.bin.tmp`, call `sync_all()`, and atomically `rename()` to `.bin`. Stale or late completions from expired attempts are rejected by the coordinator.

2. **Liveness vs. Progress + Task Phases**
   - Heartbeats renew the lease, but only monotonic increases in `(bytes_processed, lines_processed, matches_found)` advance `last_progress_at` (`PROGRESS_TIMEOUT = 15s`).
   - Workers report `TaskPhase` (`Executing` vs. `WritingOutput`) so `flush + fsync` isn't misclassified as a stalled search.

3. **Streaming `DGRP` v1 Binary Intermediates & K-Way Merge** ([ADR 01](docs/01-streaming-binary-and-kway-merge.md))
   - Avoids intermediate JSON bloat (`139 B/record → 24 B/record` on `large.txt`, `5.79x` smaller without compression) using file grouping (`TAG_FILE`), LEB128 varints, and delta-encoded line numbers.
   - Workers stream in `O(1)` memory (~3.1 MiB peak RSS); the coordinator merges `K` sorted partitions via a min-heap in `O(K)` memory with buffer reuse instead of an `O(N log N)` global sort.

4. **Stateless Byte-Range Chunking & Prefix-Sum Merge** ([ADR 02](docs/02-byte-range-chunking-and-prefix-sum-merge.md))
   - Files larger than `16 MiB` (`DEFAULT_CHUNK_SIZE_BYTES`) are split into `[start, end)` byte ranges using only `fs::metadata`—no coordinator pre-scan.
   - A chunk owns every line whose **first byte** falls in `[start, end)` (safe across arbitrary UTF-8 and CRLF splits). Workers emit chunk-local line numbers + `lines_scanned`; the coordinator computes per-file prefix sums during k-way merge to restore exact global line numbers.

---

## Quick Start

### Build & Test
```bash
cargo build --release --workspace
cargo test --workspace
```

### Run Coordinator & Workers
Start the coordinator in one terminal (listens on `127.0.0.1:7878`):
```bash
./target/release/coordinator "error" data/a.txt data/b.txt data/c.txt data/d.txt
```

Start one or more workers in other terminals:
```bash
./target/release/worker
```

Results are written atomically to `output/final.json`.

### Useful Environment Variables
- `CHUNK_SIZE_MB` (coordinator, default `16`): byte-range chunk size in MiB (`0` disables chunking).
- `WORKER_DELAY_SECS` (worker, default `0`): artificial delay before executing a task, useful for testing lease expiry and reassignment.

---

## Design Docs
- [01 — Streaming Binary Intermediates & K-Way Merge](docs/01-streaming-binary-and-kway-merge.md)
- [02 — Byte-Range File Chunking & Prefix-Sum Line Offset Merge](docs/02-byte-range-chunking-and-prefix-sum-merge.md)
