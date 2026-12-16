# ADR 02: Byte-Range File Chunking & Prefix-Sum Line Offset Merge (G11)

- **Status:** Accepted (implemented in commit `8aea7c3`)
- **Date:** 2026-12-15
- **Supersedes / Extends:** [01-streaming-binary-and-kway-merge.md](01-streaming-binary-and-kway-merge.md) (G10)

---

## 1. Context & Problem

After G10 (`4046212`), streaming binary intermediates (`DGRP` v1) and k-way merge aggregation eliminated the worker/coordinator OOM and shrank intermediate files by 5.79x. However, task granularity was still **1 file = 1 task**:

- A single `200 MiB` file (`data/experiments/large.txt`) became a single map task assigned to **one worker**, leaving all other workers idle.
- Adding more workers (2, 4, 8) yielded no speedup on single-large-file workloads.

To parallelize large files across multiple workers, we needed to split large files into byte-range chunks while preserving **exact, deterministic global line numbers** and **UTF-8 / line-boundary correctness** without pre-scanning the entire file on the coordinator to count lines.

---

## 2. Decision

Implement **stateless byte-range file chunking** on the coordinator, **boundary-aligned streaming range search** on workers, and a **two-phase prefix-sum line offset merge** during k-way aggregation:

1. **Coordinator task splitting (`DEFAULT_CHUNK_SIZE_BYTES = 16 MiB`):**
   - Files $\le 16\text{ MiB}$ remain whole-file tasks (`byte_range: None`).
   - Files $> 16\text{ MiB}$ are split into contiguous half-open byte intervals `[start, end)` (`ByteRange { start, end }`) with `O(1)` metadata-only `fs::metadata(file)?.len()`—no file content is read by the coordinator.
2. **Half-open line-ownership rule on workers (`search_file_range_streaming`):**
   - A chunk `[start_offset, end_offset)` owns every line whose **first byte** falls in `[start_offset, end_offset)`.
   - If `start_offset > 0`, the worker reads the single byte at `start_offset - 1`:
     - If it is `b'\n'`, `start_offset` is already the first byte of a line.
     - Otherwise, `start_offset` lands inside a line owned by the previous chunk, so the worker skips raw bytes via `read_until(b'\n', ...)` until the next `\n` (which also guarantees landing on a valid UTF-8 character boundary).
   - `scan_reader_range` reads lines while `pos < end_offset`, naturally finishing any line that started before `end_offset` even if it crosses `end_offset`.
   - Workers emit **chunk-local** 1-based line numbers (`1..=lines_scanned`) into their `.bin` intermediate file and report `lines_scanned: u64` in `WorkerMessage::TaskCompleted`.
3. **Prefix-sum line offset resolution at aggregation (`build_merge_partitions` + `merge_intermediate_partitions`):**
   - `Registry::aggregation_snapshot` sorts `CompletedPartition`s deterministically by `(files, byte_range.start, task_id)`.
   - `build_merge_partitions` computes a running per-file prefix sum of `lines_scanned` across consecutive byte-range chunks, assigning each `MergePartition` its exact `line_offset`.
   - `merge_intermediate_partitions` adds `partition.line_offset` on the fly inside `read_next_with_offset` during the streaming k-way min-heap merge.

---

## 3. Alternatives Considered

| Alternative | Why Not Chosen |
|---|---|
| **Coordinator pre-scans file for `\n` offsets & line counts** | Forces coordinator to read the entire 200+ MiB file sequentially before scheduling any map task, creating a coordinator I/O bottleneck. |
| **Workers store global byte offsets and resolve line numbers in reduce** | Still requires a full-file newline scan to map byte offsets to line numbers. |
| **Line-count chunking (`lines 1..10000`, etc.)** | Cannot seek directly to line $N$ in variable-length UTF-8 text without scanning from byte 0. |
| **Byte-range chunking + chunk-local lines + prefix-sum offset (Chosen)** | Coordinator does `O(1)` `stat()` per file; workers seek directly in `O(1)` and scan in parallel; global line numbers are exact via a simple prefix sum at merge time. |

---

## 4. Key Code Changes

- **Protocol ([`crates/protocol/src/lib.rs`](../crates/protocol/src/lib.rs)):**
  - Added `ByteRange { start: u64, end: u64 }` and `Task.byte_range: Option<ByteRange>` (`#[serde(default)]`).
  - Added `lines_scanned: u64` (`#[serde(default)]`) to `WorkerMessage::TaskCompleted`.
- **Grep Engine ([`crates/grep-engine/src/lib.rs`](../crates/grep-engine/src/lib.rs), [`crates/grep-engine/src/intermediate.rs`](../crates/grep-engine/src/intermediate.rs)):**
  - Added `scan_reader_range` and `search_file_range_streaming`; updated `search_files_streaming` to return `io::Result<u64>` (`lines_scanned`).
  - Added `MergePartition<P>`, `read_next_with_offset`, and `merge_intermediate_partitions` (keeping `merge_intermediate_files` as a zero-offset wrapper).
- **Coordinator ([`crates/coordinator/src/lib.rs`](../crates/coordinator/src/lib.rs), [`crates/coordinator/src/main.rs`](../crates/coordinator/src/main.rs)):**
  - Added `CompletedPartition` and `TaskRecord.lines_scanned`.
  - Updated `Registry::aggregation_snapshot` to return sorted `Vec<CompletedPartition>`.
  - Added `build_tasks_for_files` (using `DEFAULT_CHUNK_SIZE_BYTES = 16 * 1024 * 1024`) and `build_merge_partitions`.
  - Updated `Registry::requeue_expired_tasks` to return `Result<Vec<u64>, RegistryError>` so `monitor_task_health` logs expired leases.
- **Worker ([`crates/worker/src/main.rs`](../crates/worker/src/main.rs)):**
  - `execute_and_write_task` dispatches to `search_file_range_streaming` when `task.byte_range` is `Some(range)` (rejecting multi-file byte-range tasks with `InvalidInput`) and sends `lines_scanned` in `TaskCompleted`.

---

## 5. Consequences & Edge Cases

### Positive
- **Parallel map on single large files:** A `200 MiB` file splits into 13 chunks (`12 * 16 MiB + 8 MiB`), allowing all available workers to execute concurrently.
- **Zero coordinator pre-scan:** Task creation only calls `fs::metadata`.
- **Safe across arbitrary splits:** Tested for chunk sizes down to `1 byte` across CRLF, multi-byte UTF-8 emojis, and files without a trailing newline (`byte_range_chunks_match_sequential_across_arbitrary_splits`).

### Trade-offs & Constraints
- **Chunks must remain contiguous:** Prefix-sum line numbering assumes every byte range `[0, file_len)` of a chunked file is covered once in sorted order.
- **Fixed default chunk size:** `DEFAULT_CHUNK_SIZE_BYTES` is currently a constant (`16 MiB`) rather than a CLI flag.
- **Open file descriptors during k-way merge:** Splitting a multi-gigabyte file into many 16 MiB chunks increases $K$ (number of `.bin` partitions opened simultaneously by `merge_intermediate_partitions`).

---

## 6. Verification

- `cargo test --workspace` passes all **50 unit tests** (27 in `coordinator` lib, 3 in `coordinator` bin, 15 in `grep-engine`, 5 in `protocol`), including:
  - `grep_engine::tests::byte_range_chunks_match_sequential_across_arbitrary_splits`
  - `grep_engine::tests::merge_intermediate_partitions_applies_line_offsets`
  - `coordinator::tests::chunking_and_prefix_sum_offsets_match_sequential`
