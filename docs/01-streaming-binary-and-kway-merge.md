# Case Study 01: Eliminating the Intermediate Blowup & Aggregation OOM

> **Problem:** Grepping a `200 MiB` file (`data/experiments/large.txt`, `9,532,509` matching lines) produced a `~1.3–1.4 GB` intermediate JSON file, and the coordinator failed during `aggregate_results` with `output/final.json.tmp` stuck at `0 bytes`.
>
> **Solution:** Replaced in-memory `Vec<MatchRecord>` + JSON intermediate files with a **grouped compact binary format (`DGRP` v1)**, **streaming map execution**, and a **streaming k-way merge** into `output/final.json`.

---

## 1. The Crime Scene: What Actually Went Wrong?

At first glance, it looked like `serde_json::to_writer_pretty` whitespace was the problem. Removing `_pretty` only trimmed indentation (~10–15%) and still left `output/task-1-attempt-1.json` at **1,323,907,648 bytes (~1.23 GiB)**, while aggregation still failed.

There were **four** distinct bottlenecks working together:

### Bottleneck A: ~6.3x Schema & Path Amplification
Every matching line in `large.txt` is 22 bytes (`"system error detected\n"`). With JSON, each match serialized as:

```json
{"filename":"/Users/vinodakshat/Desktop/Distributed Grep/data/experiments/large.txt","line_number":1,"line":"system error detected"}
```

That is **~139 bytes** to store **21 bytes** of actual line content. About **118 bytes per record** were pure repetition:
- The JSON keys `"filename"`, `"line_number"`, and `"line"` repeated `9,532,509` times.
- The 73-byte file path repeated `9,532,509` times (~`696 MB` spent just repeating the same filename!).

### Bottleneck B: Why `Vec<MatchRecord>` Was So Expensive in RAM
In Rust, `MatchRecord` is:

```rust
pub struct MatchRecord {
    pub filename: String,
    pub line_number: usize,
    pub line: String,
}
```

A `String` is **not** stored inline inside the struct; it is a 24-byte fat pointer `(ptr, len, capacity)` pointing to a separate heap allocation. So holding `Vec<MatchRecord>` with `9.53M` matches meant:
- **Worker (`search_file_tracking`)**: Even though the *input* used `BufReader` line-by-line, every match pushed a new `MatchRecord` into a `Vec`. That caused **~19 million separate heap allocations** (`filename.clone()` + `content.to_string()`) held in RAM simultaneously—over **1.5 GB** of memory pressure before writing a single byte of output.
- **Coordinator (`aggregate_results`)**: Did something even heavier:
  1. Parsed every intermediate JSON file completely into `partitions: Vec<Vec<MatchRecord>>` (~19M more heap allocations).
  2. Flattened them into another `Vec<MatchRecord>` inside `reduce_results` and ran `sort_by` across all `9.53M` structs.
  3. Called `serde_json::to_vec_pretty(&results)?`, which tried to allocate **one giant contiguous ~1.4+ GB `Vec<u8>` buffer in RAM** *at the same time* the parsed `Vec<MatchRecord>` was still alive, before `fs::write` could even start writing `final.json.tmp`.

### Bottleneck C: Redundant Global Sorting
Inside any file, `search_file_streaming` reads lines `1, 2, 3, ...` sequentially. Matches from a single file are **already sorted** by `line_number`. Running an $O(N \log N)$ global `sort_by` over 9.53M heap-allocated structs threw away that natural order.

### Bottleneck D: Blocking the Tokio Async Runtime
Calling heavy synchronous file I/O + JSON serialization directly inside `async fn handle_worker` blocked a Tokio runtime thread instead of offloading to `tokio::task::spawn_blocking`.

---

## 2. What Alternatives Existed (and Why We Chose This One)

| Approach | Intermediate Size (`large.txt`) | Peak RAM | Pros | Cons / Why We Didn't Stop Here |
|---|---|---|---|---|
| **Compact JSON / NDJSON (`to_writer`)** | `~1.32 GB` | `O(1)` if streamed | Human-readable, trivial | Still repeats keys and `filename` 9.53M times; slow to parse during reduce |
| **Grouped JSON** (`{"file":..., "matches":[...]}`) | `~350–400 MB` | `O(1)` if custom-streamed | Removes repeated filename | JSON escaping/decimal overhead; `serde_json` isn't naturally a pull-streaming array parser without boilerplate |
| **Generic Binary (`bincode`/`postcard`) on `MatchRecord`** | `~900 MB` | `O(1)` if streamed | Drops JSON keys | Still repeats the 73-byte `filename` on every record unless grouped; adds external crates |
| **Raw `zstd` / `gzip` on JSON** | Very small on `large.txt` | Streaming | Huge ratio on repeated lines | **Masks bad data layout** behind `large.txt`'s artificial repetition; unique logs still pay JSON bloat; adds C/crate deps |
| **Grouped Compact Binary (`DGRP` v1) + Streaming K-Way Merge (Chosen)** | **`228.8 MB`** | **~3.1 MiB worker / $O(K)$ coordinator** | **5.79x smaller without compression**, zero external deps, $O(1)$/${O(K)}$ memory, fast binary decode | Not directly human-readable with `cat` (solved by `final.json` or a small inspector) |

**Key takeaway:** Fix the **data layout** and **streaming architecture** first. Compression (like `zstd`) can always be layered on later (we reserved a `flags` byte in the `DGRP` header for this), rather than using compression as a band-aid for a wasteful schema.

---

## 3. How the Grouped Compact Binary Codec (`DGRP` v1) Works

Implemented in [`crates/grep-engine/src/intermediate.rs`](../crates/grep-engine/src/intermediate.rs).

### Binary Layout

```text
+-------------------------------------------------------------------+
| HEADER (6 bytes)                                                  |
|   Magic: "DGRP" (4B) | Version: 1 (1B) | Flags: 0 (1B)            |
+-------------------------------------------------------------------+
| RECORD STREAM (repeat until TAG_EOF)                              |
|                                                                   |
|   [0x01: TAG_FILE]                                                |
|     filename_len : LEB128 varint                                  |
|     filename     : UTF-8 bytes                                    |
|                                                                   |
|   [0x02: TAG_MATCH]  (repeats for matches inside current file)    |
|     line_delta   : LEB128 varint  (line_number - prev_line_num)   |
|     line_len     : LEB128 varint                                  |
|     line         : UTF-8 bytes                                    |
|                                                                   |
|   [0xFF: TAG_EOF]                                                 |
+-------------------------------------------------------------------+
```

### Four Mechanisms Used (and Why Each Matters)

#### 1. File Grouping (`TAG_FILE = 0x01`)
Instead of attaching `filename` to every match, `BinaryMatchWriter` tracks `current_file`. Only when `filename` changes does it emit `TAG_FILE` + the filename once, resetting `prev_line_number = 0`.
- **Savings on `large.txt`:** `73 bytes * 9,532,509` (~`696 MB`) collapses to **73 bytes once**.

#### 2. LEB128 Unsigned Varints
A standard `usize` / `u64` takes **8 fixed bytes** even to store the number `1` (`01 00 00 00 00 00 00 00`).
**LEB128** (Little-Endian Base 128) encodes integers 7 bits per byte, using the top bit (`0x80`) as a "more bytes follow" flag:
- Numbers `0..=127` fit in **1 byte** (`0xxxxxxx`).
- Numbers `128..=16,383` take **2 bytes** (`1xxxxxxx 0xxxxxxx`).
- Only huge numbers need more bytes (up to 10 bytes for `u64::MAX`).

In our grep results, almost every `line_len` (e.g. `21`) and `line_delta` fits in **1 byte**.

#### 3. Delta Encoding for Line Numbers
Even with varints, line `9,532,508` would take **4 bytes** in LEB128.
Because matches in a file arrive in strictly increasing line order (`1, 2, 3, ...`), we store the **difference** from the previous matched line instead of the absolute line number:

```text
Lines matched:  100,   101,   102,   105
Raw values:     100,   101,   102,   105   (grow to 3–4 bytes at millions of lines)
Deltas stored:  100,     1,     1,     3   (stay 1 byte forever for dense matches!)
```

- Notice: `line_delta == 0` is impossible for strictly increasing lines, so `BinaryMatchReader` rejects `delta == 0` as corrupt data.

#### 4. Magic Header + Explicit `TAG_EOF`
- **Magic bytes (`DGRP`) + version (`1`):** Immediately catches reading the wrong file type or an incompatible future format version.
- **Explicit `TAG_EOF (0xFF)`:** Workers already write to `.bin.tmp`, call `sync_all()`, and atomically `fs::rename` to `.bin`. Adding `TAG_EOF` provides a second layer of safety: if a stream is ever truncated before `TAG_EOF`, `read_exact` hits EOF unexpectedly and returns `ErrorKind::UnexpectedEof` instead of silently dropping matches.

### Exact Byte Math on `large.txt`
Each match record in `large.txt` costs:
- `1 byte` (`TAG_MATCH = 0x02`)
- `1 byte` (`line_delta = 1`)
- `1 byte` (`line_len = 21`)
- `21 bytes` (`"system error detected"`)
- **Total: `24 bytes / record`** (down from **`139 bytes / record`** in JSON!)

`9,532,509 * 24 + 86 bytes (header + filename + EOF)` = **`228,780,295 bytes` (~218.2 MiB)**.

---

## 4. How Streaming Map Execution Works ($O(1)$ Worker Memory)

Implemented in [`crates/grep-engine/src/lib.rs`](../crates/grep-engine/src/lib.rs) (`search_files_streaming`) and [`crates/worker/src/main.rs`](../crates/worker/src/main.rs) (`execute_and_write_task`).

Instead of **Pull & Accumulate** (build a giant `Vec<MatchRecord>` and pass it to a serializer afterward), the worker uses **Push & Stream**:

1. `search_file_streaming` allocates **one** `line: String` buffer and clears/reuses it on every `read_line`.
2. When `regex.is_match(content)` triggers, it passes borrowed `&str` slices (`&filename`, `line_number`, `content`) straight into the `on_match` closure—**zero heap allocations per match**.
3. `on_match` calls `BinaryMatchWriter::write_match`, which writes directly into a `BufWriter::with_capacity(64 * 1024, file)`.
   - **Why `64 KiB` `BufWriter` matters:** Issuing 9.53M individual `write()` OS syscalls would be slow; batching into 64 KiB chunks turns 9.53M writes into ~3,500 fast syscalls.
4. Before scanning, the worker runs `files.sort()` so that even if a single task ever handles multiple files, every `.bin` partition is guaranteed sorted by `(filename, line_number)`.

---

## 5. What Is a K-Way Merge (and Why It Replaces `sort_by`)?

Implemented in [`crates/grep-engine/src/intermediate.rs`](../crates/grep-engine/src/intermediate.rs) (`merge_intermediate_files`) and [`crates/coordinator/src/main.rs`](../crates/coordinator/src/main.rs) (`write_aggregated_json`).

### Intuition
Imagine you have $K$ stacks of exam papers, and **each stack is already sorted** alphabetically by student name. You want one combined sorted stack.
- **Old way (`reduce_results`):** Throw all $N$ papers from all $K$ stacks onto the floor in one giant pile and sort all $N$ papers from scratch ($O(N)$ memory, $O(N \log N)$ work).
- **K-Way Merge:** Look only at the **top paper** of each of the $K$ stacks. Pick the smallest one, put it in the final pile, and reveal the next paper from *only that stack*. Repeat until all stacks are empty.

### How It Works in Code (`BinaryHeap` + Buffer Reuse)
1. Open all $K$ `.bin` files (`BinaryMatchReader` with a `64 KiB` `BufReader` each).
2. Read the first record from each reader into a `BinaryHeap` (min-heap ordered by `(filename, line_number)`).
   - Note: Rust's `std::collections::BinaryHeap` is a *max-heap*, so `MergeEntry::cmp` reverses the comparison (`other.cmp(self)`) to get the smallest `(filename, line_number)` on top.
3. Loop while `heap.pop()` returns `Some(mut entry)`:
   - Stream `entry.record` straight to `output/final.json.tmp` via `serde_json::to_writer(&mut writer, &entry.record)`.
   - Refill **that same `entry.record` struct** using `readers[entry.partition_idx].read_into(&mut entry.record)?`!
   - `read_into` clears and reuses `entry.record.filename` and `entry.record.line` (`String` capacity stays warm), so the merge loop performs **effectively zero heap allocations** across all 9.53M records.
   - If `read_into` returned `true`, push `entry` back into the heap.

### Complexity Comparison
- **Memory:** $O(N)$ (`~4.5 GB`) $\rightarrow$ **$O(K)$** (only $K$ `MatchRecord`s + $K \times 64\text{ KiB}$ read buffers + one $64\text{ KiB}$ write buffer).
- **Time:** $O(N \log N)$ global sort $\rightarrow$ **$O(N \log K)$** merge (and if tasks cover disjoint files, the heap drains one file at a time with almost zero comparisons).
- **Bonus:** When we later split a single large file into byte-range chunks across multiple workers, those chunks share the *same* `filename`—and k-way merge already merges them into exact `(filename, line_number)` order automatically!

### Async Hygiene (`spawn_blocking`)
In `crates/coordinator/src/main.rs`, `aggregate_results` now runs inside `tokio::task::spawn_blocking`, keeping Tokio's async worker threads free to handle TCP heartbeats and worker connections.

---

## 6. Measured Benchmark Results (`--release`, `error` on `large.txt` + `b.txt`)

| Metric | Before | After | Change |
|---|---:|---:|---|
| `task-1` intermediate size | `1,323,907,648 B` (~1.23 GiB) | `228,780,295 B` (~218.2 MiB) | **5.79x smaller (-82.7%)** |
| `task-2` intermediate size | `219 B` | `95 B` | **2.31x smaller** |
| Worker search + encode + sync | Stalled/slow serialization | **1.47s** (`1.449s` encode + `18.7ms` sync) | Streaming |
| Worker peak RSS | Multi-GB | **3,244,032 B (~3.09 MiB)** | **$O(1)$ memory** |
| Coordinator aggregation | Failed (`0 B` `.tmp`) | **4.41s** (`9,532,511` matches, `1.33 GB` `final.json`) | **Succeeded cleanly** |

---

## 7. What We Learned & What Could Be Optimized Next

Look at where the `5.88s` total runtime now goes:
- **Worker (read 200 MiB + regex + encode `.bin`):** `1.47s` (**25%**)
- **Coordinator (decode `.bin` + write `1.33 GB` `final.json`):** `4.41s` (**75%**)

That data proves three clear next steps whenever you're ready:
1. **Parallelize large files (Byte-Range Chunking):** Right now 1 file = 1 task, so `large.txt` runs on 1 worker. Splitting files into newline-aligned byte ranges lets 4–8 workers run map in parallel—and our k-way merge already handles merging chunks of the same file.
2. **Optimize `final.json` format (when proven necessary):** Now `final.json` itself is 75% of runtime and 85% of disk because it still repeats `"filename"` 9.53M times. Options include grouped JSON (`[{"filename": "...", "matches": [...]}]`), NDJSON, or grep-style `filename:line:text`.
3. **Optional `zstd` compression & multi-pass merge:** For network-distributed workers, setting `flags = 1` in `DGRP` to wrap the stream in `zstd` shrinks repetitive intermediate files even further; and if $K$ ever exceeds OS open-file limits (`ulimit -n`), merge in batches (e.g. 64 files at a time).
