# A store that never lies

A hash tells you whether a chunk is right. It does not tell you whether you still *have* it. After a download is interrupted, after a machine loses power, after five transfers finish at the same moment, the daemon needs to know exactly which chunks it can serve to a colleague. And it must never claim to hold a chunk whose bytes are not safely on disk, because serving a missing or damaged chunk is how a bad peer spreads corruption.

This chapter is about the local content store in `src/store.rs`. Its central idea is a discipline of **two separate kinds of state with a strict ordering between them**: raw bytes live in files at fixed offsets, while facts about those bytes live in SQLite. The invariant tying them together is one sentence: *"recorded as present in SQLite" implies "safely on disk."* By the end you will be able to trace a chunk from the network to durability, explain why each step is ordered as it is, and predict what a crash at any point leaves behind.

## Two places to keep information

Picture a download that stopped halfway. How would a program know which chunks it already has? The tempting answer is to look at the file's length. After all, chunks sit at their natural offsets: chunk `i` starts at byte `i * CHUNK_SIZE`. But `begin_partial` calls `file.set_len(manifest.total_len)` up front to create a *sparse* file — a file whose reported length is the full 1 GiB while most of its blocks have never been written. File length therefore says nothing about progress. It would report a brand-new empty download as 100% complete.

So Parcel keeps progress somewhere else: a `chunks` table with one row per verified chunk. The sparse file is only a place to put bytes; the database is the source of truth about which bytes are real. This split is what lets a download resume, lets a peer answer "which chunks do you have?", and lets a crash leave behind an honest picture.

## The layout on disk

`ContentStore::open` creates the directory structure and opens `parcel.db`. Together with `DataPaths` and `Config` in `src/config.rs`, one daemon's data directory looks like this:

~~~~text
<data_dir>/
  identity.key                       persistent Ed25519 key, mode 0600
  roster.json                        optional allowlist of PeerId strings
  daemon.lock                        flock file, one daemon per directory
  parcel.db                          SQLite database (WAL mode)
  manifests/                         unused; manifests live in SQLite
  artifacts/
    complete/<artifact_id>.data      immutable, fully verified files
    partial/<artifact_id>.data       sparse files for in-progress downloads
  tmp/                               staging files for atomic rename
~~~~

*Figure 2.1 · Bytes and metadata have separate homes. Finished and unfinished files live in different directories so a crash can never make an incomplete file look complete.*

Why two artifact directories instead of one with a status flag? Because a crash during the final rename could otherwise leave a half-downloaded file in the same place a complete one is expected. Keeping `partial/` and `complete/` distinct means a file's *location* is a coarse but reliable statement about its status: anything in `complete/` was promoted only after every chunk was present and the whole-file hash matched. Writing into `tmp/` and renaming into place (a same-filesystem atomic operation) ensures no consumer ever observes a half-written file at its final name.

The control socket is deliberately *not* in this directory. `Config::default_socket_path` hashes the data directory's path with BLAKE3, takes eight bytes as hex, and builds a short name like `parcel-1a2b3c4d5e6f7a8b.sock` under `XDG_RUNTIME_DIR` or the system temp directory. The reason is an operating-system limit: Unix socket paths are capped at roughly 104 bytes on macOS and Linux, while test data directories can easily be longer than that. Hashing gives a stable, short, collision-unlikely name tied to the data directory.

## What SQLite holds

`ContentStore::open` runs one `execute_batch` that creates five tables and sets four pragmas:

| Table | Key | What it records |
|---|---|---|
| `manifests` | `artifact_id` | canonical manifest BLOB, total length, creation time |
| `names` | `name` | mutable pointer `name → artifact_id` |
| `chunks` | `(artifact_id, chunk_index)` | which chunks are verified and durable |
| `jobs` | `artifact_id` | output path and status (`active`, `completed`) |
| `stats` | `key` | persisted byte counters |

*Table 2.1 · Five tables: immutable descriptions, mutable names, presence facts, resumable jobs, and cumulative counters.*

Two details in the schema repay attention. `chunks` is declared `WITHOUT ROWID` with a composite primary key `(artifact_id, chunk_index)`: for a table whose only data is that key, SQLite stores the rows directly in primary-key order in one B-tree, avoiding a second hidden rowid index. And `names` is the only mutable binding; everything keyed by `artifact_id` is immutable, mirroring the origin's rules in Chapter 6.

The pragmas set `journal_mode = WAL`, `synchronous = FULL`, `busy_timeout = 10000`, and `foreign_keys = ON`. WAL (write-ahead logging) lets readers proceed concurrently with the single writer — useful when one transfer is recording chunks while another asks for `present_chunks`. `synchronous = FULL` makes committed transactions durable. The `Connection` itself sits behind `Arc<Mutex<Connection>>`, so all database writes from all concurrent chunk tasks are serialized through one lock; there is no risk of two threads trying to write to SQLite at once.

Manifests are also cached in an `Arc<RwLock<HashMap<ArtifactId, Manifest>>>` loaded at startup by `load_manifests_into_cache`. `get_manifest` checks the cache first, verifies `m.id() == id`, and otherwise reads the BLOB from SQLite, decodes it canonically, and re-checks that its ID matches the requested one before inserting it into the cache. That last check is defensive: if the database were tampered with, a manifest that does not hash to its own key is reported as `StoreError::Corruption` instead of being trusted.

## The invariant, and the order that enforces it

Now the central mechanism. Open `src/store.rs` at `write_verified_chunk`. It is called after a chunk has passed `Manifest::verify_chunk` (both peer and origin paths do this before writing; see Chapter 8). Read the order of operations as a timeline:

~~~~text
 1. get_manifest(id)                     know exact offset & expected hash
 2. manifest.verify_chunk(index, data)    length + BLAKE3 check
 3. has_chunk(id, index)?                 if already recorded → Duplicate, stop
 4. file.write_all_at(data, offset)       pwrite at natural offset
 5. sync_file(&file, durability)          flush to OS / device
 6. drop(file)
 7. INSERT INTO chunks (...)              now — and only now — it is "present"
~~~~

*Figure 2.2 · Data becomes durable before the database claims it exists. Every arrow points from a weaker state to a stronger one.*

Consider the three crash points:

- **Crash at step 1–3:** nothing was written. The chunk is simply missing; the next attempt fetches it again.
- **Crash after step 4 but before step 7:** the bytes may be sitting in the sparse file, but there is no `chunks` row. When the daemon restarts, progress comes from the table, not the file length, so the chunk is treated as absent and re-downloaded. The stray bytes are overwritten in place later. This costs one re-download and nothing else.
- **Crash after step 7:** the bytes were already synced, so the row is truthful. The daemon can serve this chunk immediately.

Now reverse steps 5 and 7 and imagine the worst case: insert the row, then lose power before the bytes reach the disk. On restart the daemon sees a `chunks` row, advertises the chunk to colleagues, and serves garbage — or `read_exact_at` fails on a hole. The invariant would be broken in the most damaging direction, because one node's bad record can propagate bad data to others. Parcel chooses the direction where a crash costs bandwidth rather than integrity.

> **Under the hood · What `sync_file` actually promises**
>
> `Durability` has two variants. The default, `Normal`, calls `File::sync_data()`: on Linux this is `fdatasync(2)`, flushing file data and the metadata needed to find it; on macOS it is `fcntl(F_FSYNC)`. That survives a process crash (`kill -9`) and is enough for the acceptance harness. `PowerLossSafe` calls `File::sync_all()`: on macOS `fcntl(F_FULLFSYNC)` additionally flushes the drive's own write cache, which is much slower but survives a sudden power cut. `sync_file` maps the choice to one of these two calls. Note that `with_durability` is a builder method on `ContentStore`; the CLI does not expose it, so a daemon built through `src/cli.rs` runs with `Normal` and the SQLite `synchronous = FULL` setting.
>
> This is a real cost, not a free guarantee: syncing after every chunk adds a flush per 1 MiB. Batching several chunks before a single sync would reduce that overhead, at the price of a wider window in which a crash loses an entire batch of work. The code chooses the simpler, tighter window.

Why positional I/O (`file.write_all_at` and `file.read_exact_at` from `std::os::unix::fs::FileExt`) instead of `seek` plus `write_all`? A regular file has one shared seek offset per open file description. If two transfer tasks each did `seek(offset)` followed by `write(data)` on the same open file, their seeks and writes could interleave and one chunk would land at another chunk's offset. Positional calls take the offset as an argument on every operation and never consult or modify a shared cursor, so concurrent writes to different ranges of the same file are independent. The comment at the top of `store.rs` names this explicitly.

## Reading back is also a check

Open `read_chunk`. It first consults `has_chunk`: if there is no row, it returns `Ok(None)` without touching the file. If there is a row, it reads the bytes at `manifest.chunk_range(index)` and calls `manifest.verify_chunk(index, &buf)`. On failure it does something more decisive than returning an error:

~~~~rust
warn!(%id, index, error = %e, "stored chunk failed verification; dropping it");
let conn = self.conn.lock().unwrap();
conn.execute(
    "DELETE FROM chunks WHERE artifact_id = ?1 AND chunk_index = ?2",
    params![id.to_hex(), index],
)?;
return Err(StoreError::Corruption { id: *id, index });
~~~~

It deletes the `chunks` row. That is the self-healing side of the invariant: if the disk ever does rot, or a bug writes the wrong bytes, the daemon stops advertising that chunk the moment it tries to read it, rather than serving the same corrupted bytes to peer after peer. The next `present_chunks` query — which is what `serve_request` in `src/net.rs` uses to answer a `ChunkMap` request — will no longer include the index.

## Publishing: copying, deduplicating, and naming

`publish_file` turns a local file into a complete artifact. Read it in stages:

1. Validate the user-supplied `name` with `validate_name`, then open the source, read `total_len` from metadata, and reject anything above `MAX_ARTIFACT_SIZE`.
2. Call `check_free_space(total_len)` — a best-effort `statvfs(2)` pre-flight check that returns `StoreError::DiskFull` if there is not enough space. It can fail open (if `statvfs` itself fails, it returns `Ok(())` and lets the actual write report any `ENOSPC`), and `map_io_err` converts OS error 28 (`ENOSPC`) into `StoreError::DiskFull` so callers get a clear message either way.
3. Stream the source through `build_manifest` (Chapter 1) to obtain the manifest and its `id`.
4. If `artifacts/complete/<id>.data` does not already exist, copy the source into a temp file in `tmp/`, sync it, and rename it into `complete/`. If it *does* exist, publishing the same content twice reuses the single verified copy — deduplication falls out of content addressing for free.
5. `store_manifest`, `record_all_chunks` (one transaction inserting all indices `0..count` with `INSERT OR IGNORE`), and `bind_name`.

Step 4 deliberately **copies** rather than hard-linking or referencing the original path. A build tool that overwrites or deletes `./model.safetensors` after publishing must not corrupt Parcel's verified copy. The price is a second copy of the bytes on disk, which is a straightforward space-for-isolation trade.

`validate_name` deserves a moment because it is a security boundary. Names come from command-line arguments and travel into SQLite rows, origin URLs, and default output filenames. Parcel requires 1–128 characters, all ASCII alphanumeric or `-`, `_`, `.`, not starting with `.`, and not containing `..`. That keeps a name from becoming a path traversal or escaping into a hidden file. The rule is applied both in the store and in `OriginClient` and the reference origin server, so no layer assumes the previous one already checked.

## Finishing and exporting

When the scheduler decides all chunks are present, it calls `finalize(id, output)`. `is_complete` first counts rows in `chunks` and compares to `manifest.chunk_count()`. Then `finalize` streams the whole file through a 1 MiB buffer into a `blake3::Hasher` and compares the result to `manifest.file_hash` — the end-to-end assembly check from Chapter 1. Only on a match does it sync and rename `partial/<id>.data` to `complete/<id>.data` (if not already complete) and call `export_to`.

`export_to` writes the user's requested output path atomically: it creates a sibling temp file with a random four-byte suffix (`<output>.part-<hex>.tmp`), streams a copy from `complete/`, syncs it, and renames it over `output`. A CLI that is interrupted during export leaves a stray `.tmp` file, never a half-written `model.safetensors`.

The `jobs` and `stats` tables serve restart and reporting. `create_job` inserts or refreshes a row with status `'active'` and the chosen output path; `set_job_status` marks it `'completed'` at the end. On startup, `Daemon::resume_jobs` (Chapter 9) reads jobs whose status is still `'active'` and restarts them, seeding the scheduler with `present_chunks` so only missing chunks are fetched. `add_stat` atomically increments `peer_bytes`, `origin_bytes`, `rejected_bytes`, or `duplicate_bytes` with an upsert — an insert that updates the existing row on conflict (`ON CONFLICT(key) DO UPDATE SET value = value + excluded.value`) — and `stats` reads them back as a `Stats` struct whose `origin_saved(artifact_size)` returns `(1 - origin_bytes / artifact_size)` clamped to `[0.0, 1.0]`. Because `origin_bytes` counts only *useful* bytes (see Chapter 8), rejected and duplicate traffic never makes the savings figure negative.

## Design note · One writer, many completions

Every store method is synchronous by design, so all callers in the async daemon wrap them in `tokio::task::spawn_blocking` (we will follow those call sites in Chapters 4, 8, and 9). That keeps disk I/O and BLAKE3 hashing off Tokio's worker threads.

What happens when five nodes finish chunks at the same instant? Each `write_verified_chunk` does its `pwrite` and `sync_file` outside the database lock, then contends briefly for `self.conn.lock().unwrap()` to insert one row. The positional writes to different offsets can proceed in parallel; only the small SQLite insert serializes. That is a workable division for 1 MiB chunks and a handful of concurrent transfers. If the chunk size shrank to a few kilobytes, the per-chunk sync and per-chunk SQLite transaction would become the bottleneck, and batching both would be the first thing to revisit.

> **Challenge · A power cut at the worst moment**
>
> Imagine step 4 (`write_all_at`) has returned, step 5 (`sync_file`) has not finished, and the machine loses power. When the daemon restarts, what does it believe about this chunk, and why is that safe? Then flip the order: what if step 7 (the `chunks` insert) had committed before step 5 completed?
>
> *Answer:* In the actual order there is no `chunks` row, so `present_chunks` omits the index, `has_chunk` returns false, and the scheduler assigns the chunk again. Any orphaned bytes in the sparse file are overwritten at the same offset. In the reversed order the row would exist while the bytes might be lost or stale; `read_chunk` could still pass verification if an older correct copy happened to be there, or fail and drop the row — but between the crash and that read, the daemon would advertise a chunk it cannot safely serve. That is precisely the failure the invariant is built to prevent.

## What we can now say

We have a place to put verified bytes that is honest after a crash, that lets transfers resume, and that never serves data it cannot check. With content identity (Chapter 1) and durable storage (Chapter 2) established, we can turn to the question of how bytes get here in the first place: what exactly does Parcel ask a neighbour over the network?

---

[Next → Chapter 3 · Three questions for a neighbour](03-wire-protocol.md)
