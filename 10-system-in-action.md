# One gigabyte, five nodes, one dead peer

We have now walked through every layer of Parcel in isolation. This chapter puts them together in the scenario the project was built to satisfy, stated in `PROGRESS.md`:

> A 1 GB artifact seeded on one node reaches four other nodes — with one serving node killed mid-transfer — while the origin sends at most 2 GB total (60% less than five independent downloads), and every output file's hash matches.

This is a code-grounded walkthrough of what the implementation does at each step, not a claim that a benchmark harness (Slice 6 in `PROGRESS.md`) has already passed in this snapshot. Where the current code has known defects, we will say what they would do to the run rather than quietly assuming they are fixed.

## The cast

Five daemons — call them A, B, C, D, E — run on one trusted LAN with the reference origin (`parcel origin`). Each daemon has its own `<data_dir>/identity.key` (Chapter 5), so each has a stable `PeerId`, and each `roster.json` lists the other four `PeerId`s. The QUIC listener is on port 4070; mDNS discovers LAN peers and `identify` feeds their listen addresses into Kademlia. The artifact `model.safetensors` is 1 GiB, which at 1 MiB per chunk is exactly **1,024 chunks**. The canonical manifest holds 1,024 BLAKE3 hashes plus a header, and `ArtifactId` is the BLAKE3 hash of those manifest bytes (Chapter 1). The harness can set `--upload-delay-ms` to make "killed mid-transfer" deterministic (Chapter 4).

## Step 1 · A publishes

On A, `parcel publish ./model.safetensors --name llama-model` sends `Request::Publish` over A's Unix socket (Chapter 9). `handle_publish` calls `store.publish_file` on the blocking pool: it streams the file through a BLAKE3 hasher, writes the complete file under `complete/`, inserts the canonical manifest and the `llama-model → <id>` name binding into SQLite, and returns `(id, 1 GiB)` (Chapter 2).

Because A has an origin configured, `origin.publish` then uploads in order: `PUT /manifests/<id>`, `PUT /artifacts/<id>` streamed in 256 KiB pieces with `Content-Length`, and `PUT /names/llama-model` last (Chapter 6). The origin now holds one full copy, and no name points at incomplete bytes. Finally `net.announce(id)` publishes a Kademlia provider record from A.

## Step 2 · B starts cold

On B, `parcel fetch llama-model` sends `Request::Fetch`. `handle_fetch` parses the name, resolves it through the origin (authoritative) to `<id>`, and loads the manifest — from B's local store if present, otherwise verified from the origin or a peer (Chapter 9). `default_output_path` chooses `./llama-model`. `spawn_download` starts `run_download` and returns a `broadcast::Receiver` for progress; B's CLI receives `FetchStarted` with `total_bytes = 1 GiB` and `chunks_total = 1024`.

`run_download` creates a job row, seeds `present` from `present_chunks` (empty for a cold node), builds `SchedulerPolicy::new(manifest, seed_B, now)` with B's random Fisher–Yates chunk order, and announces B as a provider. Now follow one chunk, say the first one B's random order puts at the head of `tick`:

~~~~text
  B: tick(now) → Assignment { chunk k, Source::Peer(A) }
       └─ active_sources.insert((k, Peer(A))) → spawn_fetch
            └─ NetHandle::request_chunk(A, id, k)  [12 s timeout]
                 │  mpsc NetCommand → swarm_loop (B)
                 ▼
  A: swarm_loop Message::Request → try_acquire_owned() (8 permits)
       └─ spawn_blocking: serve_request → store.read_chunk(id, k)
            └─ LoadedResponse → inbound_rx → rr.send_response
                 ▼
  B: Response::Chunk → validate_response → oneshot → ChunkResult
       └─ spawn_blocking: verify_chunk(k) + write_verified_chunk(id, k)
            └─ SQLite durability barrier → ChunkOutcome::Stored
                 ▼
  B: process_result → policy.on_success → store.add_stat("peer_bytes")
       └─ ProgressEvent::Update → broadcast → IPC → CLI stderr
~~~~

*Figure 10.1 · One 1 MiB chunk's round trip across all chapters. No layer skips verification: identity, framing, chunk hash, and whole-file hash are checked at different points.*

During the first three seconds (`origin_grace`), B's policy will not use the origin at all. `refresh_peers` asks connected peers for their manifest (requiring `m == manifest`) and then their `ChunkMap`; A reports all 1,024 indices, so `tick` emits four `Source::Peer(A)` assignments — one full `pipeline_per_peer` window. Each completes through the path in Figure 10.1, and because B writes every verified chunk to its store immediately, B can already serve those chunks to C, D, and E before its own download finishes.

## Step 3 · The swarm takes over

C, D, and E start their fetches with their own random `seed` values (Chapter 8 uses `rand::random()`), so their Fisher–Yates permutations differ from B's. That is the point of the random rank: the four downloading nodes do not all chase the same rare chunk at the same moment, and each one accumulates a different subset early.

Three mechanisms then distribute the work:

- **Rarest-first ordering** (Chapter 7, step 3) pushes chunks with the fewest known holders first, so scarce pieces spread before they become bottlenecks.
- **Least-loaded peer choice** (step 4) uses `(in_flight, failures, successes, PeerId)`, spreading requests across A and the newly useful B, C, D, E instead of hammering A's eight upload permits. When all eight permits on A are busy, a ninth request gets `Response::Busy`, which `validate_response` turns into `NetError::Protocol("peer busy")`.
- **First-hand availability refresh** (Chapter 8) replaces Kademlia's expiry-prone provider hints with `ChunkMap` replies from connected peers, throttled to once per second with a 2 s per-peer cooldown and a two-step manifest check. Every 2 s each node re-announces itself as a provider as its chunk set grows.

The origin stays nearly idle because peers always get first refusal and the origin deadline is `started_at + origin_grace` plus a per-chunk BLAKE3-derived jitter (0–599 ms). Even when a chunk has no peer available, `pipeline_origin = 4` caps concurrent origin range requests, and `fetch_range` rejects a `200 OK` that ignores `Range` while still charging the drained bytes to `rejected_bytes` (Chapter 6).

Here the first known defect from Chapter 7 would surface. `on_success` does not decrement `PeerState::in_flight`; only `on_failure` and `on_disconnect` do. After four verified chunks from a given peer, that peer's in-flight count sticks at 4 and `tick` stops assigning it new work until a failure, timeout, or disconnect frees a slot. In this snapshot, a node that exhausts its early peer slots can fall back to the origin sooner than intended — the origin's `bytes_sent` would be higher than a fully tuned scheduler would produce, even though the 2 GB ceiling still leaves room.

## Step 4 · Kill B mid-transfer

Now `kill -9` B while it is both downloading and serving chunks to C, D, and E. Watch the failure propagate through the layers:

1. **On B's machine:** the kernel releases `daemon.lock`'s `flock` immediately (Chapter 5), so B's data directory can be reused; `identity.key`, `parcel.db`, and synced chunk files survive on disk. All of B's QUIC connections drop.
2. **On C, D, E:** the `swarm_loop` sees connections close and updates `connected`; `NetHandle::peers()` stops listing B. On the driver's next 1 s refresh, the `last_disconnects` diff pushes B to `disconnect_tx` (Chapter 8).
3. **Policy recovery:** `policy.on_disconnect(B)` finds every in-flight chunk assigned to B, feeds each through `on_failure(..., FailureKind::Disconnect, ...)`, and clears B's chunk map while keeping B's score history so a restart is not treated as a stranger (Chapter 7). Spawned `spawn_fetch` tasks targeting B observe `NetError::NotConnected` or `NetError::Closed` and classify them as `FailureKind::Disconnect` (Chapter 8).
4. **Timers as a safety net:** any chunk stuck on B that was not caught by `on_disconnect` is reaped by `peer_chunk_timeout` (12 s) on the next `tick`, or duplicated after `endgame_after` (8 s) to another peer or the origin. The `NotFound` misclassification of `Response::Busy` and the stuck `in_flight` counter add recovery noise, but neither deadlocks the system.
5. **Restart:** if B is relaunched, `Daemon::run` acquires the lock, loads the same `identity.key`, and `resume_jobs` restarts B's `"active"` job with its recorded output path. `run_download` seeds `present_chunks`, so B keeps its already-verified chunks and rejoins the swarm without re-fetching them from the origin (Chapters 2 and 9).

The resilience comes from combining a durable local store (every chunk synced before SQLite records it present), an explicit disconnect hook, bounded timeouts, and endgame duplication. No single component is relied on alone.

## Step 5 · Finalize and check the finish line

On each surviving downloader, `policy.is_complete()` becomes true after all 1,024 chunks are present. `run_download` drains remaining tasks so late in-flight chunks land, calls `tasks.abort_all()`, then `store.finalize(&id, &out)`: it verifies `is_complete`, re-hashes the entire assembled 1 GiB file against `manifest.file_hash` (returning `StoreError::Corruption` on mismatch), syncs and promotes `partial/` to `complete/`, and atomically writes the user's output file via a temp file and `rename` (Chapter 2). The job status becomes `"completed"` in SQLite, `ProgressEvent::Done` is broadcast, and the CLI prints the final savings report (Chapters 8 and 9).

The chain of identities closes the loop: `llama-model` resolves to `<id>`; `<id>` is the BLAKE3 hash of the canonical manifest; the manifest holds the `file_hash` of the whole 1 GiB file and the 1,024 chunk hashes that every `verify_chunk` checked. If all five output files hash to `manifest.file_hash`, all four finish-line conditions hold — with the origin's `/stats` `bytes_sent` (surfaced by `parcel stats` as "Origin sent") providing the independent measurement of the 2 GB ceiling.

| Finish-line requirement | Mechanisms | Caveat in this snapshot |
|---|---|---|
| 1 GiB reaches four nodes | Canonical manifest, swarming driver, `finalize` whole-file hash | Job status never set to `"failed"` on error |
| One serving node killed mid-transfer | `on_disconnect`, `peer_chunk_timeout`, `endgame_after`, durable store + `resume_jobs` | `Busy` → `NotFound` drops a chunk from that peer's map temporarily |
| Origin sends at most 2 GB | `origin_grace`, per-chunk jitter, `pipeline_origin`, peers-first `tick`, defensive `fetch_range` | `on_success` missing `in_flight` decrement can increase origin use |
| Every output hash matches | `verify_chunk`, `write_verified_chunk`, `finalize` whole-file check, `ArtifactId = hash(manifest)` | `origin_deadline` reads the real clock for jitter |

*Table 10.1 · How each requirement maps to the code, and what this version would show under test.*

## The through-line

Parcel's design is a series of narrow interfaces built on one rule: never trust bytes or peers you have not verified. Content identity (Chapter 1) makes bytes self-describing; the durable store (Chapter 2) makes verified bytes reusable and crash-safe; the wire protocol (Chapter 3) keeps requests small and shapes bounded; the single-owner swarm loop (Chapter 4) keeps concurrency deterministic; the roster (Chapter 5) is the only access gate; the defensive origin client (Chapter 6) survives imperfect HTTP servers; the pure policy (Chapter 7) makes scheduling testable; the async driver (Chapter 8) turns decisions into verified chunks; and the Unix socket, daemon, and CLI (Chapters 9) let short-lived commands drive a long-lived process.

To go deeper, start at `src/lib.rs` for the module map, then follow the call chain of one `parcel fetch` from `src/cli.rs` to `run_download` in `src/scheduler.rs`; the source index in `source-index.md` maps every file and symbol back to its chapter.

---

[Next → Source index](source-index.md)
