# Turning decisions into bytes

`SchedulerPolicy::tick` is a pure function: hand it a clock and peer availability, get back a `Vec<Assignment>`. It cannot fetch anything, touch SQLite, or wake a task. That discipline pays off in `run_download` and its helpers in `src/scheduler.rs`, where the decisions meet sockets, disk, and timeouts.

This chapter follows the async driver that owns the policy. We will see how it spawns one task per `(chunk, source)`, why its duplicate guard is keyed on the *pair* rather than the chunk, how first-hand peer availability arrives over channels while the policy stays on one task, and how a CLI can disconnect mid-download without stopping the seeding. Along the way we will account for every byte that reaches `ProgressEvent` and the stats table.

## Ownership: three tasks, three responsibilities

Keep the ownership boundaries from earlier chapters in mind:

~~~~text
  driver task (run_download)
    owns SchedulerPolicy, JoinSet<ChunkResult>, active_sources
    │  net.request_chunk / net.announce / net.peers   (NetHandle commands)
    ▼
  swarm_loop task  (Chapter 4)  ──► QUIC peers / origin HTTP
    │  spawn_blocking for inbound store reads
    ▼
  blocking thread pool ──► ContentStore (SQLite + chunk files, Chapter 2)

  spawned chunk-fetch tasks (one per (chunk, source))
    │  verify_chunk + write_verified_chunk via spawn_blocking
    ▼
  ChunkResult ──► JoinSet ──► driver's process_result
~~~~

*Figure 8.1 · The policy never leaves the driver task; network I/O goes through `NetHandle`; disk I/O always goes through `spawn_blocking`.*

The driver is a single Tokio task spawned by the daemon (Chapter 9). Its local state includes `tasks: JoinSet<ChunkResult>` (all active chunk fetches), `active_sources: HashSet<(u32, Source)>` (the duplicate guard), `avail_tx/avail_rx` for peer chunk-map updates (capacity 64), and `disconnect_tx/disconnect_rx` for detected disconnects (capacity 64). No other task holds `&mut SchedulerPolicy`.

## Starting a download

Read the first lines of `run_download`. Before the loop begins it does four things:

1. `store.create_job(&id, name.as_deref(), &output)?` — records the job in SQLite (Chapter 2) so `parcel stats` and restart recovery can see it.
2. `spawn_blocking_store(&store, |s| s.present_chunks(&id))` — asks the store which chunks are already verified, on the blocking pool.
3. `spawn_blocking(move || s.begin_partial(&m))` — prepares the partial file layout and returns the `ArtifactId` it belongs to; if that does not equal `id`, the download bails with `"manifest ID mismatch in store"`.
4. `SchedulerPolicy::new(manifest.clone(), seed, now)` followed by `policy.seed_present(present)`, then `ProgressEvent::Started`.

`spawn_blocking_store` is a small helper that clones `ContentStore` and runs a closure on `tokio::task::spawn_blocking`, mapping a join error into `std::io::Error::other`. Every store call in the driver follows this pattern because `rusqlite` and positional file I/O are synchronous.

The `seed` passed to `run_download` is what gives this node its own random chunk order (Chapter 7), decorrelating it from the other four nodes watching the same artifact.

## One iteration of the driver loop

Each iteration begins with `let now = Instant::now();` and breaks out as soon as `policy.is_complete()`. Then four phases run before the loop waits:

**Phase 1 — refresh availability and detect disconnects, once per second.** If `now >= last_refresh + availability_refresh` (default 1 s), the driver calls `net.peers().await`, keeps the `connected` entries whose `peer_id` parses, and compares the current set against `last_disconnects`. Any peer that disappeared is pushed to `disconnect_tx.try_send(...)`; then `last_disconnects` is replaced with the current set. Next it calls `refresh_peers(...)`, and on the very first refresh it calls `net.announce(id)` once so Kademlia learns this node is a provider.

**Phase 2 — execute this tick's assignments.** For each `a` in `policy.tick(now, &cfg)`:

~~~~rust
if !active_sources.insert((a.chunk, a.source)) {
    continue;
}
spawn_fetch(&mut tasks, store.clone(), net.clone(), origin.clone(),
            manifest.clone(), a.chunk, a.source, &cfg);
~~~~

Why is the guard `(a.chunk, a.source)` and not just `a.chunk`? Endgame (Chapter 7, step 6) deliberately assigns the *same chunk* to a second source while the first is still in flight. Keying on the pair allows both to run concurrently while preventing two identical fetches of chunk 7 from peer P.

**Phase 3 — periodic re-announce.** Every 2 seconds `net.announce(id)` is called again. Provider records expire, and as this node accumulates chunks it becomes a more useful source for others; re-announcing keeps its Kademlia record fresh.

**Phase 4 — wait for something to happen.** A 100 ms `next_tick` future is pinned and the driver enters `tokio::select!`:

| Branch | Effect |
|---|---|
| `tasks.join_next()` | Remove `(result.chunk, result.source)` from `active_sources`; call `process_result(...).await?` |
| `avail_rx.recv()` | `policy.update_availability(peer, &chunks, Instant::now())` |
| `disconnect_rx.recv()` | `policy.on_disconnect(peer, Instant::now(), &cfg)` |
| `&mut next_tick` | Nothing; loop around so `tick` re-evaluates timeouts and assignments |

*Table 8.1 · The driver's `select!` wakes on a chunk completion immediately, without waiting for the 100 ms tick.*

> **Common misconception · "The 100 ms tick limits us to 10 chunks per second"**
>
> It does not. The 100 ms timer only decides how often the *policy* re-evaluates its state; `tick` emits as many assignments as pipeline slots allow (4 per peer, 4 to origin), and each one spawns an independent task. A chunk completion wakes `tasks.join_next()` immediately, so throughput is bounded by the pipeline caps, network latency, and disk speed — not by the tick interval.

## Where availability comes from

`refresh_peers` exists because Kademlia provider records are weak evidence (Chapter 5). A peer that advertised an artifact an hour ago may have since downloaded more chunks, lost some, or died. The driver therefore asks *connected* peers directly, on a ~2 s per-peer cooldown (`now < p.last_seen + Duration::from_secs(2)` skips recently refreshed peers).

Each query is spawned as its own task and performs a two-step check with two 3-second timeouts:

~~~~rust
let Ok(Ok(m)) =
    tokio::time::timeout(Duration::from_secs(3), net.request_manifest(peer, id)).await
else { return; };
if m != manifest { return; }
if let Ok(Ok(indices)) = tokio::time::timeout(
    Duration::from_secs(3),
    net.request_chunk_map(peer, id, chunk_count),
).await {
    let _ = tx.send((peer, indices)).await;
}
~~~~

First get the peer's manifest and require it to equal ours — the same two-step verification introduced in Chapter 1. Only then ask for its `ChunkMap` (Chapter 3). A peer serving a different version of the name is ignored; its chunk bitmap would not describe our artifact anyway. Results arrive on `avail_rx` and feed `policy.update_availability`, which replaces that peer's claimed chunk set wholesale. No shared lock is needed: the spawned task sends a message, and the driver is the sole mutator of the policy.

## One chunk fetch, start to `ChunkResult`

`spawn_fetch` spawns one task per assignment and wraps it in `tokio::time::timeout` with `cfg.peer_chunk_timeout` (12 s) for a peer or `cfg.origin_chunk_timeout` (20 s) for the origin. The task produces a `ChunkResult { chunk, source, received_bytes, outcome }` where `outcome` is `Result<ChunkOutcome, FailureKind>`.

**Peer branch.** Call `net.request_chunk(peer, manifest.id(), chunk)` (Chapter 4's command/reply path through `NetHandle`). A `tokio::time::timeout` that elapses becomes `FailureKind::Timeout` with `received_bytes = 0`. Other `NetError`s are classified as follows:

| `NetError` | `FailureKind` | Policy effect |
|---|---|---|
| `Timeout` | `Timeout` | Reap in-flight; penalize source; chunk becomes missing |
| `NotConnected(_)` or `Closed` | `Disconnect` | Same, plus `on_disconnect` clears peer map |
| `Protocol(_)` (incl. `Busy`) | `NotFound` | Reap in-flight; remove chunk from that peer's claimed set |
| anything else | `Other` | Reap in-flight and retry |

*Table 8.2 · Error classification in `spawn_fetch`. The `Protocol(_)` row is the source of the `Busy` misclassification noted in Chapter 7.*

Notice that `NetError::Protocol` covers both a genuine protocol violation and the perfectly healthy `NetError::Protocol("peer busy")` produced by `validate_response` for `Response::Busy` (Chapter 4). Both land on `NotFound`, so an overloaded peer can have that chunk deleted from its advertised availability until `refresh_peers` hears from it again.

**Origin branch.** If `origin` is `None`, return `FailureKind::Other`. Otherwise compute `(start, len) = manifest.chunk_range(chunk)` and call `origin.fetch_range(&manifest.id(), start, len, |n| received += n as u64)` (Chapter 6). The callback captures *every* byte received, including a drained `200 OK`, into `received_bytes`. `OriginError::IgnoredRange` maps to `FailureKind::BadData` — which sends the drained bytes to `rejected_bytes` in `process_result` — while other origin errors map to `FailureKind::Other`.

**Shared verification and storage.** Both branches converge on the same blocking closure:

~~~~rust
let stored = tokio::task::spawn_blocking(move || {
    m.verify_chunk(chunk, &bytes)?;
    s.write_verified_chunk(&m.id(), chunk, &bytes)
}).await;
match stored {
    Ok(Ok(outcome)) => Ok(outcome),
    Ok(Err(_)) => Err(FailureKind::BadData),
    _ => Err(FailureKind::Other),
}
~~~~

`verify_chunk` checks the byte slice against the chunk hash in the manifest (Chapter 1); `write_verified_chunk` re-verifies and writes the chunk with positional I/O and a SQLite durability barrier (Chapter 2). A hash mismatch or a store error becomes `FailureKind::BadData`, which is what triggers the peer ban in `on_failure`. The double verification is redundant but harmless: it puts hashing on the blocking thread in both cases and keeps `write_verified_chunk` safe as a standalone method.

## Accounting for every byte

`process_result` turns a `ChunkResult` into policy updates, SQLite stats, and a progress event. It looks up the chunk's expected length from `manifest.chunk_range(chunk)` and branches on `outcome`:

- **`Ok(ChunkOutcome::Stored)`** → `(useful = len, duplicate = 0)`: `policy.on_success(chunk, source, useful, Instant::now())` credits `useful_peer_bytes` or `useful_origin_bytes`, and `store.add_stat("peer_bytes" | "origin_bytes", useful)` persists it.
- **`Ok(ChunkOutcome::Duplicate)`** → `(useful = 0, duplicate = len)`: `on_success` credits `duplicate_bytes`, and `store.add_stat("duplicate_bytes", len)` persists it. This is the endgame duplicate landing after another source already stored the chunk.
- **`Err(FailureKind::BadData)`** → `policy.on_failure(...)` plus `policy.counters.rejected_bytes += received_bytes` and `store.add_stat("rejected_bytes", received_bytes)`, with a warning log. An origin that ignored `Range` shows up here with its whole drained body charged to `rejected_bytes`.
- **`Err(other)`** → `policy.on_failure(...)` and a debug log; no byte counters are changed.

Every successful path sends `ProgressEvent::Update` (ignoring send errors) carrying `chunks_done`, `chunks_total`, the four byte counters, `peer_sources` (distinct peers with at least one verified chunk), and `origin_saved`. The `ProgressEvent` enum also defines `Started`, `Done`, and `Failed`.

## Seeding, finalizing, and survival

Two properties make the daemon more durable than a single CLI invocation:

**Seeding starts before the download finishes.** Every verified chunk is written into `ContentStore` immediately, so this node can serve chunks to other peers while its own download is still running. That is how a five-node swarm reaches "origin sends at most 2 GB": after the first few chunks land, nodes trade with one another rather than going back to HTTP.

**The driver is owned by the daemon, not the CLI.** `handle_fetch` in `src/daemon.rs` (Chapter 9) spawns `run_download` and hands out a receiver for `ProgressEvent`. If the user's terminal closes, the receiver is dropped, `let _ = progress.send(...)` simply returns an error that is ignored, and the download keeps running to completion.

When `policy.is_complete()` becomes true, the loop exits and the driver drains all remaining tasks with `while let Some(res) = tasks.join_next().await`, letting late in-flight chunks land their verified bytes, then calls `tasks.abort_all()`. It finalizes the export file via `spawn_blocking_store(&s, move |s| s.finalize(&id, &out))`, sets the job status to `"completed"` in SQLite, and sends `ProgressEvent::Done` with the final counters.

Two honest gaps belong here. First, if `run_download` returns an error before completion, the job status is never set to `"failed"` — on restart, `resume_jobs` (Chapter 9) will pick it up again. Second, `run_download` itself never emits `ProgressEvent::Failed`; that event is sent by `Daemon::spawn_download` (Chapter 9) when `run_download` returns `Err`, so the CLI does see a failure even though SQLite's job status does not change.

## What we can now say

We can follow a chunk from `Assignment` through `spawn_fetch`, `NetHandle` or `OriginClient`, `verify_chunk`, `write_verified_chunk`, `process_result`, and `ProgressEvent::Update`, and explain why the policy stays on one task while the work fans out.

There is one layer left around the transfer engine: the Unix-socket IPC, the daemon that owns the store, lock, and download tasks, and the `clap` CLI that ties it all together. Chapter 9 opens that boundary.

---

[Next → Chapter 9 · A conversation through a socket](09-daemon-and-cli.md)
