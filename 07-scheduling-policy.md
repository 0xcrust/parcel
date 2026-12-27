# Deciding who fetches what

Once a daemon knows a manifest, it has a list of 1,024 chunk indices and no idea which machine can supply which one. It could ask the origin for everything and finish quickly, but the acceptance scenario caps origin traffic at 2 GB for a 1 GiB artifact — roughly two copies, not five. Or it could wait politely for peers and save origin bytes, but stall when discovery is slow or a peer dies.

`SchedulerPolicy` in `src/scheduler.rs` is Parcel's answer to that tension. It is deliberately **pure**: `tick(&mut self, now: Instant, cfg: &PolicyConfig) -> Vec<Assignment>` takes an explicit clock and known peer availability, mutates only in-memory bookkeeping, and returns a list of "fetch chunk X from source Y" decisions. No sockets, no disk, no idle waiting inside the policy. That is why its timeout, disconnect, bad-data, late-reply, and origin-deadline rules can be tested with four short unit tests and explicit `Instant` values.

This chapter derives those rules. We will build a concrete five-node scenario, watch the ordering and source selection evolve, and end with an honest look at two defects in this snapshot that the unit tests do not catch.

## A state machine with no I/O

Read the struct definition in `src/scheduler.rs`. Everything the policy needs lives in fields of `SchedulerPolicy`:

- `manifest` — the immutable list of chunk hashes and lengths (Chapter 1).
- `present: HashSet<u32>` — chunks already verified and stored locally.
- `in_flight: HashMap<u32, InFlight>` — each chunk currently requested, with its `Source` and `started_at`.
- `peers: HashMap<PeerId, PeerState>` — for each peer, the chunk indices it claims to hold, its `in_flight` count, score history, and ban state.
- `random_order: Vec<u32>` and `rank_of: Vec<usize>` — a per-node random permutation of chunk indices, and its inverse.
- `origin_deadlines: HashMap<u32, Instant>` — the earliest time each chunk may be fetched from the origin.
- `started_at: Instant`, `rng: StdRng`, `counters: Counters`.

`SchedulerPolicy::new(manifest, seed, now)` takes a `seed` and runs a Fisher–Yates shuffle on `(0..manifest.chunk_count())` with `StdRng::seed_from_u64(seed)`. Why shuffle at all? Suppose five nodes all begin downloading `llama-model` at once and all start with chunk 0. Every node wants the same first chunk, and until somebody gets it from the origin, nobody has anything new to trade. Giving each node a different random chunk order means they accumulate *different* pieces early, so the moment they connect they can swap chunks instead of all knocking on the same door. `rank_of[chunk]` is just the inverse lookup — "where does this chunk sit in my personal order?" — used as a tie-breaker in sorting.

For a resumed download, `seed_present(chunks)` inserts chunks the store already verified (Chapter 2) into `present`, so a restart does not re-fetch 900 finished chunks. `is_complete()` is simply `present.len() == manifest.chunk_count()`.

Every tunable lives in `PolicyConfig` with explicit defaults, so a benchmark or acceptance harness can change one knob without touching the algorithm:

| Field | Default | Meaning |
|---|---|---|
| `pipeline_per_peer` | `4` | In-flight requests allowed per peer |
| `pipeline_origin` | `4` | In-flight HTTP range requests to origin |
| `origin_grace` | `3 s` | Prefer peers for at least this long |
| `origin_jitter` | `600 ms` | Per-chunk random spread on the origin deadline |
| `endgame_after` | `8 s` | Duplicate a stuck chunk to a second source |
| `peer_chunk_timeout` | `12 s` | Reap a stalled peer request |
| `origin_chunk_timeout` | `20 s` | Reap a stalled origin request |
| `availability_refresh` | `1 s` | How often the driver refreshes peer chunk maps |
| `max_bad_chunks` | `1` | Bad chunks before a temporary peer ban |
| `ban_duration` | `60 s` | How long the ban lasts |
| `origin_retry_delay` | `2 s` | Backoff after an origin failure |

*Table 7.1 · `PolicyConfig::default()`. The origin grace, jitter, and endgame timer are what keep five nodes from acting in lockstep or hammering the origin.*

## Six steps of `tick`

Take one iteration of `tick(now, &cfg)` in the order the code executes it. Picture five nodes that just started a 1,024-chunk download and have discovered one another over mDNS.

**Step 1 — reap timeouts.** Scan `in_flight` for entries where `now >= started_at + limit`, using `peer_chunk_timeout` for `Source::Peer` and `origin_chunk_timeout` for `Source::Origin`, and call `on_failure(chunk, source, FailureKind::Timeout, now, cfg)` for each. A chunk whose request hung is released back into the missing set and its source is penalized.

**Step 2 — unban expired peers.** For every `PeerState` with `banned_until <= now`, clear `banned_until` and reset `bad_chunks = 0`. A peer that misbehaved once gets a cool-down, not a permanent exile.

**Step 3 — order missing chunks by `(holders, rank)`.** Build `missing` from all indices `0..chunk_count` that are neither `present` nor `in_flight`, then sort by a key of two parts:

~~~~rust
let holders = self
    .peers
    .values()
    .filter(|p| p.usable(now) && p.chunks.contains(&c))
    .count();
(holders, self.rank_of[c as usize])
~~~~

Rarest-first. If chunk 7 is held by only one usable peer and chunk 3 by four, chunk 7 is scheduled first — it is the hardest chunk to get later, so spend a slot on it while its holder is reachable. When two chunks have the same number of holders, the per-node random rank breaks the tie, so two nodes with similar peer lists still diverge.

**Step 4 — prefer a peer with a free slot.** For each chunk in that order, find the usable peer whose `chunks` contains the chunk and whose `in_flight < pipeline_per_peer`, choosing the minimum by:

~~~~rust
.min_by_key(|(id, p)| (p.in_flight, p.failures, p.successes, *id))
~~~~

Read that tuple as plain English, not as a formula: pick the *least loaded* peer; break ties by *fewest failures*; then by *fewest successes*, which deliberately spreads work around rather than piling everything onto the fastest proven peer; finally by `PeerId` for determinism. Increment that peer's `in_flight`, insert an `InFlight` record, and push `Assignment { chunk, source: Source::Peer(peer) }`. Because pipelining allows up to four requests per peer, round-trip time does not cap throughput, and a genuinely faster peer naturally earns more work because its slots free sooner.

**Step 5 — origin fallback, only after the deadline.** If no peer can take the chunk right now, the origin is *still* not called automatically. It requires both `origin_slots > 0` (where `origin_slots = pipeline_origin - origin_in_flight`) and `now >= self.origin_deadline(chunk, cfg)`. Otherwise the loop simply does not assign this chunk yet.

**Step 6 — endgame duplication.** Scan `in_flight` for assignments older than `endgame_after` (8 s). A chunk stuck on the origin can be retried from a peer with a free slot; a chunk stuck on a peer can be retried from the origin if `origin_slots > 0` and its origin deadline has passed. Push a second `Assignment` for that chunk. This is the "endgame" trick from BitTorrent: a single slow or dying source should not hold the whole artifact hostage. When the first copy lands, the second becomes a verified-but-duplicate chunk, counted separately (see below).

Figure 7.1 summarizes the decision for one chunk:

~~~~text
  chunk missing & not in flight
        │
        ▼  sort missing by (usable holder count, random rank)
  usable peer holding chunk with in_flight < 4?
        ├─ yes ──► least-loaded peer (in_flight, failures, successes, id)
        │           └─► Assignment { chunk, Source::Peer(peer) }
        └─ no
             └─ origin_slots > 0 AND now >= origin_deadline(chunk)?
                  ├─ yes ──► Assignment { chunk, Source::Origin }
                  └─ no  ──► wait for next tick
  (also: any in-flight chunk older than 8 s → endgame second source)
~~~~

*Figure 7.1 · One pass of `SchedulerPolicy::tick`. Peers always get first refusal; the origin is a paced backstop.*

## The origin deadline and why it has jitter

`origin_deadline(chunk, cfg)` computes a stable per-chunk time once and caches it in `origin_deadlines`:

~~~~rust
let mut h = blake3::Hasher::new();
h.update(&self.started_at.elapsed().as_nanos().to_le_bytes());
h.update(&chunk.to_le_bytes());
let jitter = u64::from_le_bytes(h.finalize().as_bytes()[..8].try_into().unwrap())
    % cfg.origin_jitter.as_millis().max(1) as u64;
self.started_at + cfg.origin_grace + Duration::from_millis(jitter)
~~~~

The base is `started_at + origin_grace` (3 s), plus a deterministic 0–599 ms offset derived from hashing the chunk index with the process's start-time nanoseconds. Two effects follow. First, during the first three seconds the policy will not touch the origin at all, giving mDNS and `identify` time to populate peer lists. Second, because each node started at a different instant, their jitter values differ, so five nodes do not all fire their first four origin range requests in the same millisecond. Once a chunk's origin deadline exists, it is reused; `on_failure` for `Source::Origin` pushes it forward by `origin_retry_delay` (2 s) after a failed fetch.

Watch this timeline for a node with no peers at all (it is exactly what the unit test `origin_used_after_grace_when_no_peers` asserts):

| Time since start | `tick` result |
|---|---|
| `t = 0` | empty |
| `t = 500 ms` | empty (still inside `origin_grace`) |
| `t = 3 s + jitter` | 4 `Source::Origin` assignments (`pipeline_origin`) |
| `t = 3 s + jitter + 100 ms` | empty (4 origin requests in flight; slots full) |

*Table 7.2 · Origin assignments appear only after the grace period and are capped by `pipeline_origin`.*

## How failures, bans, and successes update the state

The policy's other methods are the feedback loop that turns network outcomes into new decisions.

`on_success(chunk, source, useful_bytes, now)` removes the `in_flight` entry *if its source matches*, increments `state.successes` for a peer source, and inserts the chunk into `present`. Only if the chunk was *newly* present does it credit `useful_peer_bytes` or `useful_origin_bytes`; if another source already supplied the chunk (an endgame duplicate), it credits `duplicate_bytes` instead. That distinction is what makes `origin_saved` honest.

`on_failure(chunk, source, kind, now, cfg)` first guards against a late failure for a chunk already reassigned to a different source: if `in_flight[chunk].source != source`, it returns immediately without disturbing the new assignment. Otherwise it removes the entry and applies the penalty:

- **Peer:** decrement `state.in_flight`, increment `failures`; `FailureKind::BadData` increments `bad_chunks` and triggers `banned_until = now + ban_duration` once `bad_chunks >= max_bad_chunks` (default: one bad chunk earns a 60 s ban); `FailureKind::NotFound` removes that chunk index from the peer's claimed set.
- **Origin:** push that chunk's `origin_deadline` to `now + origin_retry_delay`.

`on_disconnect(peer, now, cfg)` collects every in-flight chunk assigned to that peer, feeds each through `on_failure(..., FailureKind::Disconnect, ...)`, and clears the peer's `chunks` map while keeping its score history so a reconnecting peer is not treated as brand new. `update_availability(peer, chunks, now)` replaces a peer's map wholesale with first-hand evidence from a `ChunkMap` response, dropping any indices outside the manifest's range.

Step 1 of `tick` calls `on_failure` with `FailureKind::Timeout`, which goes through exactly the same peer/origin penalty path as an explicit driver failure. One code path, four triggers: timeout, disconnect, bad data, or explicit failure.

## The four tests that pin the policy down

Because `tick` takes an explicit `now` and `new` takes a fixed `seed`, the tests in `src/scheduler.rs` need neither a network nor a disk:

1. `peer_first_when_complete_peer_present` — one peer holds all 8 chunks, two hold none. After 1 s, `tick` returns exactly `pipeline_per_peer` (4) assignments, all `Source::Peer`, none from the origin.
2. `origin_used_after_grace_when_no_peers` — with no peers, `tick` at 500 ms is empty; at `origin_grace + 1 s` it returns 4 `Source::Origin` assignments.
3. `bad_data_bans_peer_and_chunk_is_reassigned` — with two peers holding all chunks, one `FailureKind::BadData` sets `banned_until`, the next `tick` assigns nothing to the banned peer, and after `ban_duration` the peer is usable again.
4. `timeout_returns_chunk_to_missing_set` — two chunks assigned to a peer are back in flight (reassigned) after `peer_chunk_timeout + 1 s`.

Those four tests cover the intended decision rules. They also help locate the defects we are about to discuss: none of them completes four successful requests from the same peer, and none of them inspects the clock inside `origin_deadline`.

## What the counters measure

`Counters` has four `u64` fields: `useful_peer_bytes`, `useful_origin_bytes`, `rejected_bytes`, and `duplicate_bytes`. Only useful bytes contribute to the origin-savings figure:

~~~~rust
pub fn origin_saved(&self, total_len: u64) -> f64 {
    if total_len == 0 { return 0.0; }
    (1.0 - self.useful_origin_bytes as f64 / total_len as f64).clamp(0.0, 1.0)
}
~~~~

Rejected bytes (from bad chunks) and duplicate bytes (from endgame) are tracked separately so that wasted traffic is visible in `parcel stats` without ever making `origin_saved` go negative or pretending wasted bytes were useful. The origin's own `OriginStats::bytes_sent` (Chapter 6) is a second, independent measurement of the 2 GB acceptance ceiling — one measured at the source, one at the sink.

> **Honest notes · Three defects in this snapshot**
>
> Textbook explanations should not flatter code. Three issues are present in this version of `src/scheduler.rs`:
>
> 1. **`on_success` never decrements `state.in_flight`.** `tick` increments it in step 4, and `on_failure` decrements it in `saturating_sub(1)`, but the success path has no decrement. After `pipeline_per_peer` (4) verified chunks from the same peer, that peer's in-flight count stays at 4 and step 4 will not give it more work until a failure or disconnect frees a slot. Faster peers lose their natural advantage instead of gaining more.
> 2. **`origin_deadline` reads the real clock.** Despite `tick(now)` taking an explicit `Instant`, `origin_deadline` calls `self.started_at.elapsed()` to seed the jitter hash and bases the deadline on `started_at` rather than `now`. Under a simulated future `now`, the jitter still depends on real elapsed wall time, so the policy is not perfectly pure in that one method.
> 3. **`Busy` is misclassified downstream.** In `spawn_fetch` (Chapter 8), `NetError::Protocol(_)` — which includes `Response::Busy` from Chapter 4 — maps to `FailureKind::NotFound`, whose handler in `on_failure` deletes the chunk from that peer's claimed set. A peer that was merely overloaded briefly loses its advertised availability for that chunk until the next `refresh_peers`.
>
> None of these prevents the happy path from working; all three are worth knowing when reading the acceptance results in Chapter 10.

## What we can now say

We can trace every assignment `tick` emits, name the tie-breakers that keep five nodes from locking step, explain why the origin is paced by grace, jitter, and pipeline caps, and account for every byte in `Counters`.

A list of `Assignment`s is still just a decision. Chapter 8 opens the async driver that executes them: `run_download`, `JoinSet`, `spawn_fetch`, `refresh_peers`, and the progress events a CLI can watch while seeding continues even if that CLI disconnects.

---

[Next → Chapter 8 · Turning decisions into bytes](08-download-driver.md)
