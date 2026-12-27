# Source index

This index maps every file in the source snapshot to the chapter and section where it is explained, plus the key symbols to search for. Line counts refer to the snapshot described in the [Preface](00-preface.md) (`Cargo.toml`, `Cargo.lock`, 13 files in `src/`, 5,509 lines of Rust).

## Entry points

| File | Chapter | Symbols |
|---|---|---|
| `Cargo.toml`, `Cargo.lock` | [Preface](00-preface.md) | dependency pins (`tokio 1.55.0`, `libp2p 0.57.0`, `blake3 1.8.9`, `rusqlite 0.37.0`, `reqwest 0.12.28`, `axum 0.8.9`, `clap 4.5.58`, `tokio-util 0.7.16`, `proptest 1.11.0`, `tempfile 3.20.0`) |
| `src/lib.rs` (33) | [Preface](00-preface.md) | module list, `pub use error::{Error, Result}` |
| `src/main.rs` (22) | [Ch. 9](09-daemon-and-cli.md) | `main`, `tracing_subscriber` `EnvFilter` default `"parcel=info,warn"`, exit code 1 on error |
| `src/error.rs` (58) | [Ch. 9](09-daemon-and-cli.md) | `Error` (`#[from]` conversions from `ManifestError`, `StoreError`, `NetError`, `OriginError`), `Result` |

## Content and storage

| File | Chapter | Symbols |
|---|---|---|
| `src/content.rs` (508) | [Ch. 1](01-content-identity.md), [Ch. 8](08-download-driver.md), [Ch. 10](10-system-in-action.md) | `CHUNK_SIZE` (1 MiB), `MAX_ARTIFACT_SIZE` (64 GiB), `MAX_CHUNKS` (65,536), `MAGIC`, `HEADER_LEN`, `HASH_LEN`, `ArtifactId`, `Manifest::{encode, decode, id, chunk_count, chunk_range, verify_chunk, verify_file}`, `chunk_count_for`, `build_manifest`, `ManifestError`, failing placeholder unit tests |
| `src/store.rs` (795) | [Ch. 2](02-content-store.md), [Ch. 7](07-scheduling-policy.md), [Ch. 10](10-system-in-action.md) | on-disk layout, `ContentStore::{open, with_durability, publish_file, begin_partial, write_verified_chunk, read_chunk, finalize, export_to, create_job, set_job_status, list_jobs, add_stat, stats, present_chunks, is_complete}`, `Durability`, `ChunkOutcome`, `Stats::origin_saved`, `StoreError`, SQLite WAL + `synchronous=FULL` |

## Wire protocol and networking

| File | Chapter | Symbols |
|---|---|---|
| `src/protocol.rs` (162) | [Ch. 3](03-wire-protocol.md) | `PROTOCOL_NAME`, `MAX_REQUEST_SIZE` (64 KiB), `MAX_RESPONSE_SIZE` (4 MiB), `REQUEST_TIMEOUT` (30 s), `MAX_CONCURRENT_STREAMS` (16), `Request`, `Response`, `validate_chunk_map`, `chunk_size_ok`, `behaviour` |
| `src/net.rs` (973) | [Ch. 3](03-wire-protocol.md), [Ch. 4](04-swarm-loop.md), [Ch. 5](05-identity-and-trust.md), [Ch. 9](09-daemon-and-cli.md) | `MAX_UPLOADS` (8), `NetError`, `NetHandle`, `PeerInfo`, `NetCommand`, `OptionalMdns`, `ParcelBehaviour`, `NetConfig`, `LoadedResponse`, `ExpectedResponse`, `RrReply`, `PendingRequest`, `validate_response`, `NetNode::{start, handle, shutdown}`, `swarm_loop`, `handle_swarm_event`, `serve_request`, `handle_command` |

## Identity, configuration, and origin

| File | Chapter | Symbols |
|---|---|---|
| `src/config.rs` (240) | [Ch. 5](05-identity-and-trust.md), [Ch. 9](09-daemon-and-cli.md) | `Config`, `DEFAULT_LISTEN_PORT` (4070), `DEFAULT_DATA_DIR_NAME` (`.parcel`), `default_data_dir`, `default_socket_path`, `load_roster`, `write_roster`, `DataPaths::{identity_key, lock_file, load_or_create_keypair}`, `peer_id_from_addr`, `strip_peer_id`, `NameOrId::parse`, `DaemonLock` (`flock` + `OwnedFd`), `StoredRoster` |
| `src/origin.rs` (589) | [Ch. 6](06-origin.md) | `OriginClient::{new, resolve_name, fetch_manifest, fetch_range, publish, stats}`, `OriginError`, `OriginStats`, `OriginState`, `OriginCounters`, `parse_single_range`, `get_name`, `put_name`, `get_manifest`, `put_manifest`, `get_artifact`, `put_artifact`, `get_stats`, `serve_origin` |

## Scheduling and execution

| File | Chapter | Symbols |
|---|---|---|
| `src/scheduler.rs` (1052) | [Ch. 7](07-scheduling-policy.md), [Ch. 8](08-download-driver.md), [Ch. 10](10-system-in-action.md) | policy (lines 1–510): `PolicyConfig`, `Source`, `Assignment`, `FailureKind`, `Counters::origin_saved`, `PeerState`, `SchedulerPolicy::{new, seed_present, update_availability, on_disconnect, on_success, on_failure, tick, origin_deadline, peer_sources}`, four unit tests; driver (lines 511–973): `ProgressEvent`, `ChunkResult`, `run_download`, `process_result`, `refresh_peers`, `spawn_fetch`, `spawn_blocking_store` |

## Control plane

| File | Chapter | Symbols |
|---|---|---|
| `src/ipc.rs` (188) | [Ch. 9](09-daemon-and-cli.md) | `Request`, `Response`, `JobReport`, `StatsReport`, `IpcStream`, `codec` (4-byte length, 4 MiB max frame), `wrap`, `send`, `recv`, `connect`, `bind` (`0600`, stale removal), `call` |
| `src/daemon.rs` (513) | [Ch. 9](09-daemon-and-cli.md), [Ch. 10](10-system-in-action.md) | `Daemon`, `ActiveJob`, `run`, `resume_jobs`, `abort_jobs_async`, `serve_connection`, `handle_publish`, `handle_fetch`, `resolve`, `load_manifest`, `spawn_download` (broadcast dedup), `handle_stats`, `default_output_path` |
| `src/cli.rs` (376) | [Ch. 9](09-daemon-and-cli.md) | `Cli`, `CommonArgs`, `Command`, `Cli::config` precedence, `run`, `fetch` (100 ms progress throttle), `print_stats`, `human_bytes` |

## Cross-cutting threads

- **Verification chain:** `ArtifactId = BLAKE3(canonical manifest)` ([Ch. 1](01-content-identity.md)) → `verify_chunk` / `write_verified_chunk` ([Ch. 2](02-content-store.md), [Ch. 8](08-download-driver.md)) → `validate_response` ([Ch. 3](03-wire-protocol.md)) → `finalize` whole-file hash ([Ch. 2](02-content-store.md), [Ch. 10](10-system-in-action.md)).
- **Trust boundaries:** roster as the only access gate ([Ch. 5](05-identity-and-trust.md)); defensive `Range` checks and `no_gzip` ([Ch. 6](06-origin.md)); two-step manifest check before `ChunkMap` ([Ch. 8](08-download-driver.md)).
- **Blocking-I/O boundaries:** `spawn_blocking` in `net.rs` (inbound uploads), `daemon.rs` (publish import), `scheduler.rs` (verify/write, `begin_partial`, `finalize`); all `ContentStore` methods are synchronous.
- **Concurrency owners:** one `swarm_loop` task + mpsc/oneshot ([Ch. 4](04-swarm-loop.md)); one driver task + `JoinSet<ChunkResult>` + mpsc/broadcast ([Ch. 8](08-download-driver.md)); IPC accept loop + per-connection tasks + `broadcast` job dedup ([Ch. 9](09-daemon-and-cli.md)); `flock` per data directory ([Ch. 5](05-identity-and-trust.md)); SQLite single-writer mutex ([Ch. 2](02-content-store.md)).
- **Persistence:** `identity.key` (`0600`), `roster.json`, `daemon.lock`, `parcel.db` (WAL), `artifacts/complete`, `artifacts/partial`, `tmp`, and the hashed short control socket in `/tmp` or `XDG_RUNTIME_DIR`.
- **Error propagation:** module errors (`ManifestError`, `StoreError`, `NetError`, `OriginError`) → `crate::Error` → `Response::Error` over IPC → `anyhow::bail!` in the CLI.

## Known issues in this snapshot

- `src/content.rs`: placeholder expected artifact IDs in two unit tests and an inclusive `> MAX_ARTIFACT_SIZE` boundary check where the test expects `ArtifactTooLarge` ([Ch. 1](01-content-identity.md)).
- `src/scheduler.rs`: `on_success` never decrements `PeerState::in_flight`; `origin_deadline` reads `started_at.elapsed()` despite `tick(now)`; `spawn_fetch` double-verifies chunks ([Ch. 7](07-scheduling-policy.md), [Ch. 8](08-download-driver.md), [Ch. 10](10-system-in-action.md)).
- `src/scheduler.rs`: `NetError::Protocol(_)` (including `Busy`) maps to `FailureKind::NotFound`, deleting that chunk from the peer's claimed set ([Ch. 8](08-download-driver.md), [Ch. 10](10-system-in-action.md)).
- `src/protocol.rs` / `src/net.rs`: the doc comment says an empty `Response::Manifest` means "I do not know," while `serve_request` returns `Response::NotFound` ([Ch. 3](03-wire-protocol.md)).
- `src/scheduler.rs` / `src/daemon.rs`: `run_download` marks a job `"completed"` but never `"failed"`; `ProgressEvent::Failed` is emitted by `Daemon::spawn_download`, and failed jobs resume on restart ([Ch. 8](08-download-driver.md), [Ch. 9](09-daemon-and-cli.md), [Ch. 10](10-system-in-action.md)).
