# A conversation through a socket

Everything that must outlive a terminal window lives in the daemon: the content store, the libp2p swarm, the optional origin client, and every download job. The `parcel` CLI is deliberately thin — it parses arguments, sends a request over a local Unix domain socket, and renders the replies. If you hit Ctrl-C during `parcel fetch`, the CLI exits, but the daemon keeps seeding and downloading.

This chapter crosses that last boundary. We will derive the IPC framing, trace daemon startup and shutdown, watch one `fetch` request turn into a stream of progress events, and explain how two `parcel fetch` commands for the same artifact share a single download. We will also note a subtle difference between the `peer_sources` number in `parcel fetch` and the one in `parcel stats`.

## Why a Unix socket, not HTTP or stdin

Picture the alternative designs before reading `src/ipc.rs`. A control API over HTTP would need a TCP port, a firewall decision, and some form of authentication so that other machines on the network cannot shut down your daemon or read its store. Passing commands through stdin would tie the daemon's lifetime to the CLI process that started it.

A Unix domain socket solves both. It is reachable only from the local machine, permissions are set to `0600` (current user only), no port is exposed, and there is no authentication protocol to invent. Because `DaemonLock` (Chapter 5) guarantees only one daemon owns a data directory, `ipc::bind` can safely remove a stale socket file left behind after `kill -9` before binding again.

~~~~text
  parcel publish / fetch / peers / stats / shutdown
        │  one JSON request + length prefix
        ▼  Unix socket (0600)
  daemon::serve_connection
        ├── handle_publish ──► ContentStore + OriginClient + NetNode::announce
        ├── handle_fetch   ──► spawn_download (run_download) ──► ProgressEvent stream
        ├── net.peers()    ──► NetHandle
        ├── handle_stats   ──► ContentStore + OriginClient::stats + NetHandle
        └── shutdown       ──► watch::Sender<bool>
~~~~

*Figure 9.1 · The CLI owns no state. Every command is a request over the local socket; artifact bytes never travel over it.*

## Framing one message

Each IPC message is one JSON object prefixed by a 4-byte big-endian length, using `tokio_util::codec::LengthDelimitedCodec` wrapped in a `Framed<UnixStream, ...>` (`IpcStream`). `max_frame_length` is set to 4 MiB — far above any control message such as a `PeerInfo` list or a progress event, while bounding memory if a broken client sends a nonsense length. `ipc::send` serializes with `serde_json::to_vec`, and `ipc::recv` returns `Ok(None)` on a clean EOF.

`Request` is tagged by `"op"` (`publish`, `fetch`, `peers`, `stats`, `shutdown`) and `Response` by `"kind"` (`published`, `fetch_started`, `progress`, `peers`, `stats`, `ok`, `error`). Most commands are one request, one response. `fetch` is the exception:

| CLI command | IPC `Request` | `Response` stream |
|---|---|---|
| `publish <path> --name <name>` | `Publish { path, name }` | `Published { id, name, bytes }` or `Error` |
| `fetch <name-or-id> [--output <p>]` | `Fetch { name_or_id, output }` | `FetchStarted`, then `Progress(Update)*`, ending in `Progress(Done)` or `Progress(Failed)` (or `Error`) |
| `peers` | `Peers` | `Peers(Vec<PeerInfo>)` or `Error` |
| `stats [name-or-id]` | `Stats { name_or_id }` | `Stats(StatsReport)` or `Error` |
| `shutdown` | `Shutdown` | `Ok`, then daemon shuts down |

*Table 9.1 · One request, many responses for `fetch` so the CLI can render live progress without polling.*

`ipc::call` is the convenience helper for the one-shot operations: connect, send, receive one `Response`, or bail on EOF with `"daemon closed the connection without a response"`. A failure to connect produces the helpful hint `"connecting to daemon socket ... (is `parcel daemon` running?)"`.

## From flags to `Config`

Every command parses `Cli` with `clap` and builds a `Config` in `Cli::config`, with explicit precedence: **command-line flag > environment variable > default**.

- `data_dir`: `--data-dir` > `PARCEL_DATA_DIR` > `~/.parcel` (or `.` if home is unknown).
- `origin_url`: `--origin` > `PARCEL_ORIGIN` > `None`.
- `socket_path`: `--socket` > `Config::default_socket_path(&data_dir)`.
- `listen_port`: `--listen-port` > `DEFAULT_LISTEN_PORT` (`4070`).
- `kad_server`: true if `--kad-server`, or any `--bootstrap` address was given, or `PARCEL_KAD_SERVER` is set.
- `enable_mdns`: `!--no-mdns`; `upload_delay_ms`: `--upload-delay-ms` (default 0); `bootstrap`: parsed repeatable `Multiaddr`s.

`default_socket_path` deserves a moment. Unix socket paths are limited to roughly 104 bytes on macOS and Linux, and test data directories can be much longer than that. It hashes `data_dir` with BLAKE3, takes the first 8 bytes as hex, and builds `parcel-<short>.sock` under `XDG_RUNTIME_DIR` or `std::env::temp_dir()`. Two daemons with different data directories get different socket names; the path stays short regardless of how deep the data directory is.

Two commands do not use IPC at all: `Command::Daemon` calls `daemon::run(cfg)`, and `Command::Origin` calls `origin::serve_origin(root, addr)` directly in that process with defaults `--root origin-data` and `--addr 127.0.0.1:8080`.

## The daemon's lifetime

Read `daemon::run` from top to bottom; it is the composition root that ties every earlier chapter together:

1. `DaemonLock::acquire(&cfg.data_dir.join("daemon.lock"))` — refuse a second daemon on this data directory (Chapter 5).
2. `DataPaths::load_or_create_keypair` → persistent `PeerId`; `ContentStore::open` → SQLite + chunk files (Chapter 2).
3. Roster from `cfg.roster` or `Config::load_roster`; listen address defaults to `/ip4/0.0.0.0/udp/4070/quic-v1`.
4. `NetNode::start` → spawns `swarm_loop` and returns `NetHandle` (Chapters 3–5); optional `OriginClient::new`.
5. `watch::channel(false)` for shutdown; `Arc<Daemon>` holding `cfg`, `store`, `net`, `peer_id`, `origin`, `policy: PolicyConfig::default()`, `jobs: Mutex<HashMap<ArtifactId, ActiveJob>>`, and `shutdown`.
6. `ipc::bind(&cfg.socket_path).await?` — remove stale socket, bind, `0600`.
7. `daemon.resume_jobs().await` — restart interrupted downloads.
8. Spawn the accept loop: `select!` over `accept_shutdown.changed()` and `listener.accept()`, spawning one `serve_connection` task per client with a clone of `Arc<Daemon>`; on accept error, log and sleep 100 ms.
9. Wait for `ctrl_c()`, `SIGTERM`, or `shutdown_rx.changed()`.
10. On exit: `shutdown_tx.send(true)`, `accept.abort()`, `daemon.abort_jobs_async().await`, remove the socket file, `net.shutdown().await`.

~~~~text
  DaemonLock → identity.key → ContentStore → NetNode (swarm_loop) → OriginClient
        → watch::channel → ipc::bind → resume_jobs → accept loop
                                      │
        SIGINT / SIGTERM / IPC Shutdown ──► abort accept & jobs, remove socket,
                                             net.shutdown()
~~~~

*Figure 9.2 · Startup wires all subsystems; shutdown unwinds them in reverse order.*

`abort_jobs_async` drains the `jobs` map and calls `job._driver.abort()` on each `JoinHandle` — the daemon, not a CLI connection, owns those tasks. `net.shutdown()` sends `NetCommand::Shutdown` to `swarm_loop` and awaits its task (Chapter 4).

## Startup recovery

`resume_jobs` reads `store.list_jobs()` and keeps rows whose `status == "active"`. For each, it loads the manifest from the store (skipping with a warning if unavailable) and calls `spawn_download(job.artifact_id, manifest, job.name, job.output_path)` with the *recorded* output path. `run_download` then calls `present_chunks` and `seed_present` (Chapter 8), so a daemon that crashed halfway through a 1 GiB download resumes with its verified chunks already in place and fetches only what is missing.

This recovery is why `ContentStore`'s durability invariant (Chapter 2: a chunk recorded present in SQLite is safely on disk) matters so much: resume can trust the database. It also connects to the gap noted in Chapter 8 — `run_download` never sets a job's status to `"failed"` on error, so a job whose error is transient stays `"active"` and will be retried after a restart. That is useful for transient failures, but worth remembering when diagnosing a persistently failing artifact.

## One connection, five operations

`serve_connection` reads exactly one `Request` from the framed socket and dispatches:

- **`Publish`** → `handle_publish`: `spawn_blocking` calls `store.publish_file(&source, &name)` (hash, import, bind name — Chapter 2). If an origin is configured, `origin.publish(name, &manifest, &source)` uploads manifest, bytes, name last (Chapter 6). Finally `net.announce(result.id)` tells Kademlia. Returns `Response::Published`.
- **`Peers`** → `net.peers().await` → `Response::Peers`.
- **`Stats`** → `handle_stats` → `Response::Stats`.
- **`Shutdown`** → send `Response::Ok`, then `shutdown.send(true)`.
- **`Fetch`** → `handle_fetch`, which streams many responses (below).

Errors in any branch become `Response::Error { message: format!("{e:#}") }` so the CLI prints the full anyhow chain. The `jobs` mutex in `spawn_download` is held only for a HashMap lookup/insert, never across I/O — a deliberate rule stated in its comment.

## The fetch stream and job deduplication

`handle_fetch` is a small pipeline of earlier chapters:

1. `NameOrId::parse(name_or_id)` (Chapter 5): a 64-character ASCII hex string is an `ArtifactId`; anything else is validated as a name.
2. `resolve(target)`: if it is an ID, done; for a name, ask the origin first (authoritative), then fall back to `store.resolve_name` if the origin is down or does not know it. A missing name produces a clear error rather than a silent empty result.
3. `load_manifest(&id)`: look in the local store, then the origin (`fetch_manifest` verifies `manifest.id() == id`), then Kademlia providers via `net.find_providers(id)` whose peer manifests are verified the same way before being stored. So a node with no origin can still discover a manifest from peers that hold it.
4. `default_output_path`: `./<name>` when resolved from a name, otherwise `./parcel-<short-id>`.
5. `spawn_download(id, manifest, name, out_path)` → a `broadcast::Receiver<ProgressEvent>`; then `Response::FetchStarted`.
6. Loop on `rx.recv()`, sending `Response::Progress(event)` until `Done` or `Failed`, warning on `RecvError::Lagged(skipped)`, and breaking on `Closed` or a failed socket send.

**Deduplicating jobs.** `spawn_download` is where two `parcel fetch llama-model` invocations share one download. It keeps `jobs: Mutex<HashMap<ArtifactId, ActiveJob>>`; if an entry exists, it returns `job.progress.subscribe()` immediately. Otherwise it creates a `broadcast::channel(256)` and an `mpsc::channel(64)`, spawns a small forwarder task copying mpsc events into the broadcast channel, and spawns the `run_download` driver with a random `seed` and `mpsc_tx`. If `run_download` returns `Err`, the driver wrapper sends `ProgressEvent::Failed` (the only place that event is emitted) and drops `mpsc_tx`. The `ActiveJob { progress: broadcast_tx, _driver }` keeps both the broadcaster and the driver's `JoinHandle` alive in the map.

Why mpsc *and* broadcast? The driver emits on a single-consumer mpsc channel; the daemon forwards into broadcast so several CLI subscribers — including ones that arrive after the download started — each get their own copy of the progress stream. A late subscriber misses earlier `Update`s but still receives the next one and the final `Done`/`Failed` event. If the CLI disconnects, `ipc::send` fails, `handle_fetch` breaks and drops its receiver, and the driver is untouched.

## `parcel stats` and two meanings of "peer sources"

`handle_stats` assembles `StatsReport` from `store.stats()` (persisted byte counters), `store.list_names()`, and `store.list_jobs()`. If `name_or_id` is given, it resolves and loads the manifest to fill in `artifact` and `size`, and computes `origin_saved = stats.origin_saved(size)`. It also reads `origin.stats().await.ok()` so the origin's own `bytes_sent` appears as "Origin sent" when configured. `print_stats` renders all of this with `human_bytes` (binary KiB/MiB/GiB units).

Here is a naming trap worth flagging. `StatsReport::peer_sources` is computed as the number of `connected` peers from `net.peers()` — an address-book liveness count. `ProgressEvent::Update` and `ProgressEvent::Done` also have a `peer_sources` field, but that one comes from `policy.peer_sources()`: the number of distinct peers that supplied at least one *verified chunk*. When `parcel stats` prints "Peer sources" and `parcel fetch` prints "Peer sources," they are answering different questions. And without a `name_or_id` argument, `size` is 0, so `origin_saved` in `StatsReport` is 0.0.

`fetch` in `src/cli.rs` renders `ProgressEvent::Update` to stderr at most every 100 ms (or on the final chunk), showing percent complete, useful peer bytes, useful origin bytes, and `origin_saved`. On `Done` it prints the final report including rejected and duplicate bytes and elapsed time; on `Failed` it bails with `"download failed: {reason}"`.

> **Common misconception · "Closing the terminal cancels the fetch"**
>
> It cancels only the CLI's *view* of the fetch. `ipc::send` failing makes `handle_fetch` drop its broadcast receiver and end that one socket connection; the `ActiveJob` in the daemon still holds the driver's `JoinHandle`, so seeding and downloading continue until completion or daemon shutdown.

## What we can now say

We have covered all thirteen Rust files in `src/`: content identity and storage, wire protocol and swarm actor, identity and trust, origin and range hazards, scheduling policy and driver, IPC, daemon, and CLI. Every layer has one clear owner and a narrow interface to the next.

One exercise remains: put the whole machine in motion. Chapter 10 runs the acceptance scenario end to end — 1 GiB, five nodes, one serving node killed mid-transfer, and the 2 GB origin budget — and reads the results back through the code we have built.

---

[Next → Chapter 10 · One gigabyte, five nodes, one dead peer](10-system-in-action.md)
