# Who is allowed to speak

Before two daemons exchange a single chunk, two separate questions have to be answered. The first is *where is that machine?* — addressed by mDNS on a local network, bootstrap addresses, `identify`, and Kademlia's distributed lookup table. The second is *am I allowed to talk to it?* — answered solely by the roster, an allowlist of `PeerId`s.

Keeping those questions separate is the point of this chapter. Discovery is a rumour service: it hands you candidate addresses that may be stale, incomplete, or belong to a machine you do not want to trust. The roster is the gate that turns a candidate into a permitted connection. And neither one is an integrity mechanism: BLAKE3 (Chapter 1) checks bytes, never authorization. By the end you will be able to explain how a daemon keeps the same identity across restarts, enumerate every place the roster is enforced, trace an address from discovery into the swarm's address book, and diagnose why a known peer will not connect.

## Identity that outlives the process

Open `src/config.rs` at `DataPaths::load_or_create_keypair`. Every daemon has an Ed25519 signing key stored in `<data_dir>/identity.key` in libp2p's protobuf encoding. On first run it generates a keypair, opens the file with `create_new(true).mode(0o600)`, writes the bytes, and calls `sync_all`. On every subsequent run it reads that same key back, and `PeerId` is derived from its public half. A restart therefore keeps the same `PeerId`.

That persistence is what makes the rest of the system coherent. A roster entry naming a colleague's `PeerId` would be useless if the colleague's daemon invented a fresh identity on every launch. Kademlia provider records keyed by `ArtifactId` pointing at a `PeerId` would likewise point at nobody. Persistent identity is the anchor for both authorization and discovery.

The file permissions are not cosmetic: the private key is the daemon's identity, so anyone who can read it can impersonate that peer. If the file already exists with group or other bits set, `load_or_create_keypair` logs a warning, tightens it to `0600`, and continues. `Config::default_data_dir` honours `PARCEL_DATA_DIR` and otherwise uses `~/.parcel` (or `.` if the home directory cannot be found).

Right beside the key is `daemon.lock`, managed by `DaemonLock` in `src/config.rs`. It calls `flock(fd, LOCK_EX | LOCK_NB)` — an exclusive, non-blocking lock — and fails fast with a clear message if another daemon holds it. Two details are worth zooming in on:

~~~~rust
let owned = unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) };
std::mem::forget(file);
Ok(Self { _fd: owned })
~~~~

`flock` is attached to the open file description, so releasing it requires closing that file descriptor. The code transfers the raw `fd` into an `OwnedFd` whose `Drop` will close it exactly when `DaemonLock` is dropped, and calls `std::mem::forget(file)` so the original `File` does *not* also close the descriptor early. That `forget` is not a leak — ownership moved to `owned`. And because the kernel releases `flock` automatically when a process dies, including `kill -9`, there is never a stale lock file to clean up. `ipc::bind` relies on this guarantee when it removes a leftover socket file at startup (Chapter 9): if the lock was acquired, no live daemon can be using that socket.

> **Under the hood · Why `flock` beats a PID file**
>
> A PID file records a process number; after a crash, that number may be reused by an unrelated process, so a daemon must guess whether the lock is stale. `flock` is held by the kernel on an open file description. The instant the owning process exits — cleanly or violently — the kernel drops the lock. No TTL, no PID reuse, no cleanup script. The cost is that the lock is advisory and process-scoped (and cooperating daemons must all use it), which is exactly Parcel's situation: one daemon per data directory on one machine.

## The roster: the only access gate

`<data_dir>/roster.json` is a JSON array of `PeerId` strings. `Config::load_roster` reads and parses it; `Config::write_roster` exists for tests and harnesses. In `Daemon::run`, `cfg.roster.clone().or(Config::load_roster(&cfg.data_dir)?)` lets an explicitly supplied config override the file. When no roster exists, Parcel runs in trusted-network open mode and logs a warning — "no roster.json found: allowing all peers (trusted-network mode)" — so the absence of a gate is never silent.

`NetNode::start` builds a libp2p `allow_block_list::Behaviour<AllowedPeers>` and calls `roster.allow_peer(*peer)` for each entry. This behaviour denies connections at the pending-connection stage, *before* protocol negotiation or any artifact bytes move. But the roster is checked in more than one place, because different discovery paths can hand the swarm a candidate peer:

| Where | What it prevents |
|---|---|
| `AllowList<AllowedPeers>` in `ParcelBehaviour` | Connections from non-roster peers reach an established state |
| `NetCommand::Dial` and `NetCommand::Connect` in `handle_command` | Explicit dials to a peer not on the roster |
| `mDNS::Event::Discovered` in `handle_swarm_event` | Auto-dialing a LAN peer that is not on the roster |
| `GetProviders` progress in `handle_swarm_event` | Accepting a Kademlia provider result for a non-roster peer |
| `tick` bootstrap redial in `swarm_loop` | Redialing a bootstrap peer that is not on the roster |

*Table 5.1 · The roster is enforced where candidates enter, not only at the transport layer.*

That belt-and-braces approach reflects a simple reality: discovery is untrusted input too. A rogue mDNS announcement or a poisoned provider record should not even cause a dial attempt, let alone consume connection resources.

Why is the roster the *only* gate? `docs/design/2.reference.md` §8 makes the trust model explicit: hashes give integrity, not secrecy or authorization. Anyone who can reach a daemon and knows an artifact ID could otherwise fetch it. Parcel accepts that only on a trusted company network, where the roster limits *which machines* may participate. The same note rules out libp2p's pre-shared-key private networks over QUIC, so there is no second, transport-level gate to lean on.

## The behaviour stack

`ParcelBehaviour` in `src/net.rs` derives `NetworkBehaviour` and composes six behaviours. Reading the struct is reading the node's capabilities:

| Field | Role |
|---|---|
| `roster: AllowList<AllowedPeers>` | Connection gate (above) |
| `rr: cbor::Behaviour<Request, Response>` | Parcel's three-question transfer protocol (Chapter 3) |
| `identify: identify::Behaviour` | Exchanges `PeerId`, protocols, and listen addresses (`parcel/1.0.0`) |
| `kad: kad::Behaviour<MemoryStore>` | Provider records keyed by `ArtifactId`, plus an address book |
| `mdns: OptionalMdns` | LAN discovery, toggleable at runtime |
| `ping: ping::Behaviour` | Liveness and keepalive for idle connections |

*Table 5.2 · Six composed behaviours; the derive macro generates the `ParcelBehaviourEvent` that `handle_swarm_event` matches on.*

`OptionalMdns` is a small piece of cleverness worth understanding. mDNS depends on multicast, which VPNs, virtual machines, and some office networks block. Rather than changing the concrete type of `ParcelBehaviour` depending on whether mDNS is enabled, `OptionalMdns` wraps `Option<mdns::Behaviour<...>>` and implements `NetworkBehaviour` itself: when `Some`, it delegates every method; when `None`, it returns `swarm::dummy::ConnectionHandler` and `Poll::Pending`. The behaviour type stays fixed, `NetNode::start` can try to construct mDNS and merely log a warning if initialization fails, and the rest of the code never branches on it. In `ParcelBehaviour` the type is `OptionalMdns` directly; the wrapper is declared `pub struct OptionalMdns` so the derived public behaviour has no private-type leak.

`kad` uses an in-memory store, and `NetNode::start` pins `kad.set_mode(Some(kad::Mode::Server))` when `cfg.kad_server` is true. Why does that matter? On a private network without a confirmed external address, Kademlia's default auto mode can decide the node is a client only, which makes provider record lookups silently return nothing. Pinning server mode makes provider records reliable on private LANs and in tests. `Cli::config` derives `kad_server` from the `--kad-server` flag, the presence of any `--bootstrap` address, or `PARCEL_KAD_SERVER`, so remote configured nodes get server mode automatically. The swarm is also built with `with_idle_connection_timeout(Duration::from_secs(30))`.

## From rumours to an address book

`swarm_loop` keeps three diagnostic maps: `connected: HashSet<PeerId>`, `known_addrs: HashMap<PeerId, Vec<Multiaddr>>`, and `discovered_via: HashMap<PeerId, String>`. Several independent event sources feed them:

~~~~text
  mDNS (LAN multicast) ──roster──► known_addrs + auto-dial
  identify::Received    ─────────► listen_addrs → known_addrs + kad.add_address
  kad::RoutingUpdated   ─────────► known_addrs
  ConnectionEstablished ─────────► connected + remote addr ("direct")
  bootstrap config      ──roster──► kad.add_address at start + tick redial
                                       │
                                       ▼
                        NetCommand::Connect(peer) uses known_addrs
                                       │
                                       ▼
                       AllowList gate → established QUIC connection
~~~~

*Figure 5.1 · Discovery only proposes addresses. The roster filters the proposals, and `DialOpts::peer_id` checks that the machine at the address is the peer we expected.*

Follow `identify::Event::Received` to see how the layers connect. When a peer identifies itself, Parcel takes `info.listen_addrs` and feeds each address into *both* `swarm.behaviour_mut().kad.add_address(&peer_id, addr.clone())` and its own `known_addrs` map. The design docs call this out as a deliberate wiring step: Kademlia does not learn addresses from `identify` automatically; the application has to connect the two. That is why a peer discovered on the LAN can later be found via a Kademlia provider query.

`NetCommand::Peers`, which backs `parcel peers`, reports the union of `known_addrs.keys()` and `connected`, sorted by `PeerId`, with a `connected` flag, the `discovered_via` label (`"direct"`, `"identify"`, `"mdns"`, `"kad"`, or `"unknown"`), and the remembered addresses. It is a snapshot of the address book, not a list of verified artifact holders — a nuance that matters when interpreting `peer_sources` in `parcel stats` (Chapters 8 and 9).

## Dialing a peer whose name you know

A `Multiaddr` is a self-describing network address such as `/ip4/127.0.0.1/udp/4070/quic-v1/p2p/<PeerId>`. `Config::peer_id_from_addr` finds the `/p2p/<id>` component if present, and `Config::strip_peer_id` removes it, returning the underlying transport address. Both appear in `NetNode::start` when seeding bootstrap addresses into Kademlia and again in `handle_command` for `NetCommand::Dial`:

~~~~rust
let res = swarm.dial(
    DialOpts::peer_id(peer)
        .addresses(vec![strip_peer_id(&addr)])
        .build(),
);
~~~~

Why strip the `/p2p/` component only to pass the `PeerId` separately to `DialOpts`? Because it turns the address from a hint into an authentication requirement. With `DialOpts::peer_id(peer)`, libp2p verifies during the handshake that the remote machine actually holds the private key corresponding to `peer`. Someone who answers at that IP and port with a different key is rejected, not treated as the colleague we meant to dial. `NetCommand::Connect` takes the remembered addresses for a peer from `known_addrs` and applies the same `DialOpts::peer_id(peer)` check. A successful `Dial` command only means the attempt *started*; the comment in `handle_command` reminds callers to wait for a request or check `peers()` for an established connection.

## Kademlia providers are hints, not truth

`NetCommand::Announce` calls `kad.start_providing(RecordKey::new(id.as_bytes()))` fire-and-forget for the artifact ID's raw 32 bytes. `NetCommand::FindProviders` starts `kad.get_providers(key)` and stores a `PendingRequest::Providers { senders, found }` under the resulting `QueryId`. As `OutboundQueryProgressed` events arrive, each discovered provider is checked against the roster before entering `found`; on `step.last` (or on query error), every waiting sender receives whatever was collected.

Two properties make these records weak evidence. They expire and need republishing, and they can name a node that has already died or never held the artifact. Chapter 8 shows `run_download` re-announcing periodically as chunks accumulate, and `refresh_peers` asking connected peers directly for their `ChunkMap` (after verifying their `Manifest`) because first-hand evidence beats a DHT hint — and goes stale as peers download more. Treat a provider record as "someone claimed this might be here," then confirm by asking.

## Diagnosis · "I know the address, why won't it connect?"

Suppose `parcel fetch` never gets a chunk from a colleague whose address you pasted into `--bootstrap`. Work through the boundaries in order:

1. **Roster:** does `roster.json` on the *serving* daemon include your `PeerId`, and does yours include theirs? `AllowList` denies before negotiation, and `Dial`/`Connect` refuse locally too. If neither daemon has a roster, open mode applies with a warning.
2. **PeerId match:** did the `/p2p/<id>` in the multiaddr come from the serving daemon's `identity.key`? `DialOpts::peer_id` rejects a mismatched key even if the UDP endpoint answers.
3. **Discovery path:** if you relied on mDNS, is multicast available on this network? `NetNode::start` logs "mDNS unavailable (multicast blocked?)" and continues without it; use explicit bootstrap addresses instead.
4. **Kademlia mode:** on a private LAN without `kad_server`, provider lookups may silently return an empty set. Pass `--kad-server` or configure bootstrap addresses so `Cli::config` enables it.
5. **Liveness:** the 500 ms tick retries bootstrap peers, and `ping` detects idle dead connections, but a firewall blocking UDP to port 4070 (or your configured `--listen-port`) stops QUIC before any of this runs.

Each of these is a distinct boundary; guessing at the scheduler or the content hashes would be looking in the wrong place.

## What we can now say

We have a node with a persistent identity, a single gate that decides who may connect, a stack of discovery behaviours that fill an address book, and an authenticated way to dial. Together with Chapters 3 and 4, peer-to-peer transfer is now fully described.

Peers are not always available, though — a brand-new artifact might exist only on the origin, and a late chunk might need a source no peer holds. Chapter 6 turns to the HTTP origin and the traps hidden in ordinary range requests.

---

[Next → Chapter 6 · The origin and the hazards of Range requests](06-origin.md)
