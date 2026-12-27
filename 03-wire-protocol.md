# Three questions for a neighbour

Once we know how a chunk is verified (Chapter 1) and where verified chunks live (Chapter 2), we can ask what two daemons actually say to each other. The tempting design is a general file-transfer protocol: "here is a chunk, write it to your store," plus commands to delete, rename, or overwrite. Parcel deliberately refuses that generality. Its peer protocol has exactly three questions and no way to *push* bytes.

That restriction is the subject of this chapter. By the end you will be able to list the three questions, explain why a source can only produce bytes and never write into your store, account for every numeric limit in `src/protocol.rs`, and name precisely which checks happen at the network boundary versus the store boundary. The last distinction matters: a common mistake is to think that a well-formed network reply is a verified one.

## Three questions, one kind of conversation

Open `src/protocol.rs` at the `Request` enum:

~~~~rust
pub enum Request {
    Manifest { id: [u8; 32] },
    ChunkMap { id: [u8; 32] },
    Chunk { id: [u8; 32], index: u32 },
}
~~~~

A peer can ask for the canonical manifest bytes of an artifact ID, ask which chunk indices of that artifact the peer currently holds, or ask for the raw bytes of one chunk. That is all. There is no `Put`, no `Write`, no `AnnounceChunk`. The module documentation states the reason plainly at the top of the file: "There is deliberately no push / write request: sources only produce bytes, and the receiver's verifier decides what enters its store."

Think about what that buys. If a neighbour could push a chunk into your store, you would have to defend your store against unsolicited writes from every direction, and the boundary between "network data" and "trusted local data" would blur. Instead, every chunk in your store corresponds to a request *you* initiated, carrying an ID and index *you* chose, checked against a manifest *you* verified. The pull model makes the receiver the sole gatekeeper. Even the origin follows the same shape: it responds to your HTTP Range request; it never pushes chunks.

Each question maps to one stage of a download. `Manifest` gives you the description whose hash equals the artifact ID you started with (Chapter 1). `ChunkMap` tells you which pieces a specific peer has right now — first-hand evidence that beats stale Kademlia provider records, because a peer's chunk set grows as it downloads. `Chunk` delivers the bytes for one piece. The scheduler in Chapter 7 orchestrates all three.

## A substream per question

Parcel runs these messages over **libp2p QUIC** with the **request-response** behaviour, using a **CBOR** codec. Unpack those three choices before looking at the code:

- **libp2p** is a modular peer-to-peer networking library. It handles transports, peer identities (`PeerId`), multiplexing several protocols over one connection, and discovery behaviours. Parcel pins version `0.57.0` in `Cargo.toml` because the API moves between releases; `docs/design/2.reference.md` records that decision explicitly.
- **QUIC** is an encrypted, multiplexed transport over UDP. It gives Parcel a connection identified by a cryptographic `PeerId`, with multiple independent streams inside it, so a slow chunk transfer does not block a manifest request on the same connection.
- **request-response** gives each request its own substream and exactly one response, and hands the local program an `OutboundRequestId` to correlate the eventual reply or failure. A raw stream protocol (`libp2p-stream`) was considered in `docs/design/1.final.md` but rejected as alpha at the time of the decision, so request-response is the stable choice.
- **CBOR** is a compact binary serialization format. For small structured messages it is simpler on the wire than JSON; `serde` derives handle encoding and decoding.

The protocol is versioned by a string negotiated on each substream: `PROTOCOL_NAME = "/parcel/transfer/1.0.0"`. A future wire change can introduce `/parcel/transfer/2.0.0` without confusing older daemons, which will simply refuse a protocol they do not speak.

Here is one complete exchange, with the participants and the point where trust begins:

~~~~text
  Downloader                                     Serving peer
      │  send_request(Request::Chunk{id,index})        │
      ├──────────────── QUIC substream ───────────────►│
      │                                                │ serve_request (spawn_blocking)
      │                                                │  → store.read_chunk → verify
      │  Response::Chunk{data}  (untrusted bytes)      │
      │◄───────────────────────────────────────────────┤
      │  net: validate_response (shape)                │
      │  store: verify_chunk (length + BLAKE3)          │
      │  store: pwrite + sync + INSERT chunks row       │
      ▼                                                ▼
  bytes are now ours                             bytes were already theirs
~~~~

*Figure 3.1 · The serving side verifies on read before sending; the receiving side verifies again before writing. Neither side trusts the network.*

Notice both sides verify. The server calls `store.read_chunk`, which re-checks the chunk against the manifest before putting it on the wire (Chapter 2), so damaged local disk data is never served. The client verifies again on arrival, because the network is untrusted. That double check is not redundancy for its own sake: one protects the swarm from a corrupt *source*, the other protects each *receiver* from a corrupt or lying peer, or from corruption in transit.

## Why the numeric limits are what they are

`protocol::behaviour()` constructs the CBOR codec and request-response `Config` with four explicit limits. Each one is a decision about how much memory a misbehaving peer can make you allocate, and how long a stalled request can hold a slot.

| Constant | Value | Why this number |
|---|---|---|
| `MAX_REQUEST_SIZE` | 64 KiB | Requests are tiny: a 32-byte ID plus an optional `u32` index. |
| `MAX_RESPONSE_SIZE` | 4 MiB | Must fit a 1 MiB chunk plus CBOR framing, and a 64 GiB artifact's manifest: 65,536 × 32 = 2 MiB of hashes plus a small header. |
| `REQUEST_TIMEOUT` | 30 s | libp2p's per-request deadline; the scheduler has its own shorter `peer_chunk_timeout` (12 s) on top. |
| `MAX_CONCURRENT_STREAMS` | 16 | Responses are whole messages held in memory, so capping substreams caps concurrent allocation. |

*Table 3.1 · Every limit is tied to a concrete message size or concurrency budget.*

The comment in `behaviour()` makes the memory argument explicit: libp2p's default response limit is 10 MiB, and Parcel lowers it to 4 MiB "so a single misbehaving peer cannot force a larger allocation." Since request-response delivers a whole response as one in-memory message rather than a stream you can drain incrementally, the codec's size maximum and the concurrent stream cap together bound how much memory the swarm can be pushed to hold. This is protocol-level backpressure, distinct from the upload semaphore we will meet in Chapter 4.

`MAX_RESPONSE_SIZE = 4 MiB` is not arbitrary either. The largest legal manifest contains `MAX_CHUNKS = 65536` hashes of 32 bytes each, or 2 MiB, plus a 25-byte header and the 32-byte whole-file hash. A 1 MiB chunk plus CBOR byte-string framing is just over 1 MiB. 4 MiB covers both with room to spare while staying well under libp2p's default.

## Reading the response shapes

The `Response` enum has data variants and control variants:

~~~~rust
pub enum Response {
    Manifest { #[serde(with = "serde_bytes")] bytes: Vec<u8> },
    ChunkMap { indices: Vec<u32> },
    Chunk { #[serde(with = "serde_bytes")] data: Vec<u8> },
    NotFound,
    BadRequest(String),
    Busy,
    Error(String),
}
~~~~

The `#[serde(with = "serde_bytes")]` attribute on the byte vectors is worth noticing. Without it, CBOR would encode a `Vec<u8>` as an array of individual integers, adding several bytes per raw byte and blowing past the size limits for a 1 MiB chunk. `serde_bytes` tells CBOR to encode it as a single compact byte string.

`NotFound` means the peer does not know the artifact or chunk. `Busy` means "I am temporarily saturated; retry later" — we will see exactly when a peer emits it in Chapter 4. `BadRequest` and `Error` carry a message for diagnostics. All four control variants are turned into errors by `validate_response`, except `NotFound`, which is passed through so the caller can treat it as a normal negative answer (for example, removing a chunk from a peer's advertised set).

One honest mismatch in this snapshot: the doc comment on `Request::Manifest` says an empty `Response::Manifest { bytes }` means "I do not know this artifact." The actual implementation in `serve_request` (`src/net.rs`) returns `Response::NotFound` when `store.get_manifest` finds nothing, and sends `Response::Manifest { bytes: m.encode() }` when it finds one. An empty manifest byte string would actually be rejected by `Manifest::decode` as `Truncated { needed: 25, got: 0 }`. The code and the comment disagree about that edge case; the behaviour of the running system is `NotFound`.

## Where shape checks end and verification begins

Now the most important boundary in this chapter. Open `src/protocol.rs` at `validate_chunk_map` and `chunk_size_ok`, then open `src/net.rs` at `validate_response`. There are two levels of checking, and mixing them up leads to a false sense of security.

`validate_chunk_map(&self, chunk_count: u32)` enforces three structural rules on a `ChunkMap` response: at most `MAX_CHUNKS` entries, every index strictly less than the manifest's `chunk_count`, and strictly increasing order (no duplicates, no unsorted lists). The unit test `chunk_map_validation_rejects_malformed_maps` pins these with four cases: `[0, 2, 5]` accepted; `[2, 2]` duplicates rejected; `[3, 2]` unsorted rejected; `[10]` with `chunk_count = 10` out of range rejected. Why require sorted and unique? Because the scheduler stores the result in a `HashSet<u32>` and the duplicate/out-of-range checks reject a malformed map before any scheduling decision uses it.

`chunk_size_ok(&self)` is deliberately weaker: it only checks `data.len() <= CHUNK_SIZE as usize` for a `Chunk` response. It does *not* check that the length equals the expected length of a specific chunk, and it does *not* check any hash. The comment calls it a "quick sanity bound on a chunk response before hashing it."

`validate_response` in `src/net.rs` pairs each outbound request with an `ExpectedResponse` carrying just enough context for that shape check:

| Request | `ExpectedResponse` | Check in `net.rs` | Check in `store.rs` |
|---|---|---|---|
| `Manifest { id }` | `Manifest(id)` | decode canonically and require `manifest.id() == id` | `store_manifest` / `get_manifest` re-check ID against key |
| `ChunkMap { id }` | `ChunkMap(chunk_count)` | `response.validate_chunk_map(count)` | none needed (no bytes stored) |
| `Chunk { id, index }` | `Chunk` | `response.chunk_size_ok()` | `verify_chunk`: exact length + BLAKE3 vs manifest |

*Table 3.2 · Shape checks live in the network layer; cryptographic content checks live in the store, which both peers and origin pass through.*

Take a moment on the manifest row. Why does `validate_response` need the *requested* ID as context? Because a peer could answer a request for ID `A` with a perfectly canonical, self-consistent manifest for ID `B`. Decoding alone would accept it; checking `manifest.id() == id` rejects it. That is the first step of the two-step verification from Chapter 1, enforced at the network boundary so a wrong manifest never reaches the daemon's manifest store. The scheduler's `refresh_peers` adds another layer: after `request_manifest` returns, it compares the whole manifest with the one it already has (`if m != manifest { return; }`) before trusting the peer's chunk map.

Now try the question that exposes the limit of the network check. In `src/net.rs`, find the `ExpectedResponse::Chunk` arm of `validate_response`. Would passing it establish that `data` belongs to chunk 3? No: `chunk_size_ok()` only bounds the length to at most 1 MiB. A full-size chunk of all zeros passes. Matching an answer to the right waiting task (Chapter 4), checking the message shape (here), and establishing content integrity (Chapter 2's `verify_chunk`) are three separate jobs done at three separate boundaries. The last one is deliberately left to the shared verifier in the store, so peer bytes and origin bytes face the exact same rule.

## Why the chunk map needs a chunk count from the caller

Look at `NetCommand::RequestChunkMap` in `src/net.rs` and its wrapper `NetHandle::request_chunk_map`. The caller passes `chunk_count: u32` alongside the artifact ID. That number comes from the manifest the downloader already verified. `validate_chunk_map` uses it to reject any index at or beyond the end of the artifact. Without it, the network layer would have no way to tell a valid index from an out-of-range one without fetching and verifying the manifest itself. Passing the verified count down keeps the network layer stateless with respect to manifests while still catching malformed maps early.

## What we can now say

Parcel's wire protocol is a small, read-only vocabulary over QUIC request-response: ask for the manifest, ask which chunks a peer holds, ask for one chunk. Every response is treated as untrusted. The network layer checks that responses have the expected shape and, for manifests, the expected identity; the store performs the cryptographic check on chunk bytes. The limits on message sizes and concurrent streams bound the memory a misbehaving peer can consume.

We have described *messages* but not the *conversation manager*: what happens when several requests are in flight to different peers, how a reply finds the task that asked for it, and how a busy peer is handled without stalling the whole node. That is the single swarm event loop, the subject of Chapter 4.

---

[Next → Chapter 4 · One task owns the conversation](04-swarm-loop.md)
