# The origin and hazards of Range requests

Peer-to-peer swarms are good at spreading bytes once many nodes hold them, but they have a cold-start problem: the first node needs somewhere to get the artifact, and a human needs a name to type. Parcel solves both with a deliberately "dumb" HTTP **origin** — a plain file server with four endpoints and no peer protocol at all.

That simplicity is also why the client in `src/origin.rs` is more defensive than the server. Parcel's reference origin (`serve_origin`) is only one possible implementation; any HTTP server that speaks the same layout could be on the other end. And HTTP range requests have a nasty habit of being *silently* misinterpreted by proxies, caches, and generic web servers. This chapter follows a single chunk fetch through every way it can go wrong, then looks at the reference server and the publish order that keeps names honest. By the end you should be able to list the range-request hazards, explain why a rejected `200 OK` response is still drained and counted, and trace the three-step publish sequence.

## A server that knows nothing about peers

The origin's entire contract is four paths:

~~~~text
  GET/PUT  /names/<name>        mutable pointer:  name  ──►  64-hex ArtifactId
  GET/PUT  /manifests/<id>      canonical manifest bytes (Chapter 1)
  GET/PUT  /artifacts/<id>      raw artifact bytes; supports Range: bytes=a-b
  GET      /stats               payload byte counters
~~~~

*Figure 6.1 · The origin stores immutable content addressed by ID plus one mutable name table. Everything about discovery, verification, and peer transfer lives in the daemons, not here.*

Two properties fall out of that layout. Everything keyed by an `ArtifactId` is immutable — the same ID always means the same bytes, so caches and peers can hold it forever. Names are mutable pointers: `parcel fetch llama-model` first resolves a name to an ID, then treats that ID as immutable truth. `OriginClient::resolve_name` asks `GET /names/{name}`, returns `Ok(None)` on 404 so an unknown name is an ordinary answer, and parses the trimmed body as 64 hex characters.

`OriginClient::new` checks that `base_url` starts with `http://` or `https://`, strips a trailing slash, and builds a `reqwest::Client` with one crucial option:

~~~~rust
let http = reqwest::Client::builder().no_gzip().build()?;
~~~~

Automatic HTTP decompression is disabled so that bytes cannot change between the server and our BLAKE3 hasher. An origin (or a proxy in front of it) that responds with `Content-Encoding: gzip` would otherwise be transparently unpacked by `reqwest`, and the resulting bytes would not match the manifest's `file_hash`. Parcel wants *raw* bytes, always.

## Publish in order: manifest, bytes, name last

Read `OriginClient::publish` to see the ordering rule. Suppose we are publishing `llama-model` from a local file. Three PUTs happen in strict sequence:

~~~~text
  1. PUT /manifests/<id>   canonical manifest   ──► cached on origin for verification
  2. PUT /artifacts/<id>   streamed file bytes  ──► hashed & verified against manifest
  3. PUT /names/llama-model   "<id>"           ──► name becomes visible LAST
       │
       ▼  A concurrent reader can now resolve the name and find complete bytes.
~~~~

*Figure 6.2 · Publishing order. The name pointer is written last so it never points at a half-uploaded artifact.*

Why manifest first? The reference server's `put_artifact` looks up the manifest from an in-memory `Mutex<HashMap<String, Manifest>>` populated by `put_manifest`. With the manifest in hand, it streams the upload into a temporary file in `<root>/tmp/`, hashing as it goes, and rejects the upload with `400 Bad Request` (deleting the temp file) if `received != m.total_len` or the BLAKE3 hash does not equal `m.file_hash`. It also refuses early if `received > m.total_len`. Only after the stream finishes cleanly does it `flush` and `rename` the temp file to `<root>/artifacts/<id>` — an atomic swap on the same filesystem, so a concurrent reader sees either no artifact or the complete one.

Why name last? `put_name` checks that both `artifact_path(&id)` and `manifest_path(&id)` already exist, returning `409 Conflict` ("artifact not uploaded yet") if not, then writes the ID to a temp file and renames it over `<root>/names/<name>`. A reader who resolves `llama-model` is therefore guaranteed that the ID points at bytes and a manifest that are already on the origin. If step 2 fails, the name was never updated, and the old version of `llama-model` stays intact.

The upload body is streamed with `ReaderStream::with_capacity(file, 256 * 1024)` and an explicit `Content-Length: manifest.total_len`, not loaded into memory — publishing a 1 GiB file must not allocate 1 GiB in the client. `serve_origin` disables axum's default body limit with `.layer(DefaultBodyLimit::disable())` for the same reason: the reference server is willing to accept that whole stream.

## One chunk fetch, five ways to fail

Now the interesting part. Our daemon wants chunk index 1 of a 1 MiB-chunk artifact, so it calls `OriginClient::fetch_range(&id, start=1_048_576, len=1_048_576, on_bytes)`. HTTP ranges are inclusive, so the request header is:

~~~~http
GET /artifacts/<64-hex-id> HTTP/1.1
Range: bytes=1048576-2097151
~~~~

In the happy path the server answers `206 Partial Content`, `Content-Range: bytes 1048576-2097151/<total>`, `Content-Length: 1048576`, and a 1 MiB body. Easy. Now derive the checks from the ways a real server can betray us.

**Hazard 1 · The server ignores `Range` and returns `200 OK` with the whole file.** This is the classic failure: a proxy or a storage bucket that does not support byte ranges answers 200 and streams all 1 GiB. If we wrote that body at chunk offset 1,048,576 we would corrupt the chunk, and if we buffered it we would exhaust memory. `fetch_range` rejects 200 with `OriginError::IgnoredRange` — but first it drains the entire body through `bytes_stream()`, calling `on_bytes(chunk.len())` for each piece. Why bother reading bytes we are going to throw away? Two reasons: leaving the connection half-read wastes a TCP stream, and more importantly every byte the origin sent must be charged against the acceptance budget (at most 2 GB from the origin for a 1 GB artifact). A silently ignored range would otherwise burn the budget invisibly.

**Hazard 2 · Any other non-206 status.** A `403`, `404`, `416 Range Not Satisfiable`, or `500` becomes `OriginError::Status { status, what }` with a description of the exact range that failed. No body is written.

**Hazard 3 · `Content-Range` disagrees with what we asked for.** If the header is present, `fetch_range` requires it to start with `format!("bytes {start}-{end}/")`; otherwise `OriginError::BadContentRange`. A server that returns 206 with the wrong slice — a common bug in range implementations — cannot quietly supply bytes from the wrong offset. Notice the header is checked *when present*: a minimal server that returns 206 with the right byte count but omits `Content-Range` still works, because status plus exact length plus the chunk's BLAKE3 hash (Chapter 1) are already a strong check.

**Hazard 4 · The body has the wrong length.** Truncated mid-stream or longer than requested are both caught: the streaming loop calls `on_bytes(chunk.len())`, appends to `out`, and returns `OriginError::WrongLength { expected, got }` as soon as `out.len() > len`; when the stream ends it checks `out.len() != len`. The early check prevents unbounded growth if a broken server keeps sending.

**Hazard 5 · The bytes are transformed in transit.** Handled up front by `no_gzip()`, as we saw above.

Here is the resulting checklist as a table:

| What the origin does | Symptom | Client response | Bytes counted via `on_bytes`? |
|---|---|---|---|
| Ignores `Range`, streams whole file | `200 OK` | `OriginError::IgnoredRange` | Yes, whole body drained |
| Refuses or fails | `403` / `404` / `416` / `500` | `OriginError::Status` | No |
| Returns 206 for the wrong slice | `Content-Range` prefix mismatch | `OriginError::BadContentRange` | No (header checked before body) |
| Sends too many bytes | `out.len() > len` mid-stream | `OriginError::WrongLength` | Yes, up to the overflow |
| Sends too few bytes | stream ends with `out.len() < len` | `OriginError::WrongLength` | Yes, all received bytes |
| Compresses the response | `Content-Encoding: gzip` | `no_gzip()` keeps raw bytes; hash check catches corruption | Yes |
| Serves the right slice | `206` + exact `len` | `Ok(Vec<u8>)` | Yes |

*Table 6.1 · `fetch_range` never trusts status alone; it verifies the framing, the exact byte count, and (upstream in the scheduler) the chunk hash.*

Why is `on_bytes` invoked even on responses that later fail? Its contract, spelled out in the doc comment, is to report *every chunk of bytes actually received from the origin*, even if the response proves invalid. The scheduler uses that to distinguish useful origin bytes from rejected or duplicate bytes (Chapter 8), so the `stats` output can show how much traffic was wasted by a misbehaving server rather than silently folding it into progress. `Vec::with_capacity(len)` is safe because `len` is supplied by our own scheduler as one chunk (bounded by `CHUNK_SIZE = 1 MiB`), never taken from the response.

## Verifying the manifest at the other end

A manifest from the origin gets the same treatment as any other manifest. `fetch_manifest` does `GET /manifests/{id}`, decodes the bytes with `Manifest::decode` (canonical layout checks from Chapter 1), and then checks `manifest.id() != *id`, returning `ManifestError::FileHashMismatch` if the server served a manifest that hashes to a different ID. That last check matters: the URL says which manifest you asked for, but only hashing the bytes proves you got it.

The reference server enforces the same rule on upload in `put_manifest`: `Manifest::decode` must succeed and `manifest.id() == id`, or it answers `400 Bad Request`. So the ID-keyed endpoints on both sides are self-verifying; a server cannot store a manifest under an ID it does not hash to.

## Inside the reference server

`serve_origin` is an axum `Router` with four routes and shared `OriginState { root, counters, manifests }`. The counters are four `AtomicU64`s (`bytes_sent`, `bytes_received`, `get_requests`, `put_requests`) using `Ordering::Relaxed`; `OriginStats` reports *payload* bytes only, with no HTTP headers. The acceptance harness reads `GET /stats` through `OriginClient::stats` to enforce the 2 GB origin ceiling.

`GET /artifacts/{id}` is the interesting handler. It opens the file, reads `total` from metadata, rejects anything above `MAX_ARTIFACT_SIZE`, and calls `parse_single_range(&headers, total)`:

- `Range` must start with `bytes=`, must contain no comma (multi-range is unsupported because the client expects one part), and must parse as `start-end` with `end` optional (`bytes=N-` means to `total - 1`).
- If `start > end`, `end >= total`, or `total == 0`, it returns `None`.

And here is an honest, slightly surprising consequence: when `parse_single_range` returns `None`, `get_artifact` falls back to `(start=0, len=total, StatusCode::OK)` — it serves the *whole file with 200*. That is not a bug to hide from; it is precisely the "origin ignored Range" case that `fetch_range` is built to survive. On a valid range it seeks to `start`, wraps `file.take(len)` in a 128 KiB `ReaderStream`, and sets `Content-Length`, `Accept-Ranges: bytes`, and (for 206) `Content-Range: bytes {start}-{start+len-1}/{total}`. Each streamed piece increments `bytes_sent`.

Notice the division of responsibility between the two ends of this chapter. The client is paranoid because the origin might be *any* HTTP server. The reference origin is simple because Parcel's own client already checks hashes — the origin's upload-time verification is a convenience that stops corrupt publishes early, not the security boundary.

## Trust boundaries and the origin budget

Compare the origin to the peer network from Chapter 5. The roster is the *only* access gate for peer connections; the reference origin has no authentication at all — it is meant to sit on the same trusted network and is addressed by URL (`--origin`). Its role in the acceptance scenario is bounded on purpose: one seed publishes a 1 GiB artifact, and the origin may send **at most 2 GB total** while five nodes finish downloading. That is roughly two copies of the artifact, not five: peers must supply most of the chunks among themselves, or the origin budget is blown. Every defensive check in `fetch_range`, together with the `on_bytes` accounting, exists so that this number is measurable rather than a guess.

> **Common misconception · "`206 Partial Content` proves the bytes are right"**
>
> `206` only says the server *claims* to be honoring a range. Status, `Content-Range`, and `Content-Length` verify framing and length; the BLAKE3 chunk hash from Chapter 1 verifies content. Parcel checks all three layers, and `verify_chunk` / `write_verified_chunk` still run on whatever `fetch_range` returns.

## What we can now say

We have a client that can resolve a name, fetch and verify a manifest, and pull one exact chunk over HTTP while surviving servers that ignore ranges, truncate bodies, lie about offsets, or compress responses. We also have a reference origin that stores immutable ID-keyed bytes and binds names last.

We have not yet answered the scheduling question: given a 1 GiB manifest and a set of peers plus this origin, *which* source should fetch *which* chunk, how many in flight, and what happens when a source fails? That policy lives in one pure Rust struct, which we open in Chapter 7.

---

[Next → Chapter 7 · Deciding who fetches what](07-scheduling-policy.md)
