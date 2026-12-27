# Naming a file by its contents

Suppose two colleagues both send you "chunk 3 of the model." One sends the right bytes; the other, whose build was half-finished, sends something else. You have no way to tell which is which from the label *chunk 3*, the peer's name, or the order in which messages arrive. Any system that lets strangers supply bytes has to answer a prior question: what would convince you that a piece of data is the piece you asked for?

Parcel's answer is to stop naming pieces by who sent them and name them by what they contain. By the end of this chapter you will be able to explain how a single 32-byte number — the *artifact ID* — commits to every byte of a multi-gigabyte file, how Parcel checks a chunk against that commitment, and why it deliberately chose a simple flat list of hashes over a more elegant Merkle tree. Everything in later chapters rests on this foundation: the store, the wire protocol, the scheduler, and the origin all assume that a chunk's correctness can be decided without trusting its source.

The tool for this is a **cryptographic hash function**, here BLAKE3. Give it any number of bytes and it returns a fixed 32-byte digest. Two properties matter to us. First, changing even one bit of the input produces an unrelated-looking digest, so a digest acts like a tamper-evident seal on the data. Second, finding two different inputs with the same digest (a *collision*) is beyond practical computation, so a 32-byte digest stands in for the bytes themselves. A hash does not hide the input or prove who wrote it; it only makes the bytes checkable.

## A file as numbered envelopes

Imagine we have agreed to send a ten-byte file in envelopes that hold four bytes apiece. We number envelopes from zero, so multiplying the envelope number by four gives the position of its first byte. How much room should we reserve for envelope 2?

~~~~text
Byte offset     0 1 2 3   4 5 6 7   8 9
File            A B C D   E F G H   I J
Envelope        └──0──┘   └──1──┘   └2┘
~~~~

*Figure 1.1 · The last envelope starts at offset eight, leaving only two bytes to send.*

We know where to begin. We still need to know when to stop. If we always insist on four bytes, we turn down a perfectly good delivery of I and J. If we accept any short delivery, we happily take I alone, with no way to tell that J is missing. Sender and receiver need a shared description of the file: its total length and its chunk size. Those two numbers let the receiver work out the expected length of any envelope before seeing any data.

Open `src/content.rs` at `Manifest::chunk_range`. Parcel uses one mebibyte per chunk — `CHUNK_SIZE = 1024 * 1024`, or 1,048,576 bytes. Our tiny envelopes make the same arithmetic fit on the page:

~~~~rust
let start = index as u64 * self.chunk_size as u64;
let len = (self.total_len - start).min(self.chunk_size as u64) as usize;
~~~~

For envelope 2 we have ten minus eight bytes remaining; the smaller of two and four is two. Try envelope 0: ten bytes remain, and the capacity of the envelope wins. The bound check just above those lines rejects `index >= self.chunk_count()` before the subtraction. Our ten-byte file has three envelopes; asking for number 3 would put `start` at twelve, past the end of the file, and `self.total_len - start` would underflow a `u64` in debug builds or wrap into a huge number in release builds. The check protects the arithmetic as well as the meaning of the request.

How many chunks does a file have? `chunk_count_for` at the bottom of the module gives the rule: zero for an empty file, otherwise `total_len.div_ceil(CHUNK_SIZE as u64)`. "Divide, rounding up" is exactly what turns 10 / 4 = 2.5 into 3 envelopes, and 8 / 4 = 2 into exactly 2. Notice the special case for zero: `0.div_ceil(4)` is already 0, but the explicit branch makes the intent unmissable — an empty file has no chunks to transfer, only a manifest and an ID.

## What the manifest has to say

Length and chunk size tell us where each chunk sits, but not whether the bytes are right. We also need a fingerprint for each chunk, so we hash every chunk with BLAKE3 and write the hashes down in order. Add a format version, the chunk size, the total length, and the hash of the whole assembled file, and you have Parcel's `Manifest`:

~~~~rust
pub struct Manifest {
    pub version: u8,
    pub total_len: u64,
    pub chunk_size: u32,
    pub chunk_hashes: Vec<[u8; 32]>,
    pub file_hash: [u8; 32],
}
~~~~

The `file_hash` is not used to verify individual chunks. It is an end-to-end check on *our own* assembly: if we accidentally write chunk 7 at chunk 6's offset, every chunk can still pass its individual hash while the assembled file is wrong. Hashing the finished file and comparing it to `file_hash` catches that class of bug. Two checks at different scopes, each catching what the other cannot see.

Now a design question worth pausing on. A 1 GiB file has 1,024 chunks, so 1,024 hashes — 32 KiB. A 64 GiB file, the largest Parcel accepts (`MAX_ARTIFACT_SIZE`), has 65,536 chunks, so 2 MiB of hashes. Why store a flat list instead of using BLAKE3's built-in Merkle tree, the way iroh-blobs and Bao do?

A Merkle tree can prove an arbitrary byte range with a short proof, roughly logarithmic in file size. Parcel instead sends the whole hash list and asks for whole chunks. The price is a 32 KiB manifest for a 1 GiB file and a 2 MiB manifest for a 64 GiB one — small relative to the artifact, and bounded by `MAX_RESPONSE_SIZE = 4 MiB` in `src/protocol.rs`. The benefit is that decoding, indexing, and verifying a chunk is a single array lookup: `self.chunk_hashes[index as usize]`. BLAKE3 tree verification and Bao proofs are considerably more subtle to implement and to teach alongside networking, SQLite, and scheduling, and this project's stated goal includes being understandable as a whole (`src/content.rs`, module documentation "Why a flat hash list instead of a BLAKE3 tree").

**Design note · When the alternative wins.** If artifacts were terabytes rather than gigabytes, or if clients needed to verify arbitrary small byte ranges rather than 1 MiB chunks, a flat list would stop fitting comfortably in a protocol message and a tree proof would become the better trade. At 1 MiB granularity, losing one in-flight chunk costs one retry, so there is little need for finer-grained verification. The choice is a function of chunk size and maximum artifact size, not a claim that trees are inferior in general.

## Canonical bytes: making one file produce one ID

We want any two publishers of the same file to derive the *same* artifact ID. If one machine encodes the manifest with JSON object keys in a different order, or writes integers in big-endian, their IDs would differ even though the file is identical, and peers would fail to recognise each other's artifact. So the ID is not the hash of a Rust struct or a JSON document. It is the hash of a deliberately rigid byte sequence produced by `Manifest::encode`:

~~~~text
MAGIC (8) | version (u8) | chunk_size (u32 LE) | total_len (u64 LE)
| chunk_count (u32 LE) | chunk_hashes (32 * chunk_count) | file_hash (32)
~~~~

*Figure 1.2 · The canonical manifest layout: fixed field order, fixed little-endian integers, no padding, no map keys.*

`MAGIC` is the eight ASCII bytes `PARCEL01`, a cheap sanity check that we are looking at a Parcel manifest at all. All integers are little-endian via `to_le_bytes()`. There are no optional fields, no lengths embedded inside the structure, and no dictionary ordering to disagree about. The header before the hash list is `HEADER_LEN = 8 + 1 + 4 + 8 + 4 = 25` bytes, and `HASH_LEN = 32`, so a manifest for a 10-byte, one-chunk file is exactly `25 + 32 + 32 = 89` bytes. You can read `encode` in `src/content.rs` top to bottom and predict every byte.

The struct does derive `Serialize` and `Deserialize`, but the module comment warns explicitly: those are for JSON IPC and SQLite convenience only, and `serde_json` output must never be fed in as canonical manifest bytes. This separation — a human-facing or convenience representation distinct from the byte representation that defines identity — is a recurring theme. Keep your eye on it when we reach the wire protocol and the IPC socket.

> **Under the hood · Why encoding order is a correctness issue, not formatting**
>
> A hash function is unforgiving: flip one bit anywhere in its input and the output changes completely. That is a feature for integrity and a hazard for identity. If field order were left to a serializer's whim, the same logical manifest would hash to different IDs on different machines or library versions. By encoding field-by-field with explicit `extend_from_slice` calls, `encode` makes the byte sequence a property of the *data*, not of the compiler or the serializer. The pinned test vectors in `content::tests` are meant to catch any future accidental change to this layout. As we will see in §1.6, those constants are still placeholders in this snapshot.

## The chain of commitment

Once the encoding is canonical, `ArtifactId::from_manifest_bytes` defines the identity: `BLAKE3(encoded_manifest)`. Follow what that single 32-byte value commits to:

~~~~text
  ArtifactId (32 bytes)
       │  = BLAKE3(encoded manifest)
       ▼
  Manifest: total_len, chunk_size, [hash_0, hash_1, ..., hash_n], file_hash
       │                    │
       │                    │  hash_i = BLAKE3(chunk_i bytes)
       ▼                    ▼
  exact length + exact bytes of every chunk, and of the whole file
~~~~

*Figure 1.3 · Each arrow is a cryptographic hash. To check a chunk you need the ID and the manifest; you never need to trust the peer that supplied either.*

This gives Parcel its **two-step verification rule**, stated in the module documentation and enforced in several places:

1. Accept a manifest from anyone only if `blake3(encode(manifest)) == requested_id`.
2. Accept a chunk only if its length and `blake3(chunk)` match the corresponding entry in the verified manifest.
3. After assembly, check `blake3(whole_file) == manifest.file_hash`.

Open `src/content.rs` at `Manifest::verify_chunk` and read it alongside `chunk_range`:

~~~~rust
let (_, expected_len) = self.chunk_range(index)?;
if data.len() != expected_len {
    return Err(ManifestError::ChunkLengthMismatch {
        index,
        expected: expected_len,
        got: data.len(),
    });
}
if *blake3::hash(data).as_bytes() != self.chunk_hashes[index as usize] {
    return Err(ManifestError::ChunkHashMismatch(index));
}
Ok(())
~~~~

The length check comes first for a mundane but important reason: for the last chunk of a file, the expected length may be less than 1 MiB, and a full-size delivery is wrong even if its first bytes happen to match. Checking length before hashing also lets Parcel reject an oversized or truncated message quickly. This is the single verification rule shared by both peer downloads and origin downloads — the store calls it on write, and again on read. No source gets a special path.

Notice what the ID does *not* do. It does not say who authored the file, does not encrypt it, and does not authorise anyone to fetch it. It only says "whatever bytes hash to this value are the bytes this manifest describes." Authorization is a separate concern, handled much later by the roster in Chapter 5. Confusing integrity with authorization is one of the easiest mistakes in this domain; Parcel keeps them on separate boundaries.

## Decoding untrusted input without being tricked into allocating

The manifest arrives from a peer or an origin server that we do not trust. A naive decoder might read `total_len` and immediately allocate a vector to hold that many chunks. A malicious 32-byte ID could claim an artifact of 2^64 bytes, and the decoder would try to allocate exabytes before checking anything. `Manifest::decode` in `src/content.rs` is written as a sequence of increasingly specific checks, and the *order* is the point.

Open it now and follow the checks in order:

1. At least `HEADER_LEN` (25) bytes, or `Truncated { needed: 25, got }`.
2. First eight bytes equal `MAGIC`, or `BadMagic`.
3. `version == FORMAT_VERSION` (1), or `UnsupportedVersion(v)`. Rejecting unknown versions explicitly prevents silently misreading a future format.
4. `chunk_size == CHUNK_SIZE`, or `BadChunkSize`. Parcel fixes the chunk size per format version rather than letting each manifest choose one.
5. `total_len <= MAX_ARTIFACT_SIZE` (64 GiB), or `ArtifactTooLarge`.
6. `chunk_count == chunk_count_for(total_len)`, or `WrongChunkCount { declared, expected }`. This is the crucial consistency check: a declared length and a declared number of chunks must agree, so a short byte string cannot claim a million chunks.
7. Exact total size `HEADER_LEN + chunk_count * 32 + 32`: shorter is `Truncated`, longer is `TrailingBytes`. Trailing bytes are rejected rather than ignored, so two encodings of "the same" manifest can never coexist.

Only after step 7 does `Vec::with_capacity(chunk_count as usize)` run. By then `chunk_count` is bounded by 65,536 and the input buffer is already known to contain the bytes for all of them. There is no path from untrusted input to an unbounded allocation.

`ManifestError` gives each of these a distinct variant. That is not just for nice error messages: the tests use the variants as a diagnosis tool. Read `distinct_errors_for_corruption` as an argument — it takes a good encoded manifest and flips one field at a time (magic, version, chunk size, chunk count, truncation, an extra trailing byte), asserting that each produces a *different* diagnosable error. If two corruptions collapsed into one generic "bad manifest," an operator or a test could not tell which invariant broke.

## Building a manifest without loading the file

Publishing a 2.4 GB model must not read 2.4 GB into memory. `build_manifest<R: Read>(reader, total_len)` streams the file with one reusable 1 MiB buffer, feeding bytes into a single `blake3::Hasher` for `file_hash` and hashing each chunk separately for `chunk_hashes`. Its memory use is flat: one chunk buffer plus the hash list.

Look at the inner loop where it fills a chunk:

~~~~rust
let want = (remaining.min(CHUNK_SIZE as u64)) as usize;
let mut filled = 0;
while filled < want {
    let n = reader.read(&mut buf[filled..want])...?;
    if n == 0 {
        return Err(ManifestError::ChunkLengthMismatch { ... });
    }
    filled += n;
}
~~~~

Why the inner `while` loop instead of a single `read_exact`? The documentation says it plainly: short reads are normal for files, pipes, and network streams. A `Read` implementation is allowed to return fewer bytes than requested without anything being wrong; treating a short read as an error would make the publisher reject valid sources. `n == 0` before `filled == want` means the source genuinely ended early, which *is* an error worth reporting, with the expected and actual byte counts attached.

The `boundary_sizes` test exercises the edges of this arithmetic: a file of exactly one chunk (1 MiB), and a file of one byte over (2 chunks, with the second expected to be one byte long). It also checks that handing chunk 0 of the two-chunk file to `verify_chunk` produces `ChunkLengthMismatch { expected: 1 MiB, got: 1 }`. Those boundary cases are where off-by-one errors in `chunk_range` and `chunk_count_for` would show up.

## The ID in different clothing

`ArtifactId` is a 32-byte array, but it appears in three different representations depending on where it travels. On the libp2p wire and in Kademlia record keys, it is the raw `[u8; 32]` — compact, fixed-size, no parsing. In JSON IPC messages, SQLite rows, URLs to the origin, and on the command line, it is 64 lowercase hex characters. `ArtifactId` implements `Serialize` and `Deserialize` by converting to and from hex strings, and `from_hex` accepts either case on input. `short()` takes the first six bytes (12 hex characters) for logs and progress output, which is why the CLI prints an ID truncated to 12 characters while a transfer is running.

This is a small instance of a broader discipline in Parcel: define one canonical value, and convert at the edges. Confusion arises when a converted form is mistaken for the canonical one — exactly what the `Manifest` struct's serde warning guards against.

## Reading the failing tests as evidence

Three of the ten unit tests in `src/content.rs` fail in this snapshot. Two are straightforward placeholders: `EMPTY_ID` and `HELLO_ID` still contain the strings `"replace-me-empty"` and `"replace-me-hello"`. Running the tests prints the real IDs derived from the canonical encoding:

| Input | Computed `Manifest::id()` | Constant in the test |
|---|---|---|
| empty file | `b39719ccc2bd3bc2eb3f45eaec6fe2650308f18903d80db34ebb5103de3bb64c` | `"replace-me-empty"` |
| `b"x"` (1 byte) | `e9f29b9705ba10871e9c55fb4625a1b9c8e6d295ee2542a21b47754523a43043` | `"replace-me-hello"` |

*Table 1.1 · The canonical encoding is deterministic; the test vectors have not yet been filled in.*

The third failure is more interesting because it exposes a boundary of the `MAX_ARTIFACT_SIZE` rule. `rejects_declared_length_that_would_allocate_huge_manifest` takes an empty file's encoded manifest, patches `total_len` to `MAX_ARTIFACT_SIZE`, and expects `ArtifactTooLarge`. But `decode` checks `total_len > MAX_ARTIFACT_SIZE` — a strict inequality, so the maximum size itself is *allowed*. Decoding therefore continues to step 6, finds `declared = 0` chunks against `expected = 65536`, and returns `WrongChunkCount { declared: 0, expected: 65536 }`. The test's premise (that `MAX_ARTIFACT_SIZE` is rejected) and the implementation's boundary (that it is inclusive) disagree. Nothing here makes the allocation unsafe: step 6 still catches the inconsistent count before any allocation. But the mismatch is a real unresolved edge in the tree, and worth knowing if you are asked whether a 64 GiB artifact is legal. By the code as written, it is.

> **Challenge · A manifest with the right ID but different hashes?**
>
> A peer sends you a manifest whose `id()` equals the ID you requested, but you already hold a manifest for that ID with different `chunk_hashes`. Can both be valid? Work out what would have to be true of BLAKE3 for that to happen, and name which step of verification would fail if the impostor's chunk hashes were used.
>
> *Hint:* `ArtifactId` is `BLAKE3(encode(manifest))`. A second manifest with the same ID but different bytes is a hash collision. If its hashes were accepted, the chunk check in step 2 would reject almost every real chunk from the true artifact, so the impostor could not make you accept corrupt data — it could only make the artifact unobtainable. This is why the store's `store_manifest` and `get_manifest` treat a mismatch between stored manifest bytes and the requested ID as `StoreError::Corruption`, a subject for Chapter 2.

## What we can now say

Given a 32-byte artifact ID and its canonical manifest, we can verify any chunk from any source, with no opinion about who that source is. That is the guarantee every later layer consumes: the network layer can safely carry untrusted bytes, the scheduler can freely switch sources mid-download, and the store can serve chunks it re-verifies on read.

We have not yet said where the manifest comes from (Chapter 3 and Chapter 6), nor where verified chunks live so they survive a restart. A hash is only as good as the storage that remembers it. Next we open the local content store and examine the crash-safety invariant that turns "verified" into "durably ours."

---

[Next → Chapter 2 · A store that never lies](02-content-store.md)
