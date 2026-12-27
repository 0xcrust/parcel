# Introduction: the problem and the shape of the answer

Thirty developers on one team keep downloading the same large files: a 2.4 GB model, a nightly database snapshot, a release binary. Every download hits the same origin server. Thirty downloads of a 2.4 GB file mean 72 GB out of one machine, even when half the team sits in the same office and several people already have the file.

Parcel's answer is to let anyone who holds an artifact — or even just *part* of one — become a source for everyone else. The origin stays in place as the fallback and the authority on names. The question this book is built around is not "how do you send bytes between two peers"; it is harder than that:

> **How do you get one large immutable file onto many machines using untrusted peers plus a fallback server, saving substantial origin bandwidth without ever accepting a corrupted byte or letting a transfer stall forever?**

Every chapter is a piece of that answer. The constraints pull against each other. Trusting peers saves bandwidth but invites corruption, so we need a way to check bytes that does not depend on who sent them. Waiting patiently for peers saves origin bandwidth but risks stalling, so we need a policy that knows when to give up and use the server. Serving partial downloads lets five simultaneous fetches help one another instead of all leaning on the origin, but it means the network layer must never block on disk. And all of this has to survive a process restart, a disconnected colleague, or a `kill -9`.

## Contents

[Introduction](#introduction-the-problem-and-the-shape-of-the-answer)

**Part I · Establish what can be trusted**

- [Chapter 1 · Naming a file by its contents](01-content-identity.md)
- [Chapter 2 · A store that never lies](02-content-store.md)

**Part II · Ask a neighbour for bytes**

- [Chapter 3 · Three questions for a neighbour](03-wire-protocol.md)
- [Chapter 4 · One task owns the conversation](04-swarm-loop.md)
- [Chapter 5 · Who is allowed to speak](05-identity-and-trust.md)

**Part III · Fill the gaps with an origin**

- [Chapter 6 · The origin and the hazards of Range requests](06-origin.md)

**Part IV · Choose, coordinate, deliver**

- [Chapter 7 · Deciding who fetches what](07-scheduling-policy.md)
- [Chapter 8 · Turning decisions into bytes](08-download-driver.md)
- [Chapter 9 · A conversation through a socket](09-daemon-and-cli.md)

**Putting it together**

- [Chapter 10 · One gigabyte, five nodes, one dead peer](10-system-in-action.md)

[Source index](source-index.md)

## Who this book is for

You should be comfortable with basic programming — variables, functions, conditionals, loops, structs, and the idea of a network request. You do *not* need prior Rust, SQLite, libp2p, cryptography, or distributed-systems experience. Where the code leans on one of these, the chapter teaches the part you need before asking you to judge a decision that depends on it.

This is a book about **one implementation**, not a survey of peer-to-peer systems. We read Parcel's actual files. When a design has a credible alternative, we compare them under the same conditions; when the code has an unresolved flaw, we say so and show you how to find it. A reader who finishes should be able to explain the system to a colleague, trace one chunk from a terminal command to a verified file on disk, diagnose a failure by naming the boundary that broke, and predict what would have to change if the requirements changed.

## The source this book describes

The working tree has **no Git commit** on `master`; all source is untracked. The snapshot described here is the 13 Rust files under `src/` plus `Cargo.toml` and `Cargo.lock` (5,509 lines of Rust), fingerprinted together with SHA-256 `456564cd5ac1763bc0ad085eb51fcb97791c8686967bd58572a2be3e8db0841d`. The design notes in `docs/` and `README.md` provide stated intent; `src/` is the authority for what actually happens. `parcel-guide/` and `target/` are separate from this build.

The relevant pinned dependencies in `Cargo.toml` are `tokio = 1.55.0`, `libp2p = 0.57.0` (QUIC, request-response with CBOR, identify, kad, mdns, ping, allow-block-list, relay), `blake3 = 1.8.9`, `rusqlite = 0.37.0` (bundled), `reqwest = 0.12.28`, `axum = 0.8.9`, `clap = 4.5.58`, and `tokio-util = 0.7.16`.

An honest note on the state of the tree: `cargo test --offline --locked` compiles cleanly with two dead-code warnings and runs 10 unit tests, of which **7 pass and 3 fail**. The failures are in `src/content.rs`: two pinned-ID constants still read `"replace-me-empty"` and `"replace-me-hello"`, and one test expects `MAX_ARTIFACT_SIZE` itself to be rejected when the check uses a strict `>`. Section 1.6 walks through all three. We keep the source intact and point out rough edges where they illuminate the design, rather than quietly fixing them.

## How to read alongside the code

Source visits in these pages give you a **destination and a question**. For example: "Open `src/net.rs` at `handle_swarm_event`. Find both calls to `pending.remove`. Which outcome can clear a request without delivering any bytes?" Pause and answer before reading on. Line numbers shift as code changes, so search for the symbol and a distinctive expression rather than trusting a line number. Every excerpt here was checked against the snapshot above.

The book is organized in layers, and each layer earns the one above it:

- **Part I** establishes what is true about a file's bytes (Chapter 1) and what the local disk promises (Chapter 2). Everything later depends on those two guarantees.
- **Part II** builds peer-to-peer transfer on top: the three-question wire protocol (Chapter 3), the single task that owns the libp2p swarm and its backpressure (Chapter 4), and the identity, discovery, and roster rules that decide who may connect (Chapter 5).
- **Part III** covers the HTTP origin (Chapter 6), including the range-request traps that make fallback downloads safe.
- **Part IV** turns all the sources into one decision: the pure scheduling policy (Chapter 7), the async driver that executes it (Chapter 8), and the daemon plus CLI that a person actually operates (Chapter 9).
- **Chapter 10** follows a complete 1 GiB, five-node transfer with one serving node killed mid-flight, and revisits every assumption that made the result possible.

## The architecture at a glance

~~~~text
  terminal                    local machine (one daemon process)
  ┌────────┐  Unix socket     ┌─────────────────────────────────────────┐
  │ parcel │ ──JSON frames──► │ Daemon: owns store, swarm, origin, jobs │
  │  CLI   │ ◄──progress──── │                                         │
  └────────┘                  │  ┌──────────────┐   ┌───────────────┐  │
                              │  │ Download     │   │ ContentStore  │  │
                              │  │ scheduler    │──►│ files + SQLite│  │
                              │  │ (pure policy │   │ (verifier +   │  │
                              │  │  + driver)   │   │  durable rows)│  │
                              │  └───┬──────┬───┘   └───────▲───────┘  │
                              └──────┼──────┼───────────────┼──────────┘
                                     │      │               │ serve verified
                              libp2p │      │ HTTP Range    │ chunks
                              QUIC   │      │               │
                                     ▼      ▼               │
                              ┌──────────┐ ┌──────────┐     │
                              │ Peers    │ │ Origin   │     │
                              │(partial  │ │(authority│     │
                              │  or full)│ │ for names)│    │
                              └────┬─────┘ └──────────┘     │
                                   └──── bytes ──────────────┘
~~~~

*Figure 0.1 · The daemon owns all state; the CLI is only a remote control. Peers and origin both produce bytes. One verifier — `Manifest::verify_chunk` inside the store — decides what enters disk.*

Notice two structural facts that the rest of the book unpacks. First, the CLI is disposable: if its terminal closes, the job keeps running because the daemon owns the download task. Second, sources only *produce* bytes; there is no protocol message that pushes bytes into someone's store. The receiver pulls, verifies, and writes. That single decision keeps untrusted data on one side of a well-defined boundary.

## An early encounter

Before we build up the machinery, let's follow one real command far enough to see the whole shape. Suppose a colleague has published a model under the name `llama-model`, and you run:

~~~~sh
parcel daemon
parcel fetch llama-model
~~~~

What happens? The CLI parses arguments, computes a path for the daemon's Unix control socket, connects, and sends a JSON `Request::Fetch` framed with a four-byte length prefix (`src/ipc.rs`). The daemon receives it, asks the origin what artifact ID the name `llama-model` currently points to, and loads the canonical manifest for that ID — from its local store, or the origin, or Kademlia providers plus a direct request to a peer (`src/daemon.rs:resolve`, `load_manifest`). A manifest is a small file describing every 1 MiB chunk of the artifact by its BLAKE3 hash; the ID is the hash of the manifest itself. At this point the daemon knows *exactly* what bytes it is looking for, before receiving a single one.

It starts (or joins) a download task and streams `ProgressEvent`s back over the socket. That task maintains a `SchedulerPolicy`: it asks connected peers which chunks they hold, ranks missing chunks by how few peers advertise them, and assigns chunks to peers with free pipeline slots, falling back to HTTP Range requests from the origin only after a grace period and a per-chunk jitter (`src/scheduler.rs`). Each chunk arrives as raw bytes from a peer or a range from the origin. Before anything is written, `Manifest::verify_chunk` checks its exact length and BLAKE3 hash (`src/content.rs`). The store writes it at its natural offset with positional I/O, flushes, and only then records the chunk as present in SQLite (`src/store.rs`). Verified chunks are served to other nodes immediately, even while the download continues.

When the last chunk lands, the daemon checks the whole assembled file against the manifest's whole-file hash, promotes the file from `partial/` to `complete/`, writes your output path atomically, and sends `ProgressEvent::Done` with the byte counters. The CLI prints the report from the README:

~~~~text
Artifact       llama-model
Size           2.4 GB
Peer sources   4
From peers     1.9 GB
From origin    0.5 GB
Origin saved   79.2%
~~~~

Every number in that report comes from a specific decision we will examine. Why 1 MiB chunks? Because a 2.4 GB file is about 2,300 of them, small enough that losing one in-flight chunk is cheap to retry and the manifest stays around 74 KiB. Why verify chunks individually *and* the whole file? Because one check catches a lying peer, the other catches our own assembly bugs. Why serve partial files? Because otherwise four simultaneous fetches of the same model all lean on the origin. Why a grace period before using the origin? Because peers need a moment to be discovered and to advertise their chunks.

We are ready to start at the bottom of the stack, where the guarantee that makes all of this possible is created: the content identity.

---

[Next → Chapter 1 · Naming a file by its contents](01-content-identity.md)
