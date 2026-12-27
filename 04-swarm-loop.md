# One task owns the conversation

A libp2p `Swarm` is not an object you can call from anywhere. It only makes progress while something polls it, and its state is mutable: connection tables, pending substreams, routing state. If several tasks tried to drive it at once, they would fight over that state, and any task that paused to read a 1 MiB chunk from disk would stall *every* connection passing through the swarm.

Parcel's solution is to give the swarm to exactly one Tokio task, `swarm_loop` in `src/net.rs`, and let the rest of the daemon talk to it through a command channel. This chapter follows that design from its consequences. We will see why two ordinary requests — Ada's and Ben's — force the loop to keep a table of outstanding asks, why a timeout has to do some of the same work as a successful reply, and how an inbound upload request gets answered without ever blocking the loop. By the end you should be able to trace a reply from the network to the exact waiting task, and state precisely what Parcel's upload backpressure does and does not guarantee.

## An actor with one mailbox

The shape is the classic **actor** pattern: one owner for mutable state, a mailbox of commands, and reply channels back to callers.

~~~~text
  scheduler / daemon / origin code
        │  NetHandle::call  (mpsc::Sender<NetCommand>)
        │  command + oneshot::Sender<Result<T, NetError>>
        ▼
  ┌─────────────────────────────────────────────────────────┐
  │ swarm_loop  (one Tokio task; owns Swarm<ParcelBehaviour>)│
  │   pending: HashMap<OutboundRequestId, PendingRequest>    │
  │   kad_queries: HashMap<QueryId, PendingRequest>          │
  │   upload_permit: Semaphore(MAX_UPLOADS = 8)              │
  │   connected, known_addrs, discovered_via                 │
  └──────┬──────────────────────────────────┬───────────────┘
         │ select! over 4 branches          │ spawn_blocking
         ▼                                  ▼
   libp2p behaviours / network       store reads (sync, off-loop)
         ▲                                  │
         └────── inbound_rx ◄───────────────┘ LoadedResponse
~~~~

*Figure 4.1 · One task owns the swarm and all mutable networking state. Nothing outside `src/net.rs` sees a libp2p type; blocking store work happens on separate threads and reports back through a channel.*

`NetHandle` is a cloneable wrapper around `mpsc::Sender<NetCommand>` (channel capacity 256). Every module outside `src/net.rs` holds a `NetHandle`, never a `Swarm`, which is why `src/net.rs`'s module comment says the scheduler and origin client are testable without a network.

Read `NetHandle::call` to see the reply convention:

~~~~rust
let (tx, rx) = oneshot::channel();
self.tx.send(make(tx)).await.map_err(|_| NetError::Closed)?;
rx.await.map_err(|_| NetError::Closed)?
~~~~

A `oneshot` channel carries a single value from one sender to one receiver. The caller keeps `rx`, sends the command with `tx` attached, and awaits the result. Request-like commands carry `oneshot::Sender<Result<..., NetError>>`; `Announce` and `Shutdown` need no reply. If the swarm task has exited and dropped the receiver end of the command channel, `send` fails and the caller gets `NetError::Closed`. If the task dies while holding a command's `tx`, dropping it makes `rx.await` fail with the same error.

## Deriving the table of outstanding asks

Let's build the correlation mechanism from a simple case, the way the code's author had to.

Imagine one request in flight. Ada asks for chunk 3. We remember "one reply expected, send it to Ada." That is cheap; we could even discard her name the moment the reply arrives.

Now let Ben ask for chunk 8 on the same connection, before Ada's reply returns. Both requests go to the same machine, and both replies come back as `SwarmEvent`s on the same event loop. A reply arrives carrying a perfectly good chunk. Whose desk should we put it on?

A queue keyed by arrival order ("first reply to Ada, second to Ben") works until the other machine happens to have chunk 8 ready while it is still looking for chunk 3. Both deliveries are then wrong, and not a single byte was lost in transit. We could make Ben wait for Ada to finish, but we started sending multiple requests precisely so one slow read would not hold up the rest.

So write the chunk number beside each name. Ada → 3, Ben → 8. That survives out-of-order replies. Now let Ben change his mind and ask for chunk 3 too, while Ada's request times out and Ben's succeeds. Which of the two entries marked "3" should the timeout erase?

We need a name for the *act of asking*, distinct from what was asked. Give Ada's request the local number 41 and Ben's 42. These are labels for our experiment; watch them fill in as you go:

**Table 4.1 · Each completion crosses out one outstanding request.**

| Event | Still waiting | Recipient |
|---|---|---|
| Ask 41 | 41 → Ada | — |
| Ask 42 | 41 → Ada, 42 → Ben | — |
| Reply 42 | 41 → Ada | Ben |
| Timeout 41 | empty | Ada |
| Another completion for 41 | empty | — |

That last row is a test we invented for our own bookkeeping. The library does not promise that a second completion for the same number can arrive; we want to know what *our* data structure would do if it did.

## Who writes the number on the receipt?

Open `src/net.rs` at `handle_command` and find the `NetCommand::RequestChunk` arm:

~~~~rust
let req_id = swarm
    .behaviour_mut()
    .rr
    .send_request(&peer, Request::Chunk { id: id.0, index });
pending.insert(
    req_id,
    PendingRequest::Rr {
        reply: RrReply::Chunk(reply),
        expect: ExpectedResponse::Chunk,
    },
);
~~~~

Here is where the division of labor matters. In libp2p's `request-response` behaviour (version `0.30.0`, pulled in by `libp2p = 0.57.0`), `send_request` returns an `OutboundRequestId`, and the response or outbound-failure event carries that same ID back. The library can tell us "this is the answer to 42." It has no idea who Ben is. The `id` inside `Request::Chunk` identifies the *artifact*; `req_id` identifies *this particular attempt*. Two tasks may ask for the same artifact and the same chunk index, and they get different `req_id`s.

Where did "Ben" come from? Look back at `NetHandle::call`: the `oneshot::Sender` that the caller created. By the time we reach `pending.insert`, that sender is wrapped in `RrReply::Chunk(reply)`. The "name" in our table is really a route to wake up a specific waiting task. Alongside it, `expect: ExpectedResponse::Chunk` records what shape of answer we owe Ben — the context needed for `validate_response` from Chapter 3.

The same pattern serves `NetCommand::FindProviders`, with a different key and a different payload. Kademlia provider queries return a `kad::QueryId`, stored in `kad_queries` as `PendingRequest::Providers { senders, found }`. Because several callers can ask for the same provider key, `senders` is a vector of reply channels and `found` accumulates the roster-filtered peers seen so far. The provider flow returns whatever was found both when the final query step arrives (`step.last`) and when the query errors — discovery is best-effort, and partial answers are useful.

## Why a lookup is not enough

In `src/net.rs`, find the `Message::Response` arm of `handle_swarm_event`. Before reading the next lines, decide which operation on a Rust `HashMap` both retrieves Ben's route and crosses his entry off our list:

~~~~rust
if let Some(PendingRequest::Rr { reply, expect }) = pending.remove(&request_id)
{
    reply.finish(validate_response(expect, response));
}
~~~~

`HashMap::remove` takes the entry out and returns its value inside `Some`. A second attempt to remove the same `request_id` finds `None`. By contrast, `get` would leave the entry in place and hand back only a borrowed reference, which cannot be passed to `RrReply::finish(self, ...)` because `finish` takes ownership of the reply. `remove` is what gives us the "crossed out" column of Table 4.1.

Where we stored "Ben," Parcel kept a pair: `reply` knows how to reach the waiting task, and `expect` describes what answer we owe. The pattern opens that pair only when the entry is a `PendingRequest::Rr`. If a response carries the right `request_id` but the wrong shape — say a `Manifest` answer to a `Chunk` request — `validate_response` returns `Err(NetError::Protocol(...))`, and `reply.finish` still sends that error back to Ben. Removing the entry *before* validation guarantees that Ben hears about the failure rather than hanging.

Now find the other `pending.remove` in `handle_swarm_event`, in the `OutboundFailure` arm:

~~~~rust
if let Some(PendingRequest::Rr { reply, .. }) = pending.remove(&request_id) {
    reply.finish(Err(match error {
        libp2p::request_response::OutboundFailure::Timeout => NetError::Timeout,
        other => NetError::Outbound(other.to_string()),
    }));
}
~~~~

A timeout or dial error needs the same route home, even though no bytes arrived. That is why a timeout does part of the same work as a successful reply: both consume the one entry that leads back to the caller. `RrReply::finish` then dispatches on the `(self, result)` pair, decoding a manifest, returning a chunk map or raw bytes, or sending `Err(err)` through the appropriate oneshot sender. Each `let _ = tx.send(...)` deliberately ignores send failure — if the caller's task was cancelled and dropped `rx`, there is nobody left to notify.

So what crossing out the entry buys us is precise: between insertion and any reuse of that `request_id`, at most one completion can take the route back to the caller. It does *not* guarantee that every caller hears back if the loop itself stops: on shutdown, `pending` is simply dropped, which drops the oneshot senders and lets callers observe `NetError::Closed`. There is also no separate timer on the oneshot wait in `NetHandle::call`; the deadline comes from libp2p's `REQUEST_TIMEOUT` (30 s) producing an `OutboundFailure`, plus the scheduler's own shorter `peer_chunk_timeout` around `request_chunk` (Chapter 8).

## Keeping blocking work off the loop

So far we have followed *outbound* requests, which are cheap to start. Now consider an *inbound* request: a peer asks us for a 1 MiB chunk. Reading it from SQLite-backed disk and verifying its BLAKE3 hash takes real time. If the swarm loop did that inline, every other connection would freeze while one disk read ran. The module rule is absolute: no disk I/O or hashing inside the loop.

Follow the `Message::Request` arm of `handle_swarm_event`. The loop first tries to take one of eight permits from a `Semaphore` created in `swarm_loop` as `MAX_UPLOADS = 8`:

~~~~text
t=0   Request::Chunk arrives at swarm_loop
      ├─ try_acquire_owned() fails (8 permits held) ──► send Response::Busy, return to loop
      └─ permit acquired
           └─ spawn_blocking: hold permit, optional delay, serve_request(&store, ...)
                t=... worker finishes, tx.try_send(LoadedResponse)
                     └─ permit dropped when worker exits
      loop's select! receives LoadedResponse
           └─ if channel.is_open(): rr.send_response(channel, response)
~~~~

*Figure 4.2 · An inbound request's path. The loop stays free to handle other events while the blocking worker holds a permit; the permit returns when the worker exits, not when the response is sent.*

Read the successful branch carefully:

~~~~rust
tokio::task::spawn_blocking(move || {
    let _permit = permit;
    if !delay.is_zero() {
        std::thread::sleep(delay);
    }
    let response = serve_request(&store, request);
    let _ = tx.try_send(LoadedResponse {
        peer,
        channel,
        response,
    });
});
~~~~

The `move` closure carries the owned permit, a clone of the `ContentStore`, the libp2p `ResponseChannel<Response>`, and a clone of `inbound_tx` onto a blocking thread pool. `let _permit = permit;` looks like an unused variable, and that is exactly its job: the binding keeps the permit alive until the closure exits, at which point dropping it returns capacity to the semaphore. If the permit were released when `handle_swarm_event` returned, the semaphore would count only the microseconds it took to submit the job, not the disk read itself. `upload_delay_ms` is an artificial sleep used by the acceptance harness to make "killed mid-transfer" deterministic; in normal runs it is zero.

`serve_request` is a plain match over the three `Request` variants, calling `store.get_manifest`, `store.present_chunks`, or `store.read_chunk` and mapping `Ok(None)` to `Response::NotFound` and errors to `Response::Error(e.to_string())`. All of it is synchronous, which is why it belongs on the blocking pool.

The result travels back as a `LoadedResponse { peer, channel, response }` on `inbound_rx` (capacity `MAX_UPLOADS * 2 = 16`). The `inbound_rx.recv()` branch of `swarm_loop`'s `tokio::select!` checks `loaded.channel.is_open()` and calls `swarm.behaviour_mut().rr.send_response(loaded.channel, loaded.response)`. A closed channel means the requester gave up; sending would fail, so the loop logs a warning and moves on.

## Eight tickets — and the limit of the analogy

Picture eight tickets in a bowl. Take one before starting an upload job; return it when the job finishes. If the bowl is empty, you do not wait — you immediately tell the caller you are busy. Remember who would be waiting if you did: the same task that must handle everyone else's replies and commands. That is why `try_acquire_owned` pairs with an immediate `Response::Busy` and `return true` (keep the loop alive), rather than `acquire_owned().await`, which would stall the entire node.

Here is a subtle limit to the ticket analogy. Follow the worker to `tx.try_send`, then look at `send_response` in `swarm_loop`. A worker can finish and drop its permit *before* the loop has sent a single byte of that response over the network. The eight permits bound blocking jobs holding permits; they do not guarantee that at most eight replies are traveling over the network, nor that at most eight are queued in `inbound_rx`. And because the worker uses `try_send` on a channel of capacity 16, a burst that fills that channel causes the worker to silently drop its `LoadedResponse` — the requester will eventually see a timeout rather than a `Busy`. A bounded queue would absorb a short burst and spare the ninth caller a retry, but it would need its own capacity limit and a policy for stale responses. Parcel chooses fast rejection at the request boundary and a small internal channel; the cost is visible on the far end when `validate_response` turns `Response::Busy` into `NetError::Protocol("peer busy")`, which the scheduler then classifies (Chapter 8).

> **Common misconception · "Busy means the peer is broken"**
>
> `Response::Busy` is healthy backpressure: the peer has eight disk reads in flight and is telling you to retry later. It becomes a problem only when a caller mistakes it for "this chunk is not available." In `spawn_fetch` (`src/scheduler.rs`), `NetError::Protocol(_)` — including `Busy` — is mapped to `FailureKind::NotFound`, whose handler removes that chunk from the peer's advertised set. We will return to that interaction in Chapters 8 and 10.

## The loop's four concerns

`swarm_loop` is one `tokio::select!` with four branches:

1. `swarm.select_next_some()` → `handle_swarm_event`, which updates connection/discovery state, handles inbound and outbound protocol messages, and collects Kademlia results.
2. `cmd_rx.recv()` → `handle_command`, or break on `NetCommand::Shutdown` / a closed channel.
3. `inbound_rx.recv()` → send a `LoadedResponse` through `rr.send_response`.
4. `tick.tick()` every 500 ms → retry dialing configured bootstrap peers that are not connected and are allowed by the roster.

That periodic tick matters for resilience. A bootstrap peer that restarts or a transient network blip should not leave the node isolated forever; redialing on a short interval heals the connection without any external intervention. Notice also that `handle_swarm_event` returns a `bool` to signal whether the loop should break. In this snapshot every path returns `true`, so shutdown actually happens through branch 2; the boolean is a hook that is currently unused.

Shutdown itself has two entry points. `NetNode::shutdown(self)` sends `NetCommand::Shutdown` and awaits the task handle, which is what `Daemon::run` calls during clean exit (Chapter 9). `NetHandle::shutdown(&self)` sends the same command without awaiting; it cannot wait on a task it does not own. When the loop breaks, its local maps (`pending`, `kad_queries`) and the `upload_permit` are dropped, cancelling any outstanding routes back to callers.

## Design note · Why one task instead of many

A plausible alternative is to hand out a `Swarm` behind a `Mutex`, letting any task call it directly. That would avoid the command/reply plumbing, but it would put a global lock around every poll and every event handler, and would make it easy for a long-running handler to hold the lock while doing something slow. A second alternative is to spawn a fresh task per request with its own swarm connection, giving up libp2p's shared connection pool and discovery state.

The single-owner actor chooses determinism and locality: event handling is sequential, mutable state has one owner, and the "no blocking in the loop" rule is enforceable by inspection. The price is the indirection of `NetCommand` + `oneshot` + `pending` + `LoadedResponse`, and the fact that every inbound upload must take the `spawn_blocking` detour. Given a private team of ~30 nodes and 1 MiB chunks, that price is small and buys a network layer whose concurrency can be reasoned about in one file.

## What we can now say

We can now follow any outbound request from a `NetHandle` method to the exact waiting task, whether it succeeds, returns a protocol error, or times out, and explain why out-of-order replies cannot be confused. We can also explain why an inbound chunk request cannot freeze the node and what `Busy` means.

One question remains before any bytes move: how does our daemon find peers in the first place, and why is it allowed to talk to them at all? That brings us to identity, discovery, and the roster in Chapter 5.

---

[Next → Chapter 5 · Who is allowed to speak](05-identity-and-trust.md)
