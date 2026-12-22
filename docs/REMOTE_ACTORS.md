# Remote actor delivery over HTTP

How one mxloom node hands a message to an actor that lives on another node -
exactly once, in order, and without losing anything when the network drops or
a node crashes. The executable reference for this spec is
`tools/remote_sim.py` (`python3 tools/remote_sim.py 300` runs 300 random
scenarios); the tables below mirror it.

## The shape of it

A message travels as an HTTP POST:

```
POST /v1/actors/{to}/messages
```

with the actor's existing XML envelope as the body:

```xml
<message id="..." from="..." to="..." type="..." corr="..." seq="...">
```

Actors are named `actor@node`. Who the sender really is comes from the
connection itself - mTLS or a bearer token - never from a header or from the
`from` field the caller wrote.

Two pieces of durable state make the guarantee work. Each sending node keeps
an **outbox** plus a **sequence number per (from, to) pair**. Each receiving
node keeps, per pair, the **next sequence it expects**, a **bounded buffer**
for messages that arrive out of order, and **tombstones** for sequences that
will never be delivered. All of it survives a crash - that is the whole point.

## Receiving a message

The checks run in this order; the first one that matches wins.

| # | Check | Answer | What changes |
|---|---|---|---|
| 1 | credential invalid | 401 | nothing |
| 2 | `from`'s node != authenticated node | 403 | nothing (a peer must not be able to move another actor's sequence) |
| 3 | (from, to, seq) is a recorded tombstone | 404 | nothing |
| 4 | seq < expected | 200 (duplicate) | nothing |
| 5 | seq >= expected + WINDOW | 429 | nothing (bounds memory) |
| 6 | already buffered | 202 | nothing |
| 7 | unknown actor / body too large | 404 / 413 | **tombstone seq** (the stream must not gap), drain |
| 8 | seq == expected and mailbox full | 429 | nothing |
| 9 | otherwise | 202 | **durable write first**, then drain in order |

Worth calling out:

- `202` is sent only after the durable commit. A crash between the commit and
  the response is safe: the sender retries and gets `200`.
- A message that can never be delivered (unknown actor, too large) is
  **tombstoned**, not silently dropped. If the stream gapped, every later
  message would look out of order forever.
- `401` and `403` are different failures: `401` is a bad credential; `403` is
  a valid node trying to send as an actor that belongs to a different node.
- `429` is flow control, not failure: the sender is either too far ahead of
  the window or the receiver's mailbox is full.

After a `202` the receiver drains: while the buffer holds the expected
sequence, skip tombstones and deliver in order into the mailbox, and stop as
soon as the mailbox has no room.

## Sending a message

The sender works through its outbox in sequence order and never runs more
than WINDOW messages ahead of the lowest unacknowledged one (WINDOW is 8 in
the simulator).

| Answer | What the sender does |
|---|---|
| 200 / 202 | done - delete from the outbox |
| 404 / 413 | dead-letter it (and tell the origin actor), delete |
| 429 | back off, keep |
| 401 / 403 | **pause the link**, keep every message, alert. Never dead-letter on auth failure. |
| timeout / refused / 5xx | exponential backoff with a cap, keep |

The rule to remember: an auth failure pauses the link and keeps everything;
a permanent answer (`404`/`413`) is the only reason to give up on a message.

## Invariants

The simulator checks all of these at quiescence, over 300 seeds with drops,
duplicates, delays, partitions, crashes, bad credentials, spoofing and
bursts:

1. No loss: sent = consumed + dead-lettered.
2. No duplicate delivery.
3. Per-(from, to) order preserved.
4. A message is never both delivered and dead-lettered.
5. A spoofed `from` is never delivered.
6. Receiver buffer per pair <= WINDOW; mailbox never above capacity.
7. Liveness: after healing, everything drains.

These are not vacuous - each mechanism is load-bearing. With dedup,
tombstones, the `from` check or the window removed, 59, 26, 57 and 31 of 60
seeds fail respectively.

## Still open

- Receiver state must be ONE Store transaction per accepted message (pair
  state with expect_rev + buffered message), or the crash window reopens.
- Tombstones and dedup state need garbage collection: add `ack_floor` (the
  lowest unacked seq) to requests so the receiver can forget below it.
- Batching (several messages per POST) once throughput matters.
- Streaming replies (SSE) and `ask` semantics build on this.
