<!-- VISION_ALIGNMENT:BEGIN -->
## Vision alignment (read first)

**Standing goal:** preserve + advance `mxcore/docs/VISION.md`. Standalone + composable; no spaghetti; performant; safe; fault-tolerant; reproducible.
<!-- VISION_ALIGNMENT:END -->

# Remote actor delivery over HTTP (spec; executable reference: tools/remote_sim.py)

Transport: `POST /v1/actors/{to}/messages`, body = the existing `<message id from to type corr seq>` XML.
The caller's identity is the AUTHENTICATED node (mTLS or bearer token), never a header the caller wrote.

## Receiver (in this order)
| # | Check | Response | State change |
|---|---|---|---|
| 1 | credential invalid | 401 | none |
| 2 | `from`'s node != authenticated node | 403 | none (a peer must not be able to move another actor's sequence) |
| 3 | (from,to,seq) is a recorded tombstone | 404 | none |
| 4 | seq < expected | 200 (duplicate) | none |
| 5 | seq >= expected + WINDOW | 429 | none (bounds memory) |
| 6 | already buffered | 202 | none |
| 7 | unknown actor / body too large | 404 / 413 | **tombstone seq** (stream must not gap), drain |
| 8 | seq == expected and mailbox full | 429 + Retry-After | none |
| 9 | otherwise | 202 | **durable write first**, then drain in order |

`202` is sent only after the durable commit. A crash between commit and response is safe: the sender retries and gets 200.
Drain: while buffer has `expected`: tombstone -> skip; else if mailbox has room -> deliver, else stop.

## Sender
Durable outbox + durable per-(from,to) seq. Send in seq order, at most WINDOW beyond the lowest unacked seq.
| Answer | Action |
|---|---|
| 200 / 202 | done, delete from outbox |
| 404 / 413 | dead-letter (and tell the origin actor), delete |
| 429 | back off, keep |
| 401 / 403 | **pause the link**, keep every message, alert. Never dead-letter on auth failure. |
| timeout / refused / 5xx | exponential backoff with cap, keep |

## Invariants (all checked by the simulator at quiescence, over 300 seeds with drops, duplicates, delays, partitions, crashes, bad credentials, spoofing and bursts)
1. No loss: sent = consumed ∪ dead-lettered.
2. No duplicate delivery.
3. Per-(from,to) order preserved.
4. A message is never both delivered and dead-lettered.
5. Spoofed `from` never delivered.
6. Receiver buffer per pair <= WINDOW; mailbox never above capacity.
7. Liveness: after healing, everything drains.
Mutation check: removing dedup, tombstones, the `from` check or the window each fails these (60/60, 23/60, 56/60, 60/60 seeds).

## Open items (not modelled yet)
* Receiver state must be ONE Store transaction per accepted message (pair state with expect_rev + buffered message), or the crash window reopens.
* Tombstones and dedup state need garbage collection: add `ack_floor` (lowest unacked seq) to requests so the receiver can forget below it.
* Batching (several messages per POST) once throughput matters.
* Streaming replies (SSE) and `ask` semantics build on this.
