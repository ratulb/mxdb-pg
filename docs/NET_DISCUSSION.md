<!-- VISION_ALIGNMENT:BEGIN -->
## Vision alignment (read first)

**Standing goal:** preserve + advance `mxcore/docs/VISION.md`. Standalone + composable; no spaghetti; performant; safe; fault-tolerant; reproducible.
<!-- VISION_ALIGNMENT:END -->

NOTE: historical discussion. Current verified corrections and repo decisions are in `DECISIONS.md`; current spike status is in `NET_SPIKES.md`.

Persistence side of the story is progressing(the schema side). Let's worry about the networking side. 1) We would need net support for db persistence, 2) We would need it for mxcore's remote actor support, 3) We would need it for mxcore to be exposed as networked(http/https/??) service. And we have got - https://github.com/ehsanmok/flare. What do we do? We might repo's full stuff in every case, but cookie cutting things have their own problem!

Depend on flare as a pinned, unmodified package, and never copy fragments of it. Put narrow interfaces that you own between flare and your code. I just re-read flare's README, but I haven't looked at its source or run it on your Mojo 1.2.0, so the points that depend on flare's actual API are spikes below.

Why not cookie-cut
"Full stuff in every case" costs little. Flare's README says each layer imports only from layers below it, and Mojo compiles only the modules you import. A Postgres driver that imports flare.tcp and flare.tls doesn't compile the HTTP server. The whole package costs you checkout size and, only if you import TLS, an OpenSSL runtime library.
Cutting costs more. The pieces you'd copy (TLS over OpenSSL, HTTP/1.1 and HTTP/2 parsing and its DoS caps) are the security-critical ones, and copied fragments miss upstream fixes. Flare has 63 fuzz harnesses. Your copy has none.
The real flare risk is elsewhere. It's young: 63 stars, a "new in v0.11" feature note, and a README warning that main can break between tags. It looks like a single maintainer, and it's tied to a Mojo toolchain. Cherry-picking doesn't fix any of that. Pinning, interfaces and a continuity plan do.

A rule for each case:

Situation	Do
Protocol stack with attack surface (TLS, HTTP, WebSocket, QUIC)	Depend on flare, pinned. Never vendor.
Glue between your types and flare's	Write it yourself, small, behind an interface.
Tiny pure algorithm with public test vectors (SHA-256, PBKDF2, CRC32)	Write it or vendor it with its vectors. It never changes.
Flare lacks something you need	Upstream PR first. Then a patch on your own fork. Vendoring last, as a git subtree with a recorded commit, never hand-copied.
OpenSSL	Depend on it, via conda pins, so CVE fixes arrive with updates.

Continuity insurance: keep a mirror fork of flare that CI builds weekly. If flare stalls, point the pixi git dependency at your fork's tag.

What each need actually uses
Need	From flare	Notes
Postgres (mxdb-pg)	flare.tcp, flare.tls only	A blocking client. No HTTP.
Remote actors	HttpClient out, HttpServer in	Plain HTTP POST between nodes.
mxcore as a service	HttpServer, Router, middleware, optional bind_tls	The same server as the actor endpoint.

Needs 2 and 3 are one server. A remote actor is an authenticated route on the node's HTTP endpoint, with no custom wire protocol. There's a fourth consumer: the coding agent's HTTPS calls to LLM APIs, which is the same outbound HttpClient plus streaming reads.

Where the interfaces go
mxdb-pg defines a small Wire trait (read and write with deadlines, plus close and a TLS-upgrade hook). The protocol codec has no flare import at all. A net_flare.mojo file is the only place that imports flare. Add a lint that fails if import flare appears anywhere else. This mirrors flare's own check-sans-io discipline, and it keeps flare types out of your public API, so a public user of mxdb-pg doesn't inherit your pin.
mxcore defines an HttpOut trait (post, get, streaming read) for outbound calls. The inbound side needs no interface of your own, since flare's Handler trait is already one. Handlers are plain structs, so test them with flare's in-process TestClient[H].
No shared mxnet repo. It would tangle the public/private dependency graph, since mxdb-pg must not depend on a private repo. Each adapter is about 100 lines. Extract one later if the duplication hurts.

The payoff is deterministic simulation. Behind HttpOut you can write a seeded SimNet that drops, duplicates, delays, reorders and partitions requests. Remote-actor correctness then gets tested with no sockets.

Remote actors over HTTP

Your existing per-sender sequence numbers, message-id dedup and bounded mailbox already give you a reliable channel. Make delivery at-least-once and dedup at the receiver, which gives effectively-once delivery into the mailbox.

Send: sending to name@node writes an outbox row (a transactional outbox in the Store). A sender worker POSTs it and marks it delivered on a 2xx. Retries use exponential backoff, with a dead-letter after N attempts.
Receive: POST /v1/actors/{name}/messages with the <message> XML.
202 means durably enqueued (acknowledge only after the Store commit).
200 means duplicate.
429 plus Retry-After means mailbox full.
404, 401 and 403 cover unknown actor and auth failures.
Identity: a message's from must match the authenticated node, so a node can only claim actors it hosts.
Ask and invoke: POST /v1/services/{name}/invoke returns the <outcome> envelope. A long-running variant returns 202 with a location to poll. Streaming (LLM tokens) comes later via SSE.
Bodies: XML first. JSON is deprioritized, so don't add it to the wire yet. Add /healthz, /readyz and /metrics.
The scheduler thread problem

Your scheduler is single-threaded, deterministic and not thread-safe. Flare's server with num_workers=N runs a copy of your handler per worker.

Inbound: the handler authenticates and parses (in parallel), then submits to the scheduler through flare's HandoffQueue or WorkerHandoffPool. It waits on a completion future, with a Cancel token and a timeout, or returns 202 after a durable enqueue. The scheduler never touches a socket.
Outbound: a separate sender worker reads the outbox and calls HttpClient, so the scheduler never blocks on the network. This fits your effect and journal model, where network I/O is effect handling outside the deterministic core.
TLS
External HTTPS: terminate at a reverse proxy and speak plain HTTP on localhost. That's the lowest-risk default.
Internode: flare's bind_tls with mTLS, plus certificate reload.
Outbound HTTPS to LLM APIs and other nodes: HttpClient with ALPN.
Security checklist for exposing a node
Authentication required by default, with no anonymous mode.
Body and header size caps, per-request timeouts and a concurrency cap.
Your existing XML parse limits at the boundary.
Verify that flare's read timeouts cover slow-client attacks.
Redact tokens and bodies in logs, and leave CORS off by default.
SSRF through workflows: an LLM-authored program that can call out is an SSRF vector. Gate it behind the net capability with an allowlist of hosts and nodes.
Spikes (one file each, pass or fail)
Toolchain. In a scratch pixi workspace, add flare at a tag with your Mojo 1.2.0, then build a TCP echo and an HTTP hello. This is the first gate. If it fails, decide between waiting for a flare release and carrying your own fork patch.
TLS upgrade in place: can a TlsStream wrap an already-connected TcpStream? Postgres sends SSLRequest over plain TCP before the handshake. If not, write the upstream PR.
Blocking read and write with deadlines on TcpStream.
SHA-256 and PBKDF2. The README lists only HMAC-SHA256 and base64url in flare.crypto. SCRAM needs a raw SHA-256 digest and PBKDF2. This is a legitimate case for your own small implementation checked against public test vectors.
Handoff: an HttpServer handler to a scheduler thread and back, including cancellation, and whether Mojo gives you a thread to run the scheduler on.
Outbound HttpClient from a worker thread, over HTTPS, with streaming reads.
bind_tls with mTLS using test certificates, and TestClient/fork_server for tests.
Build order
Interfaces and SimNet, with no flare. Implement the remote-actor protocol against SimNet and the FileStore outbox. Property tests: no loss after a partition heals, no duplicate handler runs, per-pair ordering preserved, and mailbox-full backpressure with retry.
flare adapters. The same tests run against loopback sockets as a shared interface contract suite.
The node endpoint. Routes, auth, limits, graceful drain, health.
Two processes. Remote actors across two processes with fork_server, killing and restarting mid-delivery against FileStore.
Postgres over flare.tcp/flare.tls, then mTLS internode, then LLM HTTPS and SSE.

Step 1 needs nothing from flare, so it can run in parallel with the persistence work and doesn't wait on spike 1.

Decisions for you
Do you depend on flare, pinned and unmodified, with a mirror fork, and ban fragment-copying?
Do the interfaces live per consumer (Wire in mxdb-pg, HttpOut in mxcore), with no mxnet repo?
Is HTTP with XML bodies the first and only remote-actor transport for now?
Is plain HTTP behind a proxy the default, with mTLS for internode later?
Do you accept one scheduler thread plus handoff, with all network I/O outside it?

One loose end from earlier: the Python reference FileStore is written, but its test suite hasn't run and the Mojo port isn't started. Tell me whether to finish it or whether you've taken that over.

"One loose end from earlier: the Python reference FileStore is written, but its test suite hasn't run and the Mojo port isn't started. Tell me whether to finish it or whether you've taken that over." - that is in progress. You don't worry about that now - I would ask if any help is needed on that side. But currently let's focus on networking.

You're right, I'll stay on networking. Before writing spikes I'll read flare's docs for the specifics: TLS, timeouts, the handoff queue and its known gaps. That way the spikes target real APIs rather than guesses.

The networking pack is in mxcore_net_pack.zip. It contains a spec and a runnable reference for the remote-actor protocol, a spike checklist, and the interface definitions. The protocol reference is verified in Python. The Mojo file ports.mojo is not, because I can't compile Mojo here. I have also not run anything against flare.

A finding that changes my earlier advice

Flare's release notes show it pins an exact Mojo toolchain per release: 0.26.3.0.dev2026041805 at v0.3.0, and 1.0.0b1.dev2026042717 at v0.6.0. It also moves fast. v0.3.0 replaced the server with a single-threaded reactor, and v0.4.1 removed a trait. Your code targets Mojo 1.2.0, and I couldn't see the current tag's pin.

So "pin the flare tag" is not enough, and spike N0 is the first gate: does flare's latest tag build with your Mojo? If not, you either move every repo to flare's Mojo version or carry a fork rebased onto yours. In the second case, the mirror fork I suggested as insurance becomes mandatory.

One more inference: flare's TLS example uses TlsStream.connect(...), which connects and then handshakes. Postgres needs an upgrade on an already-connected socket, so expect an upstream PR or a fork patch (N1). I haven't confirmed this against the source.

The remote-actor protocol, verified

tools/remote_sim.py is a deterministic simulation of the protocol from my last message: outbox, per-pair sequence numbers, dedup, window, and acknowledgment only after the durable write. The network drops, duplicates, delays and partitions requests, nodes crash and restart, credentials go bad, a spoofer claims another node's actor, and bursts hit one pair.

The reference passes 300 seeds against seven invariants: no loss, no duplicates, per-pair order, never both delivered and dead-lettered, no spoofed delivery, bounded buffers, and liveness after healing.

I also injected four classic bugs. Removing dedup, the from check or the window is caught in 60/60, 56/60 and 60/60 seeds. Removing tombstones is caught in 23/60, which is lower because only some scenarios involve unknown actors or oversize bodies. My first version of the test caught only one of the four, because the spoofer and the window were never stressed. I fixed that before trusting the result.

The simulation forced these design rules:

Tombstones. Dead-lettering a message must record a tombstone at the receiver. Otherwise the sequence gap blocks that stream forever.
Auth failures. On 401/403 the sender pauses the link and keeps every message. It never dead-letters on an auth failure.
Spoofing. The receiver checks that from belongs to the authenticated node before it touches any state.
Windows. Both sides need a window.
Open items in the spec (they match the doc)
Receiver state must be one Store transaction per accepted message, or the crash window reopens.
Tombstones need garbage collection. I'd add an ack_floor field (the lowest unacked sequence number) to requests.
Batching comes later, once throughput matters.
What's in the pack
docs/REMOTE_ACTORS.md: the status-code table, retry rules and invariants.
docs/NET_SPIKES.md: N0–N7, each with where to look in flare, what a pass looks like, and the fallback if it fails.
mxdb_pg/ports.mojo: the HttpOut and Wire traits, with no flare import.
tools/remote_sim.py: run python3 tools/remote_sim.py 300.
Next step

Run N0 now, since it decides how you pin and whether you fork. Meanwhile I can port the simulation into a Mojo SimNet behind HttpOut, so the actor protocol gets built and tested with no flare dependency. Tell me if you want that, or if you'd rather have the flare-facing spikes (N1–N7) written first.
