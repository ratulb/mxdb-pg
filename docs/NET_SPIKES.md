# Networking spikes

Each spike is one small file that passes or fails. Do them in order. Corrections from the current flare source audit are in [`DECISIONS.md`](DECISIONS.md); the original discussion is in [`NET_DISCUSSION.md`](NET_DISCUSSION.md).

## Current source facts (validated 2026-11-29)

- Current flare declares `mojo = ">=1.2.0,<2.0.0"` (`pixi.toml:42`): the old “exact toolchain pin” note is stale.
- `TlsStream.connect_over_tcp(...)` upgrades an already-connected `TcpStream` (`flare/tls/stream.mojo:767`).
- TCP deadlines are socket-level `set_recv_timeout` / `set_send_timeout` (`flare/tcp/stream.mojo:624`, `:634`), not per-call `deadline=` arguments.
- `flare.crypto` exports HMAC-SHA256, base64url and random, but no raw SHA-256 or PBKDF2.
- `HandoffQueue` carries fd/int tokens for accept balancing; it is not a handler→scheduler job/reply channel.
- `HttpClient` streaming reads, `bind_tls`/`reload_tls` with mTLS, and `TestClient`/`fork_server` are present.

| # | Question | Where to look | Pass means | If it fails |
|---|---|---|---|---|
| N0 | Does the pinned flare fork SHA build and run with Mojo 1.2.0? | `pixi.toml`, `recipe.yaml`; scratch workspace with TCP echo + HTTP hello | both run | patch the fork or move toolchain; `DECISIONS.md` records the policy |
| N1 | Can Postgres SSLRequest then TLS upgrade work? | `flare/tls/stream.mojo:767` (`connect_over_tcp`) | local STARTTLS echo round trip succeeds | upstream PR, else fork patch |
| N2 | Do TCP read/write timeouts bound a silent peer? | `flare/tcp/stream.mojo:403`, `:624`, `:634` | 200 ms recv timeout raises/returns within ~250 ms | wrap `Reactor`/poll |
| N3 | Can SCRAM use SHA-256/PBKDF2? | `flare/crypto`; our `src/scram/` | RFC 7677 vector passes | implement vectors in `mxdb-pg` |
| N4 | How do network commands reach the mxcore scheduler struct? | `mxcore` boundary, not flare | handler enqueues; mxcore pump drives struct; completion/durable ack works | design a queue/pump boundary; do not use `HandoffQueue` |
| N5 | Can `HttpClient` be used from a non-scheduler thread with HTTPS, timeout, streaming? | `flare/http/client.mojo` | HTTPS GET, timeout fires, chunked body read incrementally | one client per thread; no shared sockets |
| N6 | Does `bind_tls` support mTLS and cert reload? | `flare/http/server.mojo`, `flare/tls/acceptor.mojo` | client without cert refused; reload keeps connections | proxy termination only |
| N7 | Do in-process and two-process tests work? | `flare.testing` | `TestClient[H]` no-socket test; `fork_server` two-process test | local harness fix |
