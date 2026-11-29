# Networking decisions (2026-11-29)

## Repo split

- `https://github.com/ratulb/flare` is our fork of `https://github.com/ehsanmok/flare`. Local worktree: `/home/ubuntu/flare`; `origin` is the fork, `upstream` is ehsanmok/flare.
- `https://github.com/ratulb/mxdb-pg` is the private PostgreSQL driver repo. Local worktree: `/home/ubuntu/mxdb-pg`.
- Flare changes belong in the flare fork: patch there, add tests, push a branch, open an upstream PR. `mxdb-pg` consumes a pinned flare commit/tag.
- Do not vendor flare code into `mxdb-pg`. Spike/discussion/interface artifacts live in `mxdb-pg`; flare patches live in the fork.

## Scope

- `mxdb-pg`: Postgres wire protocol, TCP/TLS transport via flare, SCRAM, typed-table OID codecs, results, pooling.
- `mxcore`: actors, XML workflows, scheduler, service endpoints, remoting semantics.
- XML → schema/typed-table generation is owned outside the driver; `mxdb-pg` consumes generated type/OID metadata.
- `src/ports.mojo` is a flare-free contract reference: `Wire` is owned by `mxdb-pg`; `HttpOut` is the mxcore contract. Flare imports must stay in a single adapter file.

## Flare source audit corrections

Earlier discussion was written before reading current flare source. Corrections:

- N0: current flare declares `mojo = ">=1.2.0,<2.0.0"`; the “exact toolchain pin” claim is stale. Still run N0 at the pinned fork SHA.
- N1: `TlsStream.connect_over_tcp(...)` exists and upgrades an already-connected `TcpStream`. SSLRequest spike is still required; upstream PR is not assumed.
- N2: TCP deadlines are socket-level `set_recv_timeout` / `set_send_timeout`, not per-call `deadline=` arguments.
- N3: flare has HMAC-SHA256/base64url/random but no raw SHA-256 or PBKDF2. SCRAM helpers belong in `mxdb-pg` with public vectors.
- N4: flare’s `HandoffQueue` is fd/int accept balancing, not a handler→scheduler request/reply channel.
- N5/N6/N7: blocking `HttpClient` with streaming reads, mTLS/reload via `bind_tls`/`reload_tls`, and `TestClient`/`fork_server` are present.

## mxcore scheduler boundary

The mxcore scheduler is an **in-process struct**, not a thread and not a runtime service. Networking must not spawn, own, or directly mutate it.

Design direction:

- Network handlers validate/authenticate and durably enqueue commands only.
- An mxcore-owned pump drains commands into the scheduler struct.
- Replies go through completion handles or durable 202/ack semantics, not direct scheduler calls from flare workers.
- This is a boundary/ownership design problem, not a flare feature. Do not build it during the initial N0–N3 networking spikes.

## Verification state

- `tools/remote_sim.py 300` passes in `mxdb-pg`.
- Mojo spikes N0–N7 have not been run yet.
- Nothing has been committed or pushed from the local worktrees yet.

## Next step

Run N0: create a minimal `pixi.toml` in `mxdb-pg`, pin the current flare fork SHA, and compile/run a TCP echo plus HTTP hello on Mojo 1.2.0. Record the result in `docs/NET_SPIKES.md`. If it passes, proceed with N1/N2/N3 for the Postgres path.
