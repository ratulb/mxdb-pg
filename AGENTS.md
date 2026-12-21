<!-- VISION_ALIGNMENT:BEGIN -->
## Vision alignment (read first)

**Standing goal:** preserve + advance `mxloom/docs/VISION.md`. Standalone + composable; no spaghetti; performant; safe; fault-tolerant; reproducible. **`mxdb-pg` Postgres implements `mxpersist.DocStore`/`DBStore`/`DurableStore`; `mx_meta`,`mx_txn`,`mx_log`,`mx_lease`,`mx_seed`,`apply_seed`,`migration`,`readiness`,`mxdb_pg.durable`,`mxhost`,`mxrun`; `mxdb-mongo`; `mojobox` XML/JSON only + `mxpersist`.**
<!-- VISION_ALIGNMENT:END -->

# AGENTS.md (mxdb-pg)

`mxdb-pg` is the private PostgreSQL driver for `mxloom`. It depends on `https://github.com/ehsanmok/flare` at a pinned commit/tag; do not vendor flare code into this repo.

## Boundaries

- Flare changes belong in the flare fork: patch there, add tests, push a branch, and open an upstream PR to `ehsanmok/flare`. This repo only consumes a pinned flare commit/tag.
- `mxdb_pg/ports.mojo` is flare-free. `Wire` is owned by `mxdb-pg`; `HttpOut` is the mxloom contract reference.
- Flare imports are confined to one adapter file, `mxdb_pg/net_flare.mojo` (or the per-package equivalent). Enforce: no `import flare` anywhere else.
- Postgres wire codecs are sans-I/O: no flare/network imports in codec modules. Use caller-owned `List[UInt8]` output buffers and bounded state.
- XML → schema/typed-table generation is owned elsewhere. The driver consumes generated type/OID metadata; it does not interpret XML.
- The mxloom scheduler is an in-process struct, not a thread. Network code must not spawn, own, or directly mutate it; handlers enqueue commands and an mxloom-owned pump drives the struct.

## Critical gaps to implement here

- Raw SHA-256 and PBKDF2 for SCRAM: flare only provides HMAC-SHA256, base64url, random (`flare/crypto/__init__.mojo`). Check against RFC 7677 / public vectors.
- Typed-table OID/value codecs, result rows, extended query flow, startup/auth, `ReadyForQuery`, error handling.
- Connection/session pooling with caps, health checks, idempotency, and transaction state.

## Remote actor material

- `docs/REMOTE_ACTORS.md` is the receiver/sender protocol reference; `docs/NET_SPIKES.md`, `docs/NET_DISCUSSION.md`, and `docs/DECISIONS.md` are the spike/discussion/decision records.
- `tools/remote_sim.py` is the verified deterministic reference: `python3 tools/remote_sim.py 300`.
- Keep the durable outbox, authenticated `from`, tombstones, per-pair window, and single-Store-transaction acceptance rule. `ack_floor` tombstone GC and batching are still open.

## Verification

- `pixi run test-doc-store` runs the fake-`DBStore` document-store contract (get/scan/referrers/txn replay+CAS, keyset/byte-cap/keys-only, SQLSTATE mapping). `pixi run test-doc-store-pg` runs the same path against real Postgres when `MX_PG_TEST=1` and `MX_PG_*` point at a DB whose name ends in `_test`; it creates/drops a throwaway schema. `pixi run n-all` runs N0–N14: pinned-flare dependency gate, TLS/SSLRequest, TCP timeouts, SCRAM vector, mxloom pump boundary, HTTPS client threads, mTLS reload, testing harness, pure-Mojo SCRAM module, TLS Postgres wire/auth/simple-query slice, typed-table OID decoding, generated schema metadata adaptation, pipelined extended queries with one Sync, bounded connection/session pooling, and prepared-statement caching.
- Generated spike certs live in ignored `spikes/certs/` and `spikes/mtls-certs/`.
- New parser/codec requires a fuzz harness; new test file requires aggregate regeneration in whichever repo owns the Mojo test suite.
- Do not add dependencies or FFI libraries without user sign-off.
