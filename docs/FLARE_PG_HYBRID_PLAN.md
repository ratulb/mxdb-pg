# Plan: adopt upstream `flare.pg` under `mxdb-pg` (hybrid)

Status: in progress. Branch: `flare-pg-hybrid`.

## Context

- `ratulb/flare` is a fork of `ehsanmok/flare`. It carries **no code changes**:
  at the pinned rev `98d3027` it is upstream `ab2a3dfa` plus `AGENTS.md` and
  `docs/VISION.md` (fork-only commits). `mx-http` uses stock flare APIs
  (`flare.http`, `flare.uds`, `flare.runtime`).
- Upstream now ships `flare.pg` (pure-Mojo PostgreSQL v3 client: `PgPool`,
  `PgCall`, `PgStatement`, `PgParams`, `PgResult`, SCRAM-SHA-256, optional
  TLS, per-worker pools, Lean-modelled session/pool, ~8.6k lines of tests).
  It was added after `v0.13.1`, so no release tag contains it; the rev used
  here is upstream `main` `bbabd5471a94bb2ae3287895b58828bafe9f6c1c`.
- `mxdb-pg` owns a driver: `src/ports.mojo` (`Wire`), `src/net_flare.mojo`
  (only production flare import), `src/pg_wire.mojo`, `src/scram.mojo`,
  `src/pool.mojo` (leases, reset-on-return, `BEGIN..COMMIT` pinning driven by
  `src/db_store.mojo`).
- Key gap: upstream `PgPool` has no public checkout/pin; it ends any open
  transaction before reusing a connection ("no call ever inherits another
  call's transaction", flare `docs/features.md`). Our multi-statement
  transactions rely on that pinning.

## Decision

Hybrid adoption, staged:

1. Adopt upstream's sans-I/O wire codec, SCRAM, and session state machine
   (`flare.pg.wire` / `session` / `scram`) under our `Wire`, pool/lease, and
   transaction pinning.
2. Keep `src/ports.mojo`, `src/pool.mojo`, `src/db_store.mojo` semantics.
3. Full switch to `PgPool` only if upstream adds a pinned-session/checkout
   API (would be pursued via the fork as an upstream PR).
4. Fork cleanup (move/archive docs, repoint pins, delete `flare_vision`,
   decide on deleting the repo) is deferred until after this phase.

## Phase 1 - spike (gate)

- Add `spikes/n18_flare_pg_session.mojo` + `n18` pixi task (n17 is taken).
- Drive `PgSession(user, password, database, tls, max_result_bytes, nonce)`
  over `FlareWire`: `start` -> write -> read -> `feed`; on the SSLRequest
  reply, `wire.upgrade_tls(server_name)` then `on_tls_ready`.
- Exercise `BEGIN`, temp table, parameterized insert/select, `COMMIT` on one
  session; compare rows/status with the current `PgClient`.
- Gate: parity against real Postgres and no perf regression on a simple
  query loop. If it fails, stop and report - no Phase 2.

## Phase 2 - hybrid adoption

- Rewrite `src/pg_wire.mojo` internals to delegate encoding/decoding and auth
  to `flare.pg`, keeping `PgClient`'s public surface (used by
  `src/pool.mojo`, `src/typed_table.mojo`, `src/struct_cli.mojo`).
- Move `MX_CRASH_*` hooks out of protocol code into our adapter around
  `feed`.
- Map the statement cache onto `PgSession`'s statement-index API.
- Port fuzz targets to remaining glue/upstream decoders; delete targets that
  only exercised deleted code (record in `docs/DECISIONS.md`).
- Gates: PG test tasks with `MX_PG_TEST=1`, `fuzz-all`, `pixi run n18`.

## Deferred (after Phase 2)

- `mx-http` flare pin move off the fork (to `bbabd547...`), validated by its
  suite; `mxcore` lock then resolves one flare for both.
- Fork docs (archive or discard), `flare_vision` deletion, fork repo
  deletion.

## Log

- [ ] branch + this plan
- [ ] flare pin bump to `bbabd547...`
- [ ] Phase 1 spike + gate
- [ ] Phase 2 adoption + gates
