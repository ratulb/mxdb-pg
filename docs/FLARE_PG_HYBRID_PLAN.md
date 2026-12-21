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
- `mxdb-pg` owns a driver: `mxdb_pg/ports.mojo` (`Wire`), `mxdb_pg/net_flare.mojo`
  (only production flare import), `mxdb_pg/pg_wire.mojo`, `mxdb_pg/scram.mojo`,
  `mxdb_pg/pool.mojo` (leases, reset-on-return, `BEGIN..COMMIT` pinning driven by
  `mxdb_pg/db_store.mojo`).
- Key gap: upstream `PgPool` has no public checkout/pin; it ends any open
  transaction before reusing a connection ("no call ever inherits another
  call's transaction", flare `docs/features.md`). Our multi-statement
  transactions rely on that pinning.

## Decision

Hybrid adoption, staged:

1. Adopt upstream's sans-I/O wire codec, SCRAM, and session state machine
   (`flare.pg.wire` / `session` / `scram`) under our `Wire`, pool/lease, and
   transaction pinning.
2. Keep `mxdb_pg/ports.mojo`, `mxdb_pg/pool.mojo`, `mxdb_pg/db_store.mojo` semantics.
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

- Rewrite `mxdb_pg/pg_wire.mojo` internals to delegate encoding/decoding and auth
  to `flare.pg`, keeping `PgClient`'s public surface (used by
  `mxdb_pg/pool.mojo`, `mxdb_pg/typed_table.mojo`, `mxdb_pg/struct_cli.mojo`).
- Move `MX_CRASH_*` hooks out of protocol code into our adapter around
  `feed`.
- Map the statement cache onto `PgSession`'s statement-index API.
- Port fuzz targets to remaining glue/upstream decoders; delete targets that
  only exercised deleted code (record in `docs/DECISIONS.md`).
- Gates: PG test tasks with `MX_PG_TEST=1`, `fuzz-all`, `pixi run n18`.

## Deferred (after Phase 2)

- `mx-http` flare pin move off the fork (to `bbabd547...`), validated by its
  suite; `mxloom` lock then resolves one flare for both.
- Fork docs (archive or discard), `flare_vision` deletion, fork repo
  deletion.

## Phase 1 findings (gate passed)

- `PgSession` drives cleanly over `FlareWire`, plaintext and TLS
  (`spikes/n18_flare_pg_session.mojo`), and our `PgClient` gives the same rows
  on the same statements.
- Blockers for adopting `PgSession`/`PgPool` as the whole driver:
  1. No statements inside a transaction block: `begin()` requires
     `reusable()` (idle and `ReadyForQuery` status `'I'`), so `BEGIN` followed
     by any statement is refused. This is deliberate pool hygiene upstream
     ("no call ever inherits another call's transaction") and breaks the
     `BEGIN..COMMIT` pinning in `mxdb_pg/db_store.mojo`.
  2. Extended query only: there is no simple-query (`'Q'`) encoder in
     `flare.pg.wire`; `mxdb-pg` uses simple query for `BEGIN`/`COMMIT`/
     `ROLLBACK`.
  3. `decode_row_description` does not expose type OIDs, which
     `mxdb_pg/typed_table.mojo` validates against generated `ColumnMeta`.

## Phase 2 findings (gate passed)

- Adopted from upstream (`flare.pg` at `bbabd547...`):
  - `flare.pg.scram.ScramClient` for SCRAM-SHA-256 (deleted `mxdb_pg/scram.mojo`,
    `fuzz/fuzz_scram.mojo`, `spikes/n8_scram_module.mojo`).
  - `flare.pg.wire` frontend encoders for Parse/Bind/Describe/Execute/Sync and
    SASL initial/response; kept our `Close` encoder (upstream has none) and
    the simple-query encoder.
- Kept: `mxdb_pg/ports.mojo` (`Wire`), `mxdb_pg/pool.mojo` leases, `BEGIN..COMMIT`
  pinning in `mxdb_pg/db_store.mojo`, `MX_CRASH_*` hooks, OID-aware row
  description parsing, `PgResult`/`PgValue` public surface.
- Test fix: PG-backed tests now read `MX_PG_CA` instead of hardcoding an empty
  CA bundle (local PG offers SSL, so the opportunistic TLS upgrade verifies).
- Stale fuzz expectation fixed: `pg_error_text` has preserved SQLSTATE
  (`postgres[1234]: ...`) for a while; `fuzz/fuzz_pg_wire.mojo` still expected
  the old format.
- Gates run against a local PostgreSQL 19 (SCRAM auth, SSL on):
  `n18`, `test-doc-store`, `test-struct-cli`, `test-doc-store-pg`,
  `test-lease-pg`, `test-struct-crud-pg`, `test-doc-store-crash-pg`,
  `test-doc-store-ref-pg`, `db_boot_pg_test`, `db_boot_step4_pg_test`,
  `fuzz-all` - all pass.

## Log

- [x] branch + this plan
- [x] flare pin bump to `bbabd547...`
- [x] Phase 1 spike + gate
- [x] Phase 2 adoption + gates
- [x] package rename `src` -> `mxdb_pg` on this branch (gates rerun green)
- [ ] Phase B after `mxloom` actor-messaging chunk: merge to main, cut an
  mxloom branch from actor-messaging, bump pins, rename mxloom imports, run
  `pixi run check`, merge, then delete the flare fork
