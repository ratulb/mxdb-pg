<!-- VISION_ALIGNMENT:BEGIN -->
## Vision alignment (read first)

**Standing goal:** preserve + advance `mxcore/docs/VISION.md`. Standalone + composable; no spaghetti; performant; safe; fault-tolerant; reproducible. **`mxdb-pg` implements generic persistence contracts; `mxpersist`; `mxdb-mongo`.**
<!-- VISION_ALIGNMENT:END -->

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
- `mxdb_pg/ports.mojo` is a flare-free contract reference: `Wire` is owned by `mxdb-pg`; `HttpOut` is the mxcore contract. Flare imports must stay in a single adapter file.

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
- N0–N14 PASS (2026-11-30): `pixi run n-all` runs the full dependency/transport/auth/testing/wire/typed-table/schema-metadata/extended-query/pooling/statement-cache gate against flare fork SHA `ab2a3dfa7acfa2c61031e4b67d4a5dee058f6da0` and Mojo `==1.2.0`.
- First driver slice is in place: `mxdb_pg/scram.mojo` is pure Mojo; `mxdb_pg/net_flare.mojo` is the only production file importing flare; `mxdb_pg/pg_wire.mojo` owns framing, SCRAM auth, simple/extended/cached query pipelines, and RowDescription OIDs behind `Wire`; `mxdb_pg/pool.mojo` owns bounded leases and reset-on-return.
- Wire-to-String conversions validate UTF-8 and fail closed with sanitized errors.
- `mxdb_pg/typed_table.mojo` defines the driver-side schema contract consumed from generated metadata: `ColumnMeta{name, oid, nullable}` plus strict OID codecs and typed result rows.
- `mxdb_pg/schema_meta.mojo` consumes mojobox `Ddl.columns` lines (`table.column:type:notnull|null`) without depending on mojobox; generated `order.answer:integer:notnull` metadata now feeds `query_typed` end to end in N9.
- Extended queries pipeline `Parse`, `Bind`, `Describe`, and `Execute` with one trailing `Sync`; unnamed statement/portal keep each call independent until statement caching is added.
- Pooling tracks `ReadyForQuery` status (`I`/`T`/`E`), refuses to reuse failed slots, and issues `ROLLBACK` before returning a slot left in a transaction. Pool access stays behind the command/completion boundary; mxcore scheduler access is still indirect.
- Statement caching is per connection and bounded: first use sends named `Parse`, reuse sends `Bind`/`Describe`/`Execute`/`Sync`, eviction sends `Close` with the replacement pipeline, and server errors invalidate the SQL entry for re-parse.
- No flare fork patch was needed.
- Upstream flare now ships `flare.pg` (after v0.13.1). We adopted its SCRAM
  client and frontend wire encoders under our own `Wire`/pool/transaction
  layer; `PgSession`/`PgPool` are blocked by in-transaction statements,
  simple-query support, and OID exposure. See `docs/FLARE_PG_HYBRID_PLAN.md`.
- The `ratulb/flare` fork's only commits were an agent guide and a flare
  VISION pointer; both are discarded (repo deleted) as flare-repo-specific.

## Next step

Proceed to the mxcore command/completion adapter. Keep scheduler access behind that boundary and reuse the bounded pool from the adapter only.

# Document store (2026-12-02)

- `mxdb_pg/doc_store.mojo` adds `PostgresDocStore[D]` over the mojobox `DocStore`
  trait. It binds one resolved namespace (`<service>_<dbschema>`) plus a
  `Schema`, derives table/key metadata with the same `pg_name`/`quote_ident`
  rules as `generate_ddl`, and rejects a mismatched dbschema or undeclared
  document/link with `denied`.
- Read paths landed: `get` (rev + `mx_body` parsed once), keyset `scan`
  (`limit+1`, `COLLATE "C"` order inherited from the key column), DB-side
  cumulative byte cap with `keep`/`size` columns, keys-only mode, and
  `referrers` over single-link columns or `EXISTS` against `<doc>__<member>` /
  `<doc>__<list>__<member>` link tables. `next` is omitted when `more=false`;
  one oversized document faults `limit`.
- `mxdb_pg/db_faults.mojo` maps `postgres[STATE]: detail` to `native/<subcode>`:
  `23xxx` -> `integrity`, `08xxx`/`40001`/`40P01`/`57014`/`55P03` ->
  `transient`, everything else -> `native`. `pg_wire` now preserves SQLSTATE
  in error text.
- `txn` is live: one `BEGIN...COMMIT`, per-op writes with `EXPECT_REV` CAS,
  `pg_advisory_xact_lock` on the idempotency key, `mx_txn` inserted in the
  same transaction (stored request hash + result), `native`/`conflict` on key
  reuse with a different hash, replay of the stored result, cancelled
  tombstone -> `native`/`transient`, `settle_txn` settlement on indeterminate
  commit, and `prune_mx_txn` retention. `pixi run test-doc-store` covers read
  paths with a scripted fake `DBStore`; `pixi run test-doc-store-pg` runs the
  contract on real Postgres.
- `COMMIT` uses simple query protocol (not prepared statement caching) to
  avoid `42P05`, and recovers `COMMIT`-time integrity failures so
  `native`/`integrity` doesn't poison the pool; `pool.recover_failed` resets
  a failed slot and issues `ROLLBACK`.
- Outside-check reference/crash-window matrix (mxcore DESIGN 19.14/19.6.1):
  `tests/doc_store_ref_runner.mojo` + `tests/doc_store_ref_test.py`
  (`pixi run -e dev test-doc-store-ref-pg`, real Postgres `MX_PG_TEST=1`,
  throwaway schema; hardcoded-from-DESIGN oracle + raw-SQL outside checks +
  independent FNV-1a64 request-hash + concurrent two-writer `--race`;
  `psycopg2-binary` is a pypi `dev` dependency) and
  `tests/doc_store_crash_pg_test.mojo` + `tests/doc_store_crash_worker.mojo`
  (`pixi run test-doc-store-crash-pg`; W-commit-before-resume,
  W-kill-mid-write via subprocess + `MX_CRASH_AFTER_COMMIT_SENT`,
  W-before-commit via `MX_CRASH_BEFORE_COMMIT_SENT`, tombstone order,
  W-writer-first/W-tombstone-first, W-settle, W-replay-stable; exactly one
  write, no silent loss, `native`/`indeterminate` -> `settle_txn`).
  `build/` output added to `.gitignore`.


# Step 4 seed/migration/collision (mxcore DESIGN 19.16 step 4)

- `mxdb_pg/db_boot.mojo`: `migrate_db_schema` (two-phase phase A, `--migrate-only`
  semantics: advisory-locked single txn, create-if-empty + match-or-reject,
  no auto-drop, destructive refused, `mx_meta` match, no activation),
  `migration_plan` (pure `mojobox::plan_migration` dry-run; additive
  `add_doc`/`add_member`/`add_list` vs `destructive`, never touches data),
  `readiness` (two-phase phase B: match-or-reject + never auto-migrate +
  fail-closed), `apply_seed`.
- `mx_txn`-style seed ledger `mx_seed` (id `seed:<name>:<version>:<n>`,
  canonical-byte digest, one txn per seed, no dependency ordering, re-run
  no-op, digest mismatch fault, **exempt from `mx_txn` prune**. `apply_seed`
  records the ledger; **`PostgresDocStore.apply_seed` applies documents + ledger in one txn** (no `mx_txn`, seeds exempt); `<data>`→`<seed>` mxhost resolution follows); `prune_mx_txn`
  excludes `id LIKE 'seed:%'`. (`mx_txn` retention otherwise 7-day/hourly;
  `mx_meta`/`mx_seed`/`mx_lease` untouched.)
- Collision/fail-closed: reserved `mx_*`, `mx-*`, `mx_txn`, `mx_meta`, `mx_log`,
  `mx_lease`, `mx_seed`, `__`, identifier limits; namespaced `resolve_pg_schema`;
  service==host schema reject (mxcore); `pg_name`/`quote_ident`.
- v1 note: additive auto-apply beyond `migration_plan` dry-run is conservative;
  match-or-reject enforced; nothing auto-drops.

- **Additive auto-apply (step 4 #4):** `migrate_db_schema_with_old` `plan_migration(old,new)`; reject `destructive`; `add_member` `ALTER TABLE ADD COLUMN IF NOT EXISTS ... COLLATE C`; `add_doc`/`add_list` `CREATE TABLE IF NOT EXISTS`; `mx_meta` `semantic_hash`+`installed_catalog` update same txn; no-auto-drop; existing rows null. (`--migrate-plan` CLI + old-schema recovery from `mx_meta` remain; `migration_plan` pure.)

- **Crash `during boot migration/seed` + `during recovery replay`.** `migrate_db_schema`, `migrate_db_schema_with_old`, `apply_seed` are one-txn `BEGIN/COMMIT/ROLLBACK` + `pg_advisory_xact_lock`. Reuse `mxdb-pg` `MX_CRASH_BEFORE_COMMIT_SENT` / `MX_CRASH_AFTER_COMMIT_SENT` at `PgClient.query_simple("COMMIT")`: **before commit → nothing persists** (no doc/`mx_seed`); **after commit sent → `_exit`, connection torn; `_recover_ready` + `pool.recover_failed`; reopen; `mx_seed` committed-check + digest + re-run no-op; `mx_txn` committed/cancelled replay; `prune_mx_txn` exempt `seed:%`; no double-apply.** Verified real PG: `MX_CRASH_BEFORE_COMMIT_SENT`→RC99 `mx_seed=0`,`item=0`; `MX_CRASH_AFTER_COMMIT_SENT`→RC99 (e.g. crash **during boot migration** before seed) `mx_txn=0`; **recovery replay re-run RC0 `mx_seed=1`,`item=1`**; `apply_seed` re-run noop. (`apply_seed` seed-COMMIT crash not separately fault-injected; `mx_txn` replay uses existing `test-doc-store-crash-pg`.) Step-4 **mutation checks**: no-op (re-run noop), digest-mismatch, destructive-refused, `mx_txn`-prune-exempt mutants killed by `tests/db_boot_step4_pg_test.mojo` + `test-doc-store*`.

- **old-schema recovery:** `mx_meta.schema_xml` (`ALTER TABLE ADD COLUMN` + serialized `Schema` `_schema_to_xml`; match-or-reject); `read_installed_schema`. `migration_plan`/`migrate_db_schema_with_old` old from `mx_meta`.

- **crash `during seed-`COMMIT` replay:** `apply_seed` `MX_CRASH_AFTER_COMMIT_SENT`→RC99; `_recover_ready`; `mx_seed=1`,`item=1`,`mx_txn=0`; re-run noop. **schema roundtrip:** `_schema_to_xml`∘`parse_schema`; `migration_plan(recovered,new).is_empty`; `mx_meta.schema_xml` updated `migrate_db_schema_with_old`. `mxhost --migrate-plan`. 
- `_schema_to_xml` round-trip preserves `required`,`unique`,`precision`,`scale`,`enum_values`,link `many`/`weak`/`on_delete`.
