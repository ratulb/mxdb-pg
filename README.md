# mxdb-pg

PostgreSQL driver for the mx persistence layer: wire protocol, SCRAM
authentication, typed result decoding, bounded pooling, prepared statements,
the DB / document / durable / lease stores, DDL generation, schema boot and
migration, and the `struct-ddl` CLI.

It is a private repository while it evolves, consumed as a pinned pixi
dependency. This repo must stay standalone, composable, performant, safe,
fault-tolerant and reproducible.

## Contents

- [Where it fits](#where-it-fits)
- [Install](#install)
- [Quick start](#quick-start)
- [The driver stack](#the-driver-stack)
- [Struct DDL CLI](#struct-ddl-cli)
- [Testing](#testing)
- [Layout](#layout)
- [Boundaries and conventions](#boundaries-and-conventions)
- [Limits](#limits)

## Where it fits

`mxdb-pg` is the PostgreSQL implementation of the persistence contracts in
[`mxpersist`](https://github.com/ratulb/mxpersist): `DBStore`, `DocStore`,
`LeaseStore`, plus DDL and boot. It is built on `mxpersist` for the contracts
and [`mxtree`](https://github.com/ratulb/mxtree) for XML primitives.

The Mojo package is named `mxdb_pg`, so imports look like:

```mojo
from mxdb_pg.db_store import PostgresDB
from mxdb_pg.doc_store import PostgresDocStore
from mxdb_pg.net_flare import FlareWire
```

## Install

Requires Mojo `1.3.0` and pixi. As a dependency:

```toml
[dependencies]
mojo = "==1.3.0"
mxdb-pg = { git = "https://github.com/ratulb/mxdb-pg", rev = "<pinned-rev>" }
mxpersist = { git = "https://github.com/ratulb/mxpersist", rev = "<pinned-rev>" }
```

`mxtree` arrives through the package's run dependencies. For local
development:

```bash
pixi install
pixi run test-doc-store
```

## Quick start

The driver takes its connection settings from the `MX_PG_*` environment in the
CLI tools; in code you build them yourself:

```mojo
from std.collections import List

from mxpersist.db_store import DbValue

from mxdb_pg.db_store import PostgresDB
from mxdb_pg.net_flare import FlareWire
from mxdb_pg.pg_wire import PgClient, PgConfig
from mxdb_pg.pool import ConnectionPool


def open_db() raises -> PostgresDB[FlareWire]:
    var wire = FlareWire.connect("127.0.0.1", UInt16(5432), 5000, "")
    var client = PgClient(wire^, 5000)
    client.connect(
        PgConfig(
            "127.0.0.1",     # host (also the TLS server name)
            "mx",           # user
            "mx_test",      # database
            "secret",       # password (SCRAM-SHA-256)
            FlareWire.random_nonce(),
            False,          # require_tls
        )
    )
    var pool = ConnectionPool[FlareWire](1)
    pool.add(client^)
    return PostgresDB[FlareWire](pool^)


def main() raises:
    var db = open_db()
    var result = db.query("SELECT 1", List[DbValue](), 5000)
    for row in result.rows:
        for value in row:
            print(value.text)
```

The client always sends a Postgres `SSLRequest`; `require_tls=true` refuses a
server that answers `N`, and a CA bundle (the fourth `FlareWire.connect`
argument) enables certificate verification.

## The driver stack

### Wire and SCRAM

| Piece | File |
|---|---|
| `Wire` contract (`read_some`, `write_all`, `upgrade_tls`, `close`) | `mxdb_pg/ports.mojo` |
| the only network adapter (`FlareWire`) | `mxdb_pg/net_flare.mojo` |
| framing, startup, auth, query pipelines, `PgClient` | `mxdb_pg/pg_wire.mojo` |
| SHA-256, HMAC-SHA-256, PBKDF2, base64, SCRAM client | `mxdb_pg/scram.mojo` |

`PgClient` handles `SSLRequest`, startup, SASL/SCRAM-SHA-256, error messages,
`ReadyForQuery`, simple queries, pipelined extended queries
(`Parse`/`Bind`/`Describe`/`Execute`/one `Sync`), and cached named statements.
`PgResult` carries `fields`, `oids`, `rows`, and the transaction `status`
(`I`/`T`/`E`). Wire-to-string conversions validate UTF-8 and fail closed with
sanitized errors.

### Typed rows

`mxdb_pg/typed_table.mojo` defines `ColumnMeta{name, oid, nullable}` and strict OID
codecs for bool, int2/int4/int8, float4/float8, text/varchar/bpchar, bytea,
uuid, and NULL. `decode_typed_rows` validates the result's field names, OIDs
and arity before decoding a row; `query_typed` runs a simple query and decodes
it.

`mxdb_pg/schema_meta.mojo` turns generated catalog lines
(`table.column:type:notnull|null`) into that metadata without depending on the
generator:

```mojo
var meta = columns_for_table(Span[String](ddl.columns), "customer")
```

### Pooling and statement cache

`mxdb_pg/pool.mojo` is a bounded pool (`1..64` slots) of `PgClient`s. A slot is
leased for a transaction or statement, tracks `ReadyForQuery` state
(`mxdb_pg/session_state.mojo`), is reset with `ROLLBACK` before reuse if left in a
transaction, and is retired on failure (`recover_failed`). `PostgresDB` holds
one lease across `BEGIN ... COMMIT`.

`mxdb_pg/statement_cache.mojo` keeps up to 64 named prepared statements per
connection: first use sends `Parse`, reuse sends `Bind`/`Describe`/`Execute`,
eviction sends `Close` with the replacement pipeline, and a server error
invalidates the entry so it is re-parsed.

We keep our own pool and transaction layer instead of upstream `flare.pg`'s
`PgPool`: `PgPool` ends any open transaction between calls, while `PostgresDB`
pins one lease across `BEGIN ... COMMIT`. Upstream's SCRAM client and frontend
wire encoders are adopted underneath our `Wire`.

### DBStore

`PostgresDB[W]` (`mxdb_pg/db_store.mojo`) implements `mxpersist.DBStore` over the
pool: `query(sql, params, timeout_ms) -> DbResult`. Parameters and results are
text `DbValue`s (`is_null`, `text`). Postgres errors become `DbError` with a
SQLSTATE-mapped subcode (see [Fault mapping](#fault-mapping)).

The shared backend conformance suite from `mxpersist` runs against it in
`spikes/n16_db_store.mojo`.

### DocStore

`PostgresDocStore[D]` (`mxdb_pg/doc_store.mojo`) implements `mxpersist.DocStore`
over one resolved namespace (`<service>_<dbschema>`) and a `Schema`:

- `get` - revision plus the parsed `mx_body`;
- `scan` - keyset pagination (`limit+1`), DB-side cumulative byte cap,
  keys-only mode;
- `referrers` - reverse lookup over single-link columns or
  `<doc>__<member>` / `<doc>__<list>__<member>` link tables;
- `txn` - one `BEGIN ... COMMIT` per request, per-op `EXPECT_REV` CAS, and
  idempotent replay through `mx_txn` when `idem_key` is set:
  `pg_advisory_xact_lock` on the key, stored request hash + result, conflict on
  hash mismatch, cancelled tombstone reported as transient,
  `settle_txn` for indeterminate commits, and `prune_mx_txn` retention that
  exempts seed rows;
- `apply_seed` - documents plus the `mx_seed` ledger in one transaction.

Bodies are canonical XML (`mx_body text`) at this contract level.

### DDL

`mxdb_pg/ddl.mojo` generates PostgreSQL DDL from a `Schema` with no I/O:

```mojo
from mxpersist import parse_schema
from mxdb_pg.ddl import generate_ddl, resolve_pg_schema

var schema = parse_schema(schema_text)
var pg = resolve_pg_schema("shop", "orders")   # shop_orders
var ddl = generate_ddl(schema, pg, "shop")
ddl.script()      # full script
ddl.statements    # one statement per entry
ddl.columns       # expected catalog lines
ddl.meta          # the mx_meta row
```

Per document: the key column, `mx_rev bigint`, `mx_body text`, one column per
top-level single strong link (FK) and `unique` field; all key/link columns are
`text COLLATE "C"`. Many-links and list links get link tables
(`<doc>__<member>`). FKs and uniques are `DEFERRABLE INITIALLY DEFERRED`;
`restrict` maps to `NO ACTION` and `cascade` to `ON DELETE CASCADE`. Each
service namespace also gets `mx_meta`, `mx_log`, `mx_txn`, and `mx_lease`.

### Boot, migration, seeds

`mxdb_pg/db_boot.mojo` owns the schema lifecycle:

- `boot_db_schema(db, service, schema)` - create-if-empty or match-or-reject,
  under an advisory lock; returns `created` or `verified`;
- `migrate_db_schema` - two-phase phase A (`--migrate-only`): additive
  migration, match-or-reject, no auto-drop, destructive refused, no
  activation;
- `migration_plan(old, new)` - pure dry run;
- `migrate_db_schema_with_old` - applies an additive plan and updates
  `mx_meta` in one transaction;
- `readiness(db, service, schema)` - phase B: verify only, never migrates,
  fail-closed;
- `apply_seed` / `PostgresDocStore.apply_seed` - `mx_seed` ledger with
  canonical-byte digests, re-run no-op, digest mismatch fault;
- `read_installed_schema` - recover the old `Schema` from
  `mx_meta.schema_xml`.

### Durable helpers

`mxdb_pg/durable.mojo` owns the host durability tables and their helpers:
`mx_meta`, `mx_node_ids`, `mx_outbox`, `mx_inbox`, `mx_inbox_water`,
`mx_pair_seq`, `mx_effects`, `mx_effect_attempts`, `mx_instances`,
`mx_replies`, `mx_dead_letters`, `mx_restart_counts`, `mx_idem_keys`,
`mx_conv`, `mx_blobs`, `mx_transcript`, `mx_billing_daily`, and `mx_lease`.

```mojo
from mxdb_pg.durable import check_durable_schema, init_durable_schema

init_durable_schema(db)   # DDL + session settings + schema version
check_durable_schema(db)  # verify the installed version
```

Helpers cover node id reservation, outbox enqueue/claim/complete/retry/
dead-letter, inbox dedup and status, effect results, instance snapshots,
replies, and restart counters.

### Lease store

`PostgresLeaseStore[D]` (`mxdb_pg/lease.mojo`) implements `mxpersist.LeaseStore`:
renewable per-instance leases whose times come from the database clock and
whose renew/release are fenced by an epoch that increments on re-acquire.

```mojo
from mxdb_pg.lease import PostgresLeaseStore

var leases = PostgresLeaseStore[PostgresDB[FlareWire]](db^)
var row = leases.acquire("node:shop:http://node-a", "node-a", "shop", "http://node-a", 15000)
var still_mine = leases.renew(row.instance, row.epoch, 15000)
leases.release(row.instance, row.epoch)
```

### Fault mapping

`mxdb_pg/db_faults.mojo` maps `postgres[STATE]: detail` to workflow faults:
`23xxx` -> `native`/`integrity`, `08xxx`, `40001`, `40P01`, `57014`, `55P03`
-> `native`/`transient`, everything else -> `native`.

## Struct DDL CLI

`mxdb_pg/struct_cli.mojo` and `tools/struct_ddl.mojo` reflect a `mxpersist`
`Persistable` struct and emit its schema or DDL. Reflection is compile-time
only, so the CLI writes a small harness under `build/`, compiles and runs it
with `mojo run`, and parses the descriptor output.

```bash
# semantic schema text
pixi run struct-ddl -- --struct struct_pkg.Customer -I tests --emit schema

# DDL for one namespace (no database needed)
pixi run struct-ddl -- --struct struct_pkg.Customer -I tests --pg-schema shop_customer

# execute the DDL against Postgres (MX_PG_* must point at a database)
pixi run struct-ddl -- --struct struct_pkg.Customer -I tests --pg-schema shop_customer --apply
```

`-I` accepts a source directory or a precompiled `.mojoc` package. The struct's
module and dependencies must resolve in the CLI's environment. `--apply` reads
`MX_PG_HOST`, `MX_PG_PORT`, `MX_PG_USER`, `MX_PG_PASSWORD`, `MX_PG_DATABASE`
and optional `MX_PG_CA`.

## Testing

| Task | Covers | Needs |
|---|---|---|
| `pixi run test-doc-store` | document-store contract with a scripted fake `DBStore` (reads, txn replay/CAS, SQLSTATE mapping) | - |
| `pixi run test-struct-cli` | struct reflection, DDL/schema emission, `.mojoc` input, argument rejection | - |
| `pixi run test-doc-store-pg` | the same document path on real Postgres | `MX_PG_TEST=1`, `MX_PG_*` |
| `pixi run test-lease-pg` | lease acquire/renew/release and epoch fencing | `MX_PG_TEST=1`, `MX_PG_*` |
| `pixi run test-doc-store-crash-pg` | crash windows around `COMMIT`, tombstone ordering, settlement, replay | `MX_PG_TEST=1`, `MX_PG_*` |
| `pixi run test-struct-crud-pg` | struct DDL apply plus CRUD, parent/child links, FK integrity | `MX_PG_TEST=1`, `MX_PG_*` |
| `pixi run test-durable-pg` | durable host tables: schema init/version check, outbox/inbox/effects/replies helpers | `MX_PG_TEST=1`, `MX_PG_*` |
| `pixi run -e dev test-doc-store-ref-pg` | independent outside-check oracle (raw SQL, request hash, two-writer race) | `MX_PG_TEST=1`, `MX_PG_*`, `psycopg2` |
| `pixi run n-all` | spikes N0-N14 plus N16/N17 (transport, TLS, SCRAM, typed rows, extended queries, pool, statement cache, durable, DB contract) | Mojo; some tasks generate certs |
| `pixi run -e fuzz fuzz-all` | fuzz harnesses for SCRAM, wire, typed table, schema metadata, extended query, session state, statement cache | `mozz` |
| `python3 tools/remote_sim.py 300` | remote-actor protocol reference simulation | Python |

### Real Postgres

All integration tasks are gated on `MX_PG_TEST=1` and read:

```bash
export MX_PG_TEST=1
export MX_PG_HOST=127.0.0.1
export MX_PG_PORT=5432
export MX_PG_USER=mx
export MX_PG_PASSWORD=secret
export MX_PG_DATABASE=mx_test      # must end in _test
export MX_PG_CA=/path/to/ca.pem     # optional, for TLS verification
pixi run test-doc-store-pg
```

Tests create and drop their own throwaway schemas and never touch other data.

The crash tests inject process death around `COMMIT` with
`MX_CRASH_BEFORE_COMMIT_SENT=1` / `MX_CRASH_AFTER_COMMIT_SENT=1` (the test
spawns the crashing workers itself; the variables are useful when reproducing
one by hand): before the send nothing persists, after the send the connection
is torn and recovery/replay must settle exactly once.

## Layout

| Path | Contents |
|---|---|
| `mxdb_pg/` | the driver package (see the module table below) |
| `tests/` | fake-backend unit tests, real-Postgres integration tests, crash workers, fixtures |
| `spikes/` | standalone spike proofs (N0-N14 except N8, plus N16-N18; `n-all` runs N0-N17) |
| `fuzz/` | mozz fuzz harnesses |
| `docs/` | remote-actor protocol spec (`REMOTE_ACTORS.md`) |
| `tools/` | `struct_ddl.mojo` CLI entry and `remote_sim.py` |

`mxdb_pg/` modules: `ports` (Wire), `net_flare` (network adapter), `pg_wire`
(protocol client), `scram` (crypto), `typed_table` (OID codecs),
`schema_meta` (catalog lines to column metadata), `pool`, `session_state`,
`statement_cache`, `db_store`, `doc_store`, `ddl`, `db_boot`, `durable`,
`lease`, `db_faults`, `struct_cli`.

## Boundaries and conventions

- network imports live only in `mxdb_pg/net_flare.mojo`; codecs are sans-I/O and
  use caller-owned buffers.
- The scheduler is an in-process struct. Network code never spawns, owns, or
  mutates it; handlers enqueue commands and an owned pump drives it.
- Do not vendor the network stack; consume a pinned dependency. Flare patches
  go upstream to `ehsanmok/flare` with tests and a PR before this repo
  consumes them.
- No new dependencies or FFI libraries without sign-off.
- New parsers/codecs need a fuzz harness; new test files must be registered in
  `pixi.toml`.

## Limits

- PostgreSQL is the only backend.
- `PostgresDB.query` accepts a per-call `timeout_ms`, but socket-level
  timeouts configured on the connection currently govern I/O.
- The XML document path is the primary contract. The struct path is additive:
  scalar fields, one key, single strong `Link[Target]`; `Optional`, `List`,
  and nested structs are not supported yet (see `mxpersist`).
- TLS is upgraded in place through `FlareWire`, the only production `Wire`
  adapter.
