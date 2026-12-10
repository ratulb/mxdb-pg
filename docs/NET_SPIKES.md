<!-- VISION_ALIGNMENT:BEGIN -->
## Vision alignment (read first)

**Standing goal:** preserve + advance `mxcore/docs/VISION.md`. Standalone + composable; no spaghetti; performant; safe; fault-tolerant; reproducible.
<!-- VISION_ALIGNMENT:END -->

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
| N0 | Does the pinned flare fork SHA build and run with Mojo 1.2.0? | `pixi.toml`, `recipe.yaml`; scratches in `spikes/` | **PASS** 2026-11-29: `pixi run n0` ran TCP echo + HTTP hello | patch the fork or move toolchain; `DECISIONS.md` records the policy |
| N1 | Can Postgres SSLRequest then TLS upgrade work? | `flare/tls/stream.mojo:767` (`connect_over_tcp`) | **PASS** 2026-11-29: SSLRequest `S` reply + TLS `PING`/`PONG` | upstream PR, else fork patch |
| N2 | Do TCP read/write timeouts bound a silent peer? | `flare/tcp/stream.mojo:403`, `:624`, `:634` | **PASS** 2026-11-29: 200 ms recv timeout raises within bounds | wrap `Reactor`/poll |
| N3 | Can SCRAM use SHA-256/PBKDF2? | `flare/crypto`; our `mxdb_pg/scram/` | **PASS** 2026-11-29: RFC 7677 vector | implement vectors in `mxdb-pg` |
| N4 | How do network commands reach the mxcore scheduler struct? | `mxcore` boundary, not flare | **PASS** 2026-11-29: handler enqueues; pump applies; completion acks | design a queue/pump boundary; do not use `HandoffQueue` |
| N5 | Can `HttpClient` be used from a non-scheduler thread with HTTPS, timeout, streaming? | `flare/http/client.mojo` | **PASS** 2026-11-29: two OS threads, HTTPS chunked reads, read timeout | one client per thread; no shared sockets |
| N6 | Does `bind_tls` support mTLS and cert reload? | `flare/http/server.mojo`, `flare/tls/acceptor.mojo` | **PASS** 2026-11-29: no-cert refused; live conn survives reload; new conn sees new cert | proxy termination only |
| N7 | Do in-process and two-process tests work? | `flare.testing` | **PASS** 2026-11-29: `TestClient[H]` + `fork_server` both pass | local harness fix |
| N8 | Does the pure-Mojo SCRAM module match RFC 7677? | `mxdb_pg/scram.mojo` | **PASS** 2026-11-29: `pixi run n8` matches all vector values | fix SCRAM before wire integration |
| N9 | Does the first driver slice work end to end? | `mxdb_pg/net_flare.mojo`, `mxdb_pg/pg_wire.mojo`, `mxdb_pg/schema_meta.mojo` | **PASS** 2026-11-29: SSLRequest → TLS → SCRAM → generated metadata feeds `query_typed` | do not proceed to typed mapping |
| N10 | Does generated-style metadata decode DataRow text into typed columns? | `mxdb_pg/typed_table.mojo` | **PASS** 2026-11-30: RowDescription OIDs validated; bool/int/float/text/bytea/uuid/null decode; malformed inputs fail closed | fix codecs before schema-gen reconciliation |
| N11 | Does mojobox `Ddl.columns` metadata map to typed table metadata? | `mxdb_pg/schema_meta.mojo` | **PASS** 2026-11-30: real shop schema output maps text/bigint/integer and notnull/null; malformed lines fail closed | verify catalog against RowDescription before queries |
| N12 | Can Parse/Bind/Describe/Execute be pipelined with one Sync? | `mxdb_pg/pg_wire.mojo`, `spikes/n12_extended_query.mojo` | **PASS** 2026-11-30: TLS fake server sees `P`,`B`,`D`,`E`,`S` before responding; typed row returns | add statement caching and pooling |
| N13 | Can a bounded pool lease, reuse, reset, and retire sessions? | `mxdb_pg/pool.mojo`, `mxdb_pg/session_state.mojo`, `spikes/n13_pool.mojo` | **PASS** 2026-11-30: scripted-wire slots reuse by state, `ROLLBACK` on return from `T`, exhaustion fails, failed slot is skipped | add prepared-statement caching |
| N14 | Are named statements parsed once, reused, closed on eviction, and re-parsed after error? | `mxdb_pg/statement_cache.mojo`, `mxdb_pg/pg_wire.mojo`, `spikes/n14_statement_cache.mojo` | **PASS** 2026-11-30: scripted wire sees `PBDES`, `BDES`, `CPBDES`, and re-parse after `ErrorResponse` | mxcore command/completion adapter |

## Results

- N0 PASS (2026-11-29): `pixi install` built flare fork SHA `ab2a3dfa7acfa2c61031e4b67d4a5dee058f6da0` from `https://github.com/ratulb/flare.git` with Mojo `==1.2.0`; `pixi run n0` ran TCP echo + HTTP hello.
- N1 PASS: `pixi run n1` generated local certs and ran SSLRequest → `S` → `TlsStream.connect_over_tcp` → TLS `PING`/`PONG`.
- N2 PASS: `pixi run n2` set a 200 ms recv timeout on a silent peer and observed `Timeout: recv` within bounds.
- N3 PASS: `pixi run n3` implemented PBKDF2-HMAC-SHA256 over `flare.crypto.hmac_sha256` plus OpenSSL `SHA256` and matched RFC 7677 SaltedPassword, StoredKey, ServerKey, ClientProof, and ServerSignature.
- N4 PASS: `pixi run n4` proved handler → durable outbox → mxcore pump → scheduler apply → completion ack, with no scheduler ownership in the network handler.
- N5 PASS: `pixi run n5` ran two `spawn_os` clients against an HTTPS chunked server; each used its own `HttpClient`, read incrementally, and hit a 500 ms read timeout.
- N6 PASS: `pixi run n6` generated one-CA mTLS PKI, refused no-cert clients, kept an established connection alive across `reload_tls()`, served a new cert to fresh handshakes, and still refused no-cert clients afterward.
- N7 PASS: `pixi run n7` passed both `TestClient[H]` and `fork_server` handler paths.
- N8 PASS: `pixi run n8` ran `mxdb_pg/scram.mojo` with no flare imports and matched RFC 7677 SaltedPassword, StoredKey, ServerKey, ClientProof, ServerSignature, and server-final verification.
- N9 PASS: `pixi run n9` ran a local TLS fake Postgres server through `FlareWire` + `PgClient`: SSLRequest `S`, SCRAM-SHA-256, ReadyForQuery, RowDescription with int4 OID, DataRow, `query_typed` driven by generated schema metadata, and cleanup.
- N10 PASS: `pixi run n10` validated metadata shape/name/OID/arity, decoded bool/int2/int4/int8/float4/float8/text/bytea/uuid/null, and rejected malformed values with sanitized errors.
- N11 PASS: `pixi run n11` parsed real mojobox `Ddl.columns` output, mapped table-qualified lines to `ColumnMeta`, checked text/bigint/integer OIDs and nullability, and rejected malformed lines with sanitized errors.
- N12 PASS: `pixi run n12` sent one extended-query pipeline with a text parameter, confirmed the fake server read Parse/Bind/Describe/Execute/Sync before any response, and decoded the returned int4 DataRow into a typed value.
- N13 PASS: `pixi run n13` leased and reused scripted-wire slots, tracked `I`/`T` ReadyForQuery status, issued `ROLLBACK` before returning a transaction-open slot, failed closed when capacity was exhausted, and skipped a slot after a failed query.
- N14 PASS: `pixi run n14` parsed a named statement on first use, skipped `Parse` on reuse, sent `Close` plus `Parse` on eviction, drained and invalidated after `ErrorResponse`, and re-parsed on retry.
- `pixi run n-all` passes end-to-end. No flare fork patch was needed. All direct `import flare` usage is confined to `mxdb_pg/net_flare.mojo` and spikes.
