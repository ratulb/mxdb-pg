"""Outside-check reference executable spec for the mxdb-pg document store.

Runs the Mojo reference runner (`build/doc_store_ref_runner`, built by
`pixi run build-doc-store-ref-runner`) against real Postgres and diffs its
`key|value` output against expectations hardcoded from mxcore DESIGN section
19 (not captured output). Also checks state *outside* the store API with raw
SQL through psycopg2, recomputes the canonical request hash independently,
and races two concurrent writers.

Gated like the other real-Postgres suites: set MX_PG_TEST=1 and MX_PG_* point
at a database whose name ends in `_test`. Skips (does not fail) when no real
Postgres is available. Uses a throwaway schema and drops it afterwards.
"""

import concurrent.futures
import os
import re
import subprocess
import sys
import uuid

RUNNER = os.environ.get("DOC_STORE_REF_RUNNER", "build/doc_store_ref_runner")
REF_SCHEMA_TOKEN = "__REF_SCHEMA__"
PG_SCHEMA_NAME = "shop"

EXPECTED = {
    "idem_replay.first": "ok:1",
    "idem_replay.second": "ok:1",
    "idem_replay.rev": "1",
    "idem_replay.txn_count": "1",
    "idem_conflict.first": "ok:1",
    "idem_conflict.changed": "native:conflict",
    "idem_conflict.rev": "1",
    "tombstone.settle": "native:transient",
    "tombstone.replay": "native:transient",
    "tombstone.state": "cancelled",
    "request_hash.first": "ok:1",
    "cas.create": "ok:1",
    "cas.first": "ok:2",
    "cas.second": "native:conflict",
    "cas.rev": "2",
    "create_race.first": "ok:1",
    "create_race.second": "native:conflict",
    "create_race.count": "1",
    "fault_map.unique_first": "ok:1",
    "fault_map.unique_second": "native:integrity",
    "fault_map.fk": "native:integrity",
    "referrers.keys": "ro1,ro2|0|none",
}

REF_HASH_REQUEST = (
    "schema=shop;op=put|doc=customer|key=c4|expect=0|blind=0|body="
    "<customer><id>c4</id><name>Hash</name></customer>;"
)

FNV_OFFSET = 0xCBF29CE484222325
FNV_PRIME = 0x100000001B3
FNV_MASK = 0xFFFFFFFFFFFFFFFF


def fnv1a64_hex(data: bytes) -> str:
    h = FNV_OFFSET
    for byte in data:
        h = ((h ^ byte) * FNV_PRIME) & FNV_MASK
    return "%016x" % h


class Checker:
    def __init__(self):
        self.passed = 0
        self.failed = 0

    def check(self, name, cond, detail=""):
        if cond:
            self.passed += 1
            print("  ok    " + name)
        else:
            self.failed += 1
            print("  FAIL  " + name + (("  " + detail) if detail else ""))

    def eq(self, name, got, want):
        self.check(name, got == want, "got=%r want=%r" % (got, want))


def pg_env():
    return {
        "host": os.environ.get("MX_PG_HOST", "127.0.0.1"),
        "port": int(os.environ.get("MX_PG_PORT", "5432")),
        "user": os.environ.get("MX_PG_USER", "mxcore"),
        "password": os.environ.get("MX_PG_PASSWORD", "mxcore_test"),
        "dbname": os.environ.get("MX_PG_DATABASE", "mxcore_test"),
    }


def runner_env():
    env = dict(os.environ)
    env.setdefault("MX_PG_HOST", "127.0.0.1")
    env.setdefault("MX_PG_PORT", "5432")
    env.setdefault("MX_PG_USER", "mxcore")
    env.setdefault("MX_PG_PASSWORD", "mxcore_test")
    env.setdefault("MX_PG_DATABASE", "mxcore_test")
    return env


def parse_kv(text):
    out = {}
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        key, _, value = line.partition("|")
        out[key] = value
    return out


def main():
    if os.environ.get("MX_PG_TEST", "") != "1":
        print("SKIP: set MX_PG_TEST=1 and MX_PG_* to run reference Postgres tests")
        return 0

    try:
        import psycopg2
    except ImportError:
        print("SKIP: psycopg2 not available (run in the `dev` pixi environment)")
        return 0

    cfg = pg_env()
    if not cfg["dbname"].endswith("_test"):
        raise SystemExit("MX_PG_DATABASE must end with _test")

    try:
        conn = psycopg2.connect(**cfg)
    except Exception as exc:
        print("SKIP: no real Postgres available: %s" % exc)
        return 0

    if not os.path.exists(RUNNER):
        raise SystemExit(
            "reference runner not built: run `pixi run build-doc-store-ref-runner` "
            "(looked for %s)" % RUNNER
        )

    schema = "ref_mx_" + uuid.uuid4().hex[:12]
    conn.autocommit = True
    cur = conn.cursor()
    t = Checker()

    try:
        ddl_path = os.path.join("/tmp", "doc_store_ref_%s.sql" % schema)
        subprocess.run(
            [RUNNER, "--ddl", ddl_path], check=True, env=runner_env(),
            capture_output=True, text=True,
        )
        with open(ddl_path) as handle:
            ddl_sql = handle.read().replace(REF_SCHEMA_TOKEN, schema)
        os.unlink(ddl_path)

        cur.execute('DROP SCHEMA IF EXISTS "%s" CASCADE' % schema)
        cur.execute(ddl_sql)

        proc = subprocess.run(
            [RUNNER, "--run", schema], check=True, env=runner_env(),
            capture_output=True, text=True,
        )
        got = parse_kv(proc.stdout)

        for key, want in EXPECTED.items():
            t.eq(key, got.get(key), want)

        want_hash = fnv1a64_hex(REF_HASH_REQUEST.encode("utf-8"))
        t.eq(
            "request_hash.hash == independent FNV-1a64(canonical)",
            got.get("request_hash.hash"), want_hash,
        )
        t.check(
            "request_hash.hash is 16 lowercase hex",
            bool(re.fullmatch(r"[0-9a-f]{16}", got.get("request_hash.hash", ""))),
        )

        t.eq(
            "pagination.first keyset page",
            got.get("pagination.first"), "c1,c2|1|c2",
        )
        t.eq(
            "pagination.second keyset page",
            got.get("pagination.second"), "c4,c5|1|c5",
        )
        t.check(
            "pagination no duplicate keys across cursor",
            len(set(got.get("pagination.first", "").split(",")
                    + got.get("pagination.second", "").split(","))) == 4,
        )
        byte_keys = got.get("pagination.byte", "").split("|")[0].split(",")
        t.check("pagination.byte non-empty", len(byte_keys) >= 1 and byte_keys[0] != "")
        t.check("pagination.byte truncates with more", got.get("pagination.byte", "").split("|")[1] == "1")

        def scalar(sql):
            cur.execute(sql)
            row = cur.fetchone()
            return None if row is None else row[0]

        t.eq(
            "outside: idem_replay mx_txn committed count",
            scalar('SELECT count(*) FROM "%s".mx_txn WHERE id = %s AND state = \'committed\'' % (schema, "'ref-replay'")),
            1,
        )
        t.eq(
            "outside: idem_replay no double write mx_rev",
            scalar('SELECT mx_rev FROM "%s".customer WHERE id = \'c1\'' % schema), 1,
        )
        t.eq(
            "outside: idem_conflict mx_rev unchanged",
            scalar('SELECT mx_rev FROM "%s".customer WHERE id = \'c2\'' % schema), 1,
        )
        t.eq(
            "outside: tombstone cancelled row",
            scalar('SELECT state FROM "%s".mx_txn WHERE id = \'ref-cancel\'' % schema), "cancelled",
        )
        t.eq(
            "outside: stored request_hash",
            scalar('SELECT request_hash FROM "%s".mx_txn WHERE id = \'ref-hash\'' % schema), want_hash,
        )
        t.eq(
            "outside: CAS mx_rev",
            scalar('SELECT mx_rev FROM "%s".customer WHERE id = \'c5\'' % schema), 2,
        )
        t.eq(
            "outside: create_race single row",
            scalar('SELECT count(*) FROM "%s".customer WHERE id = \'c6\'' % schema), 1,
        )
        t.eq(
            "outside: unique violation no extra row",
            scalar('SELECT count(*) FROM "%s".customer WHERE email = \'dup@x\'' % schema), 1,
        )
        t.eq(
            "outside: FK rejected no orphan order",
            scalar('SELECT count(*) FROM "%s"."order" WHERE id = \'o1\'' % schema), 0,
        )
        t.eq(
            "outside: referrers many-link rows",
            scalar('SELECT count(*) FROM "%s"."order" WHERE customer = \'r1\'' % schema),
            2,
        )

        def race(_):
            r = subprocess.run(
                [RUNNER, "--race", schema], env=runner_env(),
                capture_output=True, text=True,
            )
            return parse_kv(r.stdout).get("race.result", "")

        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            results = list(pool.map(race, range(2)))

        t.check(
            "two-writer race results in {ok:1, native:conflict}",
            all(r in ("ok:1", "native:conflict") for r in results) and len(results) == 2,
            repr(results),
        )
        t.eq(
            "two-writer race exactly one write",
            scalar('SELECT count(*) FROM "%s".customer WHERE id = \'race1\'' % schema), 1,
        )
        t.eq(
            "two-writer race mx_rev",
            scalar('SELECT mx_rev FROM "%s".customer WHERE id = \'race1\'' % schema), 1,
        )
        t.eq(
            "two-writer race single mx_txn",
            scalar('SELECT count(*) FROM "%s".mx_txn WHERE id = \'ref-race\'' % schema), 1,
        )
    finally:
        try:
            cur.execute('DROP SCHEMA IF EXISTS "%s" CASCADE' % schema)
        except Exception:
            pass
        conn.close()

    print("")
    print("%d passed, %d failed" % (t.passed, t.failed))
    return 1 if t.failed > 0 else 0


if __name__ == "__main__":
    sys.exit(main())
