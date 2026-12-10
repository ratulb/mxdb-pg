from std.collections import List
from std.os import getenv
from std.subprocess import run

from mxdb_pg.ddl import generate_ddl
from mxpersist.doc_store import DOC_PUT, TxnOp, TxnReq, TxnResult
from mxpersist.db_store import DbValue
from mxpersist.fault import fault_code

from mxdb_pg.db_store import PostgresDB
from mxdb_pg.doc_store import PostgresDocStore
from mxdb_pg.net_flare import FlareWire
from mxdb_pg.pg_wire import PgClient, PgConfig
from mxdb_pg.pool import ConnectionPool

from mxtree import XMLform
from mxpersist import parse_schema, Schema
comptime SCHEMA_SRC = "<schema name=\"shop\" version=\"1\"><document name=\"customer\" key=\"id\"><field name=\"id\" type=\"int\"/><field name=\"name\" type=\"text\"/></document></schema>"
comptime CRASH_HASH = "crash-hash"


struct Tally(Movable):
    var passed: Int
    var failed: Int

    def __init__(out self):
        self.passed = 0
        self.failed = 0

    def check(mut self, name: String, cond: Bool, detail: String = ""):
        if cond:
            self.passed += 1
            print("  ok    " + name)
        else:
            self.failed += 1
            print("  FAIL  " + name + (("  " + detail) if detail.byte_length() > 0 else ""))

    def eq(mut self, name: String, got: String, want: String):
        self.check(name, got == want, "got='" + got + "' want='" + want + "'")


def _env_int(name: String, default: String) raises -> Int:
    var v = getenv(name, default)
    var n = 0
    var saw = False
    for c in v.codepoint_slices():
        if c < "0" or c > "9":
            break
        saw = True
        n = n * 10 + (ord(c) - ord("0"))
    if not saw:
        return Int(default)
    return n


def make_db() raises -> PostgresDB[FlareWire]:
    var host = getenv("MX_PG_HOST", "127.0.0.1")
    var port = _env_int("MX_PG_PORT", "5432")
    var user = getenv("MX_PG_USER", "mxcore")
    var database = getenv("MX_PG_DATABASE", "mxcore_test")
    if not database.endswith("_test"):
        raise Error("MX_PG_DATABASE must end with _test")
    var password = getenv("MX_PG_PASSWORD", "mxcore_test")
    var ca_bundle = getenv("MX_PG_CA", "")
    var wire = FlareWire.connect(host, UInt16(port), 5000, ca_bundle)
    var client = PgClient(wire^, 5000)
    var nonce = FlareWire.random_nonce()
    client.connect(PgConfig(host, user, database, password, nonce, False))
    var pool = ConnectionPool[FlareWire](1)
    pool.add(client^)
    return PostgresDB[FlareWire](pool^)


def _schema() raises -> Schema:
    return parse_schema(SCHEMA_SRC)


def _q(mut db: PostgresDB[FlareWire], sql: String) raises:
    _ = db.query(sql, List[DbValue](), 5000)


def _scalar(mut db: PostgresDB[FlareWire], sql: String) raises -> String:
    var result = db.query(sql, List[DbValue](), 5000)
    if len(result.rows) == 0 or len(result.rows[0]) == 0:
        return String("0")
    return result.rows[0][0].text.copy()


def setup(mut db: PostgresDB[FlareWire], pg_schema: String) raises:
    try:
        _q(db, "DROP SCHEMA IF EXISTS \"" + pg_schema + "\" CASCADE")
    except:
        pass
    var ddl = generate_ddl(_schema(), pg_schema, "svc")
    for stmt in ddl.statements:
        _q(db, stmt)


def _put(key: String, name: String, expect_rev: Int = 0) raises -> TxnOp:
    return TxnOp(
        DOC_PUT,
        "customer",
        key.copy(),
        expect_rev,
        False,
        Optional[XMLform](XMLform.parse("<customer><id>" + key + "</id><name>" + name + "</name></customer>")),
    )


def _txn(mut store: PostgresDocStore[PostgresDB[FlareWire]], key: String, idem: String, name: String, expect_rev: Int = 0, req_hash: String = "") raises -> TxnResult:
    var ops = List[TxnOp]()
    ops.append(_put(key, name, expect_rev))
    return store.txn(TxnReq("shop", ops^, idem, req_hash), 5000)


def _spawn_worker(pg_schema: String, key: String, idem: String, name: String, failpoint: String) raises -> String:
    var cmd = failpoint + " build/doc_store_crash_worker " + pg_schema + " " + key + " " + idem + " " + name + "; echo RC=$?"
    return run(cmd)


def test_crash_windows(mut t: Tally, pg_schema: String) raises:
    var db = make_db()
    setup(db, pg_schema)
    var store = PostgresDocStore(db^, _schema(), pg_schema)

    # W-commit-before-resume: committed write, crash before resume, retry replays without double write.
    _ = _txn(store, "100", "w1", "Ann")
    var replay = _txn(store, "100", "w1", "Ann")
    t.eq("W-commit-before-resume replay rev", String(replay.revs[0]), "1")
    t.eq("W-commit-before-resume no double write", _scalar(store.db, "SELECT mx_rev FROM \"" + pg_schema + "\".\"customer\" WHERE id = '100'"), "1")
    t.eq("W-commit-before-resume single mx_txn", _scalar(store.db, "SELECT count(*) FROM \"" + pg_schema + "\".mx_txn WHERE id = 'w1'"), "1")
    t.eq("W-commit-before-resume committed state", _scalar(store.db, "SELECT state FROM \"" + pg_schema + "\".mx_txn WHERE id = 'w1'"), "committed")

    # W-replay-stable: same key + same hash byte-identical; same key + different hash conflict.
    var conflict = False
    var ops = List[TxnOp]()
    ops.append(_put("100", "Different"))
    try:
        _ = store.txn(TxnReq("shop", ops^, "w1", ""), 5000)
    except e:
        conflict = fault_code(e) == "native" and String(e).find("conflict") >= 0
    t.check("W-replay-stable key+hash conflict", conflict)
    t.eq("W-replay-stable mx_rev unchanged", _scalar(store.db, "SELECT mx_rev FROM \"" + pg_schema + "\".\"customer\" WHERE id = '100'"), "1")

    # W-tombstone-first: cancelled tombstone inserted before writer blocks the write.
    try:
        _ = store.settle_txn("w-tomb", CRASH_HASH, 5000)
    except:
        pass
    var tomb_blocked = False
    try:
        _ = _txn(store, "101", "w-tomb", "Blocked", 0, CRASH_HASH)
    except e:
        tomb_blocked = fault_code(e) == "native" and String(e).find("transient") >= 0
    t.check("W-tombstone-first writer blocked transient", tomb_blocked)
    t.eq("W-tombstone-first no write", _scalar(store.db, "SELECT count(*) FROM \"" + pg_schema + "\".\"customer\" WHERE id = '101'"), "0")
    t.eq("W-tombstone-first no committed mx_txn", _scalar(store.db, "SELECT count(*) FROM \"" + pg_schema + "\".mx_txn WHERE id = 'w-tomb' AND state = 'committed'"), "0")

    # W-writer-first: committed writer first, settle returns stored result.
    _ = _txn(store, "102", "w-writer", "Win", 0, CRASH_HASH)
    var settled = store.settle_txn("w-writer", CRASH_HASH, 5000)
    t.eq("W-writer-first settle returns stored", String(settled.revs[0]), "1")
    t.eq("W-writer-first no double write", _scalar(store.db, "SELECT mx_rev FROM \"" + pg_schema + "\".\"customer\" WHERE id = '102'"), "1")

def test_kill_mid_write(mut t: Tally, pg_schema: String) raises:
    var db = make_db()
    setup(db, pg_schema)
    var store = PostgresDocStore(db^, _schema(), pg_schema)

    # W-kill-mid-write: subprocess drops connection after COMMIT sent, before result read.
    var out_after = _spawn_worker(pg_schema, "200", "k-after", "Zed", "MX_CRASH_AFTER_COMMIT_SENT=1")
    t.check("W-kill-mid-write worker exited nonzero", out_after.find("RC=99") >= 0, out_after)

    var settled = store.settle_txn("k-after", CRASH_HASH, 5000)
    t.eq("W-kill-mid-write settle stored result", String(settled.revs[0]), "1")
    t.eq("W-kill-mid-write exactly one write", _scalar(store.db, "SELECT count(*) FROM \"" + pg_schema + "\".\"customer\" WHERE id = '200'"), "1")
    t.eq("W-kill-mid-write mx_rev", _scalar(store.db, "SELECT mx_rev FROM \"" + pg_schema + "\".\"customer\" WHERE id = '200'"), "1")
    t.eq("W-kill-mid-write committed mx_txn", _scalar(store.db, "SELECT state FROM \"" + pg_schema + "\".mx_txn WHERE id = 'k-after'"), "committed")
    t.eq("W-kill-mid-write single mx_txn", _scalar(store.db, "SELECT count(*) FROM \"" + pg_schema + "\".mx_txn WHERE id = 'k-after'"), "1")
    var replay = _txn(store, "200", "k-after", "Zed", 0, CRASH_HASH)
    t.eq("W-kill-mid-write replay after settle no-op", String(replay.revs[0]), "1")
    t.eq("W-kill-mid-write mx_rev after replay", _scalar(store.db, "SELECT mx_rev FROM \"" + pg_schema + "\".\"customer\" WHERE id = '200'"), "1")

def test_before_commit(mut t: Tally, pg_schema: String) raises:
    var db = make_db()
    setup(db, pg_schema)
    var store = PostgresDocStore(db^, _schema(), pg_schema)

    # W-before-commit: connection lost before COMMIT sent; nothing applied; safe retry.
    var out_before = _spawn_worker(pg_schema, "300", "k-before", "Nope", "MX_CRASH_BEFORE_COMMIT_SENT=1")
    t.check("W-before-commit worker exited nonzero", out_before.find("RC=99") >= 0, out_before)
    t.eq("W-before-commit not applied", _scalar(store.db, "SELECT count(*) FROM \"" + pg_schema + "\".\"customer\" WHERE id = '300'"), "0")
    t.eq("W-before-commit no committed mx_txn", _scalar(store.db, "SELECT count(*) FROM \"" + pg_schema + "\".mx_txn WHERE id = 'k-before' AND state = 'committed'"), "0")

    var retry = _txn(store, "300", "k-before", "Nope", 0, CRASH_HASH)
    t.eq("W-before-commit safe retry same key", String(retry.revs[0]), "1")
    t.eq("W-before-commit single write", _scalar(store.db, "SELECT count(*) FROM \"" + pg_schema + "\".\"customer\" WHERE id = '300'"), "1")
    t.eq("W-before-commit mx_rev", _scalar(store.db, "SELECT mx_rev FROM \"" + pg_schema + "\".\"customer\" WHERE id = '300'"), "1")

def test_settle_recovery(mut t: Tally, pg_schema: String) raises:
    var db = make_db()
    setup(db, pg_schema)
    var store = PostgresDocStore(db^, _schema(), pg_schema)

    # W-settle: settle after crash returns committed; retention prune doesn't break in-window replay.
    _ = _txn(store, "400", "k-settle", "Set", 0, CRASH_HASH)
    var settled = store.settle_txn("k-settle", CRASH_HASH, 5000)
    t.eq("W-settle committed", String(settled.revs[0]), "1")
    _ = store.prune_mx_txn(7, 5000)
    t.eq("W-settle replay after prune no-op", String(_txn(store, "400", "k-settle", "Set", 0, CRASH_HASH).revs[0]), "1")
    t.eq("W-settle mx_rev", _scalar(store.db, "SELECT mx_rev FROM \"" + pg_schema + "\".\"customer\" WHERE id = '400'"), "1")


def main() raises:
    if getenv("MX_PG_TEST", "") != "1":
        print("SKIP: set MX_PG_TEST=1 and MX_PG_* to run real Postgres crash-window tests")
        return

    var built = run("mkdir -p build && mojo build -I . tests/doc_store_crash_worker.mojo -o build/doc_store_crash_worker 2>&1; echo RC=$?")
    if built.find("RC=0") < 0:
        print(built)
        raise Error("failed to build doc_store_crash_worker")

    var t = Tally()
    var pg_schema = String("pgdoc_crash")
    test_crash_windows(t, pg_schema + "_a")
    test_kill_mid_write(t, pg_schema + "_b")
    test_before_commit(t, pg_schema + "_c")
    test_settle_recovery(t, pg_schema + "_d")

    try:
        var db = make_db()
        _q(db, "DROP SCHEMA IF EXISTS \"" + pg_schema + "_a\" CASCADE")
        _q(db, "DROP SCHEMA IF EXISTS \"" + pg_schema + "_b\" CASCADE")
        _q(db, "DROP SCHEMA IF EXISTS \"" + pg_schema + "_c\" CASCADE")
        _q(db, "DROP SCHEMA IF EXISTS \"" + pg_schema + "_d\" CASCADE")
    except:
        pass

    print("")
    print(String(t.passed) + " passed, " + String(t.failed) + " failed")
    if t.failed > 0:
        raise Error("crash-window tests failed")
