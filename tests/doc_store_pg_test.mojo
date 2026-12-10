from std.collections import List
from std.os import getenv

from mxdb_pg.ddl import generate_ddl
from mxpersist.doc_store import GetReq, ScanReq, RefReq, TxnReq, TxnOp, DOC_PUT, DOC_DEL
from mxpersist.db_store import DbValue
from mxpersist.fault import fault_code

from mxdb_pg.db_store import PostgresDB
from mxdb_pg.doc_store import PostgresDocStore
from mxdb_pg.net_flare import FlareWire
from mxdb_pg.pg_wire import PgClient, PgConfig
from mxdb_pg.pool import ConnectionPool


from mxtree import XMLform
from mxpersist import parse_schema, Schema
struct Tally(Movable):
    var passed: Int
    var failed: Int

    def __init__(out self):
        self.passed = 0
        self.failed = 0

    def check(mut self, name: String, cond: Bool):
        if cond:
            self.passed += 1
            print("  ok    " + name)
        else:
            self.failed += 1
            print("  FAIL  " + name)

    def eq(mut self, name: String, got: String, want: String):
        if got == want:
            self.passed += 1
            print("  ok    " + name)
        else:
            self.failed += 1
            print("  FAIL  " + name + "  got='" + got + "' want='" + want + "'")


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
    var user = getenv("MX_PG_USER", "mxcore_test")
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


def _q(mut db: PostgresDB[FlareWire], sql: String) raises:
    _ = db.query(sql, List[DbValue](), 5000)


def _schema() raises -> Schema:
    return parse_schema(
        "<schema name=\"shop\" version=\"1\">"
        "<document name=\"customer\" key=\"id\">"
        "<field name=\"id\" type=\"int\"/>"
        "<field name=\"name\" type=\"text\"/>"
        "</document>"
        "<document name=\"tag\" key=\"id\">"
        "<field name=\"id\" type=\"int\"/></document>"
        "<document name=\"order\" key=\"id\">"
        "<field name=\"id\" type=\"int\"/>"
        "<link name=\"customer\" to=\"customer\"/>"
        "<link name=\"tags\" to=\"tag\" many=\"true\"/>"
        "</document></schema>"
    )


def reset(mut db: PostgresDB[FlareWire], pg_schema: String) raises:
    try:
        _q(db, "DROP SCHEMA IF EXISTS \"" + pg_schema + "\" CASCADE")
    except:
        pass


def setup(mut db: PostgresDB[FlareWire]) raises -> String:
    var schema = _schema()
    var pg_schema = String("pgdoc_test")
    reset(db, pg_schema)
    var ddl = generate_ddl(schema, pg_schema, "svc")
    for stmt in ddl.statements:
        _q(db, stmt)
    return pg_schema^


def _put_customer(key: String, name: String, expect_rev: Int = 0) raises -> TxnOp:
    return TxnOp(
        DOC_PUT,
        "customer",
        key.copy(),
        expect_rev,
        False,
        Optional[XMLform](XMLform.parse("<customer><id>" + key + "</id><name>" + name + "</name></customer>")),
    )


def _put_order(key: String, customer: String, expect_rev: Int = 0) raises -> TxnOp:
    return TxnOp(
        DOC_PUT,
        "order",
        key.copy(),
        expect_rev,
        False,
        Optional[XMLform](XMLform.parse("<order><id>" + key + "</id><customer>" + customer + "</customer><tags><ref>1</ref></tags></order>")),
    )


def test_real(mut t: Tally) raises:
    var db = make_db()
    var pg_schema = setup(db)
    var store = PostgresDocStore(db^, _schema(), pg_schema)

    # put + get
    var req = TxnReq("shop", List[TxnOp](), "idem-a", "hash-a")
    req.ops.append(_put_customer("1", "Ann"))
    var out = store.txn(req, 5000)
    t.check("put rev count", len(out.revs) == 1)
    t.eq("put rev", String(out.revs[0]), "1")
    var got = store.get(GetReq("shop", "customer", "1"), 5000)
    t.check("get found", got.found)
    t.eq("get rev", String(got.rev), "1")
    t.check("get body", got.body.__bool__())
    t.eq("get body text", got.body.value().toString(), "<customer><id>1</id><name>Ann</name></customer>")

    # idempotent replay
    var out2 = store.txn(req, 5000)
    t.eq("replay rev", String(out2.revs[0]), "1")
    var got2 = store.get(GetReq("shop", "customer", "1"), 5000)
    t.eq("replay no double write", String(got2.rev), "1")

    # hash mismatch
    var bad_hash = TxnReq("shop", List[TxnOp](), "idem-a", "hash-b")
    bad_hash.ops.append(_put_customer("1", "Ann"))
    var conflict = False
    try:
        _ = store.txn(bad_hash, 5000)
    except e:
        conflict = fault_code(String(e)) == "native" and String(e).find("conflict") >= 0
    t.check("idem hash mismatch conflict", conflict)

    # CAS conflict
    var cas = TxnReq("shop", List[TxnOp](), "", "")
    cas.ops.append(_put_customer("1", "Bob", 99))
    var cas_conflict = False
    try:
        _ = store.txn(cas, 5000)
    except e:
        cas_conflict = fault_code(String(e)) == "native" and String(e).find("conflict") >= 0
    t.check("cas conflict", cas_conflict)

    # update
    var upd = TxnReq("shop", List[TxnOp](), "", "")
    upd.ops.append(_put_customer("1", "Bob", 1))
    var out3 = store.txn(upd, 5000)
    t.eq("update rev", String(out3.revs[0]), "2")

    # scan
    var c2 = TxnReq("shop", List[TxnOp](), "", "")
    c2.ops.append(_put_customer("2", "Cal"))
    _ = store.txn(c2, 5000)
    var page = store.scan(ScanReq("shop", "customer", "", False, 1, True, 1_048_576), 5000)
    t.check("scan more", page.more)
    t.check("scan next", page.next.__bool__())
    t.check("scan row", len(page.rows) == 1)
    t.eq("scan key", page.rows[0].key, "1")

    var page2 = store.scan(ScanReq("shop", "customer", page.next.value(), True, 10, False, 1_048_576), 5000)
    t.check("scan page2 not more", not page2.more)
    t.check("scan page2 row", len(page2.rows) == 1)
    t.check("scan keys only", not page2.rows[0].body.__bool__())

    # referrers
    var tag = TxnReq("shop", List[TxnOp](), "", "")
    tag.ops.append(TxnOp(DOC_PUT, "tag", "1", 0, False, Optional[XMLform](XMLform.parse("<tag><id>1</id></tag>"))))
    _ = store.txn(tag, 5000)
    var ord = TxnReq("shop", List[TxnOp](), "", "")
    ord.ops.append(_put_order("10", "1"))
    _ = store.txn(ord, 5000)
    var refs = store.referrers(RefReq("shop", "order", "1", "customer", "", False, 10, False, 1_048_576), 5000)
    t.check("referrer row", len(refs.rows) == 1)
    t.eq("referrer key", refs.rows[0].key, "10")

    # settle/prune hooks on real PG
    var settle_req = TxnReq("shop", List[TxnOp](), "idem-s", "hash-s")
    settle_req.ops.append(_put_customer("77", "Zed"))
    _ = store.txn(settle_req, 5000)
    var settled = store.settle_txn("idem-s", "hash-s", 5000)
    t.check("settle returns committed", len(settled.revs) == 1)
    var pruned = store.prune_mx_txn(0, 5000)
    t.check("prune returns count", pruned >= 0)

    reset(store.db, pg_schema)


def main() raises:
    if getenv("MX_PG_TEST", "") != "1":
        print("SKIP: set MX_PG_TEST=1 and MX_PG_* to run real Postgres tests")
        return
    var t = Tally()
    test_real(t)
    print("")
    print(String(t.passed) + " passed, " + String(t.failed) + " failed")
    if t.failed > 0:
        raise Error("tests failed")
