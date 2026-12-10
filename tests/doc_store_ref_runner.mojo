from std.collections import List
from std.os import getenv
from std.sys import argv

from mxdb_pg.ddl import generate_ddl
from mxpersist.db_store import DbValue
from mxpersist.doc_store import (
    DOC_PUT,
    GetReq,
    RefReq,
    ScanPage,
    ScanReq,
    TxnOp,
    TxnReq,
    TxnResult,
)
from mxtree import XMLform
from mxpersist import Schema, parse_schema

from mxdb_pg.db_store import PostgresDB
from mxdb_pg.doc_store import PostgresDocStore
from mxdb_pg.net_flare import FlareWire
from mxdb_pg.pg_wire import PgClient, PgConfig
from mxdb_pg.pool import ConnectionPool

comptime REF_SCHEMA = "__REF_SCHEMA__"


def _env_int(name: String, default: String) raises -> Int:
    var text = getenv(name, default)
    var value = 0
    var seen = False
    for c in text.codepoint_slices():
        if c < "0" or c > "9":
            break
        seen = True
        value = value * 10 + (ord(c) - ord("0"))
    if not seen:
        return Int(default)
    return value


def make_db() raises -> PostgresDB[FlareWire]:
    var host = getenv("MX_PG_HOST", "127.0.0.1")
    var port = _env_int("MX_PG_PORT", "5432")
    var user = getenv("MX_PG_USER", "postgres")
    var database = getenv("MX_PG_DATABASE", "postgres")
    var password = getenv("MX_PG_PASSWORD", "")
    var ca_bundle = getenv("MX_PG_CA", "")
    var wire = FlareWire.connect(host, UInt16(port), 5000, ca_bundle)
    var client = PgClient(wire^, 5000)
    var nonce = FlareWire.random_nonce()
    client.connect(PgConfig(host, user, database, password, nonce, False))
    var pool = ConnectionPool[FlareWire](1)
    pool.add(client^)
    return PostgresDB[FlareWire](pool^)


def ref_schema() raises -> Schema:
    return parse_schema(
        "<schema name=\"shop\" version=\"1\">"
        "<document name=\"customer\" key=\"id\">"
        "<field name=\"id\" type=\"text\"/>"
        "<field name=\"name\" type=\"text\"/>"
        "<field name=\"email\" type=\"text\" unique=\"true\"/>"
        "</document>"
        "<document name=\"tag\" key=\"id\">"
        "<field name=\"id\" type=\"text\"/></document>"
        "<document name=\"order\" key=\"id\">"
        "<field name=\"id\" type=\"text\"/>"
        "<link name=\"customer\" to=\"customer\"/>"
        "<link name=\"tags\" to=\"tag\" many=\"true\"/>"
        "</document></schema>"
    )


def ddl_script() raises -> String:
    var ddl = generate_ddl(ref_schema(), REF_SCHEMA, "ref")
    return ddl.script()


def emit(key: String, value: String):
    print(key + "|" + value)


def fault_label(e: Error) -> String:
    var text = String(e)
    var parts = text.split(":")
    if len(parts) == 0:
        return "error"
    if String(parts[0]) == "native":
        if len(parts) > 1:
            return "native:" + String(parts[1]).strip()
        return "native"
    return String(parts[0])


def put_customer(
    key: String,
    name: String,
    expect_rev: Int = 0,
    idem: String = "",
    req_hash: String = "",
) raises -> TxnReq:
    var body = "<customer><id>" + key + "</id><name>" + name + "</name></customer>"
    var op = TxnOp(
        DOC_PUT,
        "customer",
        key.copy(),
        expect_rev,
        False,
        Optional[XMLform](XMLform.parse(body)),
    )
    var ops = List[TxnOp]()
    ops.append(op^)
    return TxnReq("shop", ops^, idem, req_hash)


def put_customer_email(
    key: String, email: String, idem: String = "", req_hash: String = ""
) raises -> TxnReq:
    var body = (
        "<customer><id>" + key + "</id><email>" + email + "</email></customer>"
    )
    var op = TxnOp(
        DOC_PUT,
        "customer",
        key.copy(),
        0,
        False,
        Optional[XMLform](XMLform.parse(body)),
    )
    var ops = List[TxnOp]()
    ops.append(op^)
    return TxnReq("shop", ops^, idem, req_hash)


def put_order(key: String, customer: String) raises -> TxnReq:
    var body = (
        "<order><id>" + key + "</id><customer>" + customer + "</customer></order>"
    )
    var op = TxnOp(
        DOC_PUT,
        "order",
        key.copy(),
        0,
        False,
        Optional[XMLform](XMLform.parse(body)),
    )
    var ops = List[TxnOp]()
    ops.append(op^)
    return TxnReq("shop", ops^, "", "")


def revs_text(result: TxnResult) -> String:
    var out = String()
    for i in range(len(result.revs)):
        if i > 0:
            out += ","
        out += String(result.revs[i])
    return out^


def run_txn(mut store: PostgresDocStore[PostgresDB[FlareWire]], req: TxnReq) -> String:
    try:
        var out = store.txn(req, 5000)
        return "ok:" + revs_text(out)
    except e:
        return fault_label(e)


def scalar(mut db: PostgresDB[FlareWire], sql: String) raises -> String:
    var result = db.query(sql, List[DbValue](), 5000)
    if len(result.rows) == 0 or len(result.rows[0]) == 0:
        return "0"
    return result.rows[0][0].text.copy()


def page_text(page: ScanPage) -> String:
    var keys = String()
    for i in range(len(page.rows)):
        if i > 0:
            keys += ","
        keys += page.rows[i].key
    var next_key = String("none")
    if page.next:
        next_key = page.next.value().copy()
    var more = String("0")
    if page.more:
        more = "1"
    return keys + "|" + more + "|" + next_key


def run_cases(pg_schema: String) raises:
    var db = make_db()
    var store = PostgresDocStore(db^, ref_schema(), pg_schema)

    emit("idem_replay.first", run_txn(store, put_customer("c1", "Ann", 0, "ref-replay")))
    emit("idem_replay.second", run_txn(store, put_customer("c1", "Ann", 0, "ref-replay")))
    emit(
        "idem_replay.rev",
        scalar(store.db, "SELECT mx_rev FROM \"" + pg_schema + "\".\"customer\" WHERE \"id\" = 'c1'"),
    )
    emit(
        "idem_replay.txn_count",
        scalar(store.db, "SELECT count(*) FROM \"" + pg_schema + "\".\"mx_txn\" WHERE \"id\" = 'ref-replay'"),
    )

    var conflict = put_customer("c2", "Ann", 0, "ref-conflict")
    emit("idem_conflict.first", run_txn(store, conflict))
    var changed = put_customer("c2", "Bob", 0, "ref-conflict")
    emit("idem_conflict.changed", run_txn(store, changed))
    emit(
        "idem_conflict.rev",
        scalar(store.db, "SELECT mx_rev FROM \"" + pg_schema + "\".\"customer\" WHERE \"id\" = 'c2'"),
    )

    try:
        _ = store.settle_txn("ref-cancel", "", 5000)
        emit("tombstone.settle", "ok")
    except e:
        emit("tombstone.settle", fault_label(e))
    emit("tombstone.replay", run_txn(store, put_customer("c3", "Ann", 0, "ref-cancel")))
    emit(
        "tombstone.state",
        scalar(store.db, "SELECT state FROM \"" + pg_schema + "\".\"mx_txn\" WHERE \"id\" = 'ref-cancel'"),
    )

    var hashed = put_customer("c4", "Hash", 0, "ref-hash")
    emit("request_hash.first", run_txn(store, hashed))
    emit(
        "request_hash.hash",
        scalar(store.db, "SELECT request_hash FROM \"" + pg_schema + "\".\"mx_txn\" WHERE \"id\" = 'ref-hash'"),
    )

    emit("cas.create", run_txn(store, put_customer("c5", "Ann")))
    emit("cas.first", run_txn(store, put_customer("c5", "First", 1)))
    emit("cas.second", run_txn(store, put_customer("c5", "Second", 1)))
    emit(
        "cas.rev",
        scalar(store.db, "SELECT mx_rev FROM \"" + pg_schema + "\".\"customer\" WHERE \"id\" = 'c5'"),
    )

    emit("create_race.first", run_txn(store, put_customer("c6", "First")))
    emit("create_race.second", run_txn(store, put_customer("c6", "Second")))
    emit(
        "create_race.count",
        scalar(store.db, "SELECT count(*) FROM \"" + pg_schema + "\".\"customer\" WHERE \"id\" = 'c6'"),
    )

    for i in range(4):
        var key = String("p") + String(i + 1)
        _ = run_txn(store, put_customer(key, "Body"))

    var page1 = store.scan(ScanReq("shop", "customer", "", False, 2, False, 100000), 5000)
    emit("pagination.first", page_text(page1))
    var page2 = store.scan(ScanReq("shop", "customer", page1.next.value(), True, 2, False, 100000), 5000)
    emit("pagination.second", page_text(page2))
    var byte_page = store.scan(ScanReq("shop", "customer", "", False, 10, True, 120), 5000)
    emit("pagination.byte", page_text(byte_page))

    emit("fault_map.unique_first", run_txn(store, put_customer_email("u1", "dup@x")))
    emit("fault_map.unique_second", run_txn(store, put_customer_email("u2", "dup@x")))
    emit("fault_map.fk", run_txn(store, put_order("o1", "missing")))

    _ = run_txn(store, put_customer("r1", "Root"))
    _ = run_txn(store, put_order("ro1", "r1"))
    _ = run_txn(store, put_order("ro2", "r1"))
    var refs = store.referrers(RefReq("shop", "order", "r1", "customer", "", False, 10, False, 100000), 5000)
    emit("referrers.keys", page_text(refs))


def run_race(pg_schema: String) raises:
    var db = make_db()
    var store = PostgresDocStore(db^, ref_schema(), pg_schema)
    emit("race.result", run_txn(store, put_customer("race1", "Race", 0, "ref-race")))


def main() raises:
    var args = argv()
    if len(args) < 3:
        raise Error("usage: doc_store_ref_runner --ddl FILE | --run PG_SCHEMA | --race PG_SCHEMA")
    var mode = String(args[1])
    if mode == "--ddl":
        with open(String(args[2]), "w") as handle:
            handle.write(ddl_script())
        return
    if mode == "--run":
        run_cases(String(args[2]))
        return
    if mode == "--race":
        run_race(String(args[2]))
        return
    raise Error("unknown mode: " + mode)
