from std.collections import List
from std.os import getenv

from mxpersist.db_store import DbValue
from mxpersist.doc_store import RefReq
from mxpersist.struct_schema import Key, Link, Persistable, Row
from mxpersist.struct_store import delete_struct, get_struct, put_struct

from mxdb_pg.db_store import PostgresDB
from mxdb_pg.doc_store import PostgresDocStore
from mxdb_pg.ddl import generate_ddl
from mxdb_pg.net_flare import FlareWire
from mxdb_pg.pg_wire import PgClient, PgConfig
from mxdb_pg.pool import ConnectionPool
from mxdb_pg.struct_cli import run_cli, schema_of


@fieldwise_init
struct Customer(Persistable):
    comptime doc_name = String("customer")
    var id: Key[String]
    var name: String
    var age: Int
    var active: Bool

    @staticmethod
    def from_row(row: Row) raises -> Self:
        return Self(
            Key[String](row.text("id")),
            row.text("name"),
            row.int("age"),
            row.bool("active"),
        )


@fieldwise_init
struct Order(Persistable):
    comptime doc_name = String("order")
    var id: Key[String]
    var customer: Link[Customer]
    var total: Int

    @staticmethod
    def from_row(row: Row) raises -> Self:
        return Self(
            Key[String](row.text("id")),
            Link[Customer](row.text("customer")),
            row.int("total"),
        )


def _env_int(name: String, default: String) raises -> Int:
    var v = getenv(name, default)
    var n = 0
    var saw = False
    for c in v.codepoint_slices():
        if c < "0" or c > "9":
            break
        saw = True
        n = n * 10 + (ord(c) - ord("0"))
    return n if saw else Int(default)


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
    client.connect(
        PgConfig(
            host, user, database, password, FlareWire.random_nonce(), False
        )
    )
    var pool = ConnectionPool[FlareWire](1)
    pool.add(client^)
    return PostgresDB[FlareWire](pool^)


def _q(mut db: PostgresDB[FlareWire], sql: String) raises -> String:
    var r = db.query(sql, List[DbValue](), 5000)
    if len(r.rows) == 0 or len(r.rows[0]) == 0:
        return String()
    return r.rows[0][0].text.copy()


def _drop(mut db: PostgresDB[FlareWire], pg: String):
    try:
        _ = _q(db, 'DROP SCHEMA IF EXISTS "' + pg + '" CASCADE')
    except:
        pass


def main() raises:
    if getenv("MX_PG_TEST", "") != "1":
        print(
            "SKIP: set MX_PG_TEST=1 and MX_PG_* to run real Postgres struct"
            " tests"
        )
        return
    var passed = 0
    var failed = 0
    var db = make_db()

    # 1) the CLI creates the actual tables (--apply)
    var cli_pg = String("structcli_test")
    _drop(db, cli_pg)
    var args = List[String]()
    args.append("struct-ddl")
    args.append("--struct")
    args.append("struct_pkg.Customer")
    args.append("-I")
    args.append("tests")
    args.append("--pg-schema")
    args.append(cli_pg)
    args.append("--apply")
    _ = run_cli(args)
    var tables = _q(
        db,
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = '"
        + cli_pg
        + "' AND table_name IN ('customer', 'mx_meta', 'mx_txn')",
    )
    if tables == "3":
        passed += 1
        print("  ok    CLI --apply created customer and system tables")
    else:
        failed += 1
        print("  FAIL  CLI --apply tables: " + tables)
    _drop(db, cli_pg)

    # 2) CRUD through PostgresDocStore using the struct helpers
    var pg = String("structcrud_test")
    _drop(db, pg)
    var schema = schema_of(Customer.doc_def())
    var ddl = generate_ddl(schema, pg)
    for stmt in ddl.statements:
        _ = _q(db, stmt)
    var store = PostgresDocStore[PostgresDB[FlareWire]](db^, schema^, pg)
    var db2 = make_db()

    var rev = put_struct(store, Customer(Key[String]("c1"), "Ann", 30, True))
    if rev == 1:
        passed += 1
        print("  ok    put_struct inserted rev 1")
    else:
        failed += 1
        print("  FAIL  put_struct rev: " + String(rev))

    var read = get_struct[PostgresDocStore[PostgresDB[FlareWire]], Customer](
        store, "c1"
    )
    var read_ok = False
    if read:
        var got = read.take()
        if got.name == "Ann" and got.age == 30 and got.active:
            read_ok = True
    if read_ok:
        passed += 1
        print("  ok    get_struct reconstructed the row")
    else:
        failed += 1
        print("  FAIL  get_struct")

    var rev2 = put_struct(
        store, Customer(Key[String]("c1"), "Ann B", 31, False), expect_rev=1
    )
    if rev2 == 2:
        passed += 1
        print("  ok    CAS update bumped to rev 2")
    else:
        failed += 1
        print("  FAIL  CAS update rev: " + String(rev2))

    var conflict = False
    try:
        _ = put_struct(
            store, Customer(Key[String]("c1"), "X", 1, True), expect_rev=1
        )
    except:
        conflict = True
    if conflict:
        passed += 1
        print("  ok    stale EXPECT_REV is a conflict")
    else:
        failed += 1
        print("  FAIL  stale EXPECT_REV accepted")

    var body = _q(
        db2, 'SELECT mx_body FROM "' + pg + "\".customer WHERE id = 'c1'"
    )
    if body.find("<name>Ann B</name>") >= 0:
        passed += 1
        print("  ok    mx_body holds the canonical struct XML")
    else:
        failed += 1
        print("  FAIL  mx_body: " + body)

    _ = delete_struct[PostgresDocStore[PostgresDB[FlareWire]], Customer](
        store, "c1", expect_rev=2
    )
    var left = _q(db2, 'SELECT count(*) FROM "' + pg + '".customer')
    if left == "0":
        passed += 1
        print("  ok    delete_struct removed the row")
    else:
        failed += 1
        print("  FAIL  delete left: " + left)
    _drop(db2, pg)

    # 3) parent/child linkage: a Link field becomes a real FK
    var pg2 = String("structlink_test")
    _drop(db2, pg2)
    var schema2 = schema_of(Customer.doc_def())
    schema2.name = "shop"
    schema2.docs.append(Order.doc_def())
    var ddl2 = generate_ddl(schema2, pg2)
    for stmt in ddl2.statements:
        _ = _q(db2, stmt)
    var db3 = make_db()
    var store2 = PostgresDocStore[PostgresDB[FlareWire]](db3^, schema2^, pg2)

    _ = put_struct(
        store2,
        Customer(Key[String]("c1"), "Ann", 30, True),
        namespace="shop",
    )
    var orev = put_struct(
        store2,
        Order(Key[String]("o1"), Link[Customer]("c1"), 10),
        namespace="shop",
    )
    if orev == 1:
        passed += 1
        print("  ok    child row inserted with a parent link")
    else:
        failed += 1
        print("  FAIL  child rev: " + String(orev))

    var oread = get_struct[PostgresDocStore[PostgresDB[FlareWire]], Order](
        store2, "o1", namespace="shop"
    )
    var link_ok = False
    if oread:
        var got_o = oread.take()
        if got_o.customer.key == "c1" and got_o.total == 10:
            link_ok = True
    if link_ok:
        passed += 1
        print("  ok    get_struct reconstructs the parent link")
    else:
        failed += 1
        print("  FAIL  get_struct link")

    var refs = store2.referrers(
        RefReq(
            "shop", "order", "c1", "customer", "", False, 10, False, 1_048_576
        ),
        5000,
    )
    if len(refs.rows) == 1 and refs.rows[0].key == "o1":
        passed += 1
        print("  ok    referrers finds the child by parent key")
    else:
        failed += 1
        print("  FAIL  referrers rows: " + String(len(refs.rows)))

    var bad_parent = False
    try:
        _ = put_struct(
            store2,
            Order(Key[String]("o2"), Link[Customer]("missing"), 1),
            namespace="shop",
        )
    except:
        bad_parent = True
    if bad_parent:
        passed += 1
        print("  ok    a missing parent is rejected by the FK")
    else:
        failed += 1
        print("  FAIL  missing parent accepted")

    var parent_kept = False
    try:
        _ = delete_struct[PostgresDocStore[PostgresDB[FlareWire]], Customer](
            store2, "c1", namespace="shop"
        )
    except:
        parent_kept = True
    if parent_kept:
        passed += 1
        print("  ok    deleting a referenced parent is refused")
    else:
        failed += 1
        print("  FAIL  referenced parent deleted")

    _ = delete_struct[PostgresDocStore[PostgresDB[FlareWire]], Order](
        store2, "o1", namespace="shop"
    )
    _ = delete_struct[PostgresDocStore[PostgresDB[FlareWire]], Customer](
        store2, "c1", namespace="shop"
    )
    var left2 = _q(db2, 'SELECT count(*) FROM "' + pg2 + '".customer')
    if left2 == "0":
        passed += 1
        print("  ok    child then parent delete leaves no rows")
    else:
        failed += 1
        print("  FAIL  rows left: " + left2)
    _drop(db2, pg2)

    print("")
    print(String(passed) + " passed, " + String(failed) + " failed")
    if failed > 0:
        raise Error("struct postgres tests failed")
