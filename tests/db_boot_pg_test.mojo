from std.collections import List
from std.os import getenv

from mxdb_pg.ddl import generate_ddl
from mxpersist.db_store import DbValue
from mxpersist.fault import fault_code

from mxdb_pg.db_boot import boot_db_schema
from mxdb_pg.db_store import PostgresDB
from mxdb_pg.net_flare import FlareWire
from mxdb_pg.pg_wire import PgClient, PgConfig
from mxdb_pg.pool import ConnectionPool


from mxpersist import parse_schema
struct Tally(Movable):
    var passed: Int
    var failed: Int
    def __init__(out self): self.passed=0; self.failed=0
    def check(mut self, name: String, cond: Bool):
        if cond: self.passed+=1; print("  ok    " + name)
        else: self.failed+=1; print("  FAIL  " + name)
    def eq(mut self, name: String, got: String, want: String):
        if got==want: self.passed+=1; print("  ok    " + name)
        else: self.failed+=1; print("  FAIL  " + name + "  got='" + got + "' want='" + want + "'")


def _env_int(name: String, default: String) raises -> Int:
    var v = getenv(name, default)
    var n = 0
    var saw = False
    for c in v.codepoint_slices():
        if c < "0" or c > "9": break
        saw = True
        n = n * 10 + (ord(c) - ord("0"))
    return n if saw else Int(default)


def make_db() raises -> PostgresDB[FlareWire]:
    var host = getenv("MX_PG_HOST", "127.0.0.1")
    var port = _env_int("MX_PG_PORT", "5432")
    var user = getenv("MX_PG_USER", "mxcore_test")
    var database = getenv("MX_PG_DATABASE", "mxcore_test")
    if not database.endswith("_test"): raise Error("MX_PG_DATABASE must end with _test")
    var password = getenv("MX_PG_PASSWORD", "mxcore_test")
    var wire = FlareWire.connect(host, UInt16(port), 5000, getenv("MX_PG_CA", ""))
    var client = PgClient(wire^, 5000)
    var nonce = FlareWire.random_nonce()
    client.connect(PgConfig(host, user, database, password, nonce, False))
    var pool = ConnectionPool[FlareWire](1)
    pool.add(client^)
    return PostgresDB[FlareWire](pool^)


def _q(mut db: PostgresDB[FlareWire], sql: String) raises:
    _ = db.query(sql, List[DbValue](), 5000)


def main() raises:
    if getenv("MX_PG_TEST", "") != "1":
        print("SKIP: set MX_PG_TEST=1 and MX_PG_*")
        return
    var t = Tally()
    var db = make_db()
    try: _q(db, 'DROP SCHEMA IF EXISTS "svc_shop" CASCADE')
    except: pass
    var schema = parse_schema('<schema name="shop" version="1"><document name="item" key="id"><field name="id" type="text"/></document></schema>')
    var status = boot_db_schema(db, "svc", schema^, 5000)
    t.eq("created", status, "created")
    var schema1b = parse_schema('<schema name="shop" version="1"><document name="item" key="id"><field name="id" type="text"/></document></schema>')
    var status2 = boot_db_schema(db, "svc", schema1b^, 5000)
    t.eq("verified", status2, "verified")
    # drift
    var schema2 = parse_schema('<schema name="shop" version="2"><document name="item" key="id"><field name="id" type="text"/><field name="name" type="text"/></document></schema>')
    var drift = False
    try:
        _ = boot_db_schema(db, "svc", schema2^, 5000)
    except e:
        drift = fault_code(String(e)) == "native" and String(e).find("drift") >= 0
    t.check("drift rejected", drift)
    try: _q(db, 'DROP SCHEMA IF EXISTS "svc_shop" CASCADE')
    except: pass
    print("")
    print(String(t.passed) + " passed, " + String(t.failed) + " failed")
    if t.failed > 0: raise Error("tests failed")
