# Real-Postgres proof for `PostgresLeaseStore` (requires MX_PG_TEST=1).
from std.collections import List
from std.os import getenv

from mxpersist.lease import LeaseStore
from mxdb_pg.db_store import PostgresDB
from mxdb_pg.durable import init_durable_schema
from mxdb_pg.lease import PostgresLeaseStore
from mxdb_pg.net_flare import FlareWire
from mxdb_pg.pg_wire import PgClient, PgConfig
from mxdb_pg.pool import ConnectionPool


struct Tally:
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
    var wire = FlareWire.connect(host, UInt16(port), 5000, getenv("MX_PG_CA", ""))
    var client = PgClient(wire^, 5000)
    var nonce = FlareWire.random_nonce()
    client.connect(PgConfig(host, user, database, password, nonce, False))
    var pool = ConnectionPool[FlareWire](1)
    pool.add(client^)
    return PostgresDB[FlareWire](pool^)


def main() raises:
    if getenv("MX_PG_TEST", "") != "1":
        print("lease_pg_test: skipped (set MX_PG_TEST=1)")
        return
    print("PostgresLeaseStore")
    var t = Tally()
    var db = make_db()
    init_durable_schema(db)
    var store = PostgresLeaseStore[PostgresDB[FlareWire]](db^)

    var first = store.acquire("lease-test:svc", "n1", "svc", "http://n1", 5000)
    t.check("acquire active", first.status == "active")
    t.check("acquire epoch", first.epoch >= 1)
    t.check("renew current", store.renew("lease-test:svc", first.epoch, 5000))
    var second = store.acquire("lease-test:svc", "n1", "svc", "http://n1", 5000)
    t.check("reacquire bumps epoch", second.epoch == first.epoch + 1)
    t.check("old epoch fenced", not store.renew("lease-test:svc", first.epoch, 5000))
    t.check("new epoch renews", store.renew("lease-test:svc", second.epoch, 5000))
    t.check("live contains instance", len(store.live()) >= 1)
    var peer = PostgresLeaseStore[PostgresDB[FlareWire]](make_db())
    var a = store.acquire("lease-test:race", "n1", "svc", "http://n1", 5000)
    var b = peer.acquire("lease-test:race", "n2", "svc", "http://n2", 5000)
    t.check("second process bumps epoch", b.epoch == a.epoch + 1)
    t.check("first process fenced", not store.renew("lease-test:race", a.epoch, 5000))
    t.check("second process renews", peer.renew("lease-test:race", b.epoch, 5000))
    peer.release("lease-test:race", b.epoch)

    store.release("lease-test:svc", second.epoch)
    var released = store.get("lease-test:svc").value().copy()
    t.check("release status", released.status == "released")
    t.check("released not live", not store.renew("lease-test:svc", second.epoch, 5000))

    if t.failed > 0:
        raise Error("PostgresLeaseStore tests failed")
