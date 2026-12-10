from std.collections import List
from std.os import getenv
from std.sys import argv, exit

from mxpersist.doc_store import DOC_PUT, TxnOp, TxnReq

from mxdb_pg.db_store import PostgresDB
from mxdb_pg.doc_store import PostgresDocStore
from mxdb_pg.net_flare import FlareWire
from mxdb_pg.pg_wire import PgClient, PgConfig
from mxdb_pg.pool import ConnectionPool


from mxtree import XMLform
from mxpersist import parse_schema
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
    var user = getenv("MX_PG_USER", "mxcore")
    var database = getenv("MX_PG_DATABASE", "mxcore_test")
    var password = getenv("MX_PG_PASSWORD", "mxcore_test")
    var ca_bundle = getenv("MX_PG_CA", "")
    var wire = FlareWire.connect(host, UInt16(port), 5000, ca_bundle)
    var client = PgClient(wire^, 5000)
    var nonce = FlareWire.random_nonce()
    client.connect(PgConfig(host, user, database, password, nonce, False))
    var pool = ConnectionPool[FlareWire](1)
    pool.add(client^)
    return PostgresDB[FlareWire](pool^)


comptime SCHEMA_SRC = "<schema name=\"shop\" version=\"1\"><document name=\"customer\" key=\"id\"><field name=\"id\" type=\"int\"/><field name=\"name\" type=\"text\"/></document></schema>"

def main() raises:
    var args = argv()
    if len(args) < 5:
        raise Error("usage: doc_store_crash_worker PG_SCHEMA KEY IDEM NAME")
    var pg_schema = String(args[1])
    var key = String(args[2])
    var idem = String(args[3])
    var name = String(args[4])
    var schema = parse_schema(SCHEMA_SRC)

    var db = make_db()
    var store = PostgresDocStore(db^, schema^, pg_schema)
    var body = "<customer><id>" + key + "</id><name>" + name + "</name></customer>"
    var op = TxnOp(DOC_PUT, "customer", key.copy(), 0, False, Optional[XMLform](XMLform.parse(body)))
    var ops = List[TxnOp]()
    ops.append(op^)
    _ = store.txn(TxnReq("shop", ops^, idem, "crash-hash"), 5000)
    exit(0)
