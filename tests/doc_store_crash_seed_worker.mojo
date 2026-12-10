from std.collections import List
from std.os import getenv
from std.sys import argv, exit
from mxpersist.db_store import DbValue
from mxdb_pg.db_store import PostgresDB
from mxdb_pg.doc_store import PostgresDocStore
from mxdb_pg.db_boot import migrate_db_schema
from mxdb_pg.net_flare import FlareWire
from mxdb_pg.pg_wire import PgClient, PgConfig
from mxdb_pg.pool import ConnectionPool

from mxpersist import parse_schema
def _env_int(n: String, d: String) raises -> Int:
    var v=getenv(n,d);var k=0;var s=False
    for c in v.codepoint_slices():
        if c<"0"or c>"9":break
        s=True;k=k*10+(ord(c)-ord("0"))
    return k if s else Int(d)

def make_db() raises -> PostgresDB[FlareWire]:
    var w=FlareWire.connect(getenv("MX_PG_HOST","127.0.0.1"),UInt16(_env_int("MX_PG_PORT","5432")),5000,getenv("MX_PG_CA",""))
    var c=PgClient(w^,5000);c.connect(PgConfig(getenv("MX_PG_HOST","127.0.0.1"),getenv("MX_PG_USER","mxcore"),getenv("MX_PG_DATABASE","mxcore_test"),getenv("MX_PG_PASSWORD","mxcore_test"),FlareWire.random_nonce(),False))
    var p=ConnectionPool[FlareWire](1);p.add(c^);return PostgresDB[FlareWire](p^)

def main() raises:
    var args=argv()
    var pg=args[1]
    var SRC="<schema name=\"shop\" version=\"1\"><document name=\"item\" key=\"id\"><field name=\"id\" type=\"text\"/><field name=\"name\" type=\"text\"/></document></schema>"
    var db=make_db()
    if getenv("MX_SEED_ONLY","") != "1":
        _=migrate_db_schema(db,"svc",parse_schema(SRC),5000)
    # hmm pg name
    var store=PostgresDocStore(make_db(),parse_schema(SRC),pg)
    var docs=List[String]();docs.append("<item><id>a</id><name>A</name></item>")
    _=store.apply_seed("orders",1,"item",docs,5000)
    exit(0)
