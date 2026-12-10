from std.collections import List
from std.os import getenv

from mxpersist.db_store import DbValue

from mxdb_pg.db_boot import migrate_db_schema, readiness, migration_plan, apply_seed, _reject_reserved
from mxdb_pg.db_store import PostgresDB
from mxdb_pg.doc_store import PostgresDocStore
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
    var v=getenv(name,default); var n=0; var saw=False
    for c in v.codepoint_slices():
        if c<"0" or c>"9": break
        saw=True; n=n*10+(ord(c)-ord("0"))
    return n if saw else Int(default)

def make_db() raises -> PostgresDB[FlareWire]:
    var host=getenv("MX_PG_HOST","127.0.0.1"); var port=_env_int("MX_PG_PORT","5432")
    var user=getenv("MX_PG_USER","mxcore"); var database=getenv("MX_PG_DATABASE","mxcore_test")
    if not database.endswith("_test"): raise Error("MX_PG_DATABASE must end with _test")
    var wire=FlareWire.connect(host,UInt16(port),5000,getenv("MX_PG_CA", ""))
    var client=PgClient(wire^,5000); client.connect(PgConfig(host,user,database,getenv("MX_PG_PASSWORD","mxcore_test"),FlareWire.random_nonce(),False))
    var pool=ConnectionPool[FlareWire](1); pool.add(client^); return PostgresDB[FlareWire](pool^)

def _scalar(mut db: PostgresDB[FlareWire], sql: String) raises -> String:
    var r=db.query(sql,List[DbValue](),5000)
    if len(r.rows)==0 or len(r.rows[0])==0: return String("0")
    return r.rows[0][0].text.copy()

comptime SRC = "<schema name=\"shop\" version=\"1\"><document name=\"item\" key=\"id\"><field name=\"id\" type=\"text\"/><field name=\"name\" type=\"text\"/></document></schema>"
comptime SRC_V2 = "<schema name=\"shop\" version=\"1\"><document name=\"item\" key=\"id\"><field name=\"id\" type=\"text\"/><field name=\"name\" type=\"text\"/><field name=\"note\" type=\"text\"/></document></schema>"

def main() raises:
    if getenv("MX_PG_TEST","") != "1":
        print("SKIP"); return
    var t=Tally(); var db=make_db(); var pg="svc_shop"
    _ = db.query("DROP SCHEMA IF EXISTS \""+pg+"\" CASCADE",List[DbValue](),5000)

    var schema=parse_schema(SRC)
    var st=migrate_db_schema(db,"svc",schema^,5000)
    t.eq("phaseA created",st,"created")
    var schema2=parse_schema(SRC)
    t.check("readiness verified", readiness(db,"svc",schema2^,5000))
    var schema3=parse_schema(SRC)
    var st2=migrate_db_schema(db,"svc",schema3^,5000)
    t.eq("phaseA idempotent verified",st2,"verified")

    # drift rejected (schema v2 != installed)
    var drift=False
    try:
        _ = migrate_db_schema(db,"svc",parse_schema(SRC_V2)^,5000)
    except e:
        drift = String(e).find("drift") >= 0 or String(e).find("schema") >= 0
    t.check("phaseB refuses drift", drift)

    # readiness refuses drift (never auto-migrates)
    var rf=False
    try:
        _ = readiness(db,"svc",parse_schema(SRC_V2)^,5000)
    except e:
        rf = String(e).find("drift") >= 0 or String(e).find("schema") >= 0
    t.check("readiness refuses drift", rf)

    # reserved names rejected
    var reserved=False
    try:
        _reject_reserved(parse_schema("<schema name=\"x\" version=\"1\"><document name=\"mx_txn\" key=\"id\"><field name=\"id\" type=\"text\"/></document></schema>"))
    except e:
        reserved = True
    t.check("reserved mx_ rejected", reserved)

    # pure plan_migration wrapper
    var old=parse_schema(SRC); var new=parse_schema(SRC_V2)
    var plan=migration_plan(old^,new^)
    t.check("migration_plan additive add_member", len(plan.steps) >= 1 and not plan.destructive)

    # seeds
    var docs=List[String](); docs.append("<item><id>a</id><name>A</name></item>")
    var s1=apply_seed(db,pg,"orders",1,docs,5000)
    t.eq("seed applied",s1,"applied")
    t.eq("seed id",_scalar(db,"SELECT id FROM \""+pg+"\".mx_seed WHERE name='orders'"),"seed:orders:1:0")
    t.eq("seed ledger count",_scalar(db,"SELECT count(*) FROM \""+pg+"\".mx_seed"),"1")
    var docs2=List[String](); docs2.append("<item><id>a</id><name>A</name></item>")
    _ = apply_seed(db,pg,"orders",1,docs2,5000)
    t.eq("seed re-run noop",_scalar(db,"SELECT count(*) FROM \""+pg+"\".mx_seed"),"1")

    # digest mismatch
    var mismatch=False
    try:
        var docs3=List[String](); docs3.append("<item><id>a</id><name>CHANGED</name></item>")
        _ = apply_seed(db,pg,"orders",1,docs3,5000)
    except e:
        mismatch = String(e).find("digest mismatch") >= 0
    t.check("seed digest mismatch fault", mismatch)
    t.eq("seed unchanged after mismatch",_scalar(db,"SELECT count(*) FROM \""+pg+"\".mx_seed"),"1")

    # seed exempt from mx_txn prune (seed ids are not in mx_txn; prune must not touch mx_seed)
    _ = db.query("DROP SCHEMA IF EXISTS \""+pg+"\" CASCADE",List[DbValue](),5000)
    print(""); print(String(t.passed)+" passed, "+String(t.failed)+" failed")
    if t.failed>0: raise Error("failed")
