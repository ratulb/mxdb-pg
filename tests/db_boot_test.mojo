from std.collections import List
from mxdb_pg.ddl import generate_ddl, resolve_pg_schema
from mxpersist.db_store import DBStore, DbResult, DbValue
from mxdb_pg.db_boot import boot_db_schema

from mxpersist import parse_schema, catalog_text, GENERATOR_VERSION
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

struct FakeDB(DBStore, Movable):
    var results: List[DbResult]
    var queries: List[String]
    def __init__(out self): self.results = List[DbResult](); self.queries = List[String]()
    def push(mut self, var r: DbResult): self.results.append(r^)
    def query(mut self, sql: String, params: List[DbValue], timeout_ms: Int) raises -> DbResult:
        _=timeout_ms; self.queries.append(sql.copy())
        if len(self.results)==0: return DbResult()
        return self.results.pop(0)

def _txt(v:String)->DbValue: return DbValue(False,v)
def _r(var rows: List[List[DbValue]])->DbResult: var r=DbResult(); r.rows=rows^; return r^

def main() raises:
    var t = Tally()
    var schema = parse_schema('<schema name="shop" version="1"><document name="item" key="id"><field name="id" type="text"/></document></schema>')
    # create path: BEGIN, lock, schema_exists none, ddl stmts..., COMMIT
    var db = FakeDB()
    db.push(_r(List[List[DbValue]]())) # BEGIN
    db.push(_r(List[List[DbValue]]())) # lock
    db.push(_r(List[List[DbValue]]())) # exists -> empty
    var ddl = generate_ddl(schema, resolve_pg_schema("svc","shop"), "svc", GENERATOR_VERSION, GENERATOR_VERSION)
    for _ in range(len(ddl.statements)):
        db.push(_r(List[List[DbValue]]()))
    db.push(_r(List[List[DbValue]]())) # COMMIT
    var schema2 = parse_schema('<schema name="shop" version="1"><document name="item" key="id"><field name="id" type="text"/></document></schema>')
    var status = boot_db_schema(db, "svc", schema2^, 5000)
    t.eq("created", status, "created")
    t.check("lock queried", db.queries[1].find("advisory_xact_lock") >= 0)
    t.check("meta insert present", db.queries[len(db.queries)-2].find("mx_meta") >= 0)

    # verify path
    var db2 = FakeDB()
    db2.push(_r(List[List[DbValue]]())) # BEGIN
    db2.push(_r(List[List[DbValue]]())) # lock
    var exists_rows = List[List[DbValue]](); var er=List[DbValue](); er.append(_txt("1")); exists_rows.append(er^)
    db2.push(_r(exists_rows^)) # exists
    var meta_rows = List[List[DbValue]]()
    var mr = List[DbValue]()
    mr.append(_txt("svc")); mr.append(_txt("shop")); mr.append(_txt("1")); mr.append(_txt(schema.hash)); mr.append(_txt(catalog_text(ddl.columns))); mr.append(_txt(GENERATOR_VERSION)); mr.append(_txt(GENERATOR_VERSION))
    meta_rows.append(mr^)
    db2.push(_r(meta_rows^)) # meta
    db2.push(_r(List[List[DbValue]]())) # COMMIT
    var schema3 = parse_schema('<schema name="shop" version="1"><document name="item" key="id"><field name="id" type="text"/></document></schema>')
    var status2 = boot_db_schema(db2, "svc", schema3^, 5000)
    t.eq("verified", status2, "verified")

    print("")
    print(String(t.passed) + " passed, " + String(t.failed) + " failed")
    if t.failed > 0: raise Error("tests failed")
