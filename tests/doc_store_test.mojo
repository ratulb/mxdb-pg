from std.collections import List

from mxpersist.fault import fault_code
from mxpersist.db_store import DBStore, DbResult, DbValue
from mxpersist.doc_store import GetReq, ScanReq, RefReq, TxnReq, TxnOp, DOC_PUT
from mxdb_pg.doc_store import PostgresDocStore
from mxdb_pg.db_faults import sqlstate_of, subcode_of, map_pg_error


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


struct FakeDB(DBStore, Movable):
    var results: List[DbResult]
    var queries: List[String]
    var seen: List[List[DbValue]]

    def __init__(out self):
        self.results = List[DbResult]()
        self.queries = List[String]()
        self.seen = List[List[DbValue]]()

    def push(mut self, var result: DbResult):
        self.results.append(result^)

    def query(
        mut self, sql: String, params: List[DbValue], timeout_ms: Int
    ) raises -> DbResult:
        _ = timeout_ms
        self.queries.append(sql.copy())
        self.seen.append(params.copy())
        if len(self.results) == 0:
            raise Error("fake: no scripted result")
        return self.results.pop(0)


def _cell(text: String) -> DbValue:
    return DbValue(False, text)


def _null() -> DbValue:
    return DbValue(True, String())


def _row(
    key: String, rev: String, body: String, size: String, keep: String
) -> List[DbValue]:
    var out = List[DbValue]()
    out.append(_cell(key))
    out.append(_cell(rev))
    out.append(_cell(body))
    out.append(_cell(size))
    out.append(_cell(keep))
    return out^


def _read_row(rev: String, body: String) -> List[DbValue]:
    var out = List[DbValue]()
    out.append(_cell(rev))
    out.append(_cell(body))
    return out^


def _result(var rows: List[List[DbValue]]) -> DbResult:
    var result = DbResult()
    result.rows = rows^
    return result^


def _schema() raises -> Schema:
    var text = (
        "<schema name=\"shop\" version=\"1\">"
        "<document name=\"customer\" key=\"id\">"
        "<field name=\"id\" type=\"uuid\"/></document>"
        "<document name=\"tag\" key=\"id\">"
        "<field name=\"id\" type=\"int\"/></document>"
        "<document name=\"product\" key=\"sku\">"
        "<field name=\"sku\" type=\"text\"/></document>"
        "<document name=\"order\" key=\"id\">"
        "<field name=\"id\" type=\"int\"/>"
        "<link name=\"customer\" to=\"customer\"/>"
        "<link name=\"tags\" to=\"tag\" many=\"true\"/>"
        "<list name=\"lines\"><link name=\"product\" to=\"product\"/></list>"
        "</document></schema>"
    )
    return parse_schema(text)


def test_get(mut t: Tally) raises:
    var rows = List[List[DbValue]]()
    rows.append(_read_row("3", "<order><id>1</id></order>"))
    var db = FakeDB()
    db.push(_result(rows^))
    var store = PostgresDocStore(db^, _schema(), "acme_shop")
    var read = store.get(GetReq("shop", "order", "1"), 100)
    t.check("get found", read.found)
    t.eq("get rev", String(read.rev), "3")
    var has_body = False
    if read.body:
        has_body = True
    t.check("get body", has_body)
    t.eq("get body tag", read.body.value().toString(), "<order><id>1</id></order>")

    var q = store.db.queries[0]
    t.check("get qualified table", "\"acme_shop\".\"order\"" in q)
    t.check("get key predicate", "WHERE \"id\" = $1" in q)
    t.eq("get param", store.db.seen[0][0].text, "1")

    var empty = FakeDB()
    empty.push(_result(List[List[DbValue]]()))
    var missing = PostgresDocStore(empty^, _schema(), "acme_shop")
    var miss = missing.get(GetReq("shop", "order", "2"), 100)
    t.check("get missing found=false", not miss.found)
    t.eq("get missing rev", String(miss.rev), "0")


def test_scan(mut t: Tally) raises:
    var rows = List[List[DbValue]]()
    rows.append(_row("1", "1", "<order/>", "8", "true"))
    rows.append(_row("2", "2", "<order/>", "8", "true"))
    rows.append(_row("3", "3", "", "8", "true"))
    var db = FakeDB()
    db.push(_result(rows^))
    var store = PostgresDocStore(db^, _schema(), "acme_shop")
    var page = store.scan(
        ScanReq("shop", "order", "0", True, 2, True, 1000), 100
    )
    t.check("scan more", page.more)
    var has_next = False
    if page.next:
        has_next = True
    t.check("scan next", has_next)
    t.eq("scan next key", page.next.value(), "2")
    t.check("scan row count", len(page.rows) == 2)
    t.eq("scan first key", page.rows[0].key, "1")
    t.eq("scan first rev", String(page.rows[0].rev), "1")
    var has_first_body = False
    if page.rows[0].body:
        has_first_body = True
    t.check("scan first body", has_first_body)

    var q = store.db.queries[0]
    t.check("scan keyset", q.find("\"id\" > $1") >= 0)
    t.check("scan null after", q.find("$1::text IS NULL") >= 0)
    t.check("scan limit+1", q.find("LIMIT $2") >= 0)
    t.eq("scan after param", store.db.seen[0][0].text, "0")
    t.eq("scan limit param", store.db.seen[0][1].text, "3")
    t.eq("scan byte param", store.db.seen[0][2].text, "1000")

    var keys = FakeDB()
    var krows = List[List[DbValue]]()
    krows.append(_row("1", "1", "", "8", "true"))
    keys.push(_result(krows^))
    var kstore = PostgresDocStore(keys^, _schema(), "acme_shop")
    var kpage = kstore.scan(
        ScanReq("shop", "order", "", False, 10, False, 1000), 100
    )
    t.check("scan keys-only one row", len(kpage.rows) == 1)
    t.check("scan keys-only no body", not kpage.rows[0].body)
    t.check("scan keys-only null body", kstore.db.queries[0].find("NULL::text") >= 0)

    var cut = FakeDB()
    var crows = List[List[DbValue]]()
    crows.append(_row("1", "1", "<order/>", "4", "true"))
    crows.append(_row("2", "2", "", "4", "false"))
    cut.push(_result(crows^))
    var cstore = PostgresDocStore(cut^, _schema(), "acme_shop")
    var cpage = cstore.scan(
        ScanReq("shop", "order", "", False, 5, True, 8), 100
    )
    t.check("scan byte cap more", cpage.more)
    t.eq("scan byte cap next", cpage.next.value(), "1")
    t.check("scan byte cap rows", len(cpage.rows) == 1)

    var over = FakeDB()
    var orows = List[List[DbValue]]()
    orows.append(_row("1", "1", "<order/>", "9", "true"))
    over.push(_result(orows^))
    var ostore = PostgresDocStore(over^, _schema(), "acme_shop")
    var limited = False
    try:
        _ = ostore.scan(
            ScanReq("shop", "order", "", False, 5, False, 8), 100
        )
    except e:
        limited = fault_code(String(e)) == "limit"
    t.check("scan oversized faults limit", limited)


def test_referrers(mut t: Tally) raises:
    var rows = List[List[DbValue]]()
    rows.append(_row("7", "2", "<order/>", "8", "true"))
    var db = FakeDB()
    db.push(_result(rows^))
    var store = PostgresDocStore(db^, _schema(), "acme_shop")
    var page = store.referrers(
        RefReq("shop", "order", "uuid-1", "customer", "", False, 10, True, 1000),
        100,
    )
    t.check("referrers single row", len(page.rows) == 1)
    var q = store.db.queries[0]
    t.check("referrers single column", q.find("\"customer\" = $1") >= 0)
    t.check("referrers single no link table", q.find("EXISTS") < 0)
    t.eq("referrers target param", store.db.seen[0][0].text, "uuid-1")

    var many = FakeDB()
    many.push(_result(List[List[DbValue]]()))
    var mstore = PostgresDocStore(many^, _schema(), "acme_shop")
    _ = mstore.referrers(
        RefReq("shop", "order", "3", "tags", "", False, 10, False, 1000), 100
    )
    var mq = mstore.db.queries[0]
    t.check("referrers many link table", mq.find("\"acme_shop\".\"order__tags\"") >= 0)
    t.check("referrers many exists", mq.find("EXISTS") >= 0)

    var listed = FakeDB()
    listed.push(_result(List[List[DbValue]]()))
    var lstore = PostgresDocStore(listed^, _schema(), "acme_shop")
    _ = lstore.referrers(
        RefReq("shop", "order", "sku-1", "lines/product", "", False, 10, False, 1000),
        100,
    )
    t.check(
        "referrers list link table",
        lstore.db.queries[0].find("\"acme_shop\".\"order__lines__product\"") >= 0,
    )


def test_rejects(mut t: Tally) raises:
    var store = PostgresDocStore(FakeDB(), _schema(), "acme_shop")
    var empty_after = False
    try:
        _ = store.scan(ScanReq("shop", "order", "", True, 10, True, 1000), 100)
    except e:
        empty_after = fault_code(String(e)) == "type"
    t.check("scan empty after faults type", empty_after)

    var bad_after = False
    try:
        _ = store.scan(ScanReq("shop", "order", "01", True, 10, True, 1000), 100)
    except e:
        bad_after = fault_code(String(e)) == "type"
    t.check("scan non-canonical after faults type", bad_after)

    var wrong_schema = False
    try:
        _ = store.get(GetReq("other", "order", "1"), 100)
    except e:
        wrong_schema = fault_code(String(e)) == "denied"
    t.check("get wrong schema denied", wrong_schema)

    var unknown_doc = False
    try:
        _ = store.get(GetReq("shop", "nope", "1"), 100)
    except e:
        unknown_doc = fault_code(String(e)) == "denied"
    t.check("get unknown doc denied", unknown_doc)

    var weak = False
    try:
        _ = store.referrers(
            RefReq("shop", "order", "1", "missing", "", False, 10, False, 1000),
            100,
        )
    except e:
        weak = fault_code(String(e)) == "denied"
    t.check("referrers unknown link denied", weak)
    t.check("no query after reject", len(store.db.queries) == 0)


def test_faults(mut t: Tally) raises:
    t.eq("sqlstate parsed", sqlstate_of("postgres[23505]: duplicate"), "23505")
    t.eq("sqlstate absent", sqlstate_of("postgres: boom"), "")
    t.eq("integrity state", subcode_of("23505"), "integrity")
    t.eq("fk state", subcode_of("23503"), "integrity")
    t.eq("transient state", subcode_of("40001"), "transient")
    t.eq("deadlock state", subcode_of("40P01"), "transient")
    t.eq("timeout state", subcode_of("57014"), "transient")
    t.eq("connection state", subcode_of("08006"), "transient")
    t.eq("other state", subcode_of("42601"), "")
    var integrity = map_pg_error("postgres[23505]: duplicate email")
    t.check("mapped integrity code", fault_code(String(integrity)) == "native")
    t.check(
        "mapped integrity subcode",
        String(integrity).find("native: integrity:") >= 0,
    )
    var unknown = map_pg_error("postgres[42601]: syntax")
    t.check("mapped unknown code", fault_code(String(unknown)) == "native")
    t.check("mapped unknown no subcode", String(unknown).find("native: postgres") >= 0)



def _two(col1: String, col2: String) -> List[DbValue]:
    var out = List[DbValue]()
    out.append(_cell(col1))
    out.append(_cell(col2))
    return out^


def _three(col1: String, col2: String, col3: String) -> List[DbValue]:
    var out = List[DbValue]()
    out.append(_cell(col1))
    out.append(_cell(col2))
    out.append(_cell(col3))
    return out^


def _one(col1: String) -> List[DbValue]:
    var out = List[DbValue]()
    out.append(_cell(col1))
    return out^


def test_txn(mut t: Tally) raises:
    var db = FakeDB()
    # BEGIN
    db.push(_result(List[List[DbValue]]()))
    # advisory lock
    db.push(_result(List[List[DbValue]]()))
    # mx_txn lookup: none
    db.push(_result(List[List[DbValue]]()))
    # insert returning mx_rev
    var ins_rows = List[List[DbValue]]()
    ins_rows.append(_one("1"))
    db.push(_result(ins_rows^))
    # delete link table
    db.push(_result(List[List[DbValue]]()))
    # store mx_txn
    db.push(_result(List[List[DbValue]]()))
    # COMMIT
    db.push(_result(List[List[DbValue]]()))

    var store = PostgresDocStore(db^, _schema(), "acme_shop")
    var req = TxnReq("shop", List[TxnOp](), "idem-1", "hash-1")
    var op = TxnOp(
        DOC_PUT,
        "customer",
        "00000000-0000-0000-0000-000000000001",
        0,
        False,
        Optional[XMLform](XMLform.parse('<customer><id>00000000-0000-0000-0000-000000000001</id></customer>')),
    )
    req.ops.append(op^)
    var out = store.txn(req, 100)
    t.check("txn one rev", len(out.revs) == 1)
    t.eq("txn rev", String(out.revs[0]), "1")
    var saw_begin = False
    var saw_lock = False
    var saw_lookup = False
    var saw_store = False
    var saw_commit = False
    for q in store.db.queries:
        if q == "BEGIN":
            saw_begin = True
        if q.find("pg_advisory_xact_lock") >= 0:
            saw_lock = True
        if q.find("FROM \"acme_shop\".\"mx_txn\"") >= 0:
            saw_lookup = True
        if q.find("INSERT INTO \"acme_shop\".\"mx_txn\"") >= 0:
            saw_store = True
        if q == "COMMIT":
            saw_commit = True
    t.check("txn begin", saw_begin)
    t.check("txn lock", saw_lock)
    t.check("txn lookup", saw_lookup)
    t.check("txn store", saw_store)
    t.check("txn commit", saw_commit)

    # replay: BEGIN, lock, lookup returns committed result
    var db2 = FakeDB()
    db2.push(_result(List[List[DbValue]]()))  # BEGIN
    db2.push(_result(List[List[DbValue]]()))  # lock
    var replay_rows = List[List[DbValue]]()
    replay_rows.append(_three("hash-1", "committed", "1"))
    db2.push(_result(replay_rows^))
    db2.push(_result(List[List[DbValue]]()))  # ROLLBACK
    var store2 = PostgresDocStore(db2^, _schema(), "acme_shop")
    var out2 = store2.txn(req, 100)
    t.check("txn replay rows", len(out2.revs) == 1)
    t.eq("txn replay rev", String(out2.revs[0]), "1")
    var saw_rb = False
    for q in store2.db.queries:
        if q == "ROLLBACK":
            saw_rb = True
    t.check("txn replay rollback", saw_rb)



struct FailingCommitDB(DBStore, Movable):
    var db: FakeDB
    var fail_commit: Bool

    def __init__(out self, var db: FakeDB, fail_commit: Bool):
        self.db = db^
        self.fail_commit = fail_commit

    def query(
        mut self, sql: String, params: List[DbValue], timeout_ms: Int
    ) raises -> DbResult:
        if self.fail_commit and sql == "COMMIT":
            raise Error("connection lost")
        return self.db.query(sql, params, timeout_ms)


def test_hardening(mut t: Tally) raises:
    # mx_* attribute rejected
    var db = FakeDB()
    db.push(_result(List[List[DbValue]]()))  # BEGIN
    var store = PostgresDocStore(db^, _schema(), "acme_shop")
    var req = TxnReq("shop", List[TxnOp](), "", "")
    req.ops.append(TxnOp(DOC_PUT, "customer", "00000000-0000-0000-0000-000000000001", 0, False,
        Optional[XMLform](XMLform.parse('<customer mx_rev="9"><id>00000000-0000-0000-0000-000000000001</id></customer>'))))
    var rejected = False
    try:
        _ = store.txn(req, 100)
    except e:
        rejected = fault_code(String(e)) == "type"
    t.check("mx_* attr rejected", rejected)

    # tombstone replay on lookup
    var db2 = FakeDB()
    db2.push(_result(List[List[DbValue]]()))  # BEGIN
    db2.push(_result(List[List[DbValue]]()))  # lock
    var rows = List[List[DbValue]]()
    rows.append(_three("h", "cancelled", ""))
    db2.push(_result(rows^))
    db2.push(_result(List[List[DbValue]]()))  # ROLLBACK
    var store2 = PostgresDocStore(db2^, _schema(), "acme_shop")
    var tomb = False
    try:
        var req2 = TxnReq("shop", List[TxnOp](), "idem-t", "h")
        req2.ops.append(TxnOp(DOC_PUT, "customer", "00000000-0000-0000-0000-000000000001", 0, False,
            Optional[XMLform](XMLform.parse('<customer><id>00000000-0000-0000-0000-000000000001</id></customer>'))))
        _ = store2.txn(req2, 100)
    except e:
        tomb = fault_code(String(e)) == "native" and String(e).find("transient") >= 0
    t.check("tombstone transient", tomb)

    # indeterminate commit settles: commit fails, settle sees committed result
    var inner = FakeDB()
    inner.push(_result(List[List[DbValue]]()))  # BEGIN
    inner.push(_result(List[List[DbValue]]()))  # lock
    inner.push(_result(List[List[DbValue]]()))  # lookup none
    var ins = List[List[DbValue]]()
    ins.append(_one("1"))
    inner.push(_result(ins^))  # insert
    inner.push(_result(List[List[DbValue]]()))  # store mx_txn
    # COMMIT fails in wrapper
    inner.push(_result(List[List[DbValue]]()))  # ROLLBACK after failed commit
    inner.push(_result(List[List[DbValue]]()))  # settle BEGIN
    inner.push(_result(List[List[DbValue]]()))  # settle lock
    var settled_rows = List[List[DbValue]]()
    settled_rows.append(_three("h3", "committed", "1"))
    inner.push(_result(settled_rows^))
    inner.push(_result(List[List[DbValue]]()))  # settle ROLLBACK
    var wrap = FailingCommitDB(inner^, True)
    var store3 = PostgresDocStore(wrap^, _schema(), "acme_shop")
    var req3 = TxnReq("shop", List[TxnOp](), "idem-3", "h3")
    req3.ops.append(TxnOp(DOC_PUT, "customer", "00000000-0000-0000-0000-000000000001", 0, False,
        Optional[XMLform](XMLform.parse('<customer><id>00000000-0000-0000-0000-000000000001</id></customer>'))))
    var out = store3.txn(req3, 100)
    t.check("settled after indeterminate commit", len(out.revs) == 1)
    t.eq("settled rev", String(out.revs[0]), "1")


def main() raises:
    var t = Tally()
    test_faults(t)
    test_get(t)
    test_scan(t)
    test_referrers(t)
    test_txn(t)
    test_hardening(t)
    test_rejects(t)
    print("")
    print(String(t.passed) + " passed, " + String(t.failed) + " failed")
    if t.failed > 0:
        raise Error("tests failed")
