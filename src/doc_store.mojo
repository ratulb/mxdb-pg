"""Postgres `DocStore` implementation (read paths).

The store owns one resolved service namespace (`<service>_<dbschema>`) and a
`Schema`. Table and column names come from `generate_ddl`; reads parse
`mx_body` exactly once and return `XMLform` handles. Writes (`txn`) land in a
later slice.
"""

from std.collections import Dict, List

from mojobox import XMLform, Schema, DocDef, Member
from mojobox.xmlform import Limits, data_limits
from mojobox.fault import fault
from mojobox.ddl import pg_name, quote_ident
from mojobox.db_store import DBStore, DbResult, DbValue, DbError
from src.db_faults import map_pg_error
from mojobox.doc_store import (
    DocStore,
    GetReq,
    ScanReq,
    RefReq,
    DocRead,
    DocRow,
    ScanPage,
    TxnReq,
    TxnResult,
)

comptime DOC_MAX_BYTES = 1_048_576
comptime SCAN_LIMIT_MAX = 1000
comptime KEY_MAX_BYTES = 512

comptime LINK_SINGLE = 0
comptime LINK_MANY = 1


@fieldwise_init
struct DocTable(Copyable, Movable):
    var table: String
    var key: String
    var key_type: String


@fieldwise_init
struct LinkIndex(Copyable, Movable):
    var kind: Int  # LINK_SINGLE (owner column) or LINK_MANY (link table)
    var name: String  # owner column or link table name


def _qname(pg_schema: String, table: String) -> String:
    if pg_schema.byte_length() == 0:
        return quote_ident(table)
    return quote_ident(pg_schema) + "." + quote_ident(table)


def _txt(value: String) -> DbValue:
    return DbValue(False, value.copy())


def _null() -> DbValue:
    return DbValue(True, String())


def _cell(result: DbResult, row: Int, col: Int) raises -> DbValue:
    if row < 0 or row >= len(result.rows):
        raise Error("mxdb-pg: document row missing")
    if col < 0 or col >= len(result.rows[row]):
        raise Error("mxdb-pg: document column missing")
    var value = result.rows[row][col].copy()
    if value.is_null:
        raise Error("mxdb-pg: document value missing")
    return value^


def _text(result: DbResult, row: Int, col: Int) raises -> String:
    var value = _cell(result, row, col)
    return value.text.copy()


def _number(text: String) raises -> Int:
    var parsed = Int(text)
    if parsed < 0:
        raise Error("mxdb-pg: document revision out of range")
    return parsed


def _raise_db(err: DbError) raises:
    var message = err.code
    if message.byte_length() == 0:
        message = String("native")
    if err.subcode.byte_length() > 0:
        message += ": " + err.subcode
    if err.detail.byte_length() > 0:
        message += ": " + err.detail
    raise Error(message)


def _check(result: DbResult) raises:
    if result.error:
        _raise_db(result.error.value().copy())


def _key_type(d: DocDef) -> String:
    for m in d.members:
        if m.name == d.key:
            return m.type.copy()
    return String("text")


def _validate_key(key: String, key_type: String) raises:
    var b = key.as_bytes()
    if len(b) == 0 or len(b) > KEY_MAX_BYTES:
        raise fault("type", "document key must be 1..512 bytes")
    if key_type == "int":
        var start = 0
        if b[0] == 45:
            start = 1
        if start >= len(b):
            raise fault("type", "document key is not a canonical int")
        if len(b) - start > 1 and b[start] == 48:
            raise fault("type", "document key is not a canonical int")
        for i in range(start, len(b)):
            if b[i] < 48 or b[i] > 57:
                raise fault("type", "document key is not a canonical int")
    elif key_type == "uuid":
        if len(b) != 36:
            raise fault("type", "document key is not a canonical uuid")
        for i in range(len(b)):
            var c = b[i]
            if i == 8 or i == 13 or i == 18 or i == 23:
                if c != 45:
                    raise fault("type", "document key is not a canonical uuid")
            elif not (
                (c >= 48 and c <= 57) or (c >= 97 and c <= 102)
            ):
                raise fault("type", "document key is not a canonical uuid")


def _parse_body(text: String, max_bytes: Int) raises -> XMLform:
    var limits = data_limits()
    limits.max_source = max_bytes
    return XMLform.parse(text, limits)


def _page(
    result: DbResult, bodies: Bool, limit: Int, max_bytes: Int
) raises -> ScanPage:
    var page = ScanPage()
    var count = len(result.rows)
    for i in range(count):
        if len(page.rows) >= limit:
            page.more = True
            break
        var keep_text = _text(result, i, 4)
        var keep = keep_text == "t" or keep_text == "true"
        if not keep:
            page.more = True
            break
        var size = _number(_text(result, i, 3))
        if size > max_bytes:
            raise fault("limit", "document exceeds max_scan_bytes")
        var key = _text(result, i, 0)
        var rev = _number(_text(result, i, 1))
        var body = Optional[XMLform]()
        if bodies:
            var raw = _text(result, i, 2)
            body = Optional[XMLform](_parse_body(raw, max_bytes))
        page.rows.append(DocRow(key, rev, body))
    if page.more and len(page.rows) > 0:
        page.next = Optional[String](page.rows[len(page.rows) - 1].key.copy())
    return page^


struct PostgresDocStore[D: DBStore & Deinitable & Movable](DocStore, Movable):
    var db: Self.D
    var schema: Schema
    var pg_schema: String
    var tables: Dict[String, DocTable]

    def __init__(out self, var db: Self.D, var schema: Schema, pg_schema: String):
        self.db = db^
        self.schema = schema^
        self.pg_schema = pg_schema.copy()
        self.tables = Dict[String, DocTable]()
        for d in self.schema.docs:
            var t = DocTable(pg_name(d.name), d.key.copy(), _key_type(d))
            self.tables[d.name] = t.copy()

    def _query(
        mut self, sql: String, params: List[DbValue], timeout_ms: Int
    ) raises -> DbResult:
        var result: DbResult
        try:
            result = self.db.query(sql, params, timeout_ms)
        except e:
            raise map_pg_error(String(e))
        return result^

    def _table(self, schema_name: String, doc: String) raises -> DocTable:
        if schema_name != self.schema.name:
            raise fault(
                "denied",
                "schema '" + schema_name + "' is not in this namespace",
            )
        if doc in self.tables:
            return self.tables[doc].copy()
        raise fault("denied", "document '" + doc + "' is not declared")

    def _doc(self, doc: String) raises -> DocDef:
        var found = self.schema.doc(doc)
        if not found:
            raise fault("denied", "document '" + doc + "' is not declared")
        return found.value().copy()

    def get(mut self, req: GetReq, timeout_ms: Int) raises -> DocRead:
        var t = self._table(req.schema, req.doc)
        var sql = (
            "SELECT \"mx_rev\", \"mx_body\" FROM " + _qname(self.pg_schema, t.table)
            + " WHERE " + quote_ident(t.key) + " = $1 LIMIT 1"
        )
        var params = List[DbValue]()
        params.append(_txt(req.key))
        var result = self._query(sql, params, timeout_ms)
        _check(result)
        if len(result.rows) == 0:
            return DocRead()
        var rev = _number(_text(result, 0, 0))
        var body = Optional[XMLform](
            _parse_body(_text(result, 0, 1), DOC_MAX_BYTES)
        )
        return DocRead(True, rev, body)

    def _scan_sql(self, t: DocTable, bodies: Bool) -> String:
        var body_expr = "NULL::text"
        if bodies:
            body_expr = (
                "CASE WHEN \"page\".\"prior\" < $3 THEN \"page\".\"mx_body\" "
                + "ELSE NULL END"
            )
        return (
            "SELECT \"page\".\"" + t.key + "\" AS \"key\", "
            + "\"page\".\"mx_rev\", "
            + body_expr + " AS \"mx_body\", "
            + "\"page\".\"size\", "
            + "(\"page\".\"prior\" < $3)::text AS \"keep\" "
            + "FROM (SELECT " + quote_ident(t.key) + " AS \"" + t.key + "\", "
            + "\"mx_rev\", \"mx_body\", octet_length(\"mx_body\") AS \"size\", "
            + "COALESCE(sum(octet_length(\"mx_body\")) OVER ("
            + "ORDER BY " + quote_ident(t.key)
            + " ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) AS \"prior\" "
            + "FROM " + _qname(self.pg_schema, t.table) + " "
            + "WHERE ($1::text IS NULL OR " + quote_ident(t.key) + " > $1) "
            + "ORDER BY " + quote_ident(t.key) + " LIMIT $2) "
            + "\"page\" ORDER BY \"page\".\"" + t.key + "\""
        )

    def scan(mut self, req: ScanReq, timeout_ms: Int) raises -> ScanPage:
        var t = self._table(req.schema, req.doc)
        if req.limit <= 0 or req.limit > SCAN_LIMIT_MAX:
            raise fault("type", "scan limit must be 1..1000")
        var max_bytes = req.max_bytes
        if max_bytes <= 0:
            max_bytes = DOC_MAX_BYTES
        if req.has_after:
            _validate_key(req.after, t.key_type)
        var params = List[DbValue]()
        if req.has_after:
            params.append(_txt(req.after))
        else:
            params.append(_null())
        params.append(_txt(String(req.limit + 1)))
        params.append(_txt(String(max_bytes)))
        var result = self._query(
            self._scan_sql(t, req.bodies), params, timeout_ms
        )
        _check(result)
        return _page(result, req.bodies, req.limit, max_bytes)

    def _link(self, d: DocDef, via: String) raises -> LinkIndex:
        if via.find("/") >= 0:
            var pieces = via.split("/")
            if len(pieces) != 2:
                raise fault("denied", "referrer path must be 'list/member'")
            var list_name = String(pieces[0])
            var member_name = String(pieces[1])
            for l in d.lists:
                if l.name != list_name:
                    continue
                for m in l.members:
                    if m.name == member_name and m.is_link():
                        if m.weak:
                            raise fault("denied", "weak links have no reverse index")
                        return LinkIndex(
                            LINK_MANY,
                            pg_name(d.name + "__" + list_name + "__" + member_name),
                        )
            raise fault("denied", "link '" + via + "' is not declared")
        for m in d.members:
            if m.name != via or not m.is_link():
                continue
            if m.weak:
                raise fault("denied", "weak links have no reverse index")
            if m.many:
                return LinkIndex(LINK_MANY, pg_name(d.name + "__" + via))
            return LinkIndex(LINK_SINGLE, via.copy())
        raise fault("denied", "link '" + via + "' is not declared")

    def _referrer_sql(
        self, t: DocTable, link: LinkIndex, bodies: Bool
    ) -> String:
        var body_expr = "NULL::text"
        if bodies:
            body_expr = (
                "CASE WHEN \"page\".\"prior\" < $4 THEN \"page\".\"mx_body\" "
                + "ELSE NULL END"
            )
        var source = _qname(self.pg_schema, t.table)
        var after = "($2::text IS NULL OR " + quote_ident(t.key) + " > $2)"
        var filter: String
        if link.kind == LINK_SINGLE:
            filter = quote_ident(link.name) + " = $1 AND " + after
        else:
            filter = (
                "EXISTS (SELECT 1 FROM " + _qname(self.pg_schema, link.name)
                + " l WHERE l.\"owner\" = " + quote_ident(t.key)
                + " AND l.\"target\" = $1) AND " + after
            )
        return (
            "SELECT \"page\".\"" + t.key + "\" AS \"key\", "
            + "\"page\".\"mx_rev\", "
            + body_expr + " AS \"mx_body\", "
            + "\"page\".\"size\", "
            + "(\"page\".\"prior\" < $4)::text AS \"keep\" "
            + "FROM (SELECT " + quote_ident(t.key) + " AS \"" + t.key + "\", "
            + "\"mx_rev\", \"mx_body\", octet_length(\"mx_body\") AS \"size\", "
            + "COALESCE(sum(octet_length(\"mx_body\")) OVER ("
            + "ORDER BY " + quote_ident(t.key)
            + " ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) AS \"prior\" "
            + "FROM " + source + " WHERE " + filter + " "
            + "ORDER BY " + quote_ident(t.key) + " LIMIT $3) "
            + "\"page\" ORDER BY \"page\".\"" + t.key + "\""
        )

    def referrers(mut self, req: RefReq, timeout_ms: Int) raises -> ScanPage:
        var t = self._table(req.schema, req.doc)
        if req.limit <= 0 or req.limit > SCAN_LIMIT_MAX:
            raise fault("type", "scan limit must be 1..1000")
        if req.via.byte_length() == 0:
            raise fault("denied", "referrer link is required")
        var max_bytes = req.max_bytes
        if max_bytes <= 0:
            max_bytes = DOC_MAX_BYTES
        if req.has_after:
            _validate_key(req.after, t.key_type)
        var link = self._link(self._doc(req.doc), req.via)
        var params = List[DbValue]()
        params.append(_txt(req.key))
        if req.has_after:
            params.append(_txt(req.after))
        else:
            params.append(_null())
        params.append(_txt(String(req.limit + 1)))
        params.append(_txt(String(max_bytes)))
        var result = self._query(
            self._referrer_sql(t, link, req.bodies), params, timeout_ms
        )
        _check(result)
        return _page(result, req.bodies, req.limit, max_bytes)

    def txn(mut self, req: TxnReq, timeout_ms: Int) raises -> TxnResult:
        _ = timeout_ms
        raise fault("state", "transactional document writes are not implemented yet")
