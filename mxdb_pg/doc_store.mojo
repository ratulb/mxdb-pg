"""Postgres `DocStore` implementation.

The store owns one resolved service namespace (`<service>_<dbschema>`) and a
`Schema`. Table and column names come from `generate_ddl`; reads parse
`mx_body` exactly once and return `XMLform` handles. `txn` runs one
transaction per effect, synchronizes link/unique columns from the validated
body, and uses `mx_txn` for idempotent replay when `idem_key` is present.
"""

from std.collections import Dict, List

from mxtree import XMLform, canonical
from mxpersist import Schema, DocDef, Member, validate_instance
from mxpersist.instance import Validated
from mxtree.xmlform import Limits, data_limits
from mxpersist.fault import fault, fault_code
from .ddl import pg_name, quote_ident
from mxpersist.db_store import DBStore, DbResult, DbValue, DbError
from mxdb_pg.db_faults import map_pg_error, sqlstate_of, subcode_of
from mxpersist.doc_store import (
    DOC_DEL,
    DOC_PUT,
    DocStore,
    GetReq,
    ScanReq,
    RefReq,
    DocRead,
    DocRow,
    ScanPage,
    TxnOp,
    TxnReq,
    TxnResult,
    ConvOpenReq,
    BlobPutReq,
    AppendReq,
    AppendResult,
    RangeReq,
    TranscriptRow,
    TranscriptPage,
    ChainHeadReq,
    BlobGetReq,
    ResyncReq,
    ResyncResult,
)
from .durable import (
    db_now_ms,
    conv_open as d_conv_open,
    blob_put as d_blob_put,
    transcript_append as d_transcript_append,
    transcript_read_range as d_transcript_read_range,
    transcript_chain_head as d_transcript_chain_head,
    transcript_blob_get as d_transcript_blob_get,
    transcript_resync_probe as d_transcript_resync_probe,
)

comptime DOC_MAX_BYTES = 1_048_576
comptime SCAN_LIMIT_MAX = 1000
comptime KEY_MAX_BYTES = 512

comptime LINK_SINGLE = 0
comptime LINK_MANY = 1


@fieldwise_init
struct LinkValue(Copyable, Movable):
    var table: String
    var ord: Int
    var target: String


def _ref_path(path: String) -> String:
    var out = String()
    var depth = 0
    var b = path.as_bytes()
    for i in range(len(b)):
        var c = b[i]
        if c == 91:
            depth += 1
        elif c == 93:
            if depth > 0:
                depth -= 1
        elif depth == 0:
            out += chr(Int(c))
    return out^


def _key_for_doc(d: DocDef, key: String) -> String:
    if key.byte_length() > 0:
        return key.copy()
    return d.key.copy()


def _link_tables(d: DocDef) -> Dict[String, String]:
    var out = Dict[String, String]()
    for m in d.members:
        if m.is_link() and not m.weak and m.many:
            out[m.name] = pg_name(d.name + "__" + m.name)
    for l in d.lists:
        for m in l.members:
            if m.is_link() and not m.weak:
                out[l.name + "/" + m.name] = pg_name(d.name + "__" + l.name + "__" + m.name)
    return out^


def _single_link_cols(d: DocDef) -> List[String]:
    var out = List[String]()
    for m in d.members:
        if m.is_link() and not m.weak and not m.many:
            out.append(m.name.copy())
    return out^


def _unique_cols(d: DocDef) -> List[String]:
    var out = List[String]()
    for m in d.members:
        if m.is_field() and m.unique and m.name != d.key:
            out.append(m.name.copy())
    return out^


def _doc_table_cols(d: DocDef) -> List[String]:
    var cols = List[String]()
    cols.append(d.key.copy())
    cols.append(String("mx_rev"))
    cols.append(String("mx_body"))
    for c in _single_link_cols(d):
        cols.append(c.copy())
    for c in _unique_cols(d):
        if c not in cols:
            cols.append(c.copy())
    return cols^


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


def _opt_text(result: DbResult, row: Int, col: Int) raises -> Optional[String]:
    # Null-tolerant by contract: bounds-check like _cell, but a NULL
    # cell is the empty Optional, not an error (_cell raises first,
    # which made every nullable column unreadable via the trait).
    if row < 0 or row >= len(result.rows):
        raise Error("mxdb-pg: document row missing")
    if col < 0 or col >= len(result.rows[row]):
        raise Error("mxdb-pg: document column missing")
    var value = result.rows[row][col].copy()
    if value.is_null:
        return Optional[String]()
    return Optional[String](value.text.copy())


def _opt_int(result: DbResult, row: Int, col: Int) raises -> Optional[Int]:
    var value = _opt_text(result, row, col)
    if not value:
        return Optional[Int]()
    return Optional[Int](_number(value.value().copy()))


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



def _encode_revs(result: TxnResult) -> String:
    var out = String()
    for i in range(len(result.revs)):
        if i > 0:
            out += ","
        out += String(result.revs[i])
    return out^


def _decode_revs(text: String) raises -> TxnResult:
    var result = TxnResult()
    if text.byte_length() == 0:
        return result^
    for part in text.split(","):
        var p = String(part)
        if p.byte_length() > 0:
            result.revs.append(Int(p))
    return result^


def _fnv1a64_hex(text: String) -> String:
    var h = UInt64(0xCBF29CE484222325)
    for b in text.as_bytes():
        h = (h ^ UInt64(b)) * UInt64(0x100000001B3)
    var digits = "0123456789abcdef"
    var out = String()
    for i in range(16):
        var nib = Int((h >> UInt64(60 - 4 * i)) & 0xF)
        out += String(digits[byte=nib])
    return out^


def _request_hash(req: TxnReq) -> String:
    var s = String("schema=") + req.schema + ";"
    for i in range(len(req.ops)):
        ref op = req.ops[i]
        s += "op=" + op.kind + "|doc=" + op.doc + "|key=" + op.key
        s += "|expect=" + String(op.expect_rev)
        s += "|blind=" + (String("1") if op.blind else String("0"))
        s += "|body="
        if op.body:
            s += canonical(op.body.value().copy())
        s += ";"
    return _fnv1a64_hex(s)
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

    def _rollback(mut self, timeout_ms: Int):
        try:
            _ = self.db.query("ROLLBACK", List[DbValue](), timeout_ms)
        except:
            pass

    def _begin(mut self, timeout_ms: Int) raises:
        _ = self._query("BEGIN", List[DbValue](), timeout_ms)

    def _commit(mut self, idem_key: String, timeout_ms: Int) raises:
        try:
            _ = self._query("COMMIT", List[DbValue](), timeout_ms)
        except e:
            var text = String(e)
            if idem_key.byte_length() > 0 and sqlstate_of(text).byte_length() == 0:
                raise fault("native", "indeterminate: commit outcome unknown; settle mx_txn before retry: " + text)
            raise e

    def settle_txn(
        mut self, idem_key: String, request_hash: String, timeout_ms: Int
    ) raises -> TxnResult:
        self._begin(timeout_ms)
        try:
            self._lock_txn(idem_key, timeout_ms)
            var prior = self._load_txn(idem_key, request_hash, timeout_ms)
            if prior:
                self._rollback(timeout_ms)
                return prior.take()
            var params = List[DbValue]()
            params.append(_txt(idem_key))
            params.append(_txt(request_hash))
            params.append(_txt("cancelled"))
            params.append(_txt(""))
            _ = self._query(
                "INSERT INTO " + _qname(self.pg_schema, "mx_txn")
                + " (\"id\", \"request_hash\", \"state\", \"result\") VALUES ($1, $2, $3, $4) ON CONFLICT (\"id\") DO NOTHING",
                params,
                timeout_ms,
            )
            self._commit(String(), timeout_ms)
        except e:
            self._rollback(timeout_ms)
            var text = String(e)
            if sqlstate_of(text).byte_length() == 0:
                raise fault("native", "indeterminate: mx_txn settlement lookup failed: " + text)
            raise e
        raise fault("native", "transient: write outcome indeterminate; tombstone present")

    def prune_mx_txn(mut self, retention_days: Int, timeout_ms: Int) raises -> Int:
        var days = retention_days
        if days < 1:
            days = 1
        var params = List[DbValue]()
        params.append(_txt(String(days)))
        var result = self._query(
            "DELETE FROM " + _qname(self.pg_schema, "mx_txn")
            + " WHERE \"committed_at\" < now() - ($1::text || ' days')::interval"
            + " AND \"id\" NOT LIKE 'seed:%' RETURNING \"id\"",
            params,
            timeout_ms,
        )
        _check(result)
        return len(result.rows)

    def _load_txn(
        mut self, idem_key: String, request_hash: String, timeout_ms: Int
    ) raises -> Optional[TxnResult]:
        var params = List[DbValue]()
        params.append(_txt(idem_key))
        var result = self._query(
            "SELECT \"request_hash\", \"state\", \"result\" FROM "
            + _qname(self.pg_schema, "mx_txn")
            + " WHERE \"id\" = $1",
            params,
            timeout_ms,
        )
        _check(result)
        if len(result.rows) == 0:
            return Optional[TxnResult]()
        var row_hash = _text(result, 0, 0)
        var state = _text(result, 0, 1)
        var stored = _text(result, 0, 2)
        if state == "cancelled":
            raise fault("native", "transient: write outcome indeterminate; tombstone present")
        if row_hash != request_hash:
            raise fault("native", "conflict: idempotency key reused with different request")
        return Optional[TxnResult](_decode_revs(stored))

    def _store_txn(
        mut self, idem_key: String, request_hash: String, result: TxnResult, timeout_ms: Int
    ) raises:
        var params = List[DbValue]()
        params.append(_txt(idem_key))
        params.append(_txt(request_hash))
        params.append(_txt("committed"))
        params.append(_txt(_encode_revs(result)))
        _ = self._query(
            "INSERT INTO " + _qname(self.pg_schema, "mx_txn")
            + " (\"id\", \"request_hash\", \"state\", \"result\") VALUES ($1, $2, $3, $4)",
            params,
            timeout_ms,
        )

    def _lock_txn(mut self, idem_key: String, timeout_ms: Int) raises:
        var params = List[DbValue]()
        params.append(_txt(idem_key))
        _ = self._query(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            params,
            timeout_ms,
        )

    def _reject_mx_attrs(self, body: XMLform) raises:
        for name in body.attributeNames():
            if name.startswith("mx_"):
                raise fault("type", "document body must not contain mx_* attributes")
        for child in body.children():
            self._reject_mx_attrs(child)

    def _write_put(
        mut self, d: DocDef, ref op: TxnOp, timeout_ms: Int
    ) raises -> Int:
        if not op.body:
            raise fault("type", "PUT requires a body")
        var body = op.body.value().copy()
        self._reject_mx_attrs(body)
        var validated = validate_instance(self.schema, d.name, body)
        var key = op.key.copy()
        if key.byte_length() == 0:
            key = validated.key.copy()
        if key != validated.key:
            raise fault("type", "PUT key does not match body key")
        _validate_key(key, _key_type(d))
        var body_text = canonical(body)
        if body_text.byte_length() > DOC_MAX_BYTES:
            raise fault("limit", "document exceeds max_scan_bytes")
        var cols = _doc_table_cols(d)
        var values = List[DbValue]()
        values.append(_txt(key))
        # mx_rev placeholder for insert; update computes
        values.append(_txt("1"))
        values.append(_txt(body_text))
        var single = _single_link_cols(d)
        for c in single:
            var found = False
            for r in validated.refs:
                if not r.weak and _ref_path(r.path) == c:
                    values.append(_txt(r.key))
                    found = True
                    break
            if not found:
                values.append(_null())
        var uniques = _unique_cols(d)
        for c in uniques:
            var found_u = False
            for u in validated.uniques:
                if u.field == c:
                    values.append(_txt(u.value))
                    found_u = True
                    break
            if not found_u:
                values.append(_null())
        var rev: Int
        if op.blind:
            rev = self._upsert_doc(d, cols, values, timeout_ms)
        elif op.expect_rev <= 0:
            rev = self._insert_doc(d, cols, values, timeout_ms)
        else:
            rev = self._update_doc(d, cols, values, op.expect_rev, timeout_ms)
        self._sync_links(d, key, validated, timeout_ms)
        return rev

    def _insert_doc(
        mut self, d: DocDef, cols: List[String], values: List[DbValue], timeout_ms: Int
    ) raises -> Int:
        var q = String("INSERT INTO ") + _qname(self.pg_schema, pg_name(d.name)) + " ("
        for i in range(len(cols)):
            if i > 0:
                q += ", "
            q += quote_ident(cols[i])
        q += ") VALUES ("
        for i in range(len(cols)):
            if i > 0:
                q += ", "
            q += "$" + String(i + 1)
        q += ") ON CONFLICT (" + quote_ident(d.key) + ") DO NOTHING RETURNING \"mx_rev\""
        var result = self._query(q, values, timeout_ms)
        _check(result)
        if len(result.rows) == 0:
            raise fault("native", "conflict: EXPECT_REV=0 but document exists")
        return _number(_text(result, 0, 0))

    def _update_doc(
        mut self, d: DocDef, cols: List[String], values: List[DbValue], expect_rev: Int, timeout_ms: Int
    ) raises -> Int:
        # values: key, mx_rev(ignored), body, extras...
        var q = String("UPDATE ") + _qname(self.pg_schema, pg_name(d.name)) + " SET \"mx_rev\" = \"mx_rev\" + 1"
        var params = List[DbValue]()
        var pi = 1
        # body
        q += ", \"mx_body\" = $" + String(pi)
        params.append(values[2].copy())
        pi += 1
        var col_idx = 3
        for c in _single_link_cols(d):
            q += ", " + quote_ident(c) + " = $" + String(pi)
            params.append(values[col_idx].copy())
            pi += 1
            col_idx += 1
        for c in _unique_cols(d):
            q += ", " + quote_ident(c) + " = $" + String(pi)
            params.append(values[col_idx].copy())
            pi += 1
            col_idx += 1
        q += " WHERE " + quote_ident(d.key) + " = $" + String(pi)
        params.append(values[0].copy())
        pi += 1
        q += " AND \"mx_rev\" = $" + String(pi) + " RETURNING \"mx_rev\""
        params.append(_txt(String(expect_rev)))
        var result = self._query(q, params, timeout_ms)
        _check(result)
        if len(result.rows) == 0:
            raise fault("native", "conflict: EXPECT_REV mismatch")
        return _number(_text(result, 0, 0))

    def _upsert_doc(
        mut self, d: DocDef, cols: List[String], values: List[DbValue], timeout_ms: Int
    ) raises -> Int:
        var q = String("INSERT INTO ") + _qname(self.pg_schema, pg_name(d.name)) + " ("
        for i in range(len(cols)):
            if i > 0:
                q += ", "
            q += quote_ident(cols[i])
        q += ") VALUES ("
        for i in range(len(cols)):
            if i > 0:
                q += ", "
            q += "$" + String(i + 1)
        q += ") ON CONFLICT (" + quote_ident(d.key) + ") DO UPDATE SET \"mx_rev\" = "
        q += _qname(self.pg_schema, pg_name(d.name)) + ".\"mx_rev\" + 1, \"mx_body\" = EXCLUDED.\"mx_body\""
        for c in _single_link_cols(d):
            q += ", " + quote_ident(c) + " = EXCLUDED." + quote_ident(c)
        for c in _unique_cols(d):
            q += ", " + quote_ident(c) + " = EXCLUDED." + quote_ident(c)
        q += " RETURNING \"mx_rev\""
        var result = self._query(q, values, timeout_ms)
        _check(result)
        if len(result.rows) == 0:
            raise fault("native", "conflict: blind upsert failed")
        return _number(_text(result, 0, 0))

    def _sync_links(
        mut self, d: DocDef, key: String, validated: Validated, timeout_ms: Int
    ) raises:
        var link_tables = _link_tables(d)
        for entry in link_tables.items():
            var params = List[DbValue]()
            params.append(_txt(key))
            _ = self._query(
                "DELETE FROM " + _qname(self.pg_schema, entry.value)
                + " WHERE \"owner\" = $1",
                params,
                timeout_ms,
            )
        var ords = Dict[String, Int]()
        for r in validated.refs:
            if r.weak:
                continue
            var path = _ref_path(r.path)
            if path not in link_tables:
                continue
            var table = link_tables[path]
            var ord = 1
            if path in ords:
                ord = ords[path] + 1
            ords[path] = ord
            var params = List[DbValue]()
            params.append(_txt(key))
            params.append(_txt(String(ord)))
            params.append(_txt(r.key))
            _ = self._query(
                "INSERT INTO " + _qname(self.pg_schema, table)
                + " (\"owner\", \"ord\", \"target\") VALUES ($1, $2, $3)",
                params,
                timeout_ms,
            )

    def _write_del(
        mut self, d: DocDef, ref op: TxnOp, timeout_ms: Int
    ) raises -> Int:
        if op.key.byte_length() == 0:
            raise fault("type", "DEL requires a key")
        _validate_key(op.key, _key_type(d))
        var q = String("DELETE FROM ") + _qname(self.pg_schema, pg_name(d.name))
        q += " WHERE " + quote_ident(d.key) + " = $1"
        var params = List[DbValue]()
        params.append(_txt(op.key))
        if op.expect_rev > 0:
            q += " AND \"mx_rev\" = $2"
            params.append(_txt(String(op.expect_rev)))
        q += " RETURNING \"mx_rev\""
        var result = self._query(q, params, timeout_ms)
        _check(result)
        if len(result.rows) == 0:
            if op.expect_rev > 0:
                raise fault("native", "conflict: EXPECT_REV mismatch on delete")
            return 0
        return 0

    def txn(mut self, req: TxnReq, timeout_ms: Int) raises -> TxnResult:
        if req.schema != self.schema.name:
            raise fault("denied", "schema '" + req.schema + "' is not in this namespace")
        if len(req.ops) == 0:
            return TxnResult()
        var idem = req.idem_key.byte_length() > 0
        var req_hash = req.request_hash.copy()
        if idem and req_hash.byte_length() == 0:
            req_hash = _request_hash(req)
        self._begin(timeout_ms)
        try:
            if idem:
                self._lock_txn(req.idem_key, timeout_ms)
                var prior = self._load_txn(req.idem_key, req_hash, timeout_ms)
                if prior:
                    self._rollback(timeout_ms)
                    return prior.take()
            var out = TxnResult()
            for i in range(len(req.ops)):
                ref op = req.ops[i]
                var d = self._doc(op.doc)
                if op.kind == DOC_PUT:
                    out.revs.append(self._write_put(d, op, timeout_ms))
                elif op.kind == DOC_DEL:
                    out.revs.append(self._write_del(d, op, timeout_ms))
                else:
                    raise fault("type", "unknown txn op '" + op.kind + "'")
            if idem:
                self._store_txn(req.idem_key, req_hash, out, timeout_ms)
            try:
                self._commit(req.idem_key if idem else String(), timeout_ms)
            except e:
                self._rollback(timeout_ms)
                var text = String(e)
                if idem and (String(text).find("indeterminate") >= 0):
                    return self.settle_txn(req.idem_key, req_hash, timeout_ms)
                raise e
            return out^
        except e:
            self._rollback(timeout_ms)
            raise e

    def apply_seed(mut self, name: String, version: Int, doc_schema: String, docs: List[String], timeout_ms: Int) raises -> String:
        var schema_pg = _qname(self.pg_schema, String("mx_seed"))
        var seed_table_ddl = (
            "CREATE TABLE IF NOT EXISTS " + schema_pg +
            " (\"id\" text COLLATE \"C\" PRIMARY KEY," +
            " \"name\" text COLLATE \"C\" NOT NULL," +
            " \"version\" integer NOT NULL," +
            " \"seq\" integer NOT NULL," +
            " \"doc_schema\" text COLLATE \"C\" NOT NULL DEFAULT ''," +
            " \"doc\" text COLLATE \"C\" NOT NULL DEFAULT ''," +
            " \"doc_key\" text COLLATE \"C\" NOT NULL DEFAULT ''," +
            " \"digest\" text COLLATE \"C\" NOT NULL," +
            " \"applied_at\" timestamptz NOT NULL DEFAULT now())"
        )
        self._begin(timeout_ms)
        try:
            _ = self._query("CREATE SCHEMA IF NOT EXISTS \"" + self.pg_schema + "\"", List[DbValue](), timeout_ms)
            _ = self._query(seed_table_ddl, List[DbValue](), timeout_ms)
            var lock_args = List[DbValue](); lock_args.append(_txt(self.pg_schema + ":seed"))
            _ = self._query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", lock_args, timeout_ms)
            var seq = 0
            var d: DocDef = self.schema.docs[0].copy()
            var found = False
            for dd in self.schema.docs:
                if dd.name == doc_schema:
                    d = dd.copy(); found = True; break
            if not found: raise fault("schema", "unknown document " + doc_schema)
            for raw in docs:
                var canon_doc: String
                try:
                    canon_doc = canonical(XMLform.parse(raw))
                except:
                    canon_doc = raw.copy()
                var digest = _fnv1a64_hex(canon_doc)
                var seed_id = "seed:" + name + ":" + String(version) + ":" + String(seq)
                var existing_args = List[DbValue](); existing_args.append(_txt(seed_id))
                var ex = self.db.query("SELECT \"digest\" FROM " + schema_pg + " WHERE \"id\"=$1", existing_args, timeout_ms)
                if len(ex.rows) > 0:
                    var old_digest = ex.rows[0][0].text
                    if old_digest != digest:
                        raise fault("native", "seed digest mismatch " + seed_id)
                    seq += 1
                    continue
                var op = TxnOp(DOC_PUT, doc_schema, String(""), 0, True, XMLform.parse(raw))
                _ = self._write_put(d, op, timeout_ms)
                var ins = List[DbValue]()
                ins.append(_txt(seed_id)); ins.append(_txt(name)); ins.append(_txt(String(version))); ins.append(_txt(String(seq)))
                ins.append(_txt(doc_schema)); ins.append(_txt(canon_doc)); ins.append(_txt(String(""))); ins.append(_txt(digest))
                _ = self._query("INSERT INTO " + schema_pg + " (\"id\",\"name\",\"version\",\"seq\",\"doc_schema\",\"doc\",\"doc_key\",\"digest\") VALUES ($1,$2,$3,$4,$5,$6,$7,$8)", ins, timeout_ms)
                seq += 1
            _ = self._query("COMMIT", List[DbValue](), timeout_ms)
            return String("applied")
        except e:
            self._rollback(timeout_ms)
            raise e

    # Transcript log + blobs (step 2): durable-table ops behind the
    # DocStore contract. Declaration is enforced via _table (the named
    # doc must exist in this namespace's schema); storage lives in the
    # host durable tables (mx_transcript/mx_blobs/mx_conv).
    def conv_open(mut self, req: ConvOpenReq, timeout_ms: Int) raises -> Bool:
        _ = self._table(req.schema, req.doc)
        try:
            var now = req.now_ms if req.now_ms > 0 else db_now_ms(self.db)
            return d_conv_open(
                self.db, req.conv.copy(), req.actor.copy(),
                req.parent_conv.copy(), req.fork_seq, now,
            )
        except e:
            raise map_pg_error(String(e))

    def blob_put(mut self, req: BlobPutReq, timeout_ms: Int) raises -> String:
        _ = self._table(req.schema, req.doc)
        try:
            var now = req.now_ms if req.now_ms > 0 else db_now_ms(self.db)
            return d_blob_put(
                self.db, req.hash.copy(), req.bytes_hex.copy(), now
            )
        except e:
            raise map_pg_error(String(e))

    def transcript_append(
        mut self, req: AppendReq, timeout_ms: Int
    ) raises -> AppendResult:
        _ = self._table(req.schema, req.doc)
        try:
            var now = req.now_ms if req.now_ms > 0 else db_now_ms(self.db)
            var status = d_transcript_append(
                self.db, req.conv.copy(), req.seq, req.step, req.role.copy(),
                req.tool_call_id.copy(), req.tool_name.copy(),
                req.content_text.copy(), req.has_text, req.content_ref.copy(),
                req.effect_id.copy(), req.attempt, now, req.trigger_id.copy(),
            )
            return AppendResult(status)
        except e:
            raise map_pg_error(String(e))

    def transcript_read_range(
        mut self, req: RangeReq, timeout_ms: Int
    ) raises -> TranscriptPage:
        _ = self._table(req.schema, req.doc)
        try:
            var result = d_transcript_read_range(
                self.db, req.conv.copy(), req.from_seq, req.to_seq
            )
            var rows = List[TranscriptRow]()
            for r in range(len(result.rows)):
                rows.append(
                    TranscriptRow(
                        _number(_text(result, r, 0)),
                        _number(_text(result, r, 1)),
                        _text(result, r, 2),
                        _opt_text(result, r, 3),
                        _opt_text(result, r, 4),
                        _opt_text(result, r, 5),
                        _opt_text(result, r, 6),
                        _text(result, r, 7),
                        _number(_text(result, r, 8)),
                        _opt_text(result, r, 9),
                        _opt_int(result, r, 10),
                        _text(result, r, 11),
                        _opt_text(result, r, 12),
                    )
                )
            return TranscriptPage(rows^)
        except e:
            raise map_pg_error(String(e))

    def transcript_chain_head(
        mut self, req: ChainHeadReq, timeout_ms: Int
    ) raises -> String:
        _ = self._table(req.schema, req.doc)
        try:
            return d_transcript_chain_head(
                self.db, req.conv.copy(), req.seq
            )
        except e:
            raise map_pg_error(String(e))

    def transcript_resync_probe(
        mut self, req: ResyncReq, timeout_ms: Int
    ) raises -> ResyncResult:
        _ = self._table(req.schema, req.doc)
        try:
            return d_transcript_resync_probe(
                self.db,
                req.conv.copy(),
                req.next_seq,
                req.trigger_id.copy(),
                req.marker_text.copy(),
            )
        except e:
            raise map_pg_error(String(e))

    def transcript_blob_get(
        mut self, req: BlobGetReq, timeout_ms: Int
    ) raises -> String:
        _ = self._table(req.schema, req.doc)
        try:
            return d_transcript_blob_get(self.db, req.hash.copy())
        except e:
            raise map_pg_error(String(e))
