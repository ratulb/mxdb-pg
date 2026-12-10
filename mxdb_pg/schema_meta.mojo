from mxdb_pg.typed_table import OID_INT4, OID_INT8, OID_TEXT, ColumnMeta


comptime MAX_COLUMNS = 512
comptime MAX_LINE_BYTES = 512


def _valid_ident(data: Span[UInt8, _]) -> Bool:
    if len(data) == 0:
        return False
    for b in data:
        if (
            not (b >= UInt8(97) and b <= UInt8(122))
            and not (b >= UInt8(48) and b <= UInt8(57))
            and b != UInt8(95)
        ):
            return False
    return True


def _valid_ident_span(data: Span[UInt8, _], start: Int, end: Int) -> Bool:
    if start < 0 or end <= start or end > len(data):
        return False
    return _valid_ident(data[start:end])


def _span_equal_bytes(
    data: Span[UInt8, _], start: Int, end: Int, other: Span[UInt8, _]
) -> Bool:
    if (
        start < 0
        or end <= start
        or end > len(data)
        or len(other) != end - start
    ):
        return False
    for i in range(len(other)):
        if data[start + i] != other[i]:
            return False
    return True


def _span_equal(data: Span[UInt8, _], start: Int, end: Int, s: String) -> Bool:
    return _span_equal_bytes(data, start, end, s.as_bytes())


def _span_string(data: Span[UInt8, _], start: Int, end: Int) raises -> String:
    if not _valid_ident_span(data, start, end):
        raise Error("schema-meta: invalid column name")
    var out = List[UInt8](capacity=end - start)
    for i in range(start, end):
        out.append(data[i])
    return String(unsafe_from_utf8=Span[UInt8, _](out))


def _parse_column_line(
    line: String, table: Span[UInt8, _], mut out: List[ColumnMeta]
) raises:
    var data = line.as_bytes()
    if len(data) == 0 or len(data) > MAX_LINE_BYTES:
        raise Error("schema-meta: invalid column line")
    var c1 = -1
    var c2 = -1
    for i in range(len(data)):
        if data[i] == UInt8(58):
            if c1 == -1:
                c1 = i
            elif c2 == -1:
                c2 = i
            else:
                raise Error("schema-meta: invalid column line")
    if c1 == -1 or c2 == -1:
        raise Error("schema-meta: invalid column line")

    var dot = -1
    for i in range(c1):
        if data[i] == UInt8(46):
            if dot != -1:
                raise Error("schema-meta: invalid column line")
            dot = i
    if dot <= 0 or dot >= c1 - 1:
        raise Error("schema-meta: invalid column line")
    if not _valid_ident_span(data, 0, dot):
        raise Error("schema-meta: invalid table")
    var name = _span_string(data, dot + 1, c1)

    var oid: Int
    if _span_equal(data, c1 + 1, c2, "text"):
        oid = OID_TEXT
    elif _span_equal(data, c1 + 1, c2, "bigint"):
        oid = OID_INT8
    elif _span_equal(data, c1 + 1, c2, "integer"):
        oid = OID_INT4
    else:
        raise Error("schema-meta: unsupported type")

    var nullable: Bool
    if _span_equal(data, c2 + 1, len(data), "notnull"):
        nullable = False
    elif _span_equal(data, c2 + 1, len(data), "null"):
        nullable = True
    else:
        raise Error("schema-meta: invalid nullability")

    if not _span_equal_bytes(data, 0, dot, table):
        return
    for existing in out:
        if existing.name == name:
            raise Error("schema-meta: duplicate column")
    out.append(ColumnMeta(name=name, oid=oid, nullable=nullable))


def columns_for_table(
    columns: Span[String, _], table: String
) raises -> List[ColumnMeta]:
    var table_data = table.as_bytes()
    if not _valid_ident(table_data):
        raise Error("schema-meta: invalid table")
    var out = List[ColumnMeta]()
    for line in columns:
        if len(out) >= MAX_COLUMNS:
            raise Error("schema-meta: too many columns")
        _parse_column_line(line, Span[UInt8, _](table_data), out)
    if len(out) == 0:
        raise Error("schema-meta: table not found")
    return out^
