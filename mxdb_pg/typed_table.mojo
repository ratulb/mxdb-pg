from mxdb_pg.ports import Wire, WireConnect
from mxdb_pg.pg_wire import PgClient, PgResult, PgValue


comptime OID_BOOL = 16
comptime OID_BYTEA = 17
comptime OID_INT8 = 20
comptime OID_INT2 = 21
comptime OID_INT4 = 23
comptime OID_TEXT = 25
comptime OID_FLOAT4 = 700
comptime OID_FLOAT8 = 701
comptime OID_BPCHAR = 1042
comptime OID_VARCHAR = 1043
comptime OID_UUID = 2950

comptime TY_NULL = 0
comptime TY_BOOL = 1
comptime TY_INT = 2
comptime TY_FLOAT = 3
comptime TY_TEXT = 4
comptime TY_BYTES = 5


@fieldwise_init
struct ColumnMeta(Copyable, Movable):
    var name: String
    var oid: Int
    var nullable: Bool


@fieldwise_init
struct TypedValue(Movable):
    var kind: Int
    var is_null: Bool
    var bool_value: Bool
    var int_value: Int
    var float_value: Float64
    var text_value: String
    var bytes_value: List[UInt8]


def _typed(kind: Int) -> TypedValue:
    return TypedValue(
        kind=kind,
        is_null=False,
        bool_value=False,
        int_value=0,
        float_value=0.0,
        text_value="",
        bytes_value=List[UInt8](),
    )


def _hex_value(b: UInt8) -> Int:
    if b >= UInt8(48) and b <= UInt8(57):
        return Int(b) - 48
    if b >= UInt8(65) and b <= UInt8(70):
        return Int(b) - 55
    if b >= UInt8(97) and b <= UInt8(102):
        return Int(b) - 87
    return -1


def _parse_int(text: String, lo: Int, hi: Int, label: String) raises -> Int:
    var data = text.as_bytes()
    if len(data) == 0:
        raise Error("typed-table: invalid " + label)
    var i = 0
    var negative = False
    if data[0] == UInt8(45):
        negative = True
        i += 1
        if i == len(data):
            raise Error("typed-table: invalid " + label)
    var value = 0
    while i < len(data):
        var b = data[i]
        if b < UInt8(48) or b > UInt8(57):
            raise Error("typed-table: invalid " + label)
        var digit = Int(b) - 48
        if negative:
            if value < (lo + digit) / 10:
                raise Error("typed-table: " + label + " out of range")
            value = value * 10 - digit
        else:
            if value > (hi - digit) / 10:
                raise Error("typed-table: " + label + " out of range")
            value = value * 10 + digit
        i += 1
    return value


def _parse_float(text: String, limit: Float64, label: String) raises -> Float64:
    var value: Float64
    try:
        value = Float64(text)
    except:
        raise Error("typed-table: invalid " + label)
    if value != value or value > limit or value < -limit:
        raise Error("typed-table: invalid " + label)
    return value


def _decode_bytea(text: String) raises -> List[UInt8]:
    var data = text.as_bytes()
    if len(data) < 2 or data[0] != UInt8(92) or data[1] != UInt8(120):
        raise Error("typed-table: invalid bytea")
    var size = len(data) - 2
    if size % 2 != 0:
        raise Error("typed-table: invalid bytea")
    var out = List[UInt8](capacity=size // 2)
    var i = 2
    while i < len(data):
        var hi = _hex_value(data[i])
        var lo = _hex_value(data[i + 1])
        if hi < 0 or lo < 0:
            raise Error("typed-table: invalid bytea")
        out.append(UInt8(hi * 16 + lo))
        i += 2
    return out^


def _decode_uuid(text: String) raises -> String:
    var data = text.as_bytes()
    if len(data) != 36:
        raise Error("typed-table: invalid uuid")
    for i in range(len(data)):
        if i == 8 or i == 13 or i == 18 or i == 23:
            if data[i] != UInt8(45):
                raise Error("typed-table: invalid uuid")
        else:
            if _hex_value(data[i]) < 0:
                raise Error("typed-table: invalid uuid")
    return text


def _decode_value(value: PgValue, meta: ColumnMeta) raises -> TypedValue:
    if value.is_null:
        if not meta.nullable:
            raise Error("typed-table: unexpected null")
        var out = _typed(TY_NULL)
        out.is_null = True
        return out^
    if meta.oid == OID_BOOL:
        var data = value.text.as_bytes()
        if len(data) != 1:
            raise Error("typed-table: invalid bool")
        var out = _typed(TY_BOOL)
        if data[0] == UInt8(116):
            out.bool_value = True
        elif data[0] == UInt8(102):
            out.bool_value = False
        else:
            raise Error("typed-table: invalid bool")
        return out^
    if meta.oid == OID_INT2:
        var out = _typed(TY_INT)
        out.int_value = _parse_int(value.text, -32768, 32767, "int2")
        return out^
    if meta.oid == OID_INT4:
        var out = _typed(TY_INT)
        out.int_value = _parse_int(value.text, -2147483648, 2147483647, "int4")
        return out^
    if meta.oid == OID_INT8:
        var out = _typed(TY_INT)
        out.int_value = _parse_int(value.text, Int.min, Int.max, "int8")
        return out^
    if meta.oid == OID_FLOAT4:
        var out = _typed(TY_FLOAT)
        out.float_value = _parse_float(value.text, 3.4028235e38, "float4")
        return out^
    if meta.oid == OID_FLOAT8:
        var out = _typed(TY_FLOAT)
        out.float_value = _parse_float(
            value.text, 1.7976931348623157e308, "float8"
        )
        return out^
    if (
        meta.oid == OID_TEXT
        or meta.oid == OID_VARCHAR
        or meta.oid == OID_BPCHAR
    ):
        var out = _typed(TY_TEXT)
        out.text_value = value.text
        return out^
    if meta.oid == OID_BYTEA:
        var out = _typed(TY_BYTES)
        out.bytes_value = _decode_bytea(value.text)
        return out^
    if meta.oid == OID_UUID:
        var out = _typed(TY_TEXT)
        out.text_value = _decode_uuid(value.text)
        return out^
    raise Error("typed-table: unsupported oid")


def decode_typed_rows(
    result: PgResult,
    metadata: Span[ColumnMeta, _],
    mut out_rows: List[List[TypedValue]],
) raises:
    if len(metadata) == 0:
        raise Error("typed-table: empty metadata")
    if len(result.fields) != len(metadata) or len(result.oids) != len(metadata):
        raise Error("typed-table: schema arity mismatch")
    for i in range(len(metadata)):
        if result.fields[i] != metadata[i].name:
            raise Error("typed-table: schema name mismatch")
        if result.oids[i] != metadata[i].oid:
            raise Error("typed-table: schema oid mismatch")
    for row in result.rows:
        if len(row) != len(metadata):
            raise Error("typed-table: row arity mismatch")
        var out_row = List[TypedValue](capacity=len(metadata))
        for i in range(len(metadata)):
            out_row.append(_decode_value(row[i], metadata[i]))
        out_rows.append(out_row^)


def query_typed[
    W: WireConnect & Deinitable & Movable
](
    mut client: PgClient[W], sql: String, metadata: Span[ColumnMeta, _]
) raises -> List[List[TypedValue]]:
    var result = client.query_simple(sql)
    var rows = List[List[TypedValue]]()
    decode_typed_rows(result, metadata, rows)
    return rows^
