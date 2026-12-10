from mozz import fuzz, FuzzConfig

from mxdb_pg.pg_wire import PgResult, PgValue
from mxdb_pg.typed_table import (
    OID_BOOL,
    OID_BYTEA,
    OID_FLOAT4,
    OID_FLOAT8,
    OID_INT2,
    OID_INT4,
    OID_INT8,
    OID_TEXT,
    OID_UUID,
    ColumnMeta,
    TypedValue,
    decode_typed_rows,
)


def _assert(ok: Bool, message: String) raises:
    if not ok:
        raise Error(message)


def _string(data: Span[UInt8, _]) -> String:
    var out = List[UInt8](capacity=len(data))
    for b in data:
        if b >= UInt8(32) and b <= UInt8(126):
            out.append(b)
        else:
            out.append(UInt8(63))
    return String(unsafe_from_utf8=Span[UInt8, _](out))


def _oid(selector: Int) -> Int:
    if selector == 0:
        return OID_BOOL
    if selector == 1:
        return OID_INT2
    if selector == 2:
        return OID_INT4
    if selector == 3:
        return OID_INT8
    if selector == 4:
        return OID_FLOAT4
    if selector == 5:
        return OID_FLOAT8
    if selector == 6:
        return OID_TEXT
    if selector == 7:
        return OID_BYTEA
    if selector == 8:
        return OID_UUID
    if selector == 9:
        return OID_TEXT
    return 1082


def _seed(mode: Int, control: Int, text: String) -> List[UInt8]:
    var out = List[UInt8]()
    out.append(UInt8(mode))
    out.append(UInt8(control))
    for b in text.as_bytes():
        out.append(b)
    return out^


def target(data: List[UInt8]) raises:
    if len(data) < 2:
        return
    var selector = Int(data[0]) % 11
    var oid = _oid(selector)
    var is_null = Int(data[1]) % 3 == 0
    var text = _string(Span[UInt8, _](data)[2:])
    var result = PgResult()
    result.fields.append("c")
    result.oids.append(oid)
    var row = List[PgValue]()
    row.append(PgValue(is_null=is_null, text=text))
    result.rows.append(row^)
    var metadata = List[ColumnMeta]()
    metadata.append(ColumnMeta(name="c", oid=oid, nullable=is_null))
    var rows = List[List[TypedValue]]()
    try:
        decode_typed_rows(result, Span[ColumnMeta](metadata), rows)
        _assert(len(rows) == 1, "assertion failed: typed row count")
    except e:
        _assert(
            String(e).startswith("typed-table:"),
            "assertion failed: unsanitized typed-table error",
        )


def main() raises:
    var seeds = List[List[UInt8]]()
    seeds.append(_seed(0, 1, "t"))
    seeds.append(_seed(0, 1, "maybe"))
    seeds.append(_seed(2, 1, "-2147483648"))
    seeds.append(_seed(2, 1, "2147483648"))
    seeds.append(_seed(4, 1, "1.25"))
    seeds.append(_seed(4, 1, "nan"))
    seeds.append(_seed(7, 1, "\\x00ff10"))
    seeds.append(_seed(7, 1, "\\x0g"))
    seeds.append(_seed(8, 1, "123e4567-e89b-12d3-a456-426614174000"))
    seeds.append(_seed(8, 1, "not-a-uuid"))
    seeds.append(_seed(10, 1, "1082"))
    seeds.append(_seed(2, 0, ""))
    fuzz(
        target,
        FuzzConfig(
            max_runs=20_000,
            seed=0,
            verbose=False,
            crash_dir=".mozz_crashes/typed-table",
            corpus_dir="fuzz/corpus/typed-table",
            max_input_len=512,
        ),
        seeds,
    )
