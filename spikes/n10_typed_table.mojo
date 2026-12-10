from std.testing import assert_equal, assert_true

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
    TY_BOOL,
    TY_BYTES,
    TY_FLOAT,
    TY_INT,
    TY_NULL,
    TY_TEXT,
    ColumnMeta,
    TypedValue,
    decode_typed_rows,
)


def _value(text: String) -> PgValue:
    return PgValue(is_null=False, text=text)


def _assert_rejected(result: PgResult, metadata: List[ColumnMeta]) raises:
    var raised = False
    try:
        var rows = List[List[TypedValue]]()
        decode_typed_rows(result, Span[ColumnMeta](metadata), rows)
    except e:
        raised = True
        assert_true(
            String(e).startswith("typed-table:"),
            "typed-table error was not sanitized",
        )
    assert_true(raised, "malformed typed result was accepted")


def main() raises:
    var result = PgResult()
    var names = List[String]()
    names.append("flag")
    names.append("small")
    names.append("count")
    names.append("big")
    names.append("ratio")
    names.append("amount")
    names.append("label")
    names.append("blob")
    names.append("ident")
    names.append("optional")
    for name in names:
        result.fields.append(name)
    var oids = List[Int]()
    oids.append(OID_BOOL)
    oids.append(OID_INT2)
    oids.append(OID_INT4)
    oids.append(OID_INT8)
    oids.append(OID_FLOAT4)
    oids.append(OID_FLOAT8)
    oids.append(OID_TEXT)
    oids.append(OID_BYTEA)
    oids.append(OID_UUID)
    oids.append(OID_INT4)
    for oid in oids:
        result.oids.append(oid)
    var row = List[PgValue]()
    row.append(_value("t"))
    row.append(_value("-32768"))
    row.append(_value("2147483647"))
    row.append(_value("-9223372036854775808"))
    row.append(_value("1.25"))
    row.append(_value("-2.5e3"))
    row.append(_value("hello"))
    row.append(_value("\\x00ff10"))
    row.append(_value("123e4567-e89b-12d3-a456-426614174000"))
    row.append(PgValue(is_null=True, text=""))
    result.rows.append(row^)

    var metadata = List[ColumnMeta]()
    metadata.append(ColumnMeta(name="flag", oid=OID_BOOL, nullable=False))
    metadata.append(ColumnMeta(name="small", oid=OID_INT2, nullable=False))
    metadata.append(ColumnMeta(name="count", oid=OID_INT4, nullable=False))
    metadata.append(ColumnMeta(name="big", oid=OID_INT8, nullable=False))
    metadata.append(ColumnMeta(name="ratio", oid=OID_FLOAT4, nullable=False))
    metadata.append(ColumnMeta(name="amount", oid=OID_FLOAT8, nullable=False))
    metadata.append(ColumnMeta(name="label", oid=OID_TEXT, nullable=False))
    metadata.append(ColumnMeta(name="blob", oid=OID_BYTEA, nullable=False))
    metadata.append(ColumnMeta(name="ident", oid=OID_UUID, nullable=False))
    metadata.append(ColumnMeta(name="optional", oid=OID_INT4, nullable=True))

    var rows = List[List[TypedValue]]()
    decode_typed_rows(result, Span[ColumnMeta](metadata), rows)
    assert_equal(len(rows), 1)
    assert_equal(rows[0][0].kind, TY_BOOL)
    assert_equal(rows[0][0].bool_value, True)
    assert_equal(rows[0][1].int_value, -32768)
    assert_equal(rows[0][2].int_value, 2147483647)
    assert_equal(rows[0][3].int_value, Int.MIN)
    assert_equal(rows[0][4].kind, TY_FLOAT)
    assert_equal(rows[0][4].float_value, 1.25)
    assert_equal(rows[0][5].float_value, -2500.0)
    assert_equal(rows[0][6].kind, TY_TEXT)
    assert_equal(rows[0][6].text_value, "hello")
    assert_equal(rows[0][7].kind, TY_BYTES)
    assert_equal(rows[0][7].bytes_value[0], UInt8(0))
    assert_equal(rows[0][7].bytes_value[1], UInt8(255))
    assert_equal(rows[0][7].bytes_value[2], UInt8(16))
    assert_equal(rows[0][8].text_value, "123e4567-e89b-12d3-a456-426614174000")
    assert_equal(rows[0][9].kind, TY_NULL)
    assert_equal(rows[0][9].is_null, True)

    var bad_name = PgResult()
    bad_name.fields.append("wrong")
    bad_name.oids.append(OID_INT4)
    var one_meta = List[ColumnMeta]()
    one_meta.append(ColumnMeta(name="n", oid=OID_INT4, nullable=False))
    _assert_rejected(bad_name, one_meta)

    var bad_oid = PgResult()
    bad_oid.fields.append("n")
    bad_oid.oids.append(OID_TEXT)
    _assert_rejected(bad_oid, one_meta)

    var bad_int = PgResult()
    bad_int.fields.append("n")
    bad_int.oids.append(OID_INT4)
    var bad_int_row = List[PgValue]()
    bad_int_row.append(_value("2147483648"))
    bad_int.rows.append(bad_int_row^)
    _assert_rejected(bad_int, one_meta)

    var bad_bytea = PgResult()
    bad_bytea.fields.append("n")
    bad_bytea.oids.append(OID_BYTEA)
    var bad_bytea_row = List[PgValue]()
    bad_bytea_row.append(_value("\\x0g"))
    bad_bytea.rows.append(bad_bytea_row^)
    var bytea_meta = List[ColumnMeta]()
    bytea_meta.append(ColumnMeta(name="n", oid=OID_BYTEA, nullable=False))
    _assert_rejected(bad_bytea, bytea_meta)

    var bad_uuid = PgResult()
    bad_uuid.fields.append("n")
    bad_uuid.oids.append(OID_UUID)
    var bad_uuid_row = List[PgValue]()
    bad_uuid_row.append(_value("not-a-uuid"))
    bad_uuid.rows.append(bad_uuid_row^)
    var uuid_meta = List[ColumnMeta]()
    uuid_meta.append(ColumnMeta(name="n", oid=OID_UUID, nullable=False))
    _assert_rejected(bad_uuid, uuid_meta)

    var bad_null = PgResult()
    bad_null.fields.append("n")
    bad_null.oids.append(OID_INT4)
    var bad_null_row = List[PgValue]()
    bad_null_row.append(PgValue(is_null=True, text=""))
    bad_null.rows.append(bad_null_row^)
    _assert_rejected(bad_null, one_meta)
