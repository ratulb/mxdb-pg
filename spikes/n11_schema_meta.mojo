from std.testing import assert_equal, assert_true

from mxdb_pg.schema_meta import columns_for_table
from mxdb_pg.typed_table import OID_INT4, OID_INT8, OID_TEXT


def _columns() -> List[String]:
    var out = List[String]()
    out.append("customer.id:text:notnull")
    out.append("customer.mx_rev:bigint:notnull")
    out.append("customer.mx_body:text:notnull")
    out.append("customer.email:text:null")
    out.append("product.sku:text:notnull")
    out.append("product.mx_rev:bigint:notnull")
    out.append("product.mx_body:text:notnull")
    out.append("tag.n:text:notnull")
    out.append("tag.mx_rev:bigint:notnull")
    out.append("tag.mx_body:text:notnull")
    out.append("order.id:text:notnull")
    out.append("order.mx_rev:bigint:notnull")
    out.append("order.mx_body:text:notnull")
    out.append("order.customer:text:notnull")
    out.append("order.ref:text:null")
    out.append("order__tags.owner:text:notnull")
    out.append("order__tags.ord:integer:notnull")
    out.append("order__tags.target:text:notnull")
    out.append("order__lines__product.owner:text:notnull")
    out.append("order__lines__product.ord:integer:notnull")
    out.append("order__lines__product.target:text:notnull")
    return out^


def _assert_rejected(columns: List[String], table: String) raises:
    var raised = False
    try:
        var metadata = columns_for_table(Span[String](columns), table)
        assert_true(len(metadata) > 0, "schema metadata was unexpectedly empty")
    except e:
        raised = True
        assert_true(
            String(e).startswith("schema-meta:"),
            "schema-meta error was not sanitized",
        )
    assert_true(raised, "malformed schema metadata was accepted")


def main() raises:
    var columns = _columns()
    var order = columns_for_table(Span[String](columns), "order")
    assert_equal(len(order), 5)
    assert_equal(order[0].name, "id")
    assert_equal(order[0].oid, OID_TEXT)
    assert_equal(order[0].nullable, False)
    assert_equal(order[1].name, "mx_rev")
    assert_equal(order[1].oid, OID_INT8)
    assert_equal(order[1].nullable, False)
    assert_equal(order[2].name, "mx_body")
    assert_equal(order[2].oid, OID_TEXT)
    assert_equal(order[3].name, "customer")
    assert_equal(order[3].oid, OID_TEXT)
    assert_equal(order[4].name, "ref")
    assert_equal(order[4].nullable, True)

    var link = columns_for_table(Span[String](columns), "order__tags")
    assert_equal(len(link), 3)
    assert_equal(link[0].name, "owner")
    assert_equal(link[1].name, "ord")
    assert_equal(link[1].oid, OID_INT4)
    assert_equal(link[2].name, "target")

    var customer = columns_for_table(Span[String](columns), "customer")
    assert_equal(len(customer), 4)
    assert_equal(customer[3].name, "email")
    assert_equal(customer[3].nullable, True)

    var malformed = List[String]()
    malformed.append("order.answer:integer")
    _assert_rejected(malformed, "order")

    var unsupported = List[String]()
    unsupported.append("order.answer:uuid:notnull")
    _assert_rejected(unsupported, "order")

    var bad_null = List[String]()
    bad_null.append("order.answer:integer:NOTNULL")
    _assert_rejected(bad_null, "order")

    var bad_name = List[String]()
    bad_name.append("order.bad-name:integer:notnull")
    _assert_rejected(bad_name, "order")

    var duplicate = List[String]()
    duplicate.append("order.answer:integer:notnull")
    duplicate.append("order.answer:integer:null")
    _assert_rejected(duplicate, "order")

    var missing = List[String]()
    missing.append("customer.id:text:notnull")
    _assert_rejected(missing, "order")

    var bad_table = List[String]()
    bad_table.append("order.answer:integer:notnull")
    _assert_rejected(bad_table, "BadTable")
