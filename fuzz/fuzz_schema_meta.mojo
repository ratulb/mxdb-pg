from mozz import fuzz, FuzzConfig

from mxdb_pg.schema_meta import columns_for_table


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


def _seed(text: String) -> List[UInt8]:
    var out = List[UInt8]()
    for b in text.as_bytes():
        out.append(b)
    return out^


def target(data: List[UInt8]) raises:
    var text = _string(Span[UInt8, _](data))
    var columns = List[String]()
    columns.append("order.answer:integer:notnull")
    columns.append(text)
    try:
        var metadata = columns_for_table(Span[String](columns), "order")
        _assert(len(metadata) >= 1, "assertion failed: schema metadata count")
    except e:
        _assert(
            String(e).startswith("schema-meta:"),
            "assertion failed: unsanitized schema-meta error",
        )


def main() raises:
    var seeds = List[List[UInt8]]()
    seeds.append(_seed("customer.id:text:notnull"))
    seeds.append(_seed("order.mx_rev:bigint:notnull"))
    seeds.append(_seed("order__tags.ord:integer:notnull"))
    seeds.append(_seed("order.answer:uuid:notnull"))
    seeds.append(_seed("order.answer:integer:NOTNULL"))
    seeds.append(_seed("order.bad-name:integer:notnull"))
    seeds.append(_seed("order.answer:integer:notnull:extra"))
    fuzz(
        target,
        FuzzConfig(
            max_runs=20_000,
            seed=0,
            verbose=False,
            crash_dir=".mozz_crashes/schema-meta",
            corpus_dir="fuzz/corpus/schema-meta",
            max_input_len=512,
        ),
        seeds,
    )
