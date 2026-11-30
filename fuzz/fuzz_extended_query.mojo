from mozz import fuzz, FuzzConfig

from src.pg_wire import PgValue, encode_extended_query, extended_tags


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
    var params = List[PgValue]()
    params.append(
        PgValue(is_null=len(data) > 0 and data[0] % 2 == 0, text=text)
    )
    var request = encode_extended_query(
        String("SELECT ") + text, Span[PgValue](params)
    )
    var tags = extended_tags(Span[UInt8, _](request))
    _assert(len(tags) == 5, "assertion failed: extended tag count")
    _assert(tags[0] == UInt8(80), "assertion failed: parse tag")
    _assert(tags[1] == UInt8(66), "assertion failed: bind tag")
    _assert(tags[2] == UInt8(68), "assertion failed: describe tag")
    _assert(tags[3] == UInt8(69), "assertion failed: execute tag")
    _assert(tags[4] == UInt8(83), "assertion failed: sync tag")
    try:
        var raw_tags = extended_tags(Span[UInt8, _](data))
        _assert(len(raw_tags) >= 0, "assertion failed: raw tag count")
    except e:
        _assert(
            String(e).startswith("postgres:"),
            "assertion failed: unsanitized extended tag error",
        )


def main() raises:
    var seeds = List[List[UInt8]]()
    seeds.append(_seed("SELECT "))
    seeds.append(_seed("42"))
    seeds.append(_seed("$1"))
    seeds.append(_seed("\x00\x01\x02"))
    fuzz(
        target,
        FuzzConfig(
            max_runs=20_000,
            seed=0,
            verbose=False,
            crash_dir=".mozz_crashes/extended-query",
            corpus_dir="fuzz/corpus/extended-query",
            max_input_len=512,
        ),
        seeds,
    )
