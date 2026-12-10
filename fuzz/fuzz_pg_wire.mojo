from mozz import fuzz, FuzzConfig

from mxdb_pg.pg_wire import (
    _be16,
    _be32,
    _framed,
    _message,
    _read_cstring,
    PgValue,
    parse_data_row,
    parse_row_description,
    parse_sasl_mechanisms,
    pg_error_text,
)


def _assert(ok: Bool, message: String) raises:
    if not ok:
        raise Error(message)


def _postgres_error(e: Error) raises:
    _assert(
        String(e).startswith("postgres:"),
        "assertion failed: unsanitized Postgres error",
    )


def test_error_terminator() raises:
    var bytes = List[UInt8]()
    for b in String("SERROR\x00C1234\x00Mbad thing\x00\x00").as_bytes():
        bytes.append(b)
    _assert(
        pg_error_text(Span[UInt8](bytes)) == String("postgres[1234]: bad thing"),
        "assertion failed: error response terminator",
    )


def _seed(mode: Int, body: String) -> List[UInt8]:
    var out = List[UInt8]()
    out.append(UInt8(mode))
    for b in body.as_bytes():
        out.append(b)
    return out^


def target(data: List[UInt8]) raises:
    if len(data) == 0:
        return
    var mode = Int(data[0]) % 6
    var payload = Span[UInt8, _](data)[1:]

    if mode == 0:
        try:
            var value, next_off = _read_cstring(payload, 0)
            _ = value
            _assert(
                next_off > 0 and next_off <= len(payload),
                "assertion failed: cstring offset",
            )
        except e:
            _postgres_error(e)
    elif mode == 1:
        try:
            var message = pg_error_text(payload)
            _assert(
                message.startswith("postgres"),
                "assertion failed: error prefix",
            )
            _assert(
                message.byte_length() <= 210,
                "assertion failed: error message too long",
            )
        except e:
            _postgres_error(e)
    elif mode == 2:
        try:
            _ = parse_sasl_mechanisms(payload)
        except e:
            _postgres_error(e)
    elif mode == 3:
        var fields = List[String]()
        var oids = List[Int]()
        try:
            parse_row_description(payload, fields, oids)
            _assert(
                len(fields) == _be16(payload, 0),
                "assertion failed: field count",
            )
            _assert(
                len(oids) == len(fields),
                "assertion failed: oid count",
            )
        except e:
            _postgres_error(e)
    elif mode == 4:
        var values = List[PgValue]()
        try:
            parse_data_row(payload, values)
            _assert(
                len(values) == _be16(payload, 0),
                "assertion failed: value count",
            )
        except e:
            _postgres_error(e)
    else:
        var framed = _framed(payload)
        var message = _message(UInt8(82), payload)
        _assert(
            len(framed) == len(payload) + 4,
            "assertion failed: framed length",
        )
        _assert(
            len(message) == len(payload) + 5,
            "assertion failed: message length",
        )
        _assert(
            _be32(Span[UInt8, _](framed), 0) == len(payload) + 4,
            "assertion failed: framed prefix",
        )
        _assert(
            message[0] == UInt8(82),
            "assertion failed: message tag",
        )
        _assert(
            _be32(Span[UInt8, _](message)[1:], 0) == len(payload) + 4,
            "assertion failed: message prefix",
        )


def main() raises:
    test_error_terminator()
    var seeds = List[List[UInt8]]()
    seeds.append(List[UInt8]())
    seeds.append(_seed(0, String("abc\x00tail")))
    seeds.append(_seed(1, String("SERROR\x00C1234\x00Mbad thing\x00")))
    seeds.append(
        _seed(
            2,
            String("\x00\x00\x00\x00SCRAM-SHA-256\x00PLAIN\x00"),
        )
    )
    seeds.append(
        _seed(
            3,
            String(
                "\x00\x01id\x00\x00\x00\x00\x00\x00\x00\x00"
                + "\x00\x00\x00\x00\x00\x00\x00\x00"
            ),
        )
    )
    seeds.append(_seed(4, String("\xff\xff\xff\xff")))
    seeds.append(_seed(5, String("query\x00")))
    fuzz(
        target,
        FuzzConfig(
            max_runs=20_000,
            seed=0,
            verbose=False,
            crash_dir=".mozz_crashes/pg-wire",
            corpus_dir="fuzz/corpus/pg-wire",
            max_input_len=1024,
        ),
        seeds,
    )
