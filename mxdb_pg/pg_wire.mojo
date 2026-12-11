from std.os import getenv
from std.sys import exit

from mxdb_pg.ports import Wire, WireConnect
from mxdb_pg.statement_cache import MAX_STATEMENTS, StatementCache
from flare.pg.scram import ScramClient
from flare.pg.wire import (
    PgParams,
    encode_bind,
    encode_describe_portal,
    encode_execute,
    encode_parse,
    encode_sasl_initial,
    encode_sasl_response,
    encode_sync,
)


@fieldwise_init
struct PgConfig(Copyable, Movable):
    var host: String
    var user: String
    var database: String
    var password: String
    var nonce: String
    var require_tls: Bool


@fieldwise_init
struct PgValue(Copyable, ImplicitlyCopyable, Movable):
    var is_null: Bool
    var text: String


struct PgResult(Movable):
    var fields: List[String]
    var oids: List[Int]
    var rows: List[List[PgValue]]
    var status: UInt8

    def __init__(out self):
        self.fields = List[String]()
        self.oids = List[Int]()
        self.rows = List[List[PgValue]]()
        self.status = UInt8(73)


struct PgMessage(Movable):
    var tag: UInt8
    var body: List[UInt8]

    def __init__(out self, tag: UInt8, var body: List[UInt8]):
        self.tag = tag
        self.body = body^


def _put_i32(mut buf: List[UInt8], value: Int):
    var v = UInt32(value)
    buf.append(UInt8(Int(v >> UInt32(24)) & 0xFF))
    buf.append(UInt8(Int(v >> UInt32(16)) & 0xFF))
    buf.append(UInt8(Int(v >> UInt32(8)) & 0xFF))
    buf.append(UInt8(Int(v) & 0xFF))


def _be16(data: Span[UInt8, _], off: Int) raises -> Int:
    if off + 2 > len(data):
        raise Error("postgres: truncated 16-bit field")
    return (Int(data[off]) << 8) | Int(data[off + 1])


def _be32(data: Span[UInt8, _], off: Int) raises -> Int:
    if off + 4 > len(data):
        raise Error("postgres: truncated 32-bit field")
    return (
        (Int(data[off]) << 24)
        | (Int(data[off + 1]) << 16)
        | (Int(data[off + 2]) << 8)
        | Int(data[off + 3])
    )


def _be32_len(data: Span[UInt8, _], off: Int) raises -> Int:
    if off + 4 > len(data):
        raise Error("postgres: truncated length field")
    if (
        data[off] == UInt8(255)
        and data[off + 1] == UInt8(255)
        and data[off + 2] == UInt8(255)
        and data[off + 3] == UInt8(255)
    ):
        return -1
    return _be32(data, off)


def _bytes(s: String) -> List[UInt8]:
    var out = List[UInt8](capacity=s.byte_length())
    for b in s.as_bytes():
        out.append(b)
    return out^


def _utf8_continuation(b: UInt8) -> Bool:
    return b >= UInt8(128) and b <= UInt8(191)


def _utf8_valid(data: Span[UInt8, _]) -> Bool:
    var i = 0
    while i < len(data):
        var b = data[i]
        if b <= UInt8(127):
            i += 1
            continue
        if b >= UInt8(194) and b <= UInt8(223):
            if i + 1 >= len(data) or not _utf8_continuation(data[i + 1]):
                return False
            i += 2
            continue
        if b == UInt8(224):
            if (
                i + 2 >= len(data)
                or data[i + 1] < UInt8(160)
                or data[i + 1] > UInt8(191)
                or not _utf8_continuation(data[i + 2])
            ):
                return False
            i += 3
            continue
        if b >= UInt8(225) and b <= UInt8(236):
            if (
                i + 2 >= len(data)
                or not _utf8_continuation(data[i + 1])
                or not _utf8_continuation(data[i + 2])
            ):
                return False
            i += 3
            continue
        if b == UInt8(237):
            if (
                i + 2 >= len(data)
                or data[i + 1] < UInt8(128)
                or data[i + 1] > UInt8(159)
                or not _utf8_continuation(data[i + 2])
            ):
                return False
            i += 3
            continue
        if b >= UInt8(238) and b <= UInt8(239):
            if (
                i + 2 >= len(data)
                or not _utf8_continuation(data[i + 1])
                or not _utf8_continuation(data[i + 2])
            ):
                return False
            i += 3
            continue
        if b == UInt8(240):
            if (
                i + 3 >= len(data)
                or data[i + 1] < UInt8(144)
                or data[i + 1] > UInt8(191)
                or not _utf8_continuation(data[i + 2])
                or not _utf8_continuation(data[i + 3])
            ):
                return False
            i += 4
            continue
        if b >= UInt8(241) and b <= UInt8(243):
            if (
                i + 3 >= len(data)
                or not _utf8_continuation(data[i + 1])
                or not _utf8_continuation(data[i + 2])
                or not _utf8_continuation(data[i + 3])
            ):
                return False
            i += 4
            continue
        if b == UInt8(244):
            if (
                i + 3 >= len(data)
                or data[i + 1] < UInt8(128)
                or data[i + 1] > UInt8(143)
                or not _utf8_continuation(data[i + 2])
                or not _utf8_continuation(data[i + 3])
            ):
                return False
            i += 4
            continue
        return False
    return True


def _text(data: Span[UInt8, _]) raises -> String:
    if not _utf8_valid(data):
        raise Error("postgres: invalid utf8")
    var out = List[UInt8](capacity=len(data))
    for b in data:
        out.append(b)
    return String(unsafe_from_utf8=Span[UInt8, _](out))


def _text_from(data: Span[UInt8, _], off: Int) raises -> String:
    if off < 0 or off > len(data):
        raise Error("postgres: invalid string offset")
    return _text(data[off:])


def _cstring(s: String) -> List[UInt8]:
    var out = _bytes(s)
    out.append(UInt8(0))
    return out^


def _read_cstring(data: Span[UInt8, _], off: Int) raises -> Tuple[String, Int]:
    var i = off
    while i < len(data) and data[i] != UInt8(0):
        i += 1
    if i >= len(data):
        raise Error("postgres: unterminated string field")
    var value = _text(data[off:i])
    return (value^, i + 1)


def _sanitize(s: String) -> String:
    var out = List[UInt8](capacity=s.byte_length())
    for b in s.as_bytes():
        if b < UInt8(32) or b > UInt8(126):
            continue
        out.append(b)
        if len(out) >= 200:
            break
    return String(unsafe_from_utf8=Span[UInt8, _](out))


def pg_error_text(body: Span[UInt8, _]) raises -> String:
    var i = 0
    var detail = String("server error")
    var state = String()
    while i < len(body):
        var code = body[i]
        i += 1
        if code == UInt8(0):
            break
        var value, next_off = _read_cstring(body, i)
        i = next_off
        if code == UInt8(77):
            detail = _sanitize(value)
        elif code == UInt8(67):
            state = _sanitize(value)
    if state.byte_length() > 0:
        return "postgres[" + state + "]: " + detail
    return "postgres: " + detail


def parse_sasl_mechanisms(body: Span[UInt8, _]) raises -> Bool:
    if len(body) < 4:
        raise Error("postgres: malformed SASL response")
    var i = 4
    var found = False
    while i < len(body):
        var mechanism, next_off = _read_cstring(body, i)
        i = next_off
        if mechanism == "SCRAM-SHA-256":
            found = True
    return found


def parse_row_description(
    body: Span[UInt8, _], mut fields: List[String], mut oids: List[Int]
) raises:
    var count = _be16(body, 0)
    var i = 2
    for _ in range(count):
        var name, after_name = _read_cstring(body, i)
        if after_name + 18 > len(body):
            raise Error("postgres: malformed row description")
        fields.append(name)
        oids.append(_be32(body, after_name + 6))
        i = after_name + 18


def parse_data_row(body: Span[UInt8, _], mut row: List[PgValue]) raises:
    var count = _be16(body, 0)
    var i = 2
    for _ in range(count):
        var size = _be32_len(body, i)
        i += 4
        if size == -1:
            row.append(PgValue(is_null=True, text=""))
            continue
        if size < 0 or i + size > len(body):
            raise Error("postgres: malformed data row")
        row.append(
            PgValue(
                is_null=False,
                text=_text(body[i : i + size]),
            )
        )
        i += size


def _framed(body: Span[UInt8, _]) -> List[UInt8]:
    var out = List[UInt8](capacity=len(body) + 4)
    _put_i32(out, len(body) + 4)
    for b in body:
        out.append(b)
    return out^


def _message(tag: UInt8, body: Span[UInt8, _]) -> List[UInt8]:
    var out = List[UInt8](capacity=len(body) + 5)
    out.append(tag)
    for b in _framed(body):
        out.append(b)
    return out^


def _append_message(mut out: List[UInt8], tag: UInt8, body: Span[UInt8, _]):
    for b in _message(tag, body):
        out.append(b)


def _close_statement_body(name: String) raises -> List[UInt8]:
    var body = List[UInt8]()
    body.append(UInt8(83))
    for b in _cstring(name):
        body.append(b)
    return body^


def _to_pg_params(params: Span[PgValue, _]) raises -> PgParams:
    var out = PgParams()
    for param in params:
        if param.is_null:
            out.add_null()
        else:
            out.add(param.text)
    return out^


def encode_extended_query(
    sql: String, params: Span[PgValue, _]
) raises -> List[UInt8]:
    var out = List[UInt8]()
    encode_parse("".as_bytes(), sql.as_bytes(), out)
    encode_bind("".as_bytes(), _to_pg_params(params), out)
    encode_describe_portal(out)
    encode_execute(out)
    encode_sync(out)
    return out^


def extended_tags(data: Span[UInt8, _]) raises -> List[UInt8]:
    var out = List[UInt8]()
    var i = 0
    while i < len(data):
        if i + 5 > len(data):
            raise Error("postgres: truncated message header")
        var size = _be32(data, i + 1)
        if size < 4 or i + 1 + size > len(data):
            raise Error("postgres: invalid message length")
        out.append(data[i])
        i += 1 + size
    return out^


def encode_cached_query(
    sql: String,
    params: Span[PgValue, _],
    name: String,
    close: Optional[String],
) raises -> List[UInt8]:
    var out = List[UInt8]()
    if close:
        _append_message(
            out,
            UInt8(67),
            Span[UInt8, _](_close_statement_body(close.value())),
        )
    encode_parse(name.as_bytes(), sql.as_bytes(), out)
    encode_bind(name.as_bytes(), _to_pg_params(params), out)
    encode_describe_portal(out)
    encode_execute(out)
    encode_sync(out)
    return out^


def encode_cached_execute(
    name: String, params: Span[PgValue, _]
) raises -> List[UInt8]:
    var out = List[UInt8]()
    encode_bind(name.as_bytes(), _to_pg_params(params), out)
    encode_describe_portal(out)
    encode_execute(out)
    encode_sync(out)
    return out^


struct PgClient[W: WireConnect & Deinitable & Movable](Movable):
    var wire: Self.W
    var pending: List[UInt8]
    var offset: Int
    var timeout_ms: Int
    var statements: StatementCache
    var stmt_capacity: Int
    var config: Optional[PgConfig]
    var port: UInt16
    var ca_bundle: String

    def __init__(
        out self,
        var wire: Self.W,
        timeout_ms: Int = 5000,
        statement_capacity: Int = MAX_STATEMENTS,
    ) raises:
        self.wire = wire^
        self.pending = List[UInt8]()
        self.offset = 0
        self.timeout_ms = timeout_ms
        self.statements = StatementCache(statement_capacity)
        self.stmt_capacity = statement_capacity
        self.config = Optional[PgConfig]()
        self.port = UInt16(5432)
        self.ca_bundle = String()

    def _read_exact(mut self, n: Int) raises -> List[UInt8]:
        var out = List[UInt8](capacity=n)
        while len(out) < n:
            var available = len(self.pending) - self.offset
            if available > 0:
                var take = available
                if take > n - len(out):
                    take = n - len(out)
                for i in range(take):
                    out.append(self.pending[self.offset + i])
                self.offset += take
            else:
                self.pending.clear()
                self.offset = 0
                var got = self.wire.read_some(
                    self.pending, 4096, self.timeout_ms
                )
                if got == 0:
                    raise Error("postgres: connection closed")
        return out^

    def _read_message(mut self) raises -> PgMessage:
        var header = self._read_exact(5)
        var tag = header[0]
        var size = _be32(header, 1)
        if size < 4:
            raise Error("postgres: invalid message length")
        var body = self._read_exact(size - 4)
        return PgMessage(tag, body^)

    def _write(mut self, tag: UInt8, body: Span[UInt8, _]) raises:
        var msg = _message(tag, body)
        self.wire.write_all(Span[UInt8, _](msg), self.timeout_ms)

    def connect(
        mut self,
        config: PgConfig,
        port: UInt16 = UInt16(5432),
        ca_bundle: String = String(""),
    ) raises:
        # Remember the dial parameters so a dead connection can be
        # replaced later (see reconnect); servers invalidate both the
        # socket and every prepared statement when they restart.
        self.config = Optional[PgConfig](config.copy())
        self.port = port
        self.ca_bundle = ca_bundle.copy()
        var ssl_request = List[UInt8](capacity=8)
        _put_i32(ssl_request, 8)
        _put_i32(ssl_request, 80877103)
        self.wire.write_all(Span[UInt8, _](ssl_request), self.timeout_ms)
        var reply = self._read_exact(1)
        if reply[0] == UInt8(83):
            self.wire.upgrade_tls(config.host)
        elif reply[0] == UInt8(78):
            if config.require_tls:
                raise Error("postgres: TLS required by client")
        else:
            raise Error("postgres: invalid SSLRequest response")

        var startup = List[UInt8]()
        _put_i32(startup, 196608)
        for b in _cstring("user"):
            startup.append(b)
        for b in _cstring(config.user):
            startup.append(b)
        for b in _cstring("database"):
            startup.append(b)
        for b in _cstring(config.database):
            startup.append(b)
        startup.append(UInt8(0))
        var framed = _framed(Span[UInt8, _](startup))
        self.wire.write_all(Span[UInt8, _](framed), self.timeout_ms)
        self._authenticate(config)

    def reconnect(mut self) raises:
        """Replace the wire with a fresh connection and re-authenticate.

        Prepared statements do not survive a server restart, so the
        statement cache is cleared. Raises if no config was stored by
        an earlier connect() or the server is still unreachable; the
        caller (pool recovery) decides whether to swallow that.
        """
        if not self.config:
            raise Error("postgres: reconnect without stored config")
        var stored = self.config.value().copy()
        var fresh = Self.W.connect(
            stored.host.copy(), self.port, 1000, self.ca_bundle.copy()
        )
        self.wire = fresh^
        self.pending.clear()
        self.offset = 0
        self.statements = StatementCache(self.stmt_capacity)
        self.connect(stored^, self.port, self.ca_bundle.copy())

    def _authenticate(mut self, config: PgConfig) raises:
        var auth_ok = False
        var scram = Optional[ScramClient]()
        while True:
            var msg = self._read_message()
            if msg.tag == UInt8(69):
                raise Error(pg_error_text(Span[UInt8, _](msg.body)))
            if (
                msg.tag == UInt8(83)
                or msg.tag == UInt8(75)
                or msg.tag == UInt8(78)
            ):
                continue
            if msg.tag == UInt8(90):
                if not auth_ok:
                    raise Error("postgres: ready before authentication")
                return
            if msg.tag != UInt8(82):
                raise Error(
                    "postgres: unexpected message during authentication"
                )
            var code = _be32(Span[UInt8, _](msg.body), 0)
            if code == 0:
                auth_ok = True
            elif code == 10:
                if not parse_sasl_mechanisms(Span[UInt8, _](msg.body)):
                    raise Error("postgres: SCRAM-SHA-256 not offered")
                var client = ScramClient(
                    config.user, config.password, config.nonce
                )
                var first = List[UInt8]()
                client.client_first(first)
                scram = Optional(client^)
                var initial = List[UInt8]()
                encode_sasl_initial(Span[UInt8, _](first), initial)
                self.wire.write_all(
                    Span[UInt8, _](initial), self.timeout_ms
                )
            elif code == 11:
                if not scram:
                    raise Error("postgres: unexpected SCRAM continue message")
                try:
                    scram.value().on_server_first(
                        Span[UInt8, _](msg.body)[4:]
                    )
                except e:
                    raise Error("postgres: " + String(e))
                var final = List[UInt8]()
                scram.value().client_final(final)
                var response = List[UInt8]()
                encode_sasl_response(Span[UInt8, _](final), response)
                self.wire.write_all(
                    Span[UInt8, _](response), self.timeout_ms
                )
            elif code == 12:
                if not scram:
                    raise Error("postgres: unexpected SCRAM final message")
                try:
                    scram.value().verify_server_final(
                        Span[UInt8, _](msg.body)[4:]
                    )
                except e:
                    raise Error("postgres: " + String(e))
                scram.value().forget()
            else:
                raise Error("postgres: unsupported authentication method")

    def query_simple(mut self, sql: String) raises -> PgResult:
        var query = _bytes(sql)
        query.append(UInt8(0))
        if sql == "COMMIT" and getenv("MX_CRASH_BEFORE_COMMIT_SENT", "") == "1":
            exit(99)
        self._write(UInt8(81), Span[UInt8, _](query))
        if sql == "COMMIT" and getenv("MX_CRASH_AFTER_COMMIT_SENT", "") == "1":
            exit(99)
        var result = PgResult()
        var ready = False
        while not ready:
            var msg = self._read_message()
            if msg.tag == UInt8(69):
                if sql == "COMMIT" or sql == "ROLLBACK" or sql == "BEGIN":
                    self._recover_ready()
                raise Error(pg_error_text(Span[UInt8, _](msg.body)))
            if msg.tag == UInt8(84):
                parse_row_description(
                    Span[UInt8, _](msg.body), result.fields, result.oids
                )
            elif msg.tag == UInt8(68):
                var row = List[PgValue]()
                parse_data_row(Span[UInt8, _](msg.body), row)
                result.rows.append(row^)
            elif msg.tag == UInt8(90):
                if len(msg.body) != 1:
                    raise Error("postgres: malformed ready message")
                result.status = msg.body[0]
                ready = True
            elif (
                msg.tag == UInt8(67)
                or msg.tag == UInt8(78)
                or msg.tag == UInt8(83)
            ):
                continue
            else:
                raise Error("postgres: unexpected message during query")
        return result^

    def query_extended(
        mut self, sql: String, params: Span[PgValue, _]
    ) raises -> PgResult:
        var request = encode_extended_query(sql, params)
        self.wire.write_all(Span[UInt8, _](request), self.timeout_ms)
        var result = PgResult()
        var parsed = False
        var bound = False
        var ready = False
        while not ready:
            var msg = self._read_message()
            if msg.tag == UInt8(69):
                raise Error(pg_error_text(Span[UInt8, _](msg.body)))
            if msg.tag == UInt8(49):
                parsed = True
            elif msg.tag == UInt8(50):
                bound = True
            elif msg.tag == UInt8(84):
                parse_row_description(
                    Span[UInt8, _](msg.body), result.fields, result.oids
                )
            elif msg.tag == UInt8(68):
                var row = List[PgValue]()
                parse_data_row(Span[UInt8, _](msg.body), row)
                result.rows.append(row^)
            elif msg.tag == UInt8(90):
                if len(msg.body) != 1:
                    raise Error("postgres: malformed ready message")
                result.status = msg.body[0]
                ready = True
            elif (
                msg.tag == UInt8(67)
                or msg.tag == UInt8(78)
                or msg.tag == UInt8(83)
                or msg.tag == UInt8(110)
            ):
                continue
            else:
                raise Error(
                    "postgres: unexpected message during extended query"
                )
        if not parsed or not bound:
            raise Error("postgres: incomplete extended query")
        return result^

    def _recover_ready(mut self) raises:
        while True:
            var msg = self._read_message()
            if msg.tag == UInt8(90):
                if len(msg.body) != 1:
                    raise Error("postgres: malformed ready message")
                return
            if (
                msg.tag == UInt8(67)
                or msg.tag == UInt8(78)
                or msg.tag == UInt8(83)
                or msg.tag == UInt8(110)
            ):
                continue
            raise Error("postgres: unexpected message during error recovery")

    def query_cached(
        mut self, sql: String, params: Span[PgValue, _]
    ) raises -> PgResult:
        var cached = self.statements.lookup(sql)
        var cached_path = False
        var name: String
        var request: List[UInt8]
        var expect_close = False
        if cached:
            cached_path = True
            name = cached.value()
            request = encode_cached_execute(name, params)
        else:
            var plan = self.statements.prepare(sql)
            name = plan.name
            if plan.close:
                expect_close = True
            request = encode_cached_query(sql, params, name, plan.close)
        self.wire.write_all(Span[UInt8, _](request), self.timeout_ms)

        var result = PgResult()
        var parsed = cached_path
        var bound = False
        var closed = False
        var ready = False
        while not ready:
            var msg = self._read_message()
            if msg.tag == UInt8(69):
                var text = pg_error_text(Span[UInt8, _](msg.body))
                self.statements.invalidate(sql)
                self._recover_ready()
                raise Error(text)
            if msg.tag == UInt8(51):
                closed = True
            elif msg.tag == UInt8(49):
                parsed = True
            elif msg.tag == UInt8(50):
                bound = True
            elif msg.tag == UInt8(84):
                parse_row_description(
                    Span[UInt8, _](msg.body), result.fields, result.oids
                )
            elif msg.tag == UInt8(68):
                var row = List[PgValue]()
                parse_data_row(Span[UInt8, _](msg.body), row)
                result.rows.append(row^)
            elif msg.tag == UInt8(90):
                if len(msg.body) != 1:
                    raise Error("postgres: malformed ready message")
                result.status = msg.body[0]
                ready = True
            elif (
                msg.tag == UInt8(67)
                or msg.tag == UInt8(78)
                or msg.tag == UInt8(83)
                or msg.tag == UInt8(110)
            ):
                continue
            else:
                raise Error("postgres: unexpected message during cached query")
        if not parsed or not bound:
            raise Error("postgres: incomplete cached query")
        if expect_close and not closed:
            raise Error("postgres: incomplete statement close")
        return result^
