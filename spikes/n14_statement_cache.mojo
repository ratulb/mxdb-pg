from std.testing import assert_equal

from mxdb_pg.ports import Wire, WireConnect
from mxdb_pg.pg_wire import PgClient, PgConfig, PgValue
from mxdb_pg.pool import ConnectionPool
from mxdb_pg.session_state import TX_IDLE


struct ScriptWire(Movable, WireConnect):
    @staticmethod
    def connect(
        host: String, port: UInt16, timeout_ms: Int, ca_bundle: String
    ) raises -> ScriptWire:
        raise Error("script wire: reconnect unsupported")
    var script: List[UInt8]
    var offset: Int
    var writes: List[UInt8]

    def __init__(out self, var script: List[UInt8]):
        self.script = script^
        self.offset = 0
        self.writes = List[UInt8]()

    def read_some(
        mut self, mut buf: List[UInt8], max: Int, timeout_ms: Int
    ) raises -> Int:
        if max < 1:
            raise Error("script wire: invalid read size")
        var remaining = len(self.script) - self.offset
        if remaining <= 0:
            return 0
        var take = remaining if remaining < max else max
        for i in range(take):
            buf.append(self.script[self.offset + i])
        self.offset += take
        return take

    def write_all(mut self, data: Span[UInt8, _], timeout_ms: Int) raises:
        for b in data:
            self.writes.append(b)

    def upgrade_tls(mut self, server_name: String) raises:
        for b in "TLS".as_bytes():
            self.writes.append(b)

    def close(mut self):
        pass


def _put_i32(mut buf: List[UInt8], value: Int):
    var v = UInt32(value)
    buf.append(UInt8(Int(v >> UInt32(24)) & 0xFF))
    buf.append(UInt8(Int(v >> UInt32(16)) & 0xFF))
    buf.append(UInt8(Int(v >> UInt32(8)) & 0xFF))
    buf.append(UInt8(Int(v) & 0xFF))


def _be32(data: Span[UInt8, _], off: Int) -> Int:
    return (
        (Int(data[off]) << 24)
        | (Int(data[off + 1]) << 16)
        | (Int(data[off + 2]) << 8)
        | Int(data[off + 3])
    )


def _append_bytes(mut out: List[UInt8], data: Span[UInt8, _]):
    for b in data:
        out.append(b)


def _append_message(mut out: List[UInt8], tag: UInt8, body: Span[UInt8, _]):
    var msg = List[UInt8]()
    msg.append(tag)
    _put_i32(msg, len(body) + 4)
    _append_bytes(msg, body)
    _append_bytes(out, Span[UInt8, _](msg))


def _append_empty(mut out: List[UInt8], tag: UInt8):
    var body = List[UInt8]()
    _append_message(out, tag, Span[UInt8, _](body))


def _cstring(s: String) -> List[UInt8]:
    var out = List[UInt8]()
    for b in s.as_bytes():
        out.append(b)
    out.append(UInt8(0))
    return out^


def _ready_body(status: UInt8) -> List[UInt8]:
    var out = List[UInt8]()
    out.append(status)
    return out^


def _auth() -> List[UInt8]:
    var out = List[UInt8]()
    out.append(UInt8(83))
    var auth = List[UInt8]()
    _put_i32(auth, 0)
    _append_message(out, UInt8(82), Span[UInt8, _](auth))
    _append_message(out, UInt8(90), Span[UInt8, _](_ready_body(TX_IDLE)))
    return out^


def _append_response(mut out: List[UInt8], command: String, status: UInt8):
    _append_message(out, UInt8(67), Span[UInt8, _](_cstring(command)))
    _append_message(out, UInt8(90), Span[UInt8, _](_ready_body(status)))


def _append_success(mut out: List[UInt8], command: String):
    _append_empty(out, UInt8(49))
    _append_empty(out, UInt8(50))
    _append_empty(out, UInt8(78))
    _append_response(out, command, TX_IDLE)


def _append_cached_success(mut out: List[UInt8], command: String):
    _append_empty(out, UInt8(50))
    _append_empty(out, UInt8(78))
    _append_response(out, command, TX_IDLE)


def _append_error(mut out: List[UInt8]):
    var body = List[UInt8]()
    body.append(UInt8(77))
    _append_bytes(body, Span[UInt8, _](_cstring("bad sql")))
    _append_message(out, UInt8(69), Span[UInt8, _](body))
    _append_message(out, UInt8(90), Span[UInt8, _](_ready_body(TX_IDLE)))


def _script() -> List[UInt8]:
    var out = _auth()
    _append_success(out, "SELECT 1")
    _append_cached_success(out, "SELECT 1")
    _append_empty(out, UInt8(51))
    _append_success(out, "SELECT 2")
    _append_cached_success(out, "SELECT 2")
    _append_empty(out, UInt8(49))
    _append_empty(out, UInt8(50))
    _append_error(out)
    _append_empty(out, UInt8(51))
    _append_success(out, "SELECT 3")
    return out^


def _tag_string(data: Span[UInt8, _]) raises -> String:
    var out = List[UInt8]()
    var i = 0
    while i < len(data):
        if i + 5 > len(data):
            raise Error("spike: truncated write log")
        var size = _be32(data, i + 1)
        if size < 4 or i + 1 + size > len(data):
            raise Error("spike: invalid write length")
        out.append(data[i])
        i += 1 + size
    return String(unsafe_from_utf8=Span[UInt8, _](out))


def _client(var script: List[UInt8]) raises -> PgClient[ScriptWire]:
    var wire = ScriptWire(script^)
    var client = PgClient[ScriptWire](wire^, 1000, 1)
    client.connect(PgConfig("db.local", "app", "app_db", "", "n", True))
    return client^


def test_statement_cache_lifecycle() raises:
    var pool = ConnectionPool[ScriptWire](1)
    pool.add(_client(_script()))
    var slot = pool.acquire()
    var params = List[PgValue]()

    pool.slots[slot].client.wire.writes.clear()
    var first = pool.query_cached(slot, "SELECT 1", Span[PgValue](params))
    assert_equal(first.status, TX_IDLE)
    assert_equal(
        _tag_string(Span[UInt8, _](pool.slots[slot].client.wire.writes)),
        "PBDES",
    )

    pool.slots[slot].client.wire.writes.clear()
    var reused = pool.slots[slot].client.query_cached(
        "SELECT 1", Span[PgValue](params)
    )
    assert_equal(reused.status, TX_IDLE)
    assert_equal(
        _tag_string(Span[UInt8, _](pool.slots[slot].client.wire.writes)),
        "BDES",
    )

    pool.slots[slot].client.wire.writes.clear()
    var evicted = pool.slots[slot].client.query_cached(
        "SELECT 2", Span[PgValue](params)
    )
    assert_equal(evicted.status, TX_IDLE)
    assert_equal(
        _tag_string(Span[UInt8, _](pool.slots[slot].client.wire.writes)),
        "CPBDES",
    )

    pool.slots[slot].client.wire.writes.clear()
    reused = pool.slots[slot].client.query_cached(
        "SELECT 2", Span[PgValue](params)
    )
    assert_equal(reused.status, TX_IDLE)
    assert_equal(
        _tag_string(Span[UInt8, _](pool.slots[slot].client.wire.writes)),
        "BDES",
    )

    pool.slots[slot].client.wire.writes.clear()
    var failed = False
    try:
        _ = pool.slots[slot].client.query_cached(
            "SELECT 3", Span[PgValue](params)
        )
    except e:
        failed = String(e).startswith("postgres: bad sql")
    assert_equal(failed, True)

    pool.slots[slot].client.wire.writes.clear()
    var retried = pool.slots[slot].client.query_cached(
        "SELECT 3", Span[PgValue](params)
    )
    assert_equal(retried.status, TX_IDLE)
    assert_equal(
        _tag_string(Span[UInt8, _](pool.slots[slot].client.wire.writes)),
        "CPBDES",
    )
    pool.release(slot)


def main() raises:
    test_statement_cache_lifecycle()
    print("n14 statement cache: PASS")
