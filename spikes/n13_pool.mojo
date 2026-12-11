from std.testing import assert_equal, assert_true

from mxdb_pg.ports import Wire, WireConnect
from mxdb_pg.pg_wire import PgClient, PgConfig
from mxdb_pg.pool import ConnectionPool
from mxdb_pg.session_state import (
    SESSION_FAILED,
    SESSION_IDLE,
    SESSION_IN_USE,
    TX_IDLE,
    TX_OPEN,
)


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


def _append_bytes(mut out: List[UInt8], data: Span[UInt8, _]):
    for b in data:
        out.append(b)


def _append_message(mut out: List[UInt8], tag: UInt8, body: Span[UInt8, _]):
    var msg = List[UInt8]()
    msg.append(tag)
    _put_i32(msg, len(body) + 4)
    _append_bytes(msg, body)
    _append_bytes(out, Span[UInt8, _](msg))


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


def _error_body() -> List[UInt8]:
    var out = List[UInt8]()
    out.append(UInt8(77))
    _append_bytes(out, Span[UInt8, _](_cstring("bad session")))
    return out^


def _script_reusable() -> List[UInt8]:
    var out = _auth()
    _append_response(out, "SELECT 1", TX_IDLE)
    _append_response(out, "BEGIN", TX_OPEN)
    _append_response(out, "ROLLBACK", TX_IDLE)
    _append_response(out, "SELECT 1", TX_IDLE)
    return out^


def _script_idle() -> List[UInt8]:
    var out = _auth()
    _append_response(out, "SELECT 1", TX_IDLE)
    return out^


def _script_failing() -> List[UInt8]:
    var out = _auth()
    _append_message(out, UInt8(69), Span[UInt8, _](_error_body()))
    return out^


def _contains(data: Span[UInt8, _], needle: String) -> Bool:
    var want = List[UInt8]()
    for b in needle.as_bytes():
        want.append(b)
    if len(data) < len(want):
        return False
    for i in range(len(data) - len(want) + 1):
        var found = True
        for j in range(len(want)):
            if data[i + j] != want[j]:
                found = False
                break
        if found:
            return True
    return False


def _client(var script: List[UInt8]) raises -> PgClient[ScriptWire]:
    var wire = ScriptWire(script^)
    var client = PgClient[ScriptWire](wire^, 1000)
    client.connect(PgConfig("db.local", "app", "app_db", "", "n", True))
    return client^


def test_pool_reuse_reset_and_exhaustion() raises:
    var pool = ConnectionPool[ScriptWire](3)
    pool.add(_client(_script_reusable()))
    pool.add(_client(_script_idle()))
    pool.add(_client(_script_failing()))

    var first = pool.acquire()
    assert_equal(first, 0)
    assert_equal(pool.state(first).session, SESSION_IN_USE)
    var selected = pool.query_simple(first, "SELECT 1")
    assert_equal(selected.status, TX_IDLE)
    pool.release(first)
    assert_equal(pool.state(first).session, SESSION_IDLE)

    first = pool.acquire()
    assert_equal(first, 0)
    var begun = pool.query_simple(first, "BEGIN")
    assert_equal(begun.status, TX_OPEN)
    assert_equal(pool.state(first).txn, TX_OPEN)
    pool.release(first)
    assert_equal(pool.state(first).session, SESSION_IDLE)
    assert_equal(pool.state(first).txn, TX_IDLE)
    assert_true(
        _contains(Span[UInt8, _](pool.slots[0].client.wire.writes), "ROLLBACK")
    )

    first = pool.acquire()
    assert_equal(first, 0)
    selected = pool.query_simple(first, "SELECT 1")
    assert_equal(selected.status, TX_IDLE)
    pool.release(first)

    var a = pool.acquire()
    var b = pool.acquire()
    var c = pool.acquire()
    assert_equal(a, 0)
    assert_equal(b, 1)
    assert_equal(c, 2)
    var exhausted = False
    try:
        _ = pool.acquire()
    except e:
        exhausted = String(e).startswith("pool: exhausted")
    assert_true(exhausted)

    var failed = False
    try:
        _ = pool.query_simple(c, "SELECT 1")
    except e:
        failed = String(e).startswith("postgres: bad session")
    assert_true(failed)
    assert_equal(pool.state(c).session, SESSION_FAILED)

    exhausted = False
    try:
        _ = pool.acquire()
    except e:
        exhausted = String(e).startswith("pool: exhausted")
    assert_true(exhausted)


def main() raises:
    test_pool_reuse_reset_and_exhaustion()
    print("n13 pool: PASS")
