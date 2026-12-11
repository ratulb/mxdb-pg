from mxpersist.db_store_contract import run_db_contract

from mxdb_pg.ports import Wire, WireConnect
from mxdb_pg.pg_wire import PgClient, PgConfig
from mxdb_pg.pool import ConnectionPool
from mxdb_pg.session_state import TX_IDLE, TX_OPEN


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
        _ = timeout_ms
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
        _ = timeout_ms
        for b in data:
            self.writes.append(b)

    def upgrade_tls(mut self, server_name: String) raises:
        _ = server_name

    def close(mut self):
        pass


def _put_i16(mut buf: List[UInt8], value: Int):
    var v = UInt16(value)
    buf.append(UInt8(Int(v >> UInt16(8)) & 0xFF))
    buf.append(UInt8(Int(v) & 0xFF))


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


def _append_success(mut out: List[UInt8], command: String, status: UInt8 = TX_IDLE):
    _append_empty(out, UInt8(49))
    _append_empty(out, UInt8(50))
    _append_empty(out, UInt8(78))
    _append_response(out, command, status)


def _append_cached_success(mut out: List[UInt8], command: String, status: UInt8 = TX_IDLE):
    _append_empty(out, UInt8(50))
    _append_empty(out, UInt8(78))
    _append_response(out, command, status)


def _field(mut buf: List[UInt8], name: String):
    var data = _cstring(name)
    _append_bytes(buf, Span[UInt8, _](data))
    _put_i32(buf, 0)
    _put_i16(buf, 0)
    _put_i32(buf, 25)
    _put_i16(buf, 65535)
    _put_i32(buf, -1)
    _put_i16(buf, 0)


def _row_description() -> List[UInt8]:
    var body = List[UInt8]()
    _put_i16(body, 2)
    _field(body, String("k"))
    _field(body, String("v"))
    return body^


def _data_row(key: String, value: String, value_null: Bool = False) -> List[UInt8]:
    var body = List[UInt8]()
    _put_i16(body, 2)
    _put_i32(body, key.byte_length())
    for b in key.as_bytes():
        body.append(b)
    if value_null:
        _put_i32(body, -1)
    else:
        _put_i32(body, value.byte_length())
        for b in value.as_bytes():
            body.append(b)
    return body^


def _append_rows(mut out: List[UInt8], command: String, var rows: List[List[UInt8]]):
    _append_empty(out, UInt8(49))
    _append_empty(out, UInt8(50))
    _append_message(out, UInt8(84), Span[UInt8, _](_row_description()))
    for row in rows:
        _append_message(out, UInt8(68), Span[UInt8, _](row))
    _append_response(out, command, TX_IDLE)


def _append_cached_rows(mut out: List[UInt8], command: String, var rows: List[List[UInt8]]):
    _append_empty(out, UInt8(50))
    _append_message(out, UInt8(84), Span[UInt8, _](_row_description()))
    for row in rows:
        _append_message(out, UInt8(68), Span[UInt8, _](row))
    _append_response(out, command, TX_IDLE)


def _append_error(mut out: List[UInt8]):
    var body = List[UInt8]()
    body.append(UInt8(77))
    _append_bytes(body, Span[UInt8, _](_cstring("bad sql")))
    _append_message(out, UInt8(69), Span[UInt8, _](body))
    _append_message(out, UInt8(90), Span[UInt8, _](_ready_body(TX_IDLE)))


def _script() -> List[UInt8]:
    var out = _auth()
    _append_success(out, String("CREATE TEMP TABLE"))
    _append_success(out, String("INSERT"))
    _append_success(out, String("INSERT"))
    var rows = List[List[UInt8]]()
    rows.append(_data_row(String("alpha"), String("one")))
    rows.append(_data_row(String("beta"), String(), True))
    _append_rows(out, String("SELECT 1"), rows^)
    var one = List[List[UInt8]]()
    one.append(_data_row(String("alpha"), String("one")))
    _append_rows(out, String("SELECT 2"), one^)
    var one_cached = List[List[UInt8]]()
    one_cached.append(_data_row(String("alpha"), String("one")))
    _append_cached_rows(out, String("SELECT 2"), one_cached^)
    _append_success(out, String("BEGIN"), TX_OPEN)
    _append_cached_success(out, String("INSERT"), TX_OPEN)
    _append_success(out, String("ROLLBACK"))
    var after_rollback = List[List[UInt8]]()
    after_rollback.append(_data_row(String("alpha"), String("one")))
    after_rollback.append(_data_row(String("beta"), String(), True))
    _append_cached_rows(out, String("SELECT 1"), after_rollback^)
    _append_error(out)
    return out^


def test_postgres_db_store_contract() raises:
    from mxdb_pg.db_store import PostgresDB

    var wire = ScriptWire(_script())
    var client = PgClient[ScriptWire](wire^, 1000, 8)
    client.connect(PgConfig("db.local", "app", "app_db", "", "n", True))
    var pool = ConnectionPool[ScriptWire](1)
    pool.add(client^)
    var store = PostgresDB[ScriptWire](pool^)
    run_db_contract(store)


def main() raises:
    test_postgres_db_store_contract()
    print("PostgresDB: db contract passed")
