from std.testing import assert_equal, assert_true

from flare.net import SocketAddr
from flare.tcp import TcpListener
from flare.tls import TlsAcceptor, TlsServerConfig
from flare.tls._server_ffi import (
    ServerCtx,
    server_ssl_free,
    server_ssl_read_ex,
    server_ssl_write_ex,
)
from flare.utils import SIGKILL, exit, fork, kill, usleep, waitpid

from mxdb_pg.net_flare import FlareWire
from mxdb_pg.pg_wire import PgClient, PgConfig, PgValue
from mxdb_pg.schema_meta import columns_for_table
from mxdb_pg.typed_table import OID_INT4, ColumnMeta, TypedValue, decode_typed_rows


comptime _CRT: String = "spikes/certs/server.crt"
comptime _KEY: String = "spikes/certs/server.key"
comptime _NONCE: String = "rOprNGfwEbeRWgbNEkqO"
comptime _SERVER_FIRST: String = (
    "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
    + "s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
)
comptime _SERVER_SIGNATURE: String = (
    "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="
)


def _put_i32(mut buf: List[UInt8], value: Int):
    var v = UInt32(value)
    buf.append(UInt8(Int(v >> UInt32(24)) & 0xFF))
    buf.append(UInt8(Int(v >> UInt32(16)) & 0xFF))
    buf.append(UInt8(Int(v >> UInt32(8)) & 0xFF))
    buf.append(UInt8(Int(v) & 0xFF))


def _message(tag: UInt8, body: Span[UInt8, _]) -> List[UInt8]:
    var out = List[UInt8]()
    out.append(tag)
    _put_i32(out, len(body) + 4)
    for b in body:
        out.append(b)
    return out^


def _cstring(s: String) -> List[UInt8]:
    var out = List[UInt8]()
    for b in s.as_bytes():
        out.append(b)
    out.append(UInt8(0))
    return out^


def _bytes(s: String) -> List[UInt8]:
    var out = List[UInt8](capacity=s.byte_length())
    for b in s.as_bytes():
        out.append(b)
    return out^


def _ssl_read_exact(ctx: ServerCtx, ssl: Int, n: Int) raises -> List[UInt8]:
    var out = List[UInt8](capacity=n)
    var spins = 0
    while len(out) < n:
        var chunk = 64 if 64 < n - len(out) else n - len(out)
        var got = server_ssl_read_ex(ctx, ssl, out, chunk)
        if got <= 0:
            spins += 1
            if spins > 20_000:
                raise Error("fake pg: TLS read stalled")
            usleep(1_000)
        else:
            spins = 0
    return out^


def _ssl_write_all(ctx: ServerCtx, ssl: Int, data: Span[UInt8, _]) raises:
    var off = 0
    var spins = 0
    while off < len(data):
        var n = server_ssl_write_ex(ctx, ssl, data, off)
        if n <= 0:
            spins += 1
            if spins > 20_000:
                raise Error("fake pg: TLS write stalled")
            usleep(1_000)
        else:
            off += n
            spins = 0


def _ssl_send(
    ctx: ServerCtx, ssl: Int, tag: UInt8, body: Span[UInt8, _]
) raises:
    _ssl_write_all(ctx, ssl, Span[UInt8, _](_message(tag, body)))


def _ssl_read_message(
    ctx: ServerCtx, ssl: Int
) raises -> Tuple[UInt8, List[UInt8]]:
    var header = _ssl_read_exact(ctx, ssl, 5)
    var size = (
        (Int(header[1]) << 24)
        | (Int(header[2]) << 16)
        | (Int(header[3]) << 8)
        | Int(header[4])
    )
    if size < 4:
        raise Error("fake pg: invalid message length")
    var body = _ssl_read_exact(ctx, ssl, size - 4)
    return (header[0], body^)


def _serve(var lis: TcpListener):
    try:
        var stream = lis.accept()
        var request = List[UInt8](length=8, fill=UInt8(0))
        stream.read_exact(request.unsafe_ptr(), len(request))
        stream.write_all("S".as_bytes())

        var acceptor = TlsAcceptor(
            TlsServerConfig(cert_file=_CRT, key_file=_KEY)
        )
        var handshake = acceptor.handshake_fd(Int(stream._socket.fd))
        var ssl = handshake[0]

        var startup_len = _ssl_read_exact(acceptor._ctx, ssl, 4)
        var startup_size = (
            (Int(startup_len[0]) << 24)
            | (Int(startup_len[1]) << 16)
            | (Int(startup_len[2]) << 8)
            | Int(startup_len[3])
        )
        _ = _ssl_read_exact(acceptor._ctx, ssl, startup_size - 4)

        var sasl = List[UInt8]()
        _put_i32(sasl, 10)
        for b in _cstring("SCRAM-SHA-256"):
            sasl.append(b)
        _ssl_send(acceptor._ctx, ssl, UInt8(82), Span[UInt8, _](sasl))

        var initial = _ssl_read_message(acceptor._ctx, ssl)
        if initial[0] != UInt8(112):
            raise Error("fake pg: expected SASL initial response")

        var challenge = List[UInt8]()
        _put_i32(challenge, 11)
        for b in _bytes(_SERVER_FIRST):
            challenge.append(b)
        _ssl_send(acceptor._ctx, ssl, UInt8(82), Span[UInt8, _](challenge))

        var response = _ssl_read_message(acceptor._ctx, ssl)
        if response[0] != UInt8(112):
            raise Error("fake pg: expected SASL response")

        var final = List[UInt8]()
        _put_i32(final, 12)
        for b in _bytes(String("v=") + _SERVER_SIGNATURE):
            final.append(b)
        _ssl_send(acceptor._ctx, ssl, UInt8(82), Span[UInt8, _](final))

        var ok = List[UInt8]()
        _put_i32(ok, 0)
        _ssl_send(acceptor._ctx, ssl, UInt8(82), Span[UInt8, _](ok))
        _ssl_send(acceptor._ctx, ssl, UInt8(90), "I".as_bytes())

        var expected = List[UInt8]()
        expected.append(UInt8(80))
        expected.append(UInt8(66))
        expected.append(UInt8(68))
        expected.append(UInt8(69))
        expected.append(UInt8(83))
        var bodies = List[List[UInt8]]()
        for wanted in expected:
            var msg = _ssl_read_message(acceptor._ctx, ssl)
            if msg[0] != wanted:
                raise Error("fake pg: extended pipeline tag mismatch")
            var body = List[UInt8]()
            for b in msg[1]:
                body.append(b)
            bodies.append(body^)
        assert_equal(len(bodies), 5)
        assert_equal(len(bodies[0]), 18)
        assert_equal(bodies[0][16], UInt8(0))
        assert_equal(bodies[0][17], UInt8(0))
        assert_equal(len(bodies[1]), 14)
        assert_equal(len(bodies[2]), 2)
        assert_equal(bodies[2][0], UInt8(80))
        assert_equal(len(bodies[3]), 5)
        assert_equal(len(bodies[4]), 0)

        var empty = List[UInt8]()
        _ssl_send(acceptor._ctx, ssl, UInt8(49), Span[UInt8, _](empty))
        _ssl_send(acceptor._ctx, ssl, UInt8(50), Span[UInt8, _](empty))

        var description = List[UInt8]()
        description.append(UInt8(0))
        description.append(UInt8(1))
        for b in _cstring("answer"):
            description.append(b)
        description.resize(len(description) + 18, UInt8(0))
        description[len(description) - 9] = UInt8(OID_INT4)
        _ssl_send(acceptor._ctx, ssl, UInt8(84), Span[UInt8, _](description))

        var row = List[UInt8]()
        row.append(UInt8(0))
        row.append(UInt8(1))
        _put_i32(row, 2)
        for b in String("42").as_bytes():
            row.append(b)
        _ssl_send(acceptor._ctx, ssl, UInt8(68), Span[UInt8, _](row))

        _ssl_send(acceptor._ctx, ssl, UInt8(67), _cstring("SELECT 1"))
        _ssl_send(acceptor._ctx, ssl, UInt8(90), "I".as_bytes())
        server_ssl_free(acceptor._ctx, ssl)
        _ = stream^
    except:
        pass
    exit()


def main() raises:
    var lis = TcpListener.bind(SocketAddr.localhost(0))
    var port = lis.local_addr().port
    var pid = fork()
    if pid == 0:
        _serve(lis^)
    else:
        assert_true(pid > 0, "fork failed")
        lis.close()
        usleep(100_000)
        try:
            var wire = FlareWire.connect("localhost", UInt16(port), 5000, _CRT)
            var client = PgClient(wire^, 5000)
            var config = PgConfig(
                host="localhost",
                user="user",
                database="postgres",
                password="pencil",
                nonce=_NONCE,
                require_tls=True,
            )
            client.connect(config)
            var params = List[PgValue]()
            params.append(PgValue(is_null=False, text="42"))
            var result = client.query_extended(
                "SELECT $1::int", Span[PgValue](params)
            )
            var columns = List[String]()
            columns.append("order.answer:integer:notnull")
            var metadata = columns_for_table(Span[String](columns), "order")
            var rows = List[List[TypedValue]]()
            decode_typed_rows(result, Span[ColumnMeta](metadata), rows)
            assert_equal(rows[0][0].int_value, 42)
        finally:
            _ = kill(pid, SIGKILL)
            waitpid(pid)
