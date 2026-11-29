from std.testing import assert_equal, assert_true

from flare.net import SocketAddr
from flare.tcp import TcpListener, TcpStream
from flare.tls import TlsAcceptor, TlsConfig, TlsServerConfig, TlsStream
from flare.tls._server_ffi import (
    server_ssl_free,
    server_ssl_read_ex,
    server_ssl_write_ex,
)
from flare.utils import SIGKILL, exit, fork, kill, usleep, waitpid


comptime _CRT: String = "spikes/certs/server.crt"
comptime _KEY: String = "spikes/certs/server.key"


def _ssl_request() -> List[UInt8]:
    var req = List[UInt8](length=8, fill=UInt8(0))
    req[3] = UInt8(8)
    req[4] = UInt8(4)
    req[5] = UInt8(210)
    req[6] = UInt8(22)
    req[7] = UInt8(47)
    return req^


def _serve(var lis: TcpListener):
    try:
        var stream = lis.accept()
        var req = List[UInt8](length=8, fill=UInt8(0))
        stream.read_exact(req.unsafe_ptr(), len(req))
        stream.write_all("S".as_bytes())

        var acc = TlsAcceptor(TlsServerConfig(cert_file=_CRT, key_file=_KEY))
        var r = acc.handshake_fd(Int(stream._socket.fd))
        var got = List[UInt8]()
        for _ in range(200):
            _ = server_ssl_read_ex(acc._ctx, r[0], got, 64)
            if len(got) >= 4:
                break
            usleep(5_000)
        assert_equal(String(unsafe_from_utf8=got[:4]), "PING")

        var resp = String("PONG")
        var bytes = resp.as_bytes()
        var off = 0
        while off < len(bytes):
            var n = server_ssl_write_ex(acc._ctx, r[0], bytes, off)
            if n <= 0:
                break
            off += n
        server_ssl_free(acc._ctx, r[0])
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
            var tcp = TcpStream.connect(SocketAddr.localhost(port))
            var req = _ssl_request()
            tcp.write_all(Span[UInt8](req))
            var reply = List[UInt8](length=1, fill=UInt8(0))
            tcp.read_exact(reply.unsafe_ptr(), len(reply))
            assert_equal(reply[0], UInt8(83))

            var cfg = TlsConfig(ca_bundle=_CRT)
            var tls = TlsStream.connect_over_tcp(tcp^, "localhost", cfg)
            tls.write_all(String("PING").as_bytes())
            var buf = List[UInt8](length=64, fill=UInt8(0))
            var n = tls.read(buf.unsafe_ptr(), len(buf))
            assert_equal(String(unsafe_from_utf8=buf[:n]), "PONG")
            tls.close()
        finally:
            _ = kill(pid, SIGKILL)
            waitpid(pid)
