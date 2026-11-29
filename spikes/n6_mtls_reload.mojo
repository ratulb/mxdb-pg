from std.memory import Pointer
from std.pathlib import Path
from std.testing import assert_true

from flare.http import Handler, HttpServer, Request, Response, ok
from flare.net import SocketAddr
from flare.tls import TlsConfig, TlsServerConfig, TlsStream
from flare.utils import SIGKILL, exit, fork, kill, usleep, waitpid


comptime _CA: String = "spikes/mtls-certs/ca.crt"
comptime _LIVE_CRT: String = "spikes/mtls-certs/live.crt"
comptime _LIVE_KEY: String = "spikes/mtls-certs/live.key"
comptime _B_CRT: String = "spikes/mtls-certs/server-b.crt"
comptime _B_KEY: String = "spikes/mtls-certs/server-b.key"
comptime _CLIENT_CRT: String = "spikes/mtls-certs/n6client.crt"
comptime _CLIENT_KEY: String = "spikes/mtls-certs/n6client.key"


@fieldwise_init
struct ReloadHandler(Copyable, Handler):
    var srv_addr: Int

    def serve(self, req: Request) raises -> Response:
        if req.url == "/reload":
            var srv_ptr = Pointer[HttpServer, MutUntrackedOrigin](
                unsafe_from_address=self.srv_addr
            )
            srv_ptr[].reload_tls()
        return ok("ok")


def _header_end(s: String) -> Int:
    var bytes = s.as_bytes()
    for i in range(len(bytes) - 3):
        if (
            bytes[i] == UInt8(13)
            and bytes[i + 1] == UInt8(10)
            and bytes[i + 2] == UInt8(13)
            and bytes[i + 3] == UInt8(10)
        ):
            return i
    return -1


def _read_ok(mut stream: TlsStream) raises -> String:
    var out = String("")
    var buf = List[UInt8](length=4096, fill=UInt8(0))
    while True:
        var n = stream.read(buf.unsafe_ptr(), len(buf))
        if n <= 0:
            break
        out += String(unsafe_from_utf8=buf[:n])
        var end = _header_end(out)
        if end >= 0 and out.byte_length() >= end + 6:
            break
    return out^


def _request(mut stream: TlsStream, path: String) raises -> String:
    var req = String("GET ") + path + " HTTP/1.1\r\nHost: localhost\r\n\r\n"
    stream.write_all(req.as_bytes())
    return _read_ok(stream)


def _connect(
    port: UInt16, cert_file: String = "", key_file: String = ""
) raises -> TlsStream:
    var cfg = TlsConfig(
        ca_bundle=_CA, cert_file=cert_file, key_file=key_file
    )
    return TlsStream.connect("localhost", port, cfg)


def _no_cert_rejected(port: UInt16) raises:
    var accepted: Bool
    try:
        var stream = _connect(port)
        stream.write_all(
            String(
                "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            ).as_bytes()
        )
        var buf = List[UInt8](length=512, fill=UInt8(0))
        var n = stream.read(buf.unsafe_ptr(), len(buf))
        accepted = n > 12 and String(
            unsafe_from_utf8=buf[:n]
        ).startswith("HTTP/1.1 200")
        stream.close()
    except:
        accepted = False
    assert_true(not accepted, "server served a client without a certificate")


def main() raises:
    var tls = TlsServerConfig(
        cert_file=_LIVE_CRT,
        key_file=_LIVE_KEY,
        require_client_cert=True,
        client_ca_bundle=_CA,
    )
    var srv = HttpServer.bind_tls(SocketAddr.localhost(0), tls^)
    var port = srv.local_addr().port
    var handler = ReloadHandler(Int(Pointer[HttpServer, _](to=srv)))
    var pid = fork()
    if pid == 0:
        try:
            srv.serve(handler^)
        except:
            pass
        exit()
    else:
        assert_true(pid > 0, "fork failed")
        usleep(300_000)

        try:
            _no_cert_rejected(port)

            var live = _connect(port, _CLIENT_CRT, _CLIENT_KEY)
            var before_subject = live.peer_cert_subject()
            assert_true("server-a" in before_subject, before_subject)
            var before_resp = _request(live, "/before")
            assert_true(before_resp.startswith("HTTP/1.1 200"), before_resp)

            Path(_LIVE_CRT).write_text(Path(_B_CRT).read_text())
            Path(_LIVE_KEY).write_text(Path(_B_KEY).read_text())

            var reload_resp = _request(live, "/reload")
            assert_true(reload_resp.startswith("HTTP/1.1 200"), reload_resp)
            var after_resp = _request(live, "/after")
            assert_true(after_resp.startswith("HTTP/1.1 200"), after_resp)
            var still_old = live.peer_cert_subject()
            assert_true("server-a" in still_old, still_old)
            live.close()

            var fresh = _connect(port, _CLIENT_CRT, _CLIENT_KEY)
            var new_subject = fresh.peer_cert_subject()
            assert_true("server-b" in new_subject, new_subject)
            fresh.close()
            _no_cert_rejected(port)
        finally:
            _ = kill(pid, SIGKILL)
            waitpid(pid)
