from std.memory import Pointer
from std.testing import assert_equal, assert_true

from flare.http import (
    ChunkSource,
    Handler,
    HttpClient,
    HttpServer,
    Request,
    Response,
)
from flare.http.cancel import Cancel
from flare.http.response import stream_response
from flare.net import SocketAddr
from flare.runtime._thread import ThreadHandle, _OpaquePtr, _null_ptr
from flare.testing import fork_server, kill_forked_server
from flare.tls import TlsConfig


comptime _CRT: String = "spikes/certs/server.crt"
comptime _KEY: String = "spikes/certs/server.key"


@fieldwise_init
struct _Chunks(ChunkSource, Copyable):
    var remaining: Int

    def next(mut self, cancel: Cancel) raises -> Optional[List[UInt8]]:
        if cancel.cancelled() or self.remaining <= 0:
            return None
        self.remaining -= 1
        return List[UInt8](length=1024, fill=UInt8(97))


@fieldwise_init
struct _Slow(ChunkSource, Copyable):
    def next(mut self, cancel: Cancel) raises -> Optional[List[UInt8]]:
        return List[UInt8]()


def _handler(req: Request) raises -> Response:
    if req.url == "/slow":
        return stream_response(_Slow())
    return stream_response(_Chunks(64))


def _alpn_h1() -> List[String]:
    var a = List[String]()
    a.append("http/1.1")
    return a^


def _url(port: UInt16, path: String) -> String:
    return String("https://localhost:") + String(Int(port)) + path


@fieldwise_init
struct _Job(Movable):
    var stream_url: String
    var slow_url: String
    var total: Int
    var timed_out: Bool
    var err: String


@always_inline
def _ptr_to_job(ref value: _Job) -> _OpaquePtr:
    var addr = Int(Pointer[_Job, _](to=value))
    return Pointer[UInt8, MutUntrackedOrigin](unsafe_from_address=addr)


def _client_worker(arg: _OpaquePtr) -> _OpaquePtr:
    var job = arg.unsafe_bitcast[_Job]()
    try:
        var cfg = TlsConfig(ca_bundle=_CRT)
        with HttpClient(cfg, timeout_ms=5_000).with_read_timeout(500) as c:
            var r = c.get_streaming(job[].stream_url)
            r.raise_for_status()
            while True:
                var chunk = r.read_chunk(4096)
                if len(chunk) == 0:
                    break
                job[].total += len(chunk)
            r.close()

            try:
                var slow = c.get_streaming(job[].slow_url)
                _ = slow.read_chunk(16)
                slow.close()
            except e:
                job[].timed_out = String(e).startswith("Timeout: recv")
    except e:
        job[].err = String(e)
    return _null_ptr()


def main() raises:
    var srv = HttpServer.bind_tls(
        SocketAddr.localhost(0), _CRT, _KEY, alpn=_alpn_h1()
    )
    var port = srv.local_addr().port
    var pid = fork_server(srv^, _handler, startup_us=300_000)
    assert_true(pid > 0)

    try:
        var j1 = _Job(
            stream_url=_url(port, "/stream"),
            slow_url=_url(port, "/slow"),
            total=0,
            timed_out=False,
            err=String(""),
        )
        var j2 = _Job(
            stream_url=_url(port, "/stream"),
            slow_url=_url(port, "/slow"),
            total=0,
            timed_out=False,
            err=String(""),
        )
        var t1 = ThreadHandle.spawn_os[_client_worker](_ptr_to_job(j1))
        var t2 = ThreadHandle.spawn_os[_client_worker](_ptr_to_job(j2))
        t1.join()
        t2.join()

        assert_equal(j1.err, String(""))
        assert_equal(j2.err, String(""))
        assert_equal(j1.total, 64 * 1024)
        assert_equal(j2.total, 64 * 1024)
        assert_equal(j1.timed_out, True)
        assert_equal(j2.timed_out, True)
    finally:
        kill_forked_server(pid)
