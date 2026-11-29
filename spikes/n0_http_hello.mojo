from std.testing import assert_equal, assert_true

from flare.http import HttpClient, HttpServer, Request, Response, ok
from flare.net import SocketAddr
from flare.testing import fork_server, kill_forked_server


def hello(req: Request) raises -> Response:
    return ok("hello")


def main() raises:
    var srv = HttpServer.bind(SocketAddr.localhost(0))
    var port = srv.local_addr().port
    var pid = fork_server(srv^, hello)
    assert_true(pid > 0)

    try:
        var base = String("http://127.0.0.1:") + String(port)
        with HttpClient(base_url=base) as c:
            var r = c.get("/")
            assert_equal(r.status, 200)
            assert_equal(r.text(), "hello")
    finally:
        kill_forked_server(pid)
