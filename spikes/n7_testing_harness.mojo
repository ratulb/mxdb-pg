from std.testing import TestSuite, assert_equal, assert_true

from flare.http import Handler, HttpClient, HttpServer, Request, Response, ok
from flare.net import SocketAddr
from flare.testing import TestClient, fork_server, kill_forked_server


@fieldwise_init
struct N7Handler(Copyable, Handler):
    var greeting: String

    def serve(self, req: Request) raises -> Response:
        return ok(self.greeting + ":" + req.method + ":" + req.url)


def test_in_process_handler() raises:
    var client = TestClient(N7Handler(greeting=String("local")))
    var resp = client.get(String("/n7"))
    assert_equal(resp.status, 200)
    assert_equal(resp.text(), String("local:GET:/n7"))


def test_two_process_fork_server() raises:
    var srv = HttpServer.bind(SocketAddr.localhost(0))
    var port = srv.local_addr().port
    var pid = fork_server(srv^, N7Handler(greeting=String("forked")))
    assert_true(pid > 0)

    try:
        var base = String("http://127.0.0.1:") + String(port)
        with HttpClient(base_url=base) as c:
            var resp = c.get("/n7")
            assert_equal(resp.status, 200)
            assert_equal(resp.text(), "forked:GET:/n7")
    finally:
        kill_forked_server(pid)


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
