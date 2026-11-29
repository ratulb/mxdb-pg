from std.testing import assert_true
from std.time import perf_counter_ns

from flare.net import SocketAddr
from flare.tcp import TcpListener, TcpStream


def zero_buf(n: Int) -> List[UInt8]:
    var b = List[UInt8]()
    b.resize(n, 0)
    return b^


def main() raises:
    var l = TcpListener.bind(SocketAddr.localhost(0))
    var c = TcpStream.connect(SocketAddr.localhost(l.local_addr().port))
    var s = l.accept()
    s.set_recv_timeout(200)

    var buf = zero_buf(16)
    var why = String("")
    var t0 = perf_counter_ns()
    try:
        _ = s.read(buf.unsafe_ptr(), len(buf))
    except e:
        why = String(e)
    var elapsed_ms = (perf_counter_ns() - t0) // 1_000_000

    assert_true(why.startswith("Timeout: recv"), "got: " + why)
    assert_true(elapsed_ms >= 150 and elapsed_ms < 1000, String(elapsed_ms))

    c.close()
    s.close()
    l.close()
