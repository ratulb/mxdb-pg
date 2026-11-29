from std.testing import assert_equal

from flare.net import SocketAddr
from flare.tcp import TcpListener, TcpStream


def zero_buf(n: Int) -> List[UInt8]:
    var b = List[UInt8]()
    b.resize(n, 0)
    return b^


def main() raises:
    var listener = TcpListener.bind(SocketAddr.localhost(0))
    var port = listener.local_addr().port
    var client = TcpStream.connect(SocketAddr.localhost(port))
    var server = listener.accept()

    var msg = String("hello, flare!")
    var payload = msg.as_bytes()
    client.write_all(Span[UInt8](payload))

    var buf = zero_buf(64)
    var n = server.read(buf.unsafe_ptr(), len(buf))
    var received = String(unsafe_from_utf8=buf[:n])
    assert_equal(received, msg)

    server.write_all(Span[UInt8](buf[:n]))
    var echo_buf = zero_buf(64)
    var n2 = client.read(echo_buf.unsafe_ptr(), len(echo_buf))
    var echoed = String(unsafe_from_utf8=echo_buf[:n2])
    assert_equal(n2, n)
    assert_equal(echoed, msg)

    client.close()
    server.close()
    listener.close()
