from flare.crypto import random_bytes
from flare.tcp import TcpStream
from flare.tls import TlsConfig, TlsStream

from mxdb_pg.ports import Wire, WireConnect
from flare.crypto.base64 import base64_encode


struct FlareWire(Movable, WireConnect):
    var tcp: Optional[TcpStream]
    var tls: Optional[TlsStream]
    var ca_bundle: String

    def __init__(out self, var tcp: TcpStream, ca_bundle: String = ""):
        self.tcp = Optional(tcp^)
        self.tls = None
        self.ca_bundle = ca_bundle

    @staticmethod
    def connect(
        host: String,
        port: UInt16,
        timeout_ms: Int,
        ca_bundle: String = "",
    ) raises -> FlareWire:
        var tcp = TcpStream.connect(host, port, timeout_ms)
        tcp.set_recv_timeout(timeout_ms)
        tcp.set_send_timeout(timeout_ms)
        return FlareWire(tcp^, ca_bundle)

    @staticmethod
    def random_nonce() raises -> String:
        var raw = random_bytes(18)
        return base64_encode(Span[UInt8, _](raw))

    def read_some(
        mut self, mut buf: List[UInt8], max: Int, timeout_ms: Int
    ) raises -> Int:
        if max < 1:
            raise Error("wire: invalid read size")
        var tmp = List[UInt8](capacity=max)
        tmp.resize(max, 0)
        var n: Int
        if self.tls:
            self.tls.value().set_recv_timeout(timeout_ms)
            n = self.tls.value().read(tmp.unsafe_ptr(), max)
        else:
            self.tcp.value().set_recv_timeout(timeout_ms)
            n = self.tcp.value().read(tmp.unsafe_ptr(), max)
        tmp.resize(n, 0)
        for b in tmp:
            buf.append(b)
        return n

    def write_all(mut self, data: Span[UInt8, _], timeout_ms: Int) raises:
        if len(data) == 0:
            return
        if self.tls:
            self.tls.value()._tcp.set_send_timeout(timeout_ms)
            self.tls.value().write_all(data)
        else:
            self.tcp.value().set_send_timeout(timeout_ms)
            self.tcp.value().write_all(data)

    def upgrade_tls(mut self, server_name: String) raises:
        if not self.tcp:
            raise Error("wire: TLS upgrade without a cleartext stream")
        var tcp = self.tcp.take()
        var config = TlsConfig(
            server_name=server_name, ca_bundle=self.ca_bundle
        )
        var tls = TlsStream.connect_over_tcp(tcp^, server_name, config)
        self.tls = Optional(tls^)

    def close(mut self):
        if self.tls:
            self.tls.value().close()
        elif self.tcp:
            self.tcp.value().close()
