from std.collections import List


trait Wire:
    def read_some(
        mut self, mut buf: List[UInt8], max: Int, timeout_ms: Int
    ) raises -> Int:
        ...

    def write_all(mut self, data: Span[UInt8, _], timeout_ms: Int) raises:
        ...

    def upgrade_tls(mut self, server_name: String) raises:
        ...

    def close(mut self):
        ...


trait WireConnect(Wire):
    """A wire that can be re-dialed from scratch.

    Pool slots use this to replace a dead connection (server restart,
    network drop): the old wire and its prepared-statement cache are
    both invalidated by a reconnect.
    """

    @staticmethod
    def connect(
        host: String, port: UInt16, timeout_ms: Int, ca_bundle: String
    ) raises -> Self:
        ...
