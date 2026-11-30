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
