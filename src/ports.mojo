# Network ports (pure Mojo, no flare import).
# mxcore codes against HttpOut; mxdb-pg codes against Wire. flare adapters live in ONE file each
# (net_flare.mojo); a lint must fail if `import flare` appears anywhere else.
from std.collections import Dict, List

comptime NET_OK = 0
comptime NET_TIMEOUT = 1
comptime NET_REFUSED = 2


@fieldwise_init
struct HttpReq(Copyable, Movable):
    var method: String
    var path: String
    var headers: Dict[String, String]
    var body: String


@fieldwise_init
struct HttpResp(Copyable, Movable):
    var status: Int
    var headers: Dict[String, String]
    var body: String


@fieldwise_init
struct HttpResult(Copyable, Movable):
    """kind != NET_OK means no response was obtained (timeout / refused): the caller retries.
    """

    var kind: Int
    var resp: HttpResp


trait HttpOut:
    def send(
        mut self, node: String, req: HttpReq, timeout_ms: Int
    ) raises -> HttpResult:
        """Send one request to a named node. The node's address and credential come from the
        node table, never from the caller (SSRF guard). Must not block the scheduler thread.
        """
        ...


trait Wire:
    """One reliable ordered byte stream with deadlines (what a Postgres client needs).
    """

    def read_some(
        mut self, mut buf: List[UInt8], max: Int, timeout_ms: Int
    ) raises -> Int:
        """Append up to `max` bytes to buf; 0 = peer closed; raises on timeout.
        """
        ...

    def write_all(mut self, data: Span[UInt8, _], timeout_ms: Int) raises:
        ...

    def upgrade_tls(mut self, server_name: String) raises:
        ...

    def close(mut self):
        ...
