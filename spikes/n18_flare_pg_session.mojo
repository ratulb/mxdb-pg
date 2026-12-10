from mxdb_pg.net_flare import FlareWire
from mxdb_pg.pg_wire import PgClient, PgConfig, PgValue

from flare.pg.session import PgResult, PgSession, ST_IDLE, ST_TLS_HS
from flare.pg.wire import PgParams

comptime TIMEOUT_MS = 5000
comptime READ_MAX = 65536


def _assert(ok: Bool, what: String) raises:
    if not ok:
        raise Error("n18: " + what)


struct Driver(Movable):
    """Drives a sans-I/O PgSession over mxdb-pg's Wire."""

    var wire: FlareWire
    var session: PgSession
    var out: List[UInt8]
    var pending: List[UInt8]
    var server_name: String

    def __init__(
        out self,
        var wire: FlareWire,
        var session: PgSession,
        server_name: String = "",
    ):
        self.wire = wire^
        self.session = session^
        self.out = List[UInt8]()
        self.pending = List[UInt8]()
        self.server_name = server_name

    def _flush(mut self) raises:
        if len(self.out) > 0:
            self.wire.write_all(Span[UInt8, _](self.out), TIMEOUT_MS)
            self.out.clear()

    def pump(mut self) raises:
        self._flush()
        while self.session.state() != ST_IDLE:
            if len(self.pending) > 0:
                var consumed = self.session.feed(
                    Span[UInt8, _](self.pending), self.out
                )
                if consumed > 0:
                    var rest = List[UInt8]()
                    for i in range(consumed, len(self.pending)):
                        rest.append(self.pending[i])
                    self.pending = rest^
                self._flush()
                if consumed > 0:
                    continue
            if self.session.state() == ST_TLS_HS:
                self.wire.upgrade_tls(self.server_name)
                self.session.on_tls_ready(self.out)
                self._flush()
                continue
            var got = self.wire.read_some(self.pending, READ_MAX, TIMEOUT_MS)
            if got <= 0:
                raise Error("n18: connection closed")

    def exec(
        mut self, stmt: Int, sql: String, params: PgParams
    ) raises -> PgResult:
        self.session.begin(stmt, sql, params, self.out)
        self.pump()
        return self.session.take_result()


def main() raises:
    var host = "127.0.0.1"
    var port = UInt16(5432)
    var user = "mxcore_test"
    var database = "mxcore_test"
    var password = "mxcore_test"

    var wire = FlareWire.connect(host, port, TIMEOUT_MS)
    var session = PgSession(
        user, password, database, False, 1 << 20, FlareWire.random_nonce()
    )
    var driver = Driver(wire^, session^)
    driver.session.start(driver.out)
    driver.pump()
    _assert(driver.session.reusable(), "session ready after startup")

    # PgSession has no multi-statement transaction support: its begin()
    # refuses while the connection is inside a transaction block. Run the
    # script in autocommit and prove each statement leaves it reusable.
    _ = driver.exec(0, "CREATE TEMP TABLE n18 (id int, name text)", PgParams())
    var insert = PgParams()
    insert.add(42)
    insert.add("hello")
    _ = driver.exec(1, "INSERT INTO n18 VALUES ($1, $2)", insert)
    var select = driver.exec(2, "SELECT id, name FROM n18", PgParams())
    _assert(select.rows() == 1, "one row selected")
    _assert(select.columns() == 2, "two columns selected")
    _assert(String(select.text(0, 0)) == "42", "id round-trips")
    _assert(String(select.text(0, 1)) == "hello", "name round-trips")
    _assert(driver.session.reusable(), "session idle after the statement")

    var cert = "/tmp/opencode/pg-certs/server.crt"
    var wire2 = FlareWire.connect("localhost", port, TIMEOUT_MS, cert)
    var client = PgClient(wire2^, TIMEOUT_MS)
    client.connect(
        PgConfig(
            "localhost",
            user,
            database,
            password,
            FlareWire.random_nonce(),
            False,
        )
    )
    _ = client.query_simple("BEGIN")
    _ = client.query_simple("CREATE TEMP TABLE n18b (id int, name text)")
    var values = List[PgValue]()
    values.append(PgValue(False, "42"))
    values.append(PgValue(False, "hello"))
    _ = client.query_extended(
        "INSERT INTO n18b VALUES ($1, $2)", Span[PgValue](values)
    )
    var none = List[PgValue]()
    var own = client.query_extended(
        "SELECT id, name FROM n18b", Span[PgValue](none)
    )
    _assert(len(own.rows) == 1, "client sees one row")
    _assert(own.rows[0][0].text == "42", "client id matches")
    _assert(own.rows[0][1].text == "hello", "client name matches")
    _ = client.query_simple("COMMIT")

    var tls_wire = FlareWire.connect(
        "localhost", port, TIMEOUT_MS, cert
    )
    var tls_session = PgSession(
        user, password, database, True, 1 << 20, FlareWire.random_nonce()
    )
    var tls = Driver(tls_wire^, tls_session^, "localhost")
    tls.session.start(tls.out)
    tls.pump()
    _assert(tls.session.reusable(), "TLS session ready after startup")
    _ = tls.exec(0, "CREATE TEMP TABLE n18t (id int)", PgParams())
    _ = tls.exec(1, "INSERT INTO n18t VALUES (7)", PgParams())
    var tls_select = tls.exec(2, "SELECT id FROM n18t", PgParams())
    _assert(String(tls_select.text(0, 0)) == "7", "TLS row round-trips")

    print("n18 flare.pg session ok")
