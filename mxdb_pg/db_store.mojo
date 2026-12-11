from mxpersist.db_store import DBStore, DbResult, DbValue

from mxdb_pg.pool import ConnectionPool
from mxdb_pg.ports import Wire, WireConnect
from mxdb_pg.pg_wire import PgResult, PgValue


struct PostgresDB[W: WireConnect & Deinitable & Movable](DBStore, Movable):
    var pool: ConnectionPool[Self.W]
    var leased: Int

    def __init__(out self, var pool: ConnectionPool[Self.W]):
        self.pool = pool^
        self.leased = -1

    def query(
        mut self, sql: String, params: List[DbValue], timeout_ms: Int
    ) raises -> DbResult:
        _ = timeout_ms
        var pg_params = List[PgValue]()
        for param in params:
            pg_params.append(PgValue(param.is_null, param.text))
        var keep_lease = False
        var slot = self.leased
        if slot < 0:
            slot = self.pool.acquire()
            if sql.startswith("BEGIN"):
                self.leased = slot
                keep_lease = True
        elif sql.startswith("COMMIT") or sql.startswith("ROLLBACK"):
            self.leased = -1
        else:
            keep_lease = True
        var pg_result: PgResult
        try:
            if sql == "COMMIT":
                pg_result = self.pool.query_simple(slot, sql)
            else:
                pg_result = self.pool.query_cached(
                    slot, sql, Span[PgValue](pg_params)
                )
        except e:
            self.leased = -1
            try:
                self.pool.recover_failed(slot)
            except:
                pass
            raise e
        if not keep_lease:
            self.pool.release(slot)
        var result = DbResult()
        for field in pg_result.fields:
            result.fields.append(field)
        for row in pg_result.rows:
            var out_row = List[DbValue]()
            for value in row:
                out_row.append(DbValue(value.is_null, value.text))
            result.rows.append(out_row^)
        result.status = pg_result.status
        return result^
