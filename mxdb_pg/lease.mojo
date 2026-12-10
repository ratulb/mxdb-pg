# `mxdb-pg::PostgresLeaseStore`: the `mxpersist.LeaseStore` contract over
# `DBStore`. Times come from the database clock; renewal is epoch-fenced.
from std.collections import List

from mxpersist.db_store import DBStore, DbResult, DbValue
from mxpersist.lease import LeaseRow, LeaseStore


comptime DB_TIMEOUT_MS = 5000


def _txt(value: String) -> DbValue:
    return DbValue(False, value)


def _num(value: Int) -> DbValue:
    return DbValue(False, String(value))


def _row(result: DbResult, index: Int) raises -> LeaseRow:
    if index < 0 or index >= len(result.rows):
        raise Error("mxdb-pg: lease row missing")
    ref r = result.rows[index]
    return LeaseRow(
        r[0].text.copy(),
        r[1].text.copy(),
        r[2].text.copy(),
        r[3].text.copy(),
        r[4].text.copy(),
        Int(r[5].text),
        Int(r[6].text),
        Int(r[7].text),
    )


struct PostgresLeaseStore[
    D: DBStore & Movable & Deinitable
](LeaseStore, Movable):
    var db: Self.D

    def __init__(out self, var db: Self.D):
        self.db = db^

    def now_ms(mut self) raises -> Int:
        var result = self.db.query(
            String("SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT"),
            List[DbValue](),
            DB_TIMEOUT_MS,
        )
        if len(result.rows) == 0:
            raise Error("mxdb-pg: database clock unavailable")
        return Int(result.rows[0][0].text)

    def acquire(
        mut self,
        instance: String,
        node: String,
        service: String,
        base_url: String,
        ttl_ms: Int,
    ) raises -> LeaseRow:
        var now = self.now_ms()
        var params = List[DbValue]()
        params.append(_txt(instance))
        params.append(_txt(node))
        params.append(_txt(service))
        params.append(_txt(base_url))
        params.append(_num(now + ttl_ms))
        params.append(_num(now))
        var result = self.db.query(
            String(
                "INSERT INTO mx_lease("
                "instance, node, service, base_url, status, lease_until_ms, epoch, updated_ms) "
                "VALUES ($1, $2, $3, $4, 'active', $5, 1, $6) "
                "ON CONFLICT(instance) DO UPDATE SET "
                "node = EXCLUDED.node, service = EXCLUDED.service, "
                "base_url = EXCLUDED.base_url, status = 'active', "
                "lease_until_ms = EXCLUDED.lease_until_ms, "
                "epoch = mx_lease.epoch + 1, updated_ms = EXCLUDED.updated_ms "
                "RETURNING instance, node, service, base_url, status, "
                "lease_until_ms, epoch, updated_ms"
            ),
            params,
            DB_TIMEOUT_MS,
        )
        return _row(result, 0)

    def renew(mut self, instance: String, epoch: Int, ttl_ms: Int) raises -> Bool:
        var now = self.now_ms()
        var params = List[DbValue]()
        params.append(_num(now + ttl_ms))
        params.append(_num(now))
        params.append(_txt(instance))
        params.append(_num(epoch))
        var result = self.db.query(
            String(
                "UPDATE mx_lease SET lease_until_ms = $1, updated_ms = $2 "
                "WHERE instance = $3 AND epoch = $4 AND status = 'active' "
                "AND lease_until_ms > $2 RETURNING epoch"
            ),
            params,
            DB_TIMEOUT_MS,
        )
        return len(result.rows) == 1

    def release(mut self, instance: String, epoch: Int) raises:
        var now = self.now_ms()
        var params = List[DbValue]()
        params.append(_num(now))
        params.append(_txt(instance))
        params.append(_num(epoch))
        _ = self.db.query(
            String(
                "UPDATE mx_lease SET status = 'released', updated_ms = $1 "
                "WHERE instance = $2 AND epoch = $3"
            ),
            params,
            DB_TIMEOUT_MS,
        )

    def get(mut self, instance: String) raises -> Optional[LeaseRow]:
        var params = List[DbValue]()
        params.append(_txt(instance))
        var result = self.db.query(
            String(
                "SELECT instance, node, service, base_url, status, "
                "lease_until_ms, epoch, updated_ms FROM mx_lease WHERE instance = $1"
            ),
            params,
            DB_TIMEOUT_MS,
        )
        if len(result.rows) == 0:
            return Optional[LeaseRow]()
        return Optional[LeaseRow](_row(result, 0))

    def live(mut self) raises -> List[LeaseRow]:
        var now = self.now_ms()
        var params = List[DbValue]()
        params.append(_num(now))
        var result = self.db.query(
            String(
                "SELECT instance, node, service, base_url, status, "
                "lease_until_ms, epoch, updated_ms FROM mx_lease "
                "WHERE status = 'active' AND lease_until_ms > $1 ORDER BY instance"
            ),
            params,
            DB_TIMEOUT_MS,
        )
        var out = List[LeaseRow]()
        for i in range(len(result.rows)):
            out.append(_row(result, i))
        return out^
