from std.collections import Dict
from std.testing import assert_equal, assert_true

from mxpersist.db_store import DBStore, DbResult, DbValue

from mxdb_pg.durable import (
    advance_inbox_water,
    allocate_pair_seq,
    check_durable_schema,
    claim_expired_effects,
    claim_outbox,
    complete_effect,
    db_now_ms,
    durable_ddl,
    enqueue_outbox,
    fill_inbox_gap,
    init_durable_schema,
    load_effect,
    load_inbox_water,
    load_instance,
    load_reply,
    prune_inbox,
    record_waiter_intent,
    reserve_durable_id,
    save_instance,
    save_reply,
    set_expired_result,
    set_outbox_seq,
)


struct FakeDurableDB(DBStore, Movable):
    var sql_log: List[String]
    var last_params: List[DbValue]
    var version: String
    var ids: Dict[String, Int]
    var instance_snapshot: String
    var reply_status: String
    var reply_body: String
    var pair_seq: Dict[String, Int]
    var water: Dict[String, Int]
    var inbox_seq_status: Dict[String, String]
    var inbox_received: Dict[String, Int]
    var now_ms: Int
    var effects: Dict[String, List[String]]
    var dead_outbox_bodies: Dict[String, String]

    def __init__(out self):
        self.sql_log = List[String]()
        self.last_params = List[DbValue]()
        self.version = String("1")
        self.ids = Dict[String, Int]()
        self.instance_snapshot = String()
        self.reply_status = String()
        self.reply_body = String()
        self.pair_seq = Dict[String, Int]()
        self.water = Dict[String, Int]()
        self.inbox_seq_status = Dict[String, String]()
        self.inbox_received = Dict[String, Int]()
        self.now_ms = 5000
        self.effects = Dict[String, List[String]]()
        self.dead_outbox_bodies = Dict[String, String]()

    def query(
        mut self, sql: String, params: List[DbValue], timeout_ms: Int
    ) raises -> DbResult:
        _ = timeout_ms
        self.sql_log.append(sql)
        self.last_params = List[DbValue]()
        for param in params:
            self.last_params.append(param.copy())
        var result = DbResult()
        if sql.startswith("SELECT value FROM mx_meta"):
            result.fields.append(String("value"))
            var row = List[DbValue]()
            row.append(DbValue(False, self.version))
            result.rows.append(row^)
            return result^
        if sql.startswith("SELECT next_id FROM mx_node_ids"):
            result.fields.append(String("next_id"))
            var node = params[0].text
            if self.ids.get(node):
                var row = List[DbValue]()
                row.append(DbValue(False, String(self.ids[node])))
                result.rows.append(row^)
            return result^
        if sql.startswith("INSERT INTO mx_node_ids"):
            var node = params[0].text
            if not self.ids.get(node):
                self.ids[node] = Int(params[1].text)
            return result^
        if sql.startswith("UPDATE mx_node_ids"):
            self.ids[params[0].text] = Int(params[1].text)
            return result^
        if sql.startswith("SELECT id, op, target, body, attempts FROM mx_outbox"):
            result.fields.append(String("id"))
            result.fields.append(String("op"))
            result.fields.append(String("target"))
            result.fields.append(String("body"))
            result.fields.append(String("attempts"))
            var row = List[DbValue]()
            row.append(DbValue(False, String("m1")))
            row.append(DbValue(False, String("send")))
            row.append(DbValue(False, String("http://node")))
            row.append(DbValue(False, String("<message/>")))
            row.append(DbValue(False, String("0")))
            result.rows.append(row^)
            return result^
        if sql.startswith("SELECT snapshot FROM mx_instances"):
            result.fields.append(String("snapshot"))
            var row = List[DbValue]()
            row.append(DbValue(False, self.instance_snapshot))
            result.rows.append(row^)
            return result^
        if sql.startswith("SELECT status, body FROM mx_replies"):
            result.fields.append(String("status"))
            result.fields.append(String("body"))
            var row = List[DbValue]()
            row.append(DbValue(False, self.reply_status))
            row.append(DbValue(False, self.reply_body))
            result.rows.append(row^)
            return result^
        if sql.startswith("SELECT next_seq FROM mx_pair_seq"):
            var key = params[0].text + String(">") + params[1].text
            if key in self.pair_seq:
                result.fields.append(String("next_seq"))
                var row = List[DbValue]()
                row.append(DbValue(False, String(self.pair_seq[key])))
                result.rows.append(row^)
            return result^
        if sql.startswith("SELECT seq, status, body FROM mx_outbox"):
            var lo = Int(params[0].text)
            var hi = Int(params[1].text)
            for seq in range(lo + 1, hi + 1):
                var key = String(seq)
                if key in self.dead_outbox_bodies:
                    result.fields.append(String("seq"))
                    var row = List[DbValue]()
                    row.append(DbValue(False, key))
                    row.append(DbValue(False, String("dead")))
                    row.append(
                        DbValue(False, self.dead_outbox_bodies[key].copy())
                    )
                    result.rows.append(row^)
            return result^
        if sql.startswith("INSERT INTO mx_pair_seq"):
            var key = params[0].text + String(">") + params[1].text
            if key not in self.pair_seq:
                self.pair_seq[key] = Int(params[2].text)
            return result^
        if sql.startswith("UPDATE mx_pair_seq"):
            var key = params[0].text + String(">") + params[1].text
            self.pair_seq[key] = Int(params[2].text)
            return result^
        if sql.startswith("SELECT low_water FROM mx_inbox_water"):
            var key = (
                params[0].text + String(">") + params[1].text + String(">") + params[2].text
            )
            if key in self.water:
                result.fields.append(String("low_water"))
                var row = List[DbValue]()
                row.append(DbValue(False, String(self.water[key])))
                result.rows.append(row^)
            return result^
        if sql.startswith("INSERT INTO mx_inbox_water"):
            var key = (
                params[0].text + String(">") + params[1].text + String(">") + params[2].text
            )
            if key not in self.water:
                self.water[key] = Int(params[3].text)
            return result^
        if sql.startswith("UPDATE mx_inbox_water"):
            var key = (
                params[0].text + String(">") + params[1].text + String(">") + params[2].text
            )
            self.water[key] = Int(params[3].text)
            return result^
        if sql.startswith("SELECT status FROM mx_inbox WHERE peer_node"):
            var key = (
                params[0].text
                + String(">")
                + params[1].text
                + String(">")
                + params[2].text
                + String(">")
                + params[3].text
            )
            if key in self.inbox_seq_status:
                result.fields.append(String("status"))
                var row = List[DbValue]()
                row.append(DbValue(False, self.inbox_seq_status[key]))
                result.rows.append(row^)
            return result^
        if sql.startswith("SELECT seq, received_ms FROM mx_inbox"):
            var prefix = (
                params[0].text
                + String(">")
                + params[1].text
                + String(">")
                + params[2].text
                + String(">")
            )
            var after = Int(params[3].text)
            var best = -1
            for key in self.inbox_seq_status.keys():
                if key.startswith(prefix):
                    var parts = key.split(">")
                    var seq = Int(parts[len(parts) - 1])
                    if seq > after and (best < 0 or seq < best):
                        best = seq
            if best > 0:
                var key = prefix + String(best)
                var received = 0
                if key in self.inbox_received:
                    received = self.inbox_received[key]
                result.fields.append(String("seq"))
                result.fields.append(String("received_ms"))
                var row = List[DbValue]()
                row.append(DbValue(False, String(best)))
                row.append(DbValue(False, String(received)))
                result.rows.append(row^)
            return result^
        if sql.startswith("DELETE FROM mx_inbox"):
            var prefix = (
                params[0].text
                + String(">")
                + params[1].text
                + String(">")
                + params[2].text
                + String(">")
            )
            var floor = Int(params[3].text)
            var removed = List[String]()
            for key in self.inbox_seq_status.keys():
                if key.startswith(prefix):
                    var parts = key.split(">")
                    if Int(parts[len(parts) - 1]) <= floor:
                        removed.append(key.copy())
            result.fields.append(String("msg_id"))
            for key in removed:
                _ = self.inbox_seq_status.pop(key)
                var row = List[DbValue]()
                row.append(DbValue(False, key.copy()))
                result.rows.append(row^)
            return result^
        if sql.startswith("SELECT (extract(epoch from clock_timestamp())"):
            result.fields.append(String("now"))
            var row = List[DbValue]()
            row.append(DbValue(False, String(self.now_ms)))
            result.rows.append(row^)
            return result^
        if (
            sql.startswith("INSERT INTO mx_effects(")
            and String("deadline_ms") in sql
        ):
            var id = params[0].text
            if id not in self.effects:
                var effect = List[String]()
                effect.append(params[1].text)
                effect.append(String("intent"))
                effect.append(String())
                effect.append(params[5].text)
                effect.append(params[4].text)
                effect.append(params[6].text)
                self.effects[id] = effect.copy()
                result.fields.append(String("effect_id"))
                var row = List[DbValue]()
                row.append(DbValue(False, id))
                result.rows.append(row^)
            return result^
        if sql.startswith("SELECT status, result, deadline_ms, peer, payload_hash"):
            var id = params[0].text
            if id in self.effects:
                var effect = self.effects[id].copy()
                result.fields.append(String("status"))
                result.fields.append(String("result"))
                result.fields.append(String("deadline_ms"))
                result.fields.append(String("peer"))
                result.fields.append(String("payload_hash"))
                var row = List[DbValue]()
                row.append(DbValue(False, effect[1]))
                row.append(DbValue(effect[2].byte_length() == 0, effect[2]))
                row.append(DbValue(effect[3].byte_length() == 0, effect[3]))
                row.append(DbValue(effect[4].byte_length() == 0, effect[4]))
                row.append(DbValue(effect[5].byte_length() == 0, effect[5]))
                result.rows.append(row^)
            return result^
        if sql.startswith("UPDATE mx_effects SET status = $2"):
            var id = params[0].text
            if id in self.effects and self.effects[id][1] == String("intent"):
                var effect = self.effects[id].copy()
                effect[1] = params[1].text
                effect[2] = params[2].text
                self.effects[id] = effect.copy()
                result.fields.append(String("effect_id"))
                var row = List[DbValue]()
                row.append(DbValue(False, id))
                result.rows.append(row^)
            return result^
        if sql.startswith("UPDATE mx_effects SET result = $2"):
            var id = params[0].text
            if id in self.effects and self.effects[id][1] == String("expired"):
                var effect = self.effects[id].copy()
                if effect[2].byte_length() == 0:
                    effect[2] = params[1].text
                    self.effects[id] = effect.copy()
                    result.fields.append(String("effect_id"))
                    var row = List[DbValue]()
                    row.append(DbValue(False, id))
                    result.rows.append(row^)
            return result^
        if sql.startswith("UPDATE mx_effects SET status = 'expired'"):
            var now = Int(params[0].text)
            var limit = Int(params[1].text)
            var due = List[String]()
            for id in self.effects.keys():
                var effect = self.effects[id].copy()
                if effect[1] != String("intent") or effect[3].byte_length() == 0:
                    continue
                if Int(effect[3]) > now:
                    continue
                due.append(id.copy())
            result.fields.append(String("effect_id"))
            result.fields.append(String("actor"))
            result.fields.append(String("peer"))
            result.fields.append(String("deadline_ms"))
            for id in due:
                if len(result.rows) >= limit:
                    break
                var effect = self.effects[id].copy()
                effect[1] = String("expired")
                self.effects[id] = effect.copy()
                var row = List[DbValue]()
                row.append(DbValue(False, id))
                row.append(DbValue(False, effect[0]))
                row.append(DbValue(effect[4].byte_length() == 0, effect[4]))
                row.append(DbValue(False, effect[3]))
                result.rows.append(row^)
            return result^
        if sql.startswith("UPDATE mx_instances"):
            self.instance_snapshot = params[1].text
            result.fields.append(String("state_version"))
            var row = List[DbValue]()
            row.append(DbValue(False, String("1")))
            result.rows.append(row^)
            return result^
        if sql.startswith("INSERT INTO mx_instances"):
            self.instance_snapshot = params[3].text
            result.fields.append(String("state_version"))
            var row = List[DbValue]()
            row.append(DbValue(False, String("1")))
            result.rows.append(row^)
            return result^
        if sql.startswith("INSERT INTO mx_replies"):
            self.reply_status = params[1].text
            self.reply_body = params[2].text
            return result^
        return result^


def _has_sql(store: FakeDurableDB, needle: String) -> Bool:
    for sql in store.sql_log:
        if needle in sql:
            return True
    return False


def test_init_and_schema() raises:
    var store = FakeDurableDB()
    init_durable_schema(store)
    check_durable_schema(store)
    assert_true(_has_sql(store, String("SET synchronous_commit = on")))
    assert_true(_has_sql(store, String("CREATE TABLE IF NOT EXISTS mx_outbox")))
    assert_true(_has_sql(store, String("CREATE TABLE IF NOT EXISTS mx_replies")))
    assert_true(
        _has_sql(
            store,
            String("INSERT INTO mx_meta(key, value) VALUES ('schema_version', '1')"),
        )
    )
    for sql in durable_ddl():
        assert_true(not ("$" in sql))


def test_schema_fails_closed() raises:
    var store = FakeDurableDB()
    store.version = String("99")
    var failed = False
    try:
        check_durable_schema(store)
    except:
        failed = True
    assert_true(failed)


def test_node_ids() raises:
    var store = FakeDurableDB()
    assert_equal(reserve_durable_id(store, String("n1")), String("n1:1"))
    assert_equal(reserve_durable_id(store, String("n1")), String("n1:2"))
    assert_equal(reserve_durable_id(store, String("n2")), String("n2:1"))


def test_outbox_and_state_helpers() raises:
    var store = FakeDurableDB()
    _ = enqueue_outbox(
        store,
        String("n1:1"),
        String("n1"),
        String("send"),
        String("http://node"),
        String("<message/>"),
        String("effect:1"),
        1000,
    )
    assert_true(_has_sql(store, String("ON CONFLICT(dedupe_key) DO NOTHING")))
    assert_equal(store.last_params[4].text, String("<message/>"))
    var claimed_opt = claim_outbox(store, String("n1"), String("n1"), 1, 1000, String())
    var claimed = claimed_opt.take()
    assert_equal(claimed[0], String("m1"))
    assert_equal(claimed[3], String("<message/>"))
    _ = save_instance(
        store,
        String("n1:actor"),
        String("n1"),
        String("actor"),
        String("[frame]"),
        2,
        1000,
        0,
    )
    var snapshot_opt = load_instance(store, String("n1:actor"))
    var snapshot = snapshot_opt.take()
    assert_equal(snapshot, String("[frame]"))
    save_reply(store, String("c1"), 202, String("ok"), 1000)
    var reply_opt = load_reply(store, String("c1"))
    var reply = reply_opt.take()
    assert_equal(reply[0], String("202"))
    assert_equal(reply[1], String("ok"))


def test_pair_seq() raises:
    var store = FakeDurableDB()
    assert_equal(allocate_pair_seq(store, String("a"), String("b"), 1000), 1)
    assert_equal(allocate_pair_seq(store, String("a"), String("b"), 1000), 2)
    assert_equal(allocate_pair_seq(store, String("a"), String("c"), 1000), 1)
    set_outbox_seq(store, String("n1:1"), 7, String("<message seq='7'/>"), 1000)
    assert_true(_has_sql(store, String("UPDATE mx_outbox SET seq = $2")))


def test_inbox_water() raises:
    var store = FakeDurableDB()
    store.inbox_seq_status[String("p>a>b>1")] = String("processed")
    store.inbox_seq_status[String("p>a>b>2")] = String("processed")
    store.inbox_seq_status[String("p>a>b>4")] = String("processed")
    assert_equal(advance_inbox_water(store, String("p"), String("a"), String("b"), 1000), 2)
    assert_equal(load_inbox_water(store, String("p"), String("a"), String("b")), 2)
    store.inbox_seq_status[String("p>a>b>3")] = String("processed")
    assert_equal(advance_inbox_water(store, String("p"), String("a"), String("b"), 1000), 4)
    store.inbox_seq_status[String("p>a>b>5")] = String("processing")
    assert_equal(advance_inbox_water(store, String("p"), String("a"), String("b"), 1000), 4)


def test_inbox_prune() raises:
    var store = FakeDurableDB()
    store.inbox_seq_status[String("p>a>b>1")] = String("processed")
    store.inbox_seq_status[String("p>a>b>2")] = String("tombstone")
    store.inbox_seq_status[String("p>a>b>3")] = String("processed")
    store.inbox_seq_status[String("p>a>b>5")] = String("buffered")
    assert_equal(prune_inbox(store, String("p"), String("a"), String("b"), 2), 2)
    assert_true(String("p>a>b>1") not in store.inbox_seq_status)
    assert_true(String("p>a>b>2") not in store.inbox_seq_status)
    assert_true(String("p>a>b>3") in store.inbox_seq_status)
    assert_true(String("p>a>b>5") in store.inbox_seq_status)
    assert_equal(prune_inbox(store, String("p"), String("a"), String("b"), 0), 0)


def test_inbox_gap_fill() raises:
    var store = FakeDurableDB()
    store.water[String("p>a>b")] = 1
    store.inbox_seq_status[String("p>a>b>4")] = String("buffered")
    store.inbox_received[String("p>a>b>4")] = 1000
    # Still inside the retention window: keep waiting.
    assert_equal(fill_inbox_gap(store, String("p"), String("a"), String("b"), 1500, 1000), 1)
    assert_equal(store.water[String("p>a>b")], 1)
    # Older than retention: jump to just before the oldest later row.
    assert_equal(fill_inbox_gap(store, String("p"), String("a"), String("b"), 2500, 1000), 3)
    assert_equal(store.water[String("p>a>b")], 3)
    # The frontier now exists, so there is no gap to fill.
    assert_equal(fill_inbox_gap(store, String("p"), String("a"), String("b"), 9000, 1000), 3)
    # No later row at all: an idle stream is not a gap.
    var idle = FakeDurableDB()
    idle.water[String("p>a>b")] = 5
    assert_equal(fill_inbox_gap(idle, String("p"), String("a"), String("b"), 9000, 1000), 5)
    # No water row yet: it is seeded, then the stale gap is filled.
    var cold = FakeDurableDB()
    cold.inbox_seq_status[String("p>a>b>3")] = String("buffered")
    cold.inbox_received[String("p>a>b>3")] = 1000
    assert_equal(fill_inbox_gap(cold, String("p"), String("a"), String("b"), 2500, 1000), 2)
    assert_equal(cold.water[String("p>a>b")], 2)


def test_inbox_gap_fill_evidenced() raises:
    # Grace path: pair_seq proves allocation past the gap; fill only once
    # the oldest later row is older than the grace window.
    var grace = FakeDurableDB()
    grace.water[String("p>a>b")] = 1
    grace.inbox_seq_status[String("p>a>b>4")] = String("buffered")
    grace.inbox_received[String("p>a>b>4")] = 1000
    grace.pair_seq[String("a>b")] = 5
    assert_equal(fill_inbox_gap(grace, String("p"), String("a"), String("b"), 1500, 10000000, 1000), 1)
    assert_equal(fill_inbox_gap(grace, String("p"), String("a"), String("b"), 2500, 10000000, 1000), 3)
    assert_equal(grace.water[String("p>a>b")], 3)
    # No pair_seq evidence: never fills on grace alone.
    var blind = FakeDurableDB()
    blind.water[String("p>a>b")] = 1
    blind.inbox_seq_status[String("p>a>b>4")] = String("buffered")
    blind.inbox_received[String("p>a>b>4")] = 1000
    assert_equal(fill_inbox_gap(blind, String("p"), String("a"), String("b"), 900000, 10000000, 1000), 1)
    # Dead-row evidence: fills immediately when every missing seq has a
    # dead outbox row for this pair; a wrong-pair body does not count.
    var dead = FakeDurableDB()
    dead.water[String("p>a>b")] = 1
    dead.inbox_seq_status[String("p>a>b>4")] = String("buffered")
    dead.inbox_received[String("p>a>b>4")] = 9000
    dead.pair_seq[String("a>b")] = 5
    dead.dead_outbox_bodies[String("2")] = String(
        '<message from="x" to="b" id="m2"></message>'
    )
    dead.dead_outbox_bodies[String("3")] = String(
        '<message from="a" to="b" id="m3"></message>'
    )
    assert_equal(fill_inbox_gap(dead, String("p"), String("a"), String("b"), 9500, 10000000, 60000), 1)
    dead.dead_outbox_bodies[String("2")] = String(
        '<message from="a" to="b" id="m2"></message>'
    )
    assert_equal(fill_inbox_gap(dead, String("p"), String("a"), String("b"), 9500, 10000000, 60000), 3)
    assert_equal(dead.water[String("p>a>b")], 3)


def test_waiter_lifecycle() raises:
    var store = FakeDurableDB()
    assert_equal(db_now_ms(store), 5000)
    assert_true(
        record_waiter_intent(
            store, String("n1:req1"), String("actor"), String("7"), 1,
            String("peer"), 2000, String("hash"), 1000,
        )
    )
    # A redelivered turn reuses the row and keeps the original deadline.
    assert_true(
        not record_waiter_intent(
            store, String("n1:req1"), String("actor"), String("7"), 1,
            String("peer"), 9000, String("other"), 1500,
        )
    )
    var row = load_effect(store, String("n1:req1"))
    assert_equal(row.rows[0][0].text, String("intent"))
    assert_equal(row.rows[0][2].text, String("2000"))
    # Not due yet.
    assert_equal(len(claim_expired_effects(store, 1500, 10).rows), 0)
    # Due exactly once.
    assert_equal(len(claim_expired_effects(store, 2000, 10).rows), 1)
    assert_equal(len(claim_expired_effects(store, 2000, 10).rows), 0)
    assert_true(set_expired_result(store, String("n1:req1"), String("timeout"), 2000))
    assert_true(not set_expired_result(store, String("n1:req1"), String("timeout"), 2000))
    # A late completion loses the race against the sweep.
    assert_true(not complete_effect(store, String("n1:req1"), String("done"), String("late"), 2001))
    # A reply that arrives first completes once.
    assert_true(
        record_waiter_intent(
            store, String("n1:req2"), String("actor"), String("7"), 1,
            String("peer"), 3000, String("hash"), 1000,
        )
    )
    assert_true(complete_effect(store, String("n1:req2"), String("done"), String("reply"), 2100))
    assert_true(not complete_effect(store, String("n1:req2"), String("done"), String("reply"), 2101))
    assert_equal(len(claim_expired_effects(store, 3000, 10).rows), 0)


def main() raises:
    test_init_and_schema()
    print("  ok   init and schema")
    test_schema_fails_closed()
    print("  ok   schema fails closed")
    test_node_ids()
    print("  ok   node ids")
    test_outbox_and_state_helpers()
    print("  ok   durable helpers")
    test_pair_seq()
    print("  ok   pair sequence")
    test_inbox_water()
    print("  ok   inbox low-water")
    test_inbox_prune()
    print("  ok   inbox prune")
    test_inbox_gap_fill()
    print("  ok   inbox gap fill")
    test_inbox_gap_fill_evidenced()
    print("  ok   inbox gap fill evidenced")
    test_waiter_lifecycle()
    print("  ok   waiter lifecycle")
    print("FakeDurableDB: durable schema and helpers passed")
