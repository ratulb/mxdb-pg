# Real-Postgres proof for the durable waiter/sweep helpers (requires MX_PG_TEST=1).
from std.collections import List
from std.os import getenv

from mxpersist.db_store import DbValue
from mxdb_pg.db_store import PostgresDB
from mxdb_pg.durable import (
    blob_put,
    claim_effect_retry,
    claim_expired_effects,
    claim_inbox_msg,
    claim_outbox,
    complete_effect,
    enqueue_outbox,
    conv_open,
    conv_set_retain,
    count_dead_letters,
    db_now_ms,
    init_durable_schema,
    list_dead_letters,
    load_effect,
    load_effect_attempts,
    load_effect_rows_for_actor,
    load_inbox_row,
    plant_effect_intent,
    prune_replies,
    prune_dead_letters,
    prune_idem_keys,
    prune_processed_inbox,
    prune_unreferenced_blobs,
    prune_resolved_effects,
    prune_sent_outbox,
    rollup_and_prune_effects,
    prune_txn_in_schema,
    record_dead_letter,
    record_effect,
    record_effect_result,
    record_inbox_if_new,
    record_waiter_intent,
    set_expired_result,
    transcript_append,
    transcript_blob_get,
    transcript_chain_head,
    transcript_delete_exported,
    transcript_export_candidates,
    transcript_read_range,
    transcript_resync_probe,
    MX_TRANSCRIPT_MARKER_TEXT,
)
from mxdb_pg.net_flare import FlareWire
from mxdb_pg.pg_wire import PgClient, PgConfig
from mxdb_pg.pool import ConnectionPool


struct Tally:
    var passed: Int
    var failed: Int

    def __init__(out self):
        self.passed = 0
        self.failed = 0

    def check(mut self, name: String, cond: Bool):
        if cond:
            self.passed += 1
            print("  ok    " + name)
        else:
            self.failed += 1
            print("  FAIL  " + name)


def _env_int(name: String, default: String) raises -> Int:
    var v = getenv(name, default)
    var n = 0
    var saw = False
    for c in v.codepoint_slices():
        if c < "0" or c > "9":
            break
        saw = True
        n = n * 10 + (ord(c) - ord("0"))
    return n if saw else Int(default)


def make_db() raises -> PostgresDB[FlareWire]:
    var host = getenv("MX_PG_HOST", "127.0.0.1")
    var port = _env_int("MX_PG_PORT", "5432")
    var user = getenv("MX_PG_USER", "mxcore_test")
    var database = getenv("MX_PG_DATABASE", "mxcore_test")
    if not database.endswith("_test"):
        raise Error("MX_PG_DATABASE must end with _test")
    var password = getenv("MX_PG_PASSWORD", "mxcore_test")
    var wire = FlareWire.connect(host, UInt16(port), 5000, getenv("MX_PG_CA", ""))
    var client = PgClient(wire^, 5000)
    var nonce = FlareWire.random_nonce()
    client.connect(
        PgConfig(host, user, database, password, nonce, False),
        UInt16(port),
        getenv("MX_PG_CA", ""),
    )
    var pool = ConnectionPool[FlareWire](1)
    pool.add(client^)
    return PostgresDB[FlareWire](pool^)


def main() raises:
    if getenv("MX_PG_TEST", "") != "1":
        print("durable_pg_test: skipped (set MX_PG_TEST=1)")
        return
    print("durable waiter/sweep")
    var t = Tally()
    var db = make_db()

    # Start from the pre-Phase-2 shape to prove the migration adds columns
    # without touching existing rows.
    _ = db.query(String("DROP TABLE IF EXISTS mx_effects"), List[DbValue](), 5000)
    _ = db.query(
        String(
            "CREATE TABLE mx_effects (effect_id TEXT PRIMARY KEY, actor TEXT NOT NULL, "
            "scope TEXT NOT NULL, generation INTEGER NOT NULL, status TEXT NOT NULL, "
            "result TEXT, created_ms BIGINT NOT NULL, updated_ms BIGINT)"
        ),
        List[DbValue](),
        5000,
    )
    _ = db.query(
        String(
            "INSERT INTO mx_effects(effect_id, actor, scope, generation, status, created_ms) "
            "VALUES ('legacy:1', 'a', '0', 1, 'done', 1)"
        ),
        List[DbValue](),
        5000,
    )
    init_durable_schema(db)
    var legacy = load_effect(db, String("legacy:1"))
    t.check("migration keeps old rows", len(legacy.rows) == 1)
    t.check("migration keeps old status", legacy.rows[0][0].text == "done")
    t.check("migration leaves deadline null", legacy.rows[0][2].is_null)

    var now = db_now_ms(db)
    t.check("database clock", now > 0)

    t.check(
        "waiter inserted",
        record_waiter_intent(
            db,
            String("n1:req1"),
            String("actor"),
            String("7"),
            1,
            String("peer"),
            now + 60000,
            String("hash"),
            now,
        ),
    )
    t.check(
        "duplicate waiter keeps the row",
        not record_waiter_intent(
            db,
            String("n1:req1"),
            String("actor"),
            String("7"),
            1,
            String("peer"),
            now + 120000,
            String("other"),
            now,
        ),
    )
    var row = load_effect(db, String("n1:req1"))
    t.check("waiter status", row.rows[0][0].text == "intent")
    t.check(
        "waiter keeps the first deadline",
        row.rows[0][2].text == String(now + 60000),
    )
    t.check("not due yet", len(claim_expired_effects(db, now, 10).rows) == 0)
    t.check("due claimed", len(claim_expired_effects(db, now + 60000, 10).rows) == 1)
    t.check("claimed once", len(claim_expired_effects(db, now + 60000, 10).rows) == 0)
    t.check(
        "expired result recorded",
        set_expired_result(db, String("n1:req1"), String("timeout"), now),
    )
    t.check(
        "expired result recorded once",
        not set_expired_result(db, String("n1:req1"), String("timeout"), now),
    )
    t.check(
        "late completion loses",
        not complete_effect(db, String("n1:req1"), String("done"), String("late"), now),
    )

    t.check(
        "second waiter inserted",
        record_waiter_intent(
            db,
            String("n1:req2"),
            String("actor"),
            String("7"),
            1,
            String("peer"),
            now + 60000,
            String("hash"),
            now,
        ),
    )
    t.check(
        "reply completes",
        complete_effect(db, String("n1:req2"), String("done"), String("reply"), now),
    )
    t.check(
        "completion happens once",
        not complete_effect(db, String("n1:req2"), String("done"), String("reply"), now),
    )
    t.check(
        "completed waiter is not swept",
        len(claim_expired_effects(db, now + 60000, 10).rows) == 0,
    )

    _ = db.query(
        String("DROP TABLE IF EXISTS mx_dead_letters"), List[DbValue](), 5000
    )
    init_durable_schema(db)
    record_dead_letter(db, String("dl-1"), String("remote"), String("<m1/>"), String("terminal"), now)
    record_dead_letter(db, String("dl-2"), String("peer"), String("<m2/>"), String("late"), now + 1)
    t.check("dead letters counted", count_dead_letters(db) == 2)
    var listed = list_dead_letters(db, 10, 0)
    t.check("dead letters listed", len(listed.rows) == 2)
    t.check("dead letter newest first", listed.rows[0][0].text == "dl-2")
    t.check("dead letter target", listed.rows[0][1].text == "peer")
    t.check("dead letter reason", listed.rows[0][2].text == "late")
    t.check("dead letter body", listed.rows[0][4].text == "<m2/>")
    t.check("dead letter paging", len(list_dead_letters(db, 1, 1).rows) == 1)
    var rejected = False
    try:
        _ = list_dead_letters(db, 0, 0)
    except:
        rejected = True
    t.check("dead letter limit rejected", rejected)

    _ = db.query(
        String("DROP TABLE IF EXISTS mx_inbox"), List[DbValue](), 5000
    )
    init_durable_schema(db)
    _ = db.query(
        String(
            "INSERT INTO mx_inbox(msg_id, peer_node, body, status, corr, "
            "received_ms, sender, receiver, seq, kind, in_reply_to) "
            "VALUES ('in:node-a:m1', 'node-a', '<message id=\"m1\"/>', "
            "'processing', 'c1', 1, 'sender', 'caller', 1, 'ask', 'req1')"
        ),
        List[DbValue](),
        5000,
    )
    var inbox = load_inbox_row(db, String("in:node-a:m1"))
    if inbox:
        t.check("inbox row found", True)
        var fields = inbox.take()
        t.check("inbox status", fields[0] == "processing")
        t.check("inbox peer", fields[1] == "node-a")
        t.check("inbox body", fields[4] == "<message id=\"m1\"/>")
        t.check("inbox kind", fields[6] == "ask")
    else:
        t.check("inbox row found", False)
    var missing = load_inbox_row(db, String("in:node-a:nope"))
    var missing_row = False
    if missing:
        missing_row = True
    t.check("missing inbox row", not missing_row)
    var effect_rows = load_effect_rows_for_actor(db, String("actor"))
    t.check("effect rows for actor", len(effect_rows) == 2)
    t.check("effect rows ordered", effect_rows[0][0] == "n1:req1")
    t.check("effect row status", effect_rows[0][1] == "expired")
    t.check("effect row result", effect_rows[1][2] == "reply")

    _ = db.query(
        String("DROP TABLE IF EXISTS mx_replies"), List[DbValue](), 5000
    )
    init_durable_schema(db)
    _ = db.query(
        String(
            "INSERT INTO mx_replies(corr, status, body, created_ms) VALUES "
            "('old', 202, '', 1000000001000), "
            "('young', 202, '', 1000000005000), "
            "('legacy', 202, '', 40557145)"
        ),
        List[DbValue](),
        5000,
    )
    t.check(
        "replies pruned by age", prune_replies(db, 1000000002000, 10) == 1
    )
    t.check(
        "young reply kept", prune_replies(db, 1000000002000, 10) == 0
    )
    var legacy_left = db.query(
        String("SELECT count(*) FROM mx_replies WHERE corr='legacy'"),
        List[DbValue](),
        5000,
    )
    t.check(
        "legacy-domain reply never pruned", legacy_left.rows[0][0].text == "1"
    )
    _ = db.query(
        String("DELETE FROM mx_replies WHERE corr='legacy'"),
        List[DbValue](),
        5000,
    )

    _ = db.query(String("DELETE FROM mx_effects"), List[DbValue](), 5000)
    _ = db.query(
        String(
            "INSERT INTO mx_effects(effect_id, actor, scope, generation, status, "
            "result, created_ms, updated_ms) VALUES "
            "('keep:intent', 'r', '0', 1, 'intent', NULL, 1, 1), "
            "('old:done', 'r', '0', 1, 'done', 'x', 1000000001000, 1000000001000), "
            "('young:done', 'r', '0', 1, 'done', 'x', 1000000005000, 1000000005000), "
            "('old:expired', 'r', '0', 1, 'expired', 'x', 1000000001000, 1000000001000), "
            "('old:stranded', 'r', '0', 1, 'expired', NULL, 1000000001000, 1000000001000)"
        ),
        List[DbValue](),
        5000,
    )
    t.check(
        "resolved effects pruned by age",
        prune_resolved_effects(db, 1000000002000, 10) == 2,
    )
    var left = load_effect_rows_for_actor(db, String("r"))
    var seen = Dict[String, Bool]()
    for row in left:
        seen[row[0]] = True
    t.check("intent effect kept", "keep:intent" in seen)
    t.check("young resolved effect kept", "young:done" in seen)
    t.check("half-claimed ask kept for reclaim", "old:stranded" in seen)
    t.check("three effects left", len(left) == 3)

    # The result write is first-writer-wins: a reclaim racing another
    # live copy must not overwrite an attached result.
    t.check(
        "first expired result written",
        set_expired_result(db, String("old:stranded"), String("first"), 1000000003000),
    )
    t.check(
        "second expired result is a no-op",
        not set_expired_result(db, String("old:stranded"), String("second"), 1000000003000),
    )
    var fw = load_effect_rows_for_actor(db, String("r"))
    var kept = String()
    for row in fw:
        if row[0] == "old:stranded":
            kept = row[2]
    t.check("losing writer changed nothing", kept == "first")

    _ = db.query(
        String("DROP SCHEMA IF EXISTS retention_audit_test CASCADE"),
        List[DbValue](),
        5000,
    )
    _ = db.query(
        String("CREATE SCHEMA retention_audit_test"), List[DbValue](), 5000
    )
    _ = db.query(
        String(
            "CREATE TABLE retention_audit_test.mx_txn("
            "id TEXT PRIMARY KEY, committed_at TIMESTAMPTZ NOT NULL)"
        ),
        List[DbValue](),
        5000,
    )
    _ = db.query(
        String(
            "INSERT INTO retention_audit_test.mx_txn(id, committed_at) VALUES "
            "('old', now() - interval '8 days'), "
            "('young', now()), "
            "('seed:old', now() - interval '8 days')"
        ),
        List[DbValue](),
        5000,
    )
    t.check(
        "txn rows pruned in one schema",
        prune_txn_in_schema(db, String("retention_audit_test"), 7) == 1,
    )
    var txn_left = db.query(
        String("SELECT id FROM retention_audit_test.mx_txn ORDER BY id"),
        List[DbValue](),
        5000,
    )
    t.check("txn young row kept", len(txn_left.rows) == 2)
    t.check("txn seed row kept", txn_left.rows[0][0].text == "seed:old")
    _ = db.query(
        String("DROP SCHEMA retention_audit_test CASCADE"), List[DbValue](), 5000
    )

    # Billing rollup: one transaction, resolve-day bucket, attempts go with
    # their effects, and the totals conserve.
    _ = db.query(String("DELETE FROM mx_effects"), List[DbValue](), 5000)
    _ = db.query(String("DELETE FROM mx_effect_attempts"), List[DbValue](), 5000)
    _ = db.query(String("DELETE FROM mx_billing_daily"), List[DbValue](), 5000)
    _ = db.query(
        String(
            "INSERT INTO mx_effects(effect_id, actor, scope, generation, "
            "status, created_ms, updated_ms) VALUES "
            "('r1', 'r', '0', 1, 'done', 1000000001000, 1000000001000), "
            "('r2', 'r', '0', 1, 'done', 1000000001000, 1000086401000), "
            "('keep', 'r', '0', 1, 'intent', 1000000001000, 1000000001000)"
        ),
        List[DbValue](),
        5000,
    )
    _ = db.query(
        String(
            "INSERT INTO mx_effect_attempts(effect_id, attempt, started_ms, "
            "outcome, tokens_in, tokens_out) VALUES "
            "('r1', 1, 1000000001000, 'lost', 3, 5), "
            "('r1', 2, 1000000001000, 'won', 7, 11), "
            "('r2', 1, 1000000001000, 'won', 13, 17)"
        ),
        List[DbValue](),
        5000,
    )
    t.check(
        "rollup prunes resolved effects",
        rollup_and_prune_effects(db, 1000090000000, 10) == 2,
    )
    var lock_free = db.query(
        String("SELECT pg_try_advisory_lock(8417321)"),
        List[DbValue](),
        5000,
    )
    t.check(
        "rollup releases the pruner lock", lock_free.rows[0][0].text == "t"
    )
    _ = db.query(
        String("SELECT pg_advisory_unlock(8417321)"), List[DbValue](), 5000
    )
    var billing = db.query(
        String(
            "SELECT day, effects, attempts, tokens_in, tokens_out "
            "FROM mx_billing_daily ORDER BY day"
        ),
        List[DbValue](),
        5000,
    )
    t.check("rollup one day bucket", len(billing.rows) == 2)
    t.check("rollup conserves attempts", billing.rows[0][2].text == "2")
    t.check("rollup conserves tokens in", billing.rows[0][3].text == "10")
    t.check("rollup conserves tokens out", billing.rows[0][4].text == "16")
    t.check("rollup bucketed by resolve day", billing.rows[1][1].text == "1")
    var attempts_left = db.query(
        String("SELECT count(*) FROM mx_effect_attempts"),
        List[DbValue](),
        5000,
    )
    t.check(
        "attempts deleted with their effects", attempts_left.rows[0][0].text == "0"
    )
    var effects_left = db.query(
        String("SELECT effect_id FROM mx_effects"), List[DbValue](), 5000
    )
    t.check("intent effect kept by rollup", effects_left.rows[0][0].text == "keep")
    _ = db.query(String("DELETE FROM mx_effects"), List[DbValue](), 5000)
    _ = db.query(String("DELETE FROM mx_billing_daily"), List[DbValue](), 5000)
    # Prune invariant (reviewer): a resolved effect that still belongs to
    # a turn with a non-terminal inbox row is never pruned, however old -
    # replay of a stuck turn needs its journaled results. Once the turn is
    # terminal the same effect is pruned, so the guard is not "never prune".
    _ = db.query(String("DELETE FROM mx_inbox"), List[DbValue](), 5000)
    _ = db.query(
        String(
            "INSERT INTO mx_inbox(msg_id, peer_node, body, status, "
            "received_ms) VALUES "
            "('in:node-a:m1', 'node-a', 'x', 'processing', 1000000001000), "
            "('in:node-a:m2', 'node-a', 'x', 'processing', 1000000001000), "
            "('in%3Anode-a%3Am3', 'node-a', 'x', 'processing', "
            "1000000001000)"
        ),
        List[DbValue](),
        5000,
    )
    _ = db.query(
        String(
            "INSERT INTO mx_effects(effect_id, actor, scope, generation, "
            "status, created_ms, updated_ms) VALUES "
            "('node-a:svc:orderA:in%3Anode-a%3Am1:1', 'orderA', '0', 1, "
            "'done', 1000000001000, 1000000001000), "
            "('node-a:svc|orderA|in:node-a:m2|1', 'orderA', '0', 1, "
            "'expired', 1000000001000, 1000000001000), "
            "('node-a:svc|orderA|in:node-a:m3|1', 'orderA', '0', 1, "
            "'done', 1000000001000, 1000000001000)"
        ),
        List[DbValue](),
        5000,
    )
    t.check(
        "rollup keeps effects of non-terminal turns (ask + generic + "
        "decoded id forms)",
        rollup_and_prune_effects(db, 1000090000000, 10) == 0,
    )
    var protected = db.query(
        String("SELECT count(*) FROM mx_effects"), List[DbValue](), 5000
    )
    t.check("protected effects survive", protected.rows[0][0].text == "3")
    _ = db.query(
        String("UPDATE mx_inbox SET status = 'processed'"),
        List[DbValue](),
        5000,
    )
    t.check(
        "rollup prunes them once the turn is terminal",
        rollup_and_prune_effects(db, 1000090000000, 10) == 3,
    )
    _ = db.query(String("DELETE FROM mx_effects"), List[DbValue](), 5000)
    _ = db.query(String("DELETE FROM mx_billing_daily"), List[DbValue](), 5000)
    _ = db.query(String("DELETE FROM mx_inbox"), List[DbValue](), 5000)

    # Age-delete property tests (reviewer round 6/7): per table a young
    # row survives, an old row goes, a legacy-domain (uptime) row survives,
    # and an in-flight/unresolved row survives. Cutoff 1000090000000.
    _ = db.query(
        String(
            "INSERT INTO mx_inbox(msg_id, peer_node, body, status, "
            "received_ms) VALUES "
            "('old-ok', 'n', 'x', 'processed', 1000000001000), "
            "('young', 'n', 'x', 'processed', 1000095000000), "
            "('legacy', 'n', 'x', 'processed', 40557145), "
            "('stuck', 'n', 'x', 'processing', 1000000001000), "
            "('fresh', 'n', 'x', 'new', 1000000001000)"
        ),
        List[DbValue](),
        5000,
    )
    t.check(
        "processed-inbox prune: old goes, young/legacy/in-flight survive",
        prune_processed_inbox(db, 1000090000000, 10) == 1,
    )
    _ = db.query(
        String(
            "INSERT INTO mx_idem_keys(key, body_hash, created_ms) VALUES "
            "('k-old', 'h', 1000000001000), ('k-young', 'h', 1000095000000), "
            "('k-legacy', 'h', 40557145)"
        ),
        List[DbValue](),
        5000,
    )
    t.check(
        "idem prune: old goes, young/legacy survive",
        prune_idem_keys(db, 1000090000000, 10) == 1,
    )
    _ = db.query(
        String(
            "INSERT INTO mx_outbox(id, node, op, target, body, status, "
            "attempts, next_attempt_ms, dedupe_key, created_ms, updated_ms) "
            "VALUES "
            "('o-old', 'n', 'send', 't', 'b', 'sent', 0, 0, 'd-old', "
            "1000000001000, 1000000001000), "
            "('o-pend', 'n', 'send', 't', 'b', 'pending', 0, 0, 'd-pend', "
            "1000000001000, 1000000001000), "
            "('o-young', 'n', 'send', 't', 'b', 'sent', 0, 0, 'd-young', "
            "1000000001000, 1000095000000)"
        ),
        List[DbValue](),
        5000,
    )
    t.check(
        "sent-outbox prune: old sent goes, pending/young survive",
        prune_sent_outbox(db, 1000090000000, 10) == 1,
    )
    _ = db.query(
        String(
            "INSERT INTO mx_dead_letters(id, target, body, reason, "
            "failed_ms) VALUES "
            "('dl-old', 't', 'b', 'r', 1000000001000), "
            "('dl-young', 't', 'b', 'r', 1000095000000), "
            "('dl-legacy', 't', 'b', 'r', 40557145)"
        ),
        List[DbValue](),
        5000,
    )
    t.check(
        "dead-letter prune: old goes, young/legacy survive",
        prune_dead_letters(db, 1000090000000, 10) == 1,
    )
    _ = db.query(String("DELETE FROM mx_inbox"), List[DbValue](), 5000)
    _ = db.query(String("DELETE FROM mx_idem_keys"), List[DbValue](), 5000)
    _ = db.query(String("DELETE FROM mx_outbox"), List[DbValue](), 5000)
    _ = db.query(
        String("DELETE FROM mx_dead_letters"), List[DbValue](), 5000
    )

    # Blob sweep property tests: referenced (transcript content_ref and
    # effect-result text_ref) survives, unreferenced old goes, young
    # survives the grace, legacy-domain survives. Cutoff 1000090000000.
    _ = db.query(
        String(
            "INSERT INTO mx_blobs(hash, size, bytes, created_ms) VALUES "
            "('sha256:ref000', 1, decode('aa', 'hex'), 1000000001000), "
            "('sha256:dead00', 1, decode('bb', 'hex'), 1000000001000), "
            "('sha256:young0', 1, decode('cc', 'hex'), 1000095000000), "
            "('sha256:legacy', 1, decode('dd', 'hex'), 40557145) "
            "ON CONFLICT(hash) DO NOTHING"
        ),
        List[DbValue](),
        5000,
    )
    # A later section reuses conv 'c1'; clear stale rows so this
    # section is re-runnable in the same database.
    _ = db.query(
        String("DELETE FROM mx_transcript WHERE conv_id = 'c1'"),
        List[DbValue](),
        5000,
    )
    _ = db.query(
        String(
            "INSERT INTO mx_transcript(conv_id, seq, role, content_ref, "
            "content_hash, content_size, prev_hash, chain_hash, created_ms) "
            "VALUES "
            "('c1', 0, 'user', 'blob:sha256:ref000', 'h', 2, 'genesis', "
            "'ch0', 1000000001000) "
            "ON CONFLICT(conv_id, seq) DO NOTHING"
        ),
        List[DbValue](),
        5000,
    )
    _ = db.query(
        String(
            "INSERT INTO mx_effects(effect_id, actor, scope, generation, "
            "status, created_ms, updated_ms, result) VALUES "
            "('sweep:1', 'a', '0', 1, 'done', 1000000001000, "
            "1000000001000, '<text_ref><hash>sha256:dead00</hash></text_ref>')"
        ),
        List[DbValue](),
        5000,
    )
    var swept1 = prune_unreferenced_blobs(db, 1000090000000, 10)
    t.check(
        "blob sweep: referenced survive, young/legacy survive",
        swept1 == 0,
    )
    _ = db.query(
        String(
            "INSERT INTO mx_blobs(hash, size, bytes, created_ms) VALUES "
            "('sha256:orphan', 1, decode('ee', 'hex'), 1000000001000) "
            "ON CONFLICT(hash) DO NOTHING"
        ),
        List[DbValue](),
        5000,
    )
    t.check(
        "blob sweep deletes the unreferenced old blob only",
        prune_unreferenced_blobs(db, 1000090000000, 10) == 1,
    )
    _ = db.query(
        String("DELETE FROM mx_transcript WHERE conv_id = 'c1'"),
        List[DbValue](),
        5000,
    )
    _ = db.query(
        String("DELETE FROM mx_effects WHERE effect_id = 'sweep:1'"),
        List[DbValue](),
        5000,
    )
    var swept3 = prune_unreferenced_blobs(db, 1000090000000, 10)
    t.check(
        "blob sweep frees hashes once references are gone",
        swept3 == 2,
    )
    _ = db.query(String("DELETE FROM mx_blobs"), List[DbValue](), 5000)

    # Transcript export candidates + guarded delete: idle unpinned conv
    # is a candidate; retain-pinned and young convs are not; a delete
    # with a stale expected_last deletes nothing; the right one deletes
    # rows + conv.
    _ = conv_open(db, String("exp-old"), String("a"), String(), -1, 1000000001000)
    _ = conv_open(db, String("exp-pin"), String("a"), String(), -1, 1000000001000)
    _ = conv_open(db, String("exp-young"), String("a"), String(), -1, 1000095000000)
    _ = conv_set_retain(db, String("exp-pin"), True)
    _ = db.query(
        String(
            "INSERT INTO mx_transcript(conv_id, seq, role, content_text, "
            "content_hash, content_size, prev_hash, chain_hash, created_ms) "
            "VALUES "
            "('exp-old', 0, 'user', 'hello', 'h0', 5, 'genesis', 'ch0', "
            "1000000001000), "
            "('exp-old', 1, 'assistant', 'world', 'h1', 5, 'ch0', 'ch1', "
            "1000000002000), "
            "('exp-pin', 0, 'user', 'keepme', 'h2', 6, 'genesis', 'chp', "
            "1000000001000) "
            "ON CONFLICT(conv_id, seq) DO NOTHING"
        ),
        List[DbValue](),
        5000,
    )
    # A live instance snapshot referencing the conv makes it ineligible
    # (reviewer round 7 A1): deleting it would leave the actor pointing
    # into missing rows. Remove the snapshot and it is eligible again.
    _ = db.query(
        String(
            "INSERT INTO mx_instances(key, node, actor, snapshot, "
            "generation, updated_ms) VALUES "
            "('n:a', 'n', 'a', "
            "'<snapshot><data><conv_id>exp-old</conv_id></data>"
            "</snapshot>', 1, 1000000001000) "
            "ON CONFLICT(key) DO NOTHING"
        ),
        List[DbValue](),
        5000,
    )
    var cand_blocked = transcript_export_candidates(db, 1000090000000, 10)
    t.check(
        "export candidates: snapshot-referenced conv excluded",
        len(cand_blocked.rows) == 0,
    )
    t.check(
        "guarded delete refuses a snapshot-referenced conv",
        transcript_delete_exported(db, String("exp-old"), 1000000002000, 1)
        == 0,
    )
    _ = db.query(
        String("DELETE FROM mx_instances WHERE key = 'n:a'"),
        List[DbValue](),
        5000,
    )
    var cand = transcript_export_candidates(db, 1000090000000, 10)
    t.check(
        "export candidates: idle unpinned only (1 row)",
        len(cand.rows) == 1 and cand.rows[0][0].text == "exp-old",
    )
    t.check(
        "guarded delete refuses a stale expected_last",
        transcript_delete_exported(db, String("exp-old"), 999, 1) == 0,
    )
    t.check(
        "guarded delete removes the exported conv rows",
        transcript_delete_exported(db, String("exp-old"), 1000000002000, 1)
        == 2,
    )
    var exp_left = db.query(
        String(
            "SELECT count(*) FROM mx_transcript WHERE conv_id = 'exp-pin'"
        ),
        List[DbValue](),
        5000,
    )
    t.check("retain-pinned conv untouched", exp_left.rows[0][0].text == "1")
    _ = db.query(
        String("DELETE FROM mx_transcript WHERE conv_id = 'exp-pin'"),
        List[DbValue](),
        5000,
    )
    _ = db.query(
        String("DELETE FROM mx_conv WHERE conv_id IN ('exp-pin', 'exp-young')"),
        List[DbValue](),
        5000,
    )

    # A recorded journal completion is immutable: later bookkeeping may
    # fill intent/pending rows but never overwrite or regress a done row.
    _ = record_effect_result(
        db, String("fx:1"), String("actor"), String("0"), 1,
        String("done"), String("first"), 0, String(""), String(""), 0, 0, now,
    )
    var fx = load_effect(db, String("fx:1"))
    t.check("journal result stored", fx.rows[0][0].text == "done" and fx.rows[0][1].text == "first")
    _ = record_effect_result(
        db, String("fx:1"), String("actor"), String("0"), 1,
        String("fault"), String("second"), 0, String(""), String(""), 0, 0, now,
    )
    fx = load_effect(db, String("fx:1"))
    t.check(
        "journal completion never overwritten",
        fx.rows[0][0].text == "done" and fx.rows[0][1].text == "first",
    )
    record_effect(
        db, String("fx:1"), String("actor"), String("0"), 1,
        String("pending"), now,
    )
    fx = load_effect(db, String("fx:1"))
    t.check("pending bookkeeping does not regress done", fx.rows[0][0].text == "done")
    record_effect(
        db, String("fx:2"), String("actor"), String("0"), 1,
        String("pending"), now,
    )
    _ = record_effect_result(
        db, String("fx:2"), String("actor"), String("0"), 1,
        String("done"), String("filled"), 0, String(""), String(""), 0, 0, now,
    )
    var fx2 = load_effect(db, String("fx:2"))
    t.check(
        "pending row still completes",
        fx2.rows[0][0].text == "done" and fx2.rows[0][1].text == "filled",
    )

    # Transcript log + blobs (step 2 storage; reviewer draft
    # tmp_sqls/mx_step2_transcript_draft.md, verified 40/40 on PGlite).
    _ = db.query(String("DROP TABLE IF EXISTS mx_transcript"), List[DbValue](), 5000)
    _ = db.query(String("DROP TABLE IF EXISTS mx_conv"), List[DbValue](), 5000)
    _ = db.query(String("DROP TABLE IF EXISTS mx_blobs"), List[DbValue](), 5000)
    init_durable_schema(db)
    t.check(
        "conv_open inserts",
        conv_open(db, String("c1"), String("actor@0"), String(), -1, now),
    )
    t.check(
        "conv_open idempotent",
        not conv_open(db, String("c1"), String("actor@0"), String(), -1, now),
    )
    var st = transcript_append(
        db, String("c1"), 0, 0, String("user"), String(), String(),
        String("hello"), True, String(), String("fx:1"), 0, now,
    )
    t.check("append seq0 inserted", st == "inserted")
    st = transcript_append(
        db, String("c1"), 0, 0, String("user"), String(), String(),
        String("hello"), True, String(), String("fx:1"), 0, now,
    )
    t.check("append replay same", st == "same")
    st = transcript_append(
        db, String("c1"), 0, 0, String("user"), String(), String(),
        String("HELLO"), True, String(), String("fx:1"), 0, now,
    )
    t.check("append diverged", st == "diverged")
    st = transcript_append(
        db, String("c1"), 2, 0, String("user"), String(), String(),
        String("skip"), True, String(), String(), -1, now,
    )
    t.check("append gap", st == "gap")
    st = transcript_append(
        db, String("c1"), 1, 0, String("assistant"), String(), String(),
        String(), False, String("sha256:missing"), String("fx:1"), 0, now,
    )
    t.check("append missing_content", st == "missing_content")
    var bh = String(
        "sha256:9d75d071ba512516dccba91d6f1adbf305c24c773250f1c0a49180819141bc3a"
    )
    t.check(
        "blob_put inserted",
        blob_put(db, bh, String("deadbeef00ff"), now) == "inserted",
    )
    t.check(
        "blob_put exists",
        blob_put(db, bh, String("deadbeef00ff"), now) == "exists",
    )
    t.check(
        "blob_put bad_hash",
        blob_put(db, String("sha256:00"), String("deadbeef00ff"), now) == "bad_hash",
    )
    t.check(
        "blob_get roundtrip",
        transcript_blob_get(db, bh) == "deadbeef00ff",
    )
    t.check(
        "blob_get missing empty",
        transcript_blob_get(db, String("sha256:nope")) == String(),
    )
    st = transcript_append(
        db, String("c1"), 1, 0, String("assistant"), String(), String(),
        String(), False, bh, String("fx:1"), 0, now,
    )
    t.check("append blob ref inserted", st == "inserted")
    var head1 = transcript_chain_head(db, String("c1"), 1)
    t.check("chain_head present", head1.byte_length() == 71)
    var trows = transcript_read_range(db, String("c1"), 0, 1)
    t.check("read_range two rows", len(trows.rows) == 2)
    t.check("read_range seq0 text", trows.rows[0][5].text == "hello")
    t.check("read_range seq1 ref", trows.rows[1][6].text == bh)
    t.check("read_range chain matches head", trows.rows[1][11].text == head1)
    t.check(
        "chain_head missing empty",
        transcript_chain_head(db, String("c1"), 9) == String(),
    )
    # Representation independence: same bytes inline (c2) vs blob (c3).
    var hb = String(
        "sha256:57a256c65db5af18f8a04c7a42df26c3009dd01381fbaaaec7b432fc30d4c8d0"
    )
    _ = conv_open(db, String("c2"), String("actor@0"), String(), -1, now)
    _ = conv_open(db, String("c3"), String("actor@0"), String(), -1, now)
    _ = blob_put(db, hb, String("68656c6c6f2d626c6f62"), now)
    st = transcript_append(
        db, String("c2"), 0, 0, String("user"), String(), String(),
        String("hello-blob"), True, String(), String(), -1, now,
    )
    t.check("repr inline inserted", st == "inserted")
    st = transcript_append(
        db, String("c3"), 0, 0, String("user"), String(), String(),
        String(), False, hb, String(), -1, now,
    )
    t.check("repr blob inserted", st == "inserted")
    t.check(
        "representation independence",
        transcript_chain_head(db, String("c2"), 0)
        == transcript_chain_head(db, String("c3"), 0),
    )
    # UTF-8 byte sizing: "héllo" is 6 bytes, 5 chars.
    st = transcript_append(
        db, String("c2"), 1, 0, String("user"), String(), String(),
        String("héllo"), True, String(), String(), -1, now,
    )
    t.check("utf8 append inserted", st == "inserted")
    var urows = transcript_read_range(db, String("c2"), 1, 1)
    t.check("utf8 content_size bytes", urows.rows[0][8].text == "6")
    t.check(
        "utf8 content_hash",
        urows.rows[0][7].text
        == "sha256:3c48591d8d098a4538f5e013dfcf406e948eac4d3277b10bf614e295d6068179",
    )
    # CHECK constraints reject bad role and text+ref both set.
    var trejected = False
    try:
        _ = transcript_append(
            db, String("c2"), 2, 0, String("bogus"), String(), String(),
            String("x"), True, String(), String(), -1, now,
        )
    except:
        trejected = True
    t.check("bad role rejected", trejected)
    trejected = False
    try:
        _ = transcript_append(
            db, String("c2"), 2, 0, String("user"), String(), String(),
            String("x"), True, hb, String(), -1, now,
        )
    except:
        trejected = True
    t.check("text+ref rejected", trejected)

    # Cursor resync (P3): faulted turn strands its row (trigger m-fault,
    # cursor lost); next trigger probes foreign-ahead, appends marker once,
    # resumes after it; own crash-replay never markers.
    _ = conv_open(db, String("crs"), String("actor@0"), String(), -1, now)
    st = transcript_append(
        db, String("crs"), 0, 0, String("user"), String(), String(),
        String("stranded"), True, String(), String(), -1, now,
        String("m-fault"),
    )
    t.check("resync strand inserted", st == "inserted")
    var pr = transcript_resync_probe(db, String("crs"), 0, String("m-next"), String(MX_TRANSCRIPT_MARKER_TEXT))
    t.check(
        "probe foreign strand",
        pr.head_seq == 0 and pr.marker_seq == -1 and pr.foreign_ahead,
    )
    # Literal marker text on purpose: pins the fixture/workflow literal to the
    # probe's bound constant (single source: mxpersist TRANSCRIPT_MARKER_TEXT).
    st = transcript_append(
        db, String("crs"), 1, 0, String("system"), String(), String(),
        String("previous turn faulted; rows above were not committed"), True,
        String(), String(), -1, now, String("m-next"),
    )
    t.check("resync marker inserted", st == "inserted")
    pr = transcript_resync_probe(db, String("crs"), 0, String("m-next"), String(MX_TRANSCRIPT_MARKER_TEXT))
    t.check(
        "probe own marker found",
        pr.head_seq == 1 and pr.marker_seq == 1,
    )
    st = transcript_append(
        db, String("crs"), 2, 0, String("user"), String(), String(),
        String("u2"), True, String(), String(), -1, now, String("m-next"),
    )
    t.check("resync resume append inserted", st == "inserted")
    var rrows = transcript_read_range(db, String("crs"), 0, 2)
    t.check(
        "read_range trigger ids",
        len(rrows.rows) == 3
        and rrows.rows[0][12].text == "m-fault"
        and rrows.rows[1][12].text == "m-next"
        and rrows.rows[1][5].text == String(MX_TRANSCRIPT_MARKER_TEXT),
    )
    t.check(
        "chain intact through marker",
        transcript_chain_head(db, String("crs"), 2).byte_length() == 71,
    )
    _ = conv_open(db, String("cr2"), String("actor@0"), String(), -1, now)
    st = transcript_append(
        db, String("cr2"), 0, 0, String("user"), String(), String(),
        String("own"), True, String(), String(), -1, now, String("m-own"),
    )
    t.check("own-replay row inserted", st == "inserted")
    pr = transcript_resync_probe(db, String("cr2"), 0, String("m-own"), String(MX_TRANSCRIPT_MARKER_TEXT))
    t.check(
        "probe own rows not foreign",
        pr.head_seq == 0 and pr.marker_seq == -1 and not pr.foreign_ahead,
    )
    _ = conv_open(db, String("cr3"), String("actor@0"), String(), -1, now)
    pr = transcript_resync_probe(db, String("cr3"), 0, String("m-next"), String(MX_TRANSCRIPT_MARKER_TEXT))
    t.check(
        "probe empty conv",
        pr.head_seq == -1 and pr.marker_seq == -1 and not pr.foreign_ahead,
    )

    # Two-connection concurrency (step 2.8; closes the PGlite caveat):
    # claim CAS, completion race, append race, and the 4b advisory lock
    # under real READ COMMITTED with two independent pools.
    var db2 = make_db()
    _ = db.query(
        String("DELETE FROM mx_effect_attempts WHERE effect_id = 'fx:race'"),
        List[DbValue](),
        5000,
    )
    _ = db.query(
        String("DELETE FROM mx_effects WHERE effect_id = 'fx:race'"),
        List[DbValue](),
        5000,
    )
    _ = db.query(
        String("DELETE FROM mx_inbox WHERE msg_id = 'm-4b'"),
        List[DbValue](),
        5000,
    )
    _ = db.query(
        String("DELETE FROM mx_transcript WHERE conv_id = 'race1'"),
        List[DbValue](),
        5000,
    )
    _ = db.query(
        String("DELETE FROM mx_conv WHERE conv_id = 'race1'"),
        List[DbValue](),
        5000,
    )
    var ph = String("hash-race")
    _ = plant_effect_intent(
        db, String("fx:race"), String("a"), String("0"), 1, ph.copy(),
        String("repeatable"), String("inst-old"), 1, now,
    )
    var w1 = claim_effect_retry(
        db, String("fx:race"), 0, ph.copy(), String("instA"), 1, now
    )
    var w2 = claim_effect_retry(
        db2, String("fx:race"), 0, ph.copy(), String("instB"), 1, now
    )
    t.check(
        "claim race exactly one winner",
        (w1 == 1 and w2 == 0) or (w1 == 0 and w2 == 1),
    )
    var stale = claim_effect_retry(
        db2, String("fx:race"), 0, ph.copy(), String("instB"), 1, now
    )
    t.check("stale expected refused", stale == 0)
    var won_attempt = w1 if w1 > 0 else w2
    var won_first = record_effect_result(
        db, String("fx:race"), String("a"), String("0"), 1,
        String("done"), String("first"), won_attempt, String(""), String(""),
        0, 0, now,
    )
    var won_second = record_effect_result(
        db2, String("fx:race"), String("a"), String("0"), 1,
        String("done"), String("second"), won_attempt, String(""), String(""),
        0, 0, now,
    )
    t.check("completion race first wins", won_first and not won_second)
    # P2: synthesized timeout wins labelled 'timeout'; the real late
    # completion is recorded 'late' with usage kept; billing counts both.
    _ = db.query(
        String("DELETE FROM mx_effect_attempts WHERE effect_id = 'fx:timeout'"),
        List[DbValue](),
        5000,
    )
    _ = db.query(
        String("DELETE FROM mx_effects WHERE effect_id = 'fx:timeout'"),
        List[DbValue](),
        5000,
    )
    _ = plant_effect_intent(
        db, String("fx:timeout"), String("a"), String("0"), 1,
        String("hash-timeout"), String("repeatable"), String("instA"), 1, now,
    )
    var synth_won = record_effect_result(
        db, String("fx:timeout"), String("a"), String("0"), 1,
        String("fault"), String("synth"), 0, String(""), String(""),
        0, 0, now, String("timeout"),
    )
    var late_won = record_effect_result(
        db, String("fx:timeout"), String("a"), String("0"), 1,
        String("done"), String("real"), 0, String("groq"), String("m1"),
        11, 7, now, String("late"),
    )
    t.check("timeout synth wins race", synth_won)
    t.check("late completion does not win", not late_won)
    var attempts = load_effect_attempts(db, String("fx:timeout"))
    t.check("attempt labelled late", len(attempts) == 1 and attempts[0][5] == "late")
    t.check(
        "late usage kept",
        len(attempts) == 1 and attempts[0][6] == "groq" and attempts[0][8] == "11",
    )
    var bill_params = List[DbValue]()
    bill_params.append(DbValue(False, String("fx:timeout")))
    var bill = db.query(
        String(
            "SELECT timeouts, lates, won, tokens_in "
            "FROM mx_effect_billing WHERE effect_id = $1"
        ),
        bill_params,
        5000,
    )
    t.check(
        "billing counts late (timeout relabelled by late arrival)",
        len(bill.rows) == 1
        and bill.rows[0][0].text == "0"
        and bill.rows[0][1].text == "1"
        and bill.rows[0][2].text == "0"
        and bill.rows[0][3].text == "11",
    )
    _ = db.query(
        String("DELETE FROM mx_effect_attempts WHERE effect_id = 'fx:timeout2'"),
        List[DbValue](),
        5000,
    )
    _ = db.query(
        String("DELETE FROM mx_effects WHERE effect_id = 'fx:timeout2'"),
        List[DbValue](),
        5000,
    )
    _ = plant_effect_intent(
        db, String("fx:timeout2"), String("a"), String("0"), 1,
        String("hash-timeout2"), String("repeatable"), String("instA"), 1, now,
    )
    _ = record_effect_result(
        db, String("fx:timeout2"), String("a"), String("0"), 1,
        String("fault"), String("synth"), 0, String(""), String(""),
        0, 0, now, String("timeout"),
    )
    var bill2_params = List[DbValue]()
    bill2_params.append(DbValue(False, String("fx:timeout2")))
    var bill2 = db.query(
        String(
            "SELECT timeouts, lates, tokens_in "
            "FROM mx_effect_billing WHERE effect_id = $1"
        ),
        bill2_params,
        5000,
    )
    t.check(
        "billing counts bare timeout",
        len(bill2.rows) == 1
        and bill2.rows[0][0].text == "1"
        and bill2.rows[0][1].text == "0",
    )
    _ = conv_open(db, String("race1"), String("a@0"), String(), -1, now)
    _ = conv_open(db2, String("race1"), String("a@0"), String(), -1, now)
    var as1 = transcript_append(
        db, String("race1"), 0, 0, String("user"), String(), String(),
        String("same"), True, String(), String(), -1, now,
    )
    var as2 = transcript_append(
        db2, String("race1"), 0, 0, String("user"), String(), String(),
        String("same"), True, String(), String(), -1, now,
    )
    t.check("append race inserted+same", as1 == "inserted" and as2 == "same")
    var as3 = transcript_append(
        db2, String("race1"), 0, 0, String("user"), String(), String(),
        String("diff"), True, String(), String(), -1, now,
    )
    t.check("append race diverged", as3 == "diverged")
    # 4b: pool1 holds the receiver advisory lock; pool2's claim blocks
    # (surfaces as lock_timeout), then the live-owner predicate refuses,
    # then dead-owner takeover succeeds after lease expiry.
    _ = record_inbox_if_new(
        db, String("m-4b"), String("node-a"), String("<message/>"),
        String("c-4b"), now, String("sender@x"), String("actor@x"),
    )
    var lease_params = List[DbValue]()
    lease_params.append(DbValue(False, String(now + 60000)))
    lease_params.append(DbValue(False, String(now)))
    _ = db.query(
        String(
            "INSERT INTO mx_lease(instance, node, service, base_url, status, "
            "lease_until_ms, epoch, updated_ms) VALUES ('instA', 'n', 's', "
            "'u', 'live', $1, 1, $2) ON CONFLICT (instance) DO UPDATE "
            "SET lease_until_ms = $1, epoch = 1, updated_ms = $2"
        ),
        lease_params,
        5000,
    )
    t.check(
        "owner A claims inbox row",
        claim_inbox_msg(
            db, String("m-4b"), String("actor@x"), String("instA"), 1, now, False
        ),
    )
    _ = db.query(String("BEGIN"), List[DbValue](), 5000)
    _ = db.query(
        String("SELECT pg_advisory_xact_lock(hashtext('actor@x'))"),
        List[DbValue](),
        5000,
    )
    _ = db2.query(String("SET lock_timeout = '300ms'"), List[DbValue](), 5000)
    var blocked = False
    try:
        _ = claim_inbox_msg(
            db2, String("m-4b"), String("actor@x"), String("instB"), 1, now, False
        )
    except:
        blocked = True
    t.check("claim blocks on held advisory lock", blocked)
    _ = db.query(String("COMMIT"), List[DbValue](), 5000)
    _ = db2.query(String("SET lock_timeout = 0"), List[DbValue](), 5000)
    t.check(
        "live owner blocks takeover (4b)",
        not claim_inbox_msg(
            db2, String("m-4b"), String("actor@x"), String("instB"), 1, now, False
        ),
    )
    var expire_params = List[DbValue]()
    expire_params.append(DbValue(False, String(now - 1000)))
    _ = db.query(
        String("UPDATE mx_lease SET lease_until_ms = $1 WHERE instance = 'instA'"),
        expire_params,
        5000,
    )
    t.check(
        "dead owner takeover after expiry",
        claim_inbox_msg(
            db2, String("m-4b"), String("actor@x"), String("instB"), 1, now, False
        ),
    )
    # Outbox dead-owner predicate: a live owner's in_progress row is not
    # reclaimable by another instance; after lease expiry it is.
    var lease_params2 = List[DbValue]()
    lease_params2.append(DbValue(False, String(now + 60000)))
    lease_params2.append(DbValue(False, String(now)))
    _ = db.query(
        String(
            "INSERT INTO mx_lease(instance, node, service, base_url, status, "
            "lease_until_ms, epoch, updated_ms) VALUES ('instA', 'n', 's', "
            "'u', 'live', $1, 1, $2) ON CONFLICT (instance) DO UPDATE "
            "SET lease_until_ms = $1, epoch = 1, updated_ms = $2"
        ),
        lease_params2,
        5000,
    )
    _ = enqueue_outbox(
        db, String("ob:1"), String("node-ob"), String("send"), String("peer"),
        String("<m/>"), String("dedupe:ob1"), now,
    )
    var ob_a = claim_outbox(db, String("node-ob"), String("instA"), 1, now, String())
    var ob_a_ok = ob_a.__bool__()
    t.check("owner A claims outbox row", ob_a_ok)
    if ob_a_ok:
        var ob_row = ob_a.take()
        t.check("outbox claim returns the row", len(ob_row) > 0 and ob_row[0] == String("ob:1"))
    var ob_b = claim_outbox(db, String("node-ob"), String("instB"), 1, now, String())
    t.check("live owner blocks outbox takeover", not ob_b.__bool__())
    var expire_params2 = List[DbValue]()
    expire_params2.append(DbValue(False, String(now - 1000)))
    _ = db.query(
        String("UPDATE mx_lease SET lease_until_ms = $1 WHERE instance = 'instA'"),
        expire_params2,
        5000,
    )
    var ob_b2 = claim_outbox(db, String("node-ob"), String("instB"), 1, now, String())
    var ob_b2_ok = ob_b2.__bool__()
    t.check("dead owner outbox takeover after expiry", ob_b2_ok)
    if ob_b2_ok:
        var ob_row2 = ob_b2.take()
        t.check("takeover returns the same row", len(ob_row2) > 0 and ob_row2[0] == String("ob:1"))
    # Cursor walk: a second due row is reached with after_id = first row's
    # id, and the walk terminates (no re-selection of claimed rows).
    _ = enqueue_outbox(
        db, String("ob:2"), String("node-ob"), String("send"), String("peer"),
        String("<m2/>"), String("dedupe:ob2"), now,
    )
    var ob_c1 = claim_outbox(db, String("node-ob"), String("instB"), 1, now, String("ob:1"))
    var ob_c1_ok = ob_c1.__bool__()
    t.check("cursor claim reaches row behind claimed one", ob_c1_ok)
    if ob_c1_ok:
        var ob_crow = ob_c1.take()
        t.check("cursor claim returns second row", len(ob_crow) > 0 and ob_crow[0] == String("ob:2"))
    var ob_c2 = claim_outbox(db, String("node-ob"), String("instB"), 1, now, String("ob:2"))
    t.check("cursor walk terminates", not ob_c2.__bool__())

    # Pool reconnect: kill our own backend server-side. The dead slot
    # must redial (and drop its prepared statements) instead of
    # wedging every later query on this pool.
    try:
        _ = db.query(
            String("SELECT pg_terminate_backend(pg_backend_pid())"),
            List[DbValue](),
            5000,
        )
    except:
        pass
    var reconnected = False
    for _attempt in range(5):
        try:
            var probe = db.query(String("SELECT 1"), List[DbValue](), 5000)
            if len(probe.rows) == 1:
                reconnected = True
                break
        except:
            pass
    t.check("pool reconnects after backend kill", reconnected)
    var again = load_effect(db, String("fx:1"))
    t.check("queries work after reconnect", len(again.rows) == 1)

    print(String(t.passed) + " passed, " + String(t.failed) + " failed")
    if t.failed > 0:
        raise Error("durable_pg_test failed")
