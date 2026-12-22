from mxpersist.db_store import DBStore, DbResult, DbValue
from mxpersist.doc_store import TRANSCRIPT_MARKER_TEXT, ResyncResult

comptime MX_DURABLE_SCHEMA_VERSION = 1

# Cursor-resync marker row text (P3). Single source of truth lives in
# mxpersist (TRANSCRIPT_MARKER_TEXT); the probe binds it as a parameter so
# the SQL carries no literal. Fixtures append this literal.
comptime MX_TRANSCRIPT_MARKER_TEXT = TRANSCRIPT_MARKER_TEXT
comptime MX_DB_TIMEOUT_MS = 5000
# Epoch-domain floor: epoch ms has exceeded 1e12 since 2001; 1e11 ms
# of host uptime is ~3 years. Values below are pre-R4 monotonic stamps.
comptime LEGACY_TS_FLOOR_MS = 100000000000


def _txt(value: String) -> DbValue:
    return DbValue(False, value)


def _num(value: Int) -> DbValue:
    return DbValue(False, String(value))


def _params1(a: String) -> List[DbValue]:
    var out = List[DbValue]()
    out.append(_txt(a))
    return out^


def _params2(a: String, b: String) -> List[DbValue]:
    var out = List[DbValue]()
    out.append(_txt(a))
    out.append(_txt(b))
    return out^


def _value(result: DbResult, row: Int, column: Int) raises -> String:
    if row < 0 or row >= len(result.rows):
        raise Error("mxdb-pg: durable row missing")
    if column < 0 or column >= len(result.rows[row]):
        raise Error("mxdb-pg: durable column missing")
    var value = result.rows[row][column].copy()
    if value.is_null:
        raise Error("mxdb-pg: durable value missing")
    return value.text


def _number(value: String) raises -> Int:
    var parsed = Int(value)
    if parsed < 0:
        raise Error("mxdb-pg: durable counter out of range")
    return parsed


def durable_session_sql() -> List[String]:
    var out = List[String]()
    out.append(String("SET synchronous_commit = on"))
    out.append(
        String(
            "ALTER TABLE mx_conv ADD COLUMN IF NOT EXISTS retain "
            "BOOLEAN NOT NULL DEFAULT false"
        )
    )
    out.append(String("ALTER TABLE mx_inbox ADD COLUMN IF NOT EXISTS corr TEXT"))
    out.append(String("ALTER TABLE mx_inbox ADD COLUMN IF NOT EXISTS updated_ms BIGINT"))
    out.append(String("ALTER TABLE mx_inbox ADD COLUMN IF NOT EXISTS sender TEXT"))
    out.append(String("ALTER TABLE mx_inbox ADD COLUMN IF NOT EXISTS receiver TEXT"))
    out.append(String("ALTER TABLE mx_inbox ADD COLUMN IF NOT EXISTS seq BIGINT"))
    out.append(String("ALTER TABLE mx_outbox ADD COLUMN IF NOT EXISTS seq BIGINT"))
    out.append(String("ALTER TABLE mx_outbox ADD COLUMN IF NOT EXISTS owner TEXT"))
    out.append(String("ALTER TABLE mx_outbox ADD COLUMN IF NOT EXISTS owner_epoch BIGINT"))
    out.append(String("ALTER TABLE mx_effects ADD COLUMN IF NOT EXISTS result TEXT"))
    out.append(String("ALTER TABLE mx_effects ADD COLUMN IF NOT EXISTS updated_ms BIGINT"))
    out.append(String("ALTER TABLE mx_effects ADD COLUMN IF NOT EXISTS peer TEXT"))
    out.append(String("ALTER TABLE mx_effects ADD COLUMN IF NOT EXISTS deadline_ms BIGINT"))
    out.append(String("ALTER TABLE mx_effects ADD COLUMN IF NOT EXISTS payload_hash TEXT"))
    out.append(String("ALTER TABLE mx_effects ADD COLUMN IF NOT EXISTS attempt BIGINT NOT NULL DEFAULT 0"))
    out.append(String("ALTER TABLE mx_effects ADD COLUMN IF NOT EXISTS effect_class TEXT"))
    out.append(String("ALTER TABLE mx_effects ADD COLUMN IF NOT EXISTS claimed_by TEXT"))
    out.append(String("ALTER TABLE mx_effects ADD COLUMN IF NOT EXISTS claimed_epoch BIGINT"))
    out.append(String("ALTER TABLE mx_effects ADD COLUMN IF NOT EXISTS won_attempt INTEGER"))
    out.append(String("ALTER TABLE mx_instances ADD COLUMN IF NOT EXISTS state_version BIGINT NOT NULL DEFAULT 0"))
    out.append(String("ALTER TABLE mx_inbox ADD COLUMN IF NOT EXISTS kind TEXT"))
    out.append(String("ALTER TABLE mx_inbox ADD COLUMN IF NOT EXISTS in_reply_to TEXT"))
    out.append(String("ALTER TABLE mx_inbox ADD COLUMN IF NOT EXISTS owner TEXT"))
    out.append(String("ALTER TABLE mx_inbox ADD COLUMN IF NOT EXISTS owner_epoch BIGINT"))
    out.append(String("ALTER TABLE mx_inbox ADD COLUMN IF NOT EXISTS claimed_ms BIGINT"))
    out.append(
        String(
            "CREATE INDEX IF NOT EXISTS mx_effects_deadline_idx "
            "ON mx_effects(status, deadline_ms)"
        )
    )
    return out^


def durable_ddl() -> List[String]:
    var out = List[String]()
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
    )
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_node_ids (node TEXT PRIMARY KEY, next_id BIGINT NOT NULL)"
        )
    )
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_outbox ("
            "id TEXT PRIMARY KEY, node TEXT NOT NULL, op TEXT NOT NULL, "
            "target TEXT NOT NULL, body TEXT NOT NULL, status TEXT NOT NULL, "
            "attempts INTEGER NOT NULL, next_attempt_ms BIGINT NOT NULL, "
            "dedupe_key TEXT NOT NULL UNIQUE, created_ms BIGINT NOT NULL, "
            "updated_ms BIGINT NOT NULL)"
        )
    )
    out.append(
        String(
            "CREATE INDEX IF NOT EXISTS mx_outbox_ready_idx "
            "ON mx_outbox(status, next_attempt_ms, id)"
        )
    )
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_inbox ("
            "msg_id TEXT PRIMARY KEY, peer_node TEXT NOT NULL, body TEXT NOT NULL, "
            "status TEXT NOT NULL, corr TEXT, received_ms BIGINT NOT NULL, "
            "updated_ms BIGINT, sender TEXT, receiver TEXT, seq BIGINT, "
            "kind TEXT, in_reply_to TEXT)"
        )
    )
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_inbox_water ("
            "peer_node TEXT NOT NULL, sender TEXT NOT NULL, receiver TEXT NOT NULL, "
            "low_water BIGINT NOT NULL, updated_ms BIGINT NOT NULL, "
            "PRIMARY KEY(peer_node, sender, receiver))"
        )
    )
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_pair_seq ("
            "sender TEXT NOT NULL, receiver TEXT NOT NULL, next_seq BIGINT NOT NULL, "
            "updated_ms BIGINT NOT NULL, PRIMARY KEY(sender, receiver))"
        )
    )
    out.append(
        String(
            "CREATE INDEX IF NOT EXISTS mx_inbox_pair_seq_idx "
            "ON mx_inbox(peer_node, sender, receiver, seq)"
        )
    )
    out.append(String("DROP INDEX IF EXISTS mx_inbox_buffered_idx"))
    out.append(
        String(
            "CREATE INDEX IF NOT EXISTS mx_inbox_open_idx "
            "ON mx_inbox(sender, receiver) "
            "WHERE status IN ('buffered', 'processing')"
        )
    )
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_effects ("
            "effect_id TEXT PRIMARY KEY, actor TEXT NOT NULL, scope TEXT NOT NULL, "
            "generation INTEGER NOT NULL, status TEXT NOT NULL, result TEXT, "
            "peer TEXT, deadline_ms BIGINT, payload_hash TEXT, "
            "attempt BIGINT NOT NULL DEFAULT 0, effect_class TEXT, "
            "created_ms BIGINT NOT NULL, updated_ms BIGINT)"
        )
    )
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_instances ("
            "key TEXT PRIMARY KEY, node TEXT NOT NULL, actor TEXT NOT NULL, "
            "snapshot TEXT NOT NULL, generation INTEGER NOT NULL, updated_ms BIGINT NOT NULL, "
            "state_version BIGINT NOT NULL DEFAULT 0)"
        )
    )
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_replies ("
            "corr TEXT PRIMARY KEY, status INTEGER NOT NULL, body TEXT NOT NULL, "
            "created_ms BIGINT NOT NULL)"
        )
    )
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_billing_daily ("
            "day TEXT PRIMARY KEY, effects BIGINT NOT NULL DEFAULT 0, "
            "attempts BIGINT NOT NULL DEFAULT 0, "
            "tokens_in BIGINT NOT NULL DEFAULT 0, "
            "tokens_out BIGINT NOT NULL DEFAULT 0)"
        )
    )
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_idem_keys ("
            "key TEXT PRIMARY KEY, body_hash TEXT NOT NULL, "
            "created_ms BIGINT NOT NULL)"
        )
    )
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_dead_letters ("
            "id TEXT PRIMARY KEY, target TEXT NOT NULL, body TEXT NOT NULL, "
            "reason TEXT NOT NULL, failed_ms BIGINT NOT NULL)"
        )
    )
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_restart_counts ("
            "key TEXT PRIMARY KEY, count BIGINT NOT NULL, updated_ms BIGINT NOT NULL)"
        )
    )
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_effect_attempts ("
            "effect_id TEXT NOT NULL, attempt INTEGER NOT NULL, "
            "claimed_by TEXT, claimed_epoch BIGINT, started_ms BIGINT NOT NULL, "
            "ended_ms BIGINT, outcome TEXT NOT NULL, backend TEXT, model TEXT, "
            "tokens_in BIGINT, tokens_out BIGINT, "
            "PRIMARY KEY (effect_id, attempt))"
        )
    )
    out.append(
        String(
            "CREATE OR REPLACE VIEW mx_effect_billing AS "
            "SELECT effect_id, count(*) AS attempts, "
            "count(*) FILTER (WHERE outcome = 'won') AS won, "
            "count(*) FILTER (WHERE outcome = 'timeout') AS timeouts, "
            "count(*) FILTER (WHERE outcome = 'late') AS lates, "
            "coalesce(sum(tokens_in), 0) AS tokens_in, "
            "coalesce(sum(tokens_out), 0) AS tokens_out "
            "FROM mx_effect_attempts GROUP BY effect_id"
        )
    )
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_lease ("
            "instance TEXT PRIMARY KEY, node TEXT NOT NULL, service TEXT NOT NULL, "
            "base_url TEXT NOT NULL, status TEXT NOT NULL, "
            "lease_until_ms BIGINT NOT NULL, epoch BIGINT NOT NULL, "
            "updated_ms BIGINT NOT NULL)"
        )
    )
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_blobs ("
            "hash TEXT PRIMARY KEY, size BIGINT NOT NULL CHECK (size >= 0), "
            "bytes BYTEA NOT NULL, created_ms BIGINT NOT NULL, "
            "CHECK (octet_length(bytes) = size))"
        )
    )
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_conv ("
            "conv_id TEXT PRIMARY KEY, actor TEXT NOT NULL, parent_conv TEXT, "
            "fork_seq INTEGER, created_ms BIGINT NOT NULL, "
            "retain BOOLEAN NOT NULL DEFAULT false)"
        )
    )
    out.append(
        String(
            "CREATE TABLE IF NOT EXISTS mx_transcript ("
            "conv_id TEXT NOT NULL, seq INTEGER NOT NULL CHECK (seq >= 0), "
            "step INTEGER NOT NULL DEFAULT 0, "
            "role TEXT NOT NULL CHECK (role IN ('system','user','assistant','tool_call','tool_result')), "
            "tool_call_id TEXT, tool_name TEXT, content_text TEXT, content_ref TEXT, "
            "content_hash TEXT NOT NULL, content_size BIGINT NOT NULL, "
            "effect_id TEXT, attempt INTEGER, trigger_id TEXT, "
            "prev_hash TEXT NOT NULL, "
            "chain_hash TEXT NOT NULL, created_ms BIGINT NOT NULL, "
            "PRIMARY KEY (conv_id, seq), "
            "CHECK ((content_text IS NOT NULL) <> (content_ref IS NOT NULL)))"
        )
    )
    out.append(
        String(
            "CREATE INDEX IF NOT EXISTS mx_transcript_effect "
            "ON mx_transcript (effect_id) WHERE effect_id IS NOT NULL"
        )
    )
    # P3 additive migration for pre-existing tables (idempotent; runs on
    # every init_durable_schema, like the rest of the DDL list).
    out.append(
        String(
            "ALTER TABLE mx_transcript ADD COLUMN IF NOT EXISTS trigger_id TEXT"
        )
    )
    out.append(
        String(
            "CREATE INDEX IF NOT EXISTS mx_transcript_trigger "
            "ON mx_transcript (conv_id, trigger_id)"
        )
    )
    # Legacy-domain probes: each holds only pre-R4 rows (none in a
    # healthy DB), so they are nearly empty and the per-boot probe in
    # migrate_legacy_timestamps is O(1) on the large tables.
    out.append(
        String(
            "CREATE INDEX IF NOT EXISTS mx_transcript_legacy_ts "
            "ON mx_transcript(created_ms) WHERE created_ms < 100000000000"
        )
    )
    out.append(
        String(
            "CREATE INDEX IF NOT EXISTS mx_blobs_legacy_ts "
            "ON mx_blobs(created_ms) WHERE created_ms < 100000000000"
        )
    )
    out.append(
        String(
            "CREATE INDEX IF NOT EXISTS mx_conv_legacy_ts "
            "ON mx_conv(created_ms) WHERE created_ms < 100000000000"
        )
    )
    out.append(
        String(
            "CREATE INDEX IF NOT EXISTS mx_effects_legacy_created "
            "ON mx_effects(created_ms) WHERE created_ms < 100000000000"
        )
    )
    out.append(
        String(
            "CREATE INDEX IF NOT EXISTS mx_effects_legacy_updated "
            "ON mx_effects(updated_ms) WHERE updated_ms < 100000000000"
        )
    )
    return out^


def init_durable_schema[D: DBStore & Movable & Deinitable](mut store: D) raises:
    _ = store.query(String("BEGIN"), List[DbValue](), MX_DB_TIMEOUT_MS)
    try:
        var ddl = durable_ddl()
        for i in range(len(ddl)):
            _ = store.query(ddl[i], List[DbValue](), MX_DB_TIMEOUT_MS)
        for sql in durable_session_sql():
            _ = store.query(sql, List[DbValue](), MX_DB_TIMEOUT_MS)
        _ = store.query(
            String(
                "INSERT INTO mx_meta(key, value) VALUES ('schema_version', '"
                + String(MX_DURABLE_SCHEMA_VERSION)
                + "') ON CONFLICT(key) DO NOTHING"
            ),
            List[DbValue](),
            MX_DB_TIMEOUT_MS,
        )
        _ = store.query(String("COMMIT"), List[DbValue](), MX_DB_TIMEOUT_MS)
    except e:
        try:
            _ = store.query(String("ROLLBACK"), List[DbValue](), MX_DB_TIMEOUT_MS)
        except:
            pass
        raise e


def check_durable_schema[D: DBStore & Movable & Deinitable](mut store: D) raises:
    var result = store.query(
        String("SELECT value FROM mx_meta WHERE key = $1"),
        _params1(String("schema_version")),
        MX_DB_TIMEOUT_MS,
    )
    if len(result.rows) != 1:
        raise Error("mxdb-pg: durable schema not initialized")
    if _value(result, 0, 0) != String(MX_DURABLE_SCHEMA_VERSION):
        raise Error("mxdb-pg: unsupported durable schema version")


def legacy_ts_columns() -> List[String]:
    """Every persisted timestamp column (table.column) the legacy-domain
    migration repairs. The pg-real coverage test asserts this list
    against information_schema so a new *_ms column cannot be missed."""
    var out = List[String]()
    out.append(String("mx_outbox.next_attempt_ms"))
    out.append(String("mx_outbox.created_ms"))
    out.append(String("mx_outbox.updated_ms"))
    out.append(String("mx_inbox.received_ms"))
    out.append(String("mx_inbox.updated_ms"))
    out.append(String("mx_inbox.claimed_ms"))
    out.append(String("mx_inbox_water.updated_ms"))
    out.append(String("mx_pair_seq.updated_ms"))
    out.append(String("mx_effects.deadline_ms"))
    out.append(String("mx_effects.created_ms"))
    out.append(String("mx_effects.updated_ms"))
    out.append(String("mx_instances.updated_ms"))
    out.append(String("mx_replies.created_ms"))
    out.append(String("mx_idem_keys.created_ms"))
    out.append(String("mx_dead_letters.failed_ms"))
    out.append(String("mx_restart_counts.updated_ms"))
    out.append(String("mx_effect_attempts.started_ms"))
    out.append(String("mx_effect_attempts.ended_ms"))
    out.append(String("mx_lease.lease_until_ms"))
    out.append(String("mx_lease.updated_ms"))
    out.append(String("mx_blobs.created_ms"))
    out.append(String("mx_conv.created_ms"))
    out.append(String("mx_transcript.created_ms"))
    return out^


def migrate_legacy_timestamps[D: DBStore & Movable & Deinitable](
    mut store: D,
) raises:
    """Repair pre-R4 rows whose persisted *_ms values came from the host
    monotonic clock (uptime ms, ~1e7-1e8) instead of the DB epoch clock
    (~1e12). Without this, an epoch-domain prune cutoff (now - W)
    classifies every legacy row as ancient and deletes the whole
    idempotency window at once. Legacy rows are stamped fresh (DB now)
    and age out normally; outbox next_attempt_ms becomes due
    immediately, unfreezing retries whose monotonic deadlines never
    arrived.

    Runs on EVERY boot (no flag): a pre-fix host can write legacy rows
    after an earlier migration ran - rolling deploy, forgotten old
    process - and a flag would hide them from the next host. The
    `< LEGACY_TS_FLOOR_MS` probe is O(1) per column thanks to the
    partial legacy indexes on the large tables, and matches nothing in
    a healthy database. Prune also refuses to delete legacy-domain
    rows (age deletes carry the same floor), so even an un-migrated row
    survives until a boot repairs it. Not rolling-deploy compatible:
    drain old hosts first.

    Must run at boot before recovery and before the first prune."""
    var columns = legacy_ts_columns()
    for target in columns:
        var dot = target.find(String(".")).or_else(-1)
        var table = String(target[byte=0:dot])
        var column = String(target[byte=dot + 1 :])
        var probe = store.query(
            String("SELECT 1 FROM ")
            + table
            + String(" WHERE ")
            + column
            + String(" < ")
            + String(LEGACY_TS_FLOOR_MS)
            + String(" LIMIT 1"),
            List[DbValue](),
            MX_DB_TIMEOUT_MS,
        )
        if len(probe.rows) == 0:
            continue
        _ = store.query(
            String("UPDATE ")
            + table
            + String(" SET ")
            + column
            + String(
                " = (extract(epoch from clock_timestamp()) * 1000)::bigint"
                " WHERE "
            )
            + column
            + String(" < ")
            + String(LEGACY_TS_FLOOR_MS),
            List[DbValue](),
            MX_DB_TIMEOUT_MS,
        )


def reserve_durable_id[D: DBStore & Movable & Deinitable](mut store: D, node: String) raises -> String:
    _ = store.query(String("BEGIN"), List[DbValue](), MX_DB_TIMEOUT_MS)
    try:
        var row = store.query(
            String("SELECT next_id FROM mx_node_ids WHERE node = $1 FOR UPDATE"),
            _params1(node),
            MX_DB_TIMEOUT_MS,
        )
        if len(row.rows) == 0:
            _ = store.query(
                String(
                    "INSERT INTO mx_node_ids(node, next_id) VALUES ($1, $2) "
                    "ON CONFLICT(node) DO NOTHING"
                ),
                _params2(node, String("1")),
                MX_DB_TIMEOUT_MS,
            )
            row = store.query(
                String("SELECT next_id FROM mx_node_ids WHERE node = $1 FOR UPDATE"),
                _params1(node),
                MX_DB_TIMEOUT_MS,
            )
        var next = _number(_value(row, 0, 0))
        var result = node + String(":") + String(next)
        _ = store.query(
            String("UPDATE mx_node_ids SET next_id = $2 WHERE node = $1"),
            _params2(node, String(next + 1)),
            MX_DB_TIMEOUT_MS,
        )
        _ = store.query(String("COMMIT"), List[DbValue](), MX_DB_TIMEOUT_MS)
        return result^
    except e:
        try:
            _ = store.query(String("ROLLBACK"), List[DbValue](), MX_DB_TIMEOUT_MS)
        except:
            pass
        raise e


def enqueue_outbox[
    D: DBStore & Movable & Deinitable
](
    mut store: D,
    id: String,
    node: String,
    op: String,
    target: String,
    body: String,
    dedupe_key: String,
    now_ms: Int,
) raises -> Bool:
    """Insert one outbox row; returns True only when a new row was created."""
    var params = List[DbValue]()
    params.append(_txt(id))
    params.append(_txt(node))
    params.append(_txt(op))
    params.append(_txt(target))
    params.append(_txt(body))
    params.append(_txt(String("pending")))
    params.append(_num(0))
    params.append(_num(now_ms))
    params.append(_txt(dedupe_key))
    params.append(_num(now_ms))
    params.append(_num(now_ms))
    var result = store.query(
        String(
            "INSERT INTO mx_outbox("
            "id, node, op, target, body, status, attempts, next_attempt_ms, "
            "dedupe_key, created_ms, updated_ms) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) "
            "ON CONFLICT(dedupe_key) DO NOTHING RETURNING id"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    return len(result.rows) > 0


def allocate_pair_seq[
    D: DBStore & Movable & Deinitable
](
    mut store: D, sender: String, receiver: String, now_ms: Int
) raises -> Int:
    """Allocate the next per-(sender, receiver) sequence number.

    The caller owns the transaction and only calls this after the outbox
    insert actually created a row, so a duplicate insert burns no number.
    """
    var select_sql = String(
        "SELECT next_seq FROM mx_pair_seq WHERE sender = $1 AND receiver = $2 FOR UPDATE"
    )
    var row = store.query(select_sql, _params2(sender, receiver), MX_DB_TIMEOUT_MS)
    if len(row.rows) == 0:
        var insert = List[DbValue]()
        insert.append(_txt(sender))
        insert.append(_txt(receiver))
        insert.append(_num(1))
        insert.append(_num(now_ms))
        _ = store.query(
            String(
                "INSERT INTO mx_pair_seq(sender, receiver, next_seq, updated_ms) "
                "VALUES ($1, $2, $3, $4) ON CONFLICT(sender, receiver) DO NOTHING"
            ),
            insert,
            MX_DB_TIMEOUT_MS,
        )
        row = store.query(select_sql, _params2(sender, receiver), MX_DB_TIMEOUT_MS)
    var next = _number(_value(row, 0, 0))
    var update = List[DbValue]()
    update.append(_txt(sender))
    update.append(_txt(receiver))
    update.append(_num(next + 1))
    update.append(_num(now_ms))
    _ = store.query(
        String(
            "UPDATE mx_pair_seq SET next_seq = $3, updated_ms = $4 "
            "WHERE sender = $1 AND receiver = $2"
        ),
        update,
        MX_DB_TIMEOUT_MS,
    )
    return next


def set_outbox_seq[
    D: DBStore & Movable & Deinitable
](
    mut store: D, id: String, seq: Int, body: String, now_ms: Int
) raises:
    var params = List[DbValue]()
    params.append(_txt(id))
    params.append(_num(seq))
    params.append(_txt(body))
    params.append(_num(now_ms))
    _ = store.query(
        String(
            "UPDATE mx_outbox SET seq = $2, body = $3, updated_ms = $4 WHERE id = $1"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )


def claim_outbox[D: DBStore & Movable & Deinitable](
    mut store: D,
    node: String,
    owner: String,
    epoch: Int,
    now_ms: Int,
    after_id: String,
) raises -> Optional[List[String]]:
    """Claim the next due outbox row for `node` with id > after_id,
    stamping (owner, epoch).

    'pending' rows are claimable by anyone. 'in_progress' rows are
    reclaimable only when the recorded owner is NULL or dead (no live
    mx_lease row matches its instance+epoch at now_ms) — the same
    dead-owner rule claim_inbox_msg applies, so two live copies of a
    host cannot double-claim the same row. A caller with no lease
    identity (owner empty) stamps NULL and gets the legacy behavior.
    The after_id cursor lets a recovery pass walk every due row once:
    a just-claimed row is behind the cursor, never re-selected, so the
    pass drains instead of spinning on its own claims.
    """
    var claim = _claim_params(owner.copy(), epoch.copy())
    var params = List[DbValue]()
    params.append(_txt(node))
    params.append(_num(now_ms))
    params.append(_txt(after_id))
    _ = store.query(String("BEGIN"), List[DbValue](), MX_DB_TIMEOUT_MS)
    try:
        var result = store.query(
            String(
                "SELECT id, op, target, body, attempts FROM mx_outbox "
                "WHERE node = $1 AND id > $3 AND next_attempt_ms <= $2 AND ("
                "status = 'pending' OR (status = 'in_progress' AND ("
                "owner IS NULL OR NOT EXISTS (SELECT 1 FROM mx_lease l "
                "WHERE l.instance = mx_outbox.owner "
                "AND l.epoch = mx_outbox.owner_epoch "
                "AND l.lease_until_ms >= $2)))) "
                "ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED"
            ),
            params,
            MX_DB_TIMEOUT_MS,
        )
        if len(result.rows) == 0:
            _ = store.query(String("COMMIT"), List[DbValue](), MX_DB_TIMEOUT_MS)
            return Optional[List[String]]()
        var claimed_id = result.rows[0][0].text
        var update = List[DbValue]()
        update.append(_txt(String("in_progress")))
        update.append(_num(now_ms))
        update.append(claim[0].copy())
        update.append(claim[1].copy())
        update.append(_txt(claimed_id))
        _ = store.query(
            String(
                "UPDATE mx_outbox SET status = $1, updated_ms = $2, "
                "owner = $3, owner_epoch = $4 WHERE id = $5"
            ),
            update,
            MX_DB_TIMEOUT_MS,
        )
        var row = List[String]()
        for i in range(len(result.rows[0])):
            row.append(result.rows[0][i].text)
        _ = store.query(String("COMMIT"), List[DbValue](), MX_DB_TIMEOUT_MS)
        return Optional[List[String]](row^)
    except e:
        try:
            _ = store.query(String("ROLLBACK"), List[DbValue](), MX_DB_TIMEOUT_MS)
        except:
            pass
        raise e


def mark_outbox_sent[D: DBStore & Movable & Deinitable](
    mut store: D, id: String, now_ms: Int
) raises:
    var params = List[DbValue]()
    params.append(_txt(String("sent")))
    params.append(_num(now_ms))
    params.append(_txt(id))
    _ = store.query(
        String("UPDATE mx_outbox SET status = $1, updated_ms = $2 WHERE id = $3"),
        params,
        MX_DB_TIMEOUT_MS,
    )


def mark_outbox_failed[
    D: DBStore & Movable & Deinitable
](
    mut store: D, id: String, attempts: Int, next_attempt_ms: Int, now_ms: Int
) raises:
    var params = List[DbValue]()
    params.append(_txt(String("pending")))
    params.append(_num(attempts))
    params.append(_num(next_attempt_ms))
    params.append(_num(now_ms))
    params.append(_txt(id))
    _ = store.query(
        String(
            "UPDATE mx_outbox SET status = $1, attempts = $2, "
            "next_attempt_ms = $3, updated_ms = $4 WHERE id = $5"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )


def record_dead_letter[D: DBStore & Movable & Deinitable](
    mut store: D, id: String, target: String, body: String, reason: String, now_ms: Int
) raises:
    """Keep one undeliverable message with the reason that rejected it."""
    var params = List[DbValue]()
    params.append(_txt(id))
    params.append(_txt(target))
    params.append(_txt(body))
    params.append(_txt(reason))
    params.append(_num(now_ms))
    _ = store.query(
        String(
            "INSERT INTO mx_dead_letters(id, target, body, reason, failed_ms) "
            "VALUES ($1, $2, $3, $4, $5) ON CONFLICT(id) DO NOTHING"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )


def dead_letter_outbox[D: DBStore & Movable & Deinitable](
    mut store: D, id: String, target: String, body: String, reason: String, now_ms: Int
) raises:
    record_dead_letter(store, id, target, body, reason, now_ms)
    var update = List[DbValue]()
    update.append(_txt(String("dead")))
    update.append(_num(now_ms))
    update.append(_txt(id))
    _ = store.query(
        String("UPDATE mx_outbox SET status = $1, updated_ms = $2 WHERE id = $3"),
        update,
        MX_DB_TIMEOUT_MS,
    )


def count_dead_letters[D: DBStore & Movable & Deinitable](
    mut store: D
) raises -> Int:
    var result = store.query(
        String("SELECT COUNT(*) FROM mx_dead_letters"),
        List[DbValue](),
        MX_DB_TIMEOUT_MS,
    )
    return _number(_value(result, 0, 0))


def list_dead_letters[D: DBStore & Movable & Deinitable](
    mut store: D, limit: Int, offset: Int
) raises -> DbResult:
    """Newest first: ``id, target, reason, failed_ms, body``."""
    if limit < 1 or limit > 1000:
        raise Error("mxdb-pg: dead-letter limit out of range")
    if offset < 0:
        raise Error("mxdb-pg: dead-letter offset out of range")
    var params = List[DbValue]()
    params.append(_num(limit))
    params.append(_num(offset))
    return store.query(
        String(
            "SELECT id, target, reason, failed_ms, body FROM mx_dead_letters "
            "ORDER BY failed_ms DESC, id LIMIT $1 OFFSET $2"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )


def record_inbox_if_new[D: DBStore & Movable & Deinitable](
    mut store: D,
    msg_id: String,
    peer_node: String,
    body: String,
    corr: String,
    now_ms: Int,
    sender: String = "",
    receiver: String = "",
    seq: Int = 0,
    kind: String = "",
    in_reply_to: String = "",
) raises -> Bool:
    var params = List[DbValue]()
    params.append(_txt(msg_id))
    params.append(_txt(peer_node))
    params.append(_txt(body))
    params.append(_txt(String("new")))
    params.append(_txt(corr))
    params.append(_num(now_ms))
    params.append(_num(now_ms))
    params.append(_txt(sender))
    params.append(_txt(receiver))
    params.append(_num(seq))
    params.append(DbValue(kind.byte_length() == 0, kind))
    params.append(DbValue(in_reply_to.byte_length() == 0, in_reply_to))
    var result = store.query(
        String(
            "INSERT INTO mx_inbox("
            "msg_id, peer_node, body, status, corr, received_ms, updated_ms, "
            "sender, receiver, seq, kind, in_reply_to) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) "
            "ON CONFLICT(msg_id) DO NOTHING RETURNING msg_id"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    return len(result.rows) > 0


def inbox_priors(target: String) -> List[String]:
    """Allowed-prior table (data, not if/else): which statuses may move to
    `target`. Terminal states have no outgoing edge; `processing` is only
    entered via claim_inbox_msg (plus dead-owner reclaim there)."""
    var out = List[String]()
    match target:
        case "processing":
            out.append(String("new"))
        case "processed":
            out.append(String("processing"))
        case "failed":
            out.append(String("processing"))
        case "dead":
            out.append(String("new"))
            out.append(String("buffered"))
            out.append(String("processing"))
        case "buffered":
            out.append(String("new"))
        case "new":
            out.append(String("buffered"))
            out.append(String("processing"))
        case "tombstone":
            out.append(String("new"))
        case "expired":
            out.append(String("processing"))
        case _:
            pass
    return out^


def mark_inbox_status[D: DBStore & Movable & Deinitable](
    mut store: D,
    msg_id: String,
    target: String,
    owner: String,
    epoch: Int,
    now_ms: Int,
) raises -> Bool:
    """Conditional mark: only from a table-allowed prior status, and only
    by the owning (instance, epoch) — NULL owner matches lease-less rows.
    Returns True iff exactly the claim holder's mark landed."""
    var priors = inbox_priors(target.copy())
    if len(priors) == 0:
        return False
    var claim = _claim_params(owner.copy(), epoch.copy())
    var params = List[DbValue]()
    params.append(_txt(target))
    params.append(_txt(msg_id))
    params.append(_num(now_ms))
    params.append(claim[0].copy())
    params.append(claim[1].copy())
    var in_list = String()
    for i in range(len(priors)):
        params.append(_txt(priors[i].copy()))
        if i > 0:
            in_list += String(", ")
        in_list += String("$") + String(6 + i)
    var marked = store.query(
        String(
            "UPDATE mx_inbox SET status = $1, updated_ms = $3 "
            "WHERE msg_id = $2 AND status IN ("
        )
        + in_list.copy()
        + String(
            ") AND (owner IS NULL OR (owner = $4 AND owner_epoch = $5)) "
            "RETURNING msg_id"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    return len(marked.rows) > 0


def claim_inbox_msg[D: DBStore & Movable & Deinitable](
    mut store: D,
    msg_id: String,
    receiver: String,
    owner: String,
    epoch: Int,
    now_ms: Int,
    allow_buffered: Bool,
) raises -> Bool:
    """Claim a row for driving: status -> 'processing' under (owner, epoch).

    Claimable from 'new' (or 'buffered' when allow_buffered, the drain
    frontier) and from 'processing' when the previous owner is dead (no
    live lease row matches its instance+epoch at now_ms; NULL owner always
    claimable). With an owner set, per-actor serialization (4b) refuses
    while another LIVE owner holds a processing row for the same receiver,
    serialized cross-process by an advisory xact lock on the receiver.
    """
    var claim = _claim_params(owner.copy(), epoch.copy())
    var params = List[DbValue]()
    params.append(_txt(msg_id))
    params.append(claim[0].copy())
    params.append(claim[1].copy())
    params.append(_num(now_ms))
    params.append(_txt(receiver))
    var buffered_clause = String(" OR i.status = 'buffered'") if allow_buffered else String()
    var four_b = String()
    if owner.byte_length() > 0:
        four_b = String(
            " AND NOT EXISTS (SELECT 1 FROM mx_inbox o "
            "WHERE o.receiver = i.receiver AND o.status = 'processing' "
            "AND o.msg_id <> i.msg_id "
            "AND NOT (o.owner = $2 AND o.owner_epoch = $3) "
            "AND EXISTS (SELECT 1 FROM mx_lease l2 "
            "WHERE l2.instance = o.owner AND l2.epoch = o.owner_epoch "
            "AND l2.lease_until_ms >= $4))"
        )
    _ = store.query(String("BEGIN"), List[DbValue](), MX_DB_TIMEOUT_MS)
    try:
        _ = store.query(
            String("SELECT pg_advisory_xact_lock(hashtext($1))"),
            _params1(receiver.copy()),
            MX_DB_TIMEOUT_MS,
        )
        var claimed = store.query(
            String(
                "UPDATE mx_inbox i SET status = 'processing', owner = $2, "
                "owner_epoch = $3, claimed_ms = $4, updated_ms = $4 "
                "WHERE i.msg_id = $1 AND i.receiver = $5 AND (i.status = 'new'"
            )
            + buffered_clause.copy()
            + String(
                " OR (i.status = 'processing' AND (i.owner IS NULL "
                "OR NOT EXISTS (SELECT 1 FROM mx_lease l "
                "WHERE l.instance = i.owner AND l.epoch = i.owner_epoch "
                "AND l.lease_until_ms >= $4))))"
            )
            + four_b.copy()
            + String(" RETURNING i.msg_id"),
            params,
            MX_DB_TIMEOUT_MS,
        )
        _ = store.query(String("COMMIT"), List[DbValue](), MX_DB_TIMEOUT_MS)
        return len(claimed.rows) > 0
    except e:
        try:
            _ = store.query(
                String("ROLLBACK"), List[DbValue](), MX_DB_TIMEOUT_MS
            )
        except:
            pass
        raise e


def release_inbox_msg[D: DBStore & Movable & Deinitable](
    mut store: D, msg_id: String, owner: String, epoch: Int, now_ms: Int
) raises -> Bool:
    """Owner-only release: processing -> new, owner cleared."""
    var claim = _claim_params(owner.copy(), epoch.copy())
    var params = List[DbValue]()
    params.append(_txt(msg_id))
    params.append(claim[0].copy())
    params.append(claim[1].copy())
    params.append(_num(now_ms))
    var released = store.query(
        String(
            "UPDATE mx_inbox SET status = 'new', owner = NULL, "
            "owner_epoch = NULL, claimed_ms = NULL, updated_ms = $4 "
            "WHERE msg_id = $1 AND status = 'processing' "
            "AND (owner IS NULL OR (owner = $2 AND owner_epoch = $3)) "
            "RETURNING msg_id"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    return len(released.rows) > 0


def release_own_inbox[D: DBStore & Movable & Deinitable](
    mut store: D, owner: String, epoch: Int, now_ms: Int
) raises -> Int:
    """Release every processing row owned by (owner, epoch) back to new.
    Used by in-place recovery sweeps: release, then claim."""
    if owner.byte_length() == 0:
        return 0
    var params = List[DbValue]()
    params.append(_txt(owner))
    params.append(_num(epoch))
    params.append(_num(now_ms))
    var released = store.query(
        String(
            "UPDATE mx_inbox SET status = 'new', owner = NULL, "
            "owner_epoch = NULL, claimed_ms = NULL, updated_ms = $3 "
            "WHERE status = 'processing' AND owner = $1 AND owner_epoch = $2 "
            "RETURNING msg_id"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    return len(released.rows)


def load_inbox_corr[D: DBStore & Movable & Deinitable](
    mut store: D, msg_id: String
) raises -> Optional[String]:
    var result = store.query(
        String("SELECT corr FROM mx_inbox WHERE msg_id = $1"),
        _params1(msg_id),
        MX_DB_TIMEOUT_MS,
    )
    if len(result.rows) == 0 or len(result.rows[0]) == 0 or result.rows[0][0].is_null:
        return Optional[String]()
    return Optional[String](result.rows[0][0].text)


def load_inbox_row[D: DBStore & Movable & Deinitable](
    mut store: D, msg_id: String
) raises -> Optional[List[String]]:
    """One inbox row: status, peer_node, sender, receiver, body, corr, kind, in_reply_to."""
    var result = store.query(
        String(
            "SELECT status, peer_node, sender, receiver, body, corr, kind, in_reply_to "
            "FROM mx_inbox WHERE msg_id = $1"
        ),
        _params1(msg_id),
        MX_DB_TIMEOUT_MS,
    )
    if len(result.rows) == 0:
        return Optional[List[String]]()
    var out = List[String]()
    for i in range(len(result.rows[0])):
        if result.rows[0][i].is_null:
            out.append(String())
        else:
            out.append(result.rows[0][i].text.copy())
    return Optional[List[String]](out^)


def load_inbox_by_seq[D: DBStore & Movable & Deinitable](
    mut store: D, peer_node: String, sender: String, receiver: String, seq: Int
) raises -> Optional[List[String]]:
    """Oldest inbox row at exactly `seq` for one (peer, sender, receiver)."""
    var params = List[DbValue]()
    params.append(_txt(peer_node))
    params.append(_txt(sender))
    params.append(_txt(receiver))
    params.append(_num(seq))
    var result = store.query(
        String(
            "SELECT msg_id, body, corr, status, owner, owner_epoch "
            "FROM mx_inbox "
            "WHERE peer_node = $1 AND sender = $2 AND receiver = $3 AND seq = $4 "
            "ORDER BY msg_id LIMIT 1"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    if len(result.rows) == 0:
        return Optional[List[String]]()
    var out = List[String]()
    for i in range(len(result.rows[0])):
        if result.rows[0][i].is_null:
            out.append(String())
        else:
            out.append(result.rows[0][i].text.copy())
    return Optional[List[String]](out^)


def load_inbox_water[D: DBStore & Movable & Deinitable](
    mut store: D, peer_node: String, sender: String, receiver: String
) raises -> Int:
    var params = List[DbValue]()
    params.append(_txt(peer_node))
    params.append(_txt(sender))
    params.append(_txt(receiver))
    var result = store.query(
        String(
            "SELECT low_water FROM mx_inbox_water "
            "WHERE peer_node = $1 AND sender = $2 AND receiver = $3"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    if len(result.rows) == 0:
        return 0
    return _number(_value(result, 0, 0))


def advance_inbox_water[D: DBStore & Movable & Deinitable](
    mut store: D, peer_node: String, sender: String, receiver: String, now_ms: Int
) raises -> Int:
    """Advance the contiguous low-water mark over terminal inbox rows.

    Gaps and non-terminal rows stop the mark; retention-based gap filling and
    tombstones are not implemented yet.
    """
    _ = store.query(String("BEGIN"), List[DbValue](), MX_DB_TIMEOUT_MS)
    try:
        var key = List[DbValue]()
        key.append(_txt(peer_node))
        key.append(_txt(sender))
        key.append(_txt(receiver))
        var row = store.query(
            String(
                "SELECT low_water FROM mx_inbox_water "
                "WHERE peer_node = $1 AND sender = $2 AND receiver = $3 FOR UPDATE"
            ),
            key.copy(),
            MX_DB_TIMEOUT_MS,
        )
        if len(row.rows) == 0:
            var insert = List[DbValue]()
            insert.append(_txt(peer_node))
            insert.append(_txt(sender))
            insert.append(_txt(receiver))
            insert.append(_num(0))
            insert.append(_num(now_ms))
            _ = store.query(
                String(
                    "INSERT INTO mx_inbox_water("
                    "peer_node, sender, receiver, low_water, updated_ms) "
                    "VALUES ($1, $2, $3, $4, $5) "
                    "ON CONFLICT(peer_node, sender, receiver) DO NOTHING"
                ),
                insert,
                MX_DB_TIMEOUT_MS,
            )
            row = store.query(
                String(
                    "SELECT low_water FROM mx_inbox_water "
                    "WHERE peer_node = $1 AND sender = $2 AND receiver = $3 FOR UPDATE"
                ),
                key.copy(),
                MX_DB_TIMEOUT_MS,
            )
        var low = _number(_value(row, 0, 0))
        while True:
            var probe_params = List[DbValue]()
            probe_params.append(_txt(peer_node))
            probe_params.append(_txt(sender))
            probe_params.append(_txt(receiver))
            probe_params.append(_num(low + 1))
            var probe = store.query(
                String(
                    "SELECT status FROM mx_inbox WHERE peer_node = $1 "
                    "AND sender = $2 AND receiver = $3 AND seq = $4"
                ),
                probe_params,
                MX_DB_TIMEOUT_MS,
            )
            if len(probe.rows) == 0:
                break
            var status = _value(probe, 0, 0)
            if (
                status != String("processed")
                and status != String("failed")
                and status != String("dead")
                and status != String("tombstone")
                and status != String("expired")
            ):
                break
            low += 1
        var update = List[DbValue]()
        update.append(_txt(peer_node))
        update.append(_txt(sender))
        update.append(_txt(receiver))
        update.append(_num(low))
        update.append(_num(now_ms))
        _ = store.query(
            String(
                "UPDATE mx_inbox_water SET low_water = $4, updated_ms = $5 "
                "WHERE peer_node = $1 AND sender = $2 AND receiver = $3"
            ),
            update,
            MX_DB_TIMEOUT_MS,
        )
        _ = store.query(String("COMMIT"), List[DbValue](), MX_DB_TIMEOUT_MS)
        return low
    except e:
        try:
            _ = store.query(String("ROLLBACK"), List[DbValue](), MX_DB_TIMEOUT_MS)
        except:
            pass
        raise e


def _body_attr(body: String, name: String) -> String:
    """One space-prefixed XML attribute value from a serialized envelope.

    The leading space keeps `to="` from matching inside `in-reply-to="`.
    Actor names are ASCII, so codepoint/byte indexing agrees here.
    """
    var parts = body.split(String(" ") + name + String("=\""))
    if len(parts) < 2:
        return String()
    var fields = parts[1].split(String("\""))
    if len(fields) == 0:
        return String()
    return String(fields[0])


def fill_inbox_gap[
    D: DBStore & Movable & Deinitable
](
    mut store: D,
    peer_node: String,
    sender: String,
    receiver: String,
    now_ms: Int,
    retention_ms: Int,
    grace_ms: Int = 0,
) raises -> Int:
    """Advance the low-water mark over a missing seq range.

    Two triggers:

    - Retention: the oldest later inbox row is older than `retention_ms`.
      Redelivery of the missing message can no longer happen, so waiting
      would wedge the pair forever.
    - Evidence (only when `grace_ms > 0`): the sender's durable pair
      counter proves it allocated past the gap (`mx_pair_seq`), and either
      every missing seq has a dead outbox row for this pair (immediate),
      or the oldest later row is older than the grace window - the
      sender's maximum retry span, after which a still-pending row is
      declared lost. A late delivery after a fill lands at or below the
      mark and is deduped by the receiver's low-water check, so the
      stream stays consistent and the sender's ASK compensates on timeout.
      With the default `grace_ms = 0` the evidence path is disabled and
      behavior is retention-only.

    Returns the resulting mark (unchanged when the frontier exists, there
    is no later row, the gap is still young, or no evidence is available -
    e.g. split databases without a shared `mx_pair_seq`).
    """
    _ = store.query(String("BEGIN"), List[DbValue](), MX_DB_TIMEOUT_MS)
    try:
        var key = List[DbValue]()
        key.append(_txt(peer_node))
        key.append(_txt(sender))
        key.append(_txt(receiver))
        var row = store.query(
            String(
                "SELECT low_water FROM mx_inbox_water "
                "WHERE peer_node = $1 AND sender = $2 AND receiver = $3 FOR UPDATE"
            ),
            key.copy(),
            MX_DB_TIMEOUT_MS,
        )
        if len(row.rows) == 0:
            var insert = List[DbValue]()
            insert.append(_txt(peer_node))
            insert.append(_txt(sender))
            insert.append(_txt(receiver))
            insert.append(_num(0))
            insert.append(_num(now_ms))
            _ = store.query(
                String(
                    "INSERT INTO mx_inbox_water("
                    "peer_node, sender, receiver, low_water, updated_ms) "
                    "VALUES ($1, $2, $3, $4, $5) "
                    "ON CONFLICT(peer_node, sender, receiver) DO NOTHING"
                ),
                insert,
                MX_DB_TIMEOUT_MS,
            )
            row = store.query(
                String(
                    "SELECT low_water FROM mx_inbox_water "
                    "WHERE peer_node = $1 AND sender = $2 AND receiver = $3 FOR UPDATE"
                ),
                key.copy(),
                MX_DB_TIMEOUT_MS,
            )
        var low = _number(_value(row, 0, 0))
        var probe_params = List[DbValue]()
        probe_params.append(_txt(peer_node))
        probe_params.append(_txt(sender))
        probe_params.append(_txt(receiver))
        probe_params.append(_num(low))
        var probe = store.query(
            String(
                "SELECT seq, received_ms FROM mx_inbox WHERE peer_node = $1 "
                "AND sender = $2 AND receiver = $3 AND seq > $4 "
                "ORDER BY seq LIMIT 1"
            ),
            probe_params,
            MX_DB_TIMEOUT_MS,
        )
        if len(probe.rows) > 0:
            var next_seq = _number(_value(probe, 0, 0))
            var received_ms = _number(_value(probe, 0, 1))
            if next_seq > low + 1:
                var fill_to = next_seq - 1
                var do_fill = False
                if grace_ms > 0:
                    var pair_row = store.query(
                        String(
                            "SELECT next_seq FROM mx_pair_seq "
                            "WHERE sender = $1 AND receiver = $2"
                        ),
                        _params2(sender.copy(), receiver.copy()),
                        MX_DB_TIMEOUT_MS,
                    )
                    var allocated_through = -1
                    if len(pair_row.rows) == 1 and len(pair_row.rows[0]) == 1:
                        if not pair_row.rows[0][0].is_null:
                            allocated_through = (
                                _number(pair_row.rows[0][0].text) - 1
                            )
                    if allocated_through >= 0:
                        if allocated_through < fill_to:
                            fill_to = allocated_through
                        if fill_to > low:
                            var dead_params = List[DbValue]()
                            dead_params.append(_num(low))
                            dead_params.append(_num(fill_to))
                            var dead_rows = store.query(
                                String(
                                    "SELECT seq, status, body FROM mx_outbox "
                                    "WHERE seq > $1 AND seq <= $2"
                                ),
                                dead_params,
                                MX_DB_TIMEOUT_MS,
                            )
                            var dead_all = True
                            for missing in range(low + 1, fill_to + 1):
                                var found_dead = False
                                for r in range(len(dead_rows.rows)):
                                    if len(dead_rows.rows[r]) < 3:
                                        continue
                                    if dead_rows.rows[r][1].text != String("dead"):
                                        continue
                                    if _number(dead_rows.rows[r][0].text) != missing:
                                        continue
                                    if _body_attr(
                                        dead_rows.rows[r][2].text.copy(),
                                        String("from"),
                                    ) == sender and _body_attr(
                                        dead_rows.rows[r][2].text.copy(),
                                        String("to"),
                                    ) == receiver:
                                        found_dead = True
                                        break
                                if not found_dead:
                                    dead_all = False
                                    break
                            if dead_all:
                                do_fill = True
                            elif received_ms + grace_ms <= now_ms:
                                do_fill = True
                if received_ms + retention_ms <= now_ms:
                    do_fill = True
                if do_fill and fill_to > low:
                    var update = List[DbValue]()
                    update.append(_txt(peer_node))
                    update.append(_txt(sender))
                    update.append(_txt(receiver))
                    update.append(_num(fill_to))
                    update.append(_num(now_ms))
                    _ = store.query(
                        String(
                            "UPDATE mx_inbox_water SET low_water = $4, "
                            "updated_ms = $5 "
                            "WHERE peer_node = $1 AND sender = $2 "
                            "AND receiver = $3"
                        ),
                        update,
                        MX_DB_TIMEOUT_MS,
                    )
                    low = fill_to
        _ = store.query(String("COMMIT"), List[DbValue](), MX_DB_TIMEOUT_MS)
        return low
    except e:
        try:
            _ = store.query(String("ROLLBACK"), List[DbValue](), MX_DB_TIMEOUT_MS)
        except:
            pass
        raise e


def prune_inbox[D: DBStore & Movable & Deinitable](
    mut store: D,
    peer_node: String,
    sender: String,
    receiver: String,
    ack_floor: Int,
) raises -> Int:
    """Delete acknowledged inbox rows at or below the pair's ack floor.

    The low-water mark is the acknowledgement floor: every seq at or below it
    is terminal, so the rows are dedupe history only. Non-terminal rows are
    never removed even if they sit below the floor (that would be corruption,
    not garbage). Returns the number of rows removed.
    """
    if ack_floor <= 0:
        return 0
    var params = List[DbValue]()
    params.append(_txt(peer_node))
    params.append(_txt(sender))
    params.append(_txt(receiver))
    params.append(_num(ack_floor))
    var result = store.query(
        String(
            "DELETE FROM mx_inbox WHERE peer_node = $1 AND sender = $2 "
            "AND receiver = $3 AND seq <= $4 AND status IN "
            "('processed', 'failed', 'dead', 'tombstone', 'expired') "
            "RETURNING msg_id"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    return len(result.rows)


def prune_replies[D: DBStore & Movable & Deinitable](
    mut store: D, older_than_ms: Int, limit: Int
) raises -> Int:
    """Delete stored replies older than the cutoff, oldest first, batched."""
    var params = List[DbValue]()
    params.append(_num(older_than_ms))
    params.append(_num(limit))
    var result = store.query(
        String(
            "DELETE FROM mx_replies WHERE corr IN ("
            "SELECT corr FROM mx_replies WHERE created_ms < $1 "
            "AND created_ms >= " + String(LEGACY_TS_FLOOR_MS)
            + " ORDER BY created_ms LIMIT $2) RETURNING corr"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    return len(result.rows)


def prune_resolved_effects[D: DBStore & Movable & Deinitable](
    mut store: D, older_than_ms: Int, limit: Int
) raises -> Int:
    """Delete completed effects older than the cutoff; intents are kept.

    An `intent` without a completion is an unresolved crash window that needs
    an operator (by design, fail closed), so only terminal rows are pruned.
    An `expired` row without a result is a half-claimed ask (a failure
    between the claim and the result write) that the ask sweep reclaims;
    it is kept until then, like an intent.
    """
    var params = List[DbValue]()
    params.append(_num(older_than_ms))
    params.append(_num(limit))
    var result = store.query(
        String(
            "DELETE FROM mx_effects WHERE effect_id IN ("
            "SELECT effect_id FROM mx_effects "
            "WHERE (status IN ('done', 'fault') "
            "OR (status = 'expired' AND result IS NOT NULL)) "
            "AND COALESCE(updated_ms, created_ms) < $1 "
            "AND COALESCE(updated_ms, created_ms) >= "
            + String(LEGACY_TS_FLOOR_MS)
            + " ORDER BY COALESCE(updated_ms, created_ms) LIMIT $2) "
            "RETURNING effect_id"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    return len(result.rows)


def _prune_age_batch[D: DBStore & Movable & Deinitable](
    mut store: D, table: String, id_col: String, ts_col: String,
    where_extra: String, older_than_ms: Int, limit: Int,
) raises -> Int:
    """One age-delete batch under the single-pruner advisory lock.

    Reviewer retention rules, all in one place: the `>= 1e11` legacy
    floor (never delete uptime-domain rows), oldest first, `FOR UPDATE
    SKIP LOCKED` so a concurrent writer never blocks the pruner, and
    the transaction-scoped advisory lock (8417321, shared with the
    effects rollup) so only one pruner runs at a time. Returns rows
    deleted (0 when another pruner holds the lock)."""
    _ = store.query(String("BEGIN"), List[DbValue](), MX_DB_TIMEOUT_MS)
    try:
        var lock = store.query(
            String("SELECT pg_try_advisory_xact_lock(8417321)"),
            List[DbValue](),
            MX_DB_TIMEOUT_MS,
        )
        if _value(lock, 0, 0) != String("t"):
            _ = store.query(
                String("ROLLBACK"), List[DbValue](), MX_DB_TIMEOUT_MS
            )
            return 0
        var params = List[DbValue]()
        params.append(_num(older_than_ms))
        params.append(_num(limit))
        var sql = (
            String("DELETE FROM ")
            + table
            + String(" WHERE ")
            + id_col
            + String(" IN (SELECT ")
            + id_col
            + String(" FROM ")
            + table
            + String(" WHERE ")
            + ts_col
            + String(" < $1 AND ")
            + ts_col
            + String(" >= ")
            + String(LEGACY_TS_FLOOR_MS)
        )
        if where_extra.byte_length() > 0:
            sql += String(" AND ") + where_extra.copy()
        sql += (
            String(" ORDER BY ")
            + ts_col
            + String(" FOR UPDATE SKIP LOCKED LIMIT $2) RETURNING ")
            + id_col
        )
        var result = store.query(sql, params, MX_DB_TIMEOUT_MS)
        _ = store.query(String("COMMIT"), List[DbValue](), MX_DB_TIMEOUT_MS)
        return len(result.rows)
    except e:
        try:
            _ = store.query(
                String("ROLLBACK"), List[DbValue](), MX_DB_TIMEOUT_MS
            )
        except:
            pass
        raise e


def prune_processed_inbox[D: DBStore & Movable & Deinitable](
    mut store: D, older_than_ms: Int, limit: Int
) raises -> Int:
    """Delete processed inbox rows older than the cutoff (horizon W).

    Processed rows are the redelivery dedupe memory; only the
    `processed` status is ever touched here - never new/buffered/
    processing (the seq-based prune in drain is separate)."""
    return _prune_age_batch(
        store, String("mx_inbox"), String("msg_id"), String("received_ms"),
        String("status = 'processed'"), older_than_ms, limit,
    )


def prune_idem_keys[D: DBStore & Movable & Deinitable](
    mut store: D, older_than_ms: Int, limit: Int
) raises -> Int:
    """Delete idempotency keys older than the cutoff (W + ~1 h).

    The key produces the 409 on a changed body, so it must outlive the
    answers it guards (replies/effects at W) - the horizon ordering is
    the host's cutoff choice, anchored here in one function."""
    return _prune_age_batch(
        store, String("mx_idem_keys"), String("key"),
        String("created_ms"), String(), older_than_ms, limit,
    )


def prune_sent_outbox[D: DBStore & Movable & Deinitable](
    mut store: D, older_than_ms: Int, limit: Int
) raises -> Int:
    """Delete sent outbox rows older than the cutoff (3 d after sent).

    `updated_ms` is the sent time for `sent` rows. Never touches
    pending/in_progress/dead."""
    return _prune_age_batch(
        store, String("mx_outbox"), String("id"), String("updated_ms"),
        String("status = 'sent'"), older_than_ms, limit,
    )


def prune_dead_letters[D: DBStore & Movable & Deinitable](
    mut store: D, older_than_ms: Int, limit: Int
) raises -> Int:
    """Delete dead letters older than the cutoff (30 d).

    The caller counts/logs the returned number before it is gone
    (the host accumulates it in retention_pruned_total and logs)."""
    return _prune_age_batch(
        store, String("mx_dead_letters"), String("id"),
        String("failed_ms"), String(), older_than_ms, limit,
    )


def prune_unreferenced_blobs[D: DBStore & Movable & Deinitable](
    mut store: D, older_than_ms: Int, limit: Int
) raises -> Int:
    """Mark-and-sweep: delete blobs older than the cutoff (the grace
    window is the caller's cutoff) that nothing live references.

    Reachable = the hash appears in a transcript row's `content_ref`,
    an effect result tree (`<text_ref>` handle), a stored reply body,
    or a dead-letter body (`<blob_ref>` preview handle). Anything else
    past the grace is orphaned overwrite garbage: content-addressed
    puts are idempotent, but the bytes accumulate forever without a
    sweep. Same floor/lock/batch rules as the age deletes."""
    var extra = (
        String(
            "NOT EXISTS (SELECT 1 FROM mx_transcript t "
            "WHERE t.content_ref IS NOT NULL "
            "AND position(mx_blobs.hash in t.content_ref) > 0) "
            "AND NOT EXISTS (SELECT 1 FROM mx_effects e "
            "WHERE e.result IS NOT NULL "
            "AND position(mx_blobs.hash in e.result) > 0) "
            "AND NOT EXISTS (SELECT 1 FROM mx_replies r "
            "WHERE position(mx_blobs.hash in r.body) > 0) "
            "AND NOT EXISTS (SELECT 1 FROM mx_dead_letters d "
            "WHERE position(mx_blobs.hash in d.body) > 0)"
        )
    )
    return _prune_age_batch(
        store, String("mx_blobs"), String("hash"),
        String("created_ms"), extra, older_than_ms, limit,
    )


def prune_protect_form_sqls() -> List[String]:
    """The delivery-id spellings a prune guard must match (one place).

    Effect ids embed the trigger message id in every spelling the id
    minters produce:
    - raw: generic journal ids `svc|actor|<msg id>|seq` carry the msg id
      verbatim (e.g. `in:node-b:KIB`);
    - URL-encoded: ask ids carry it escaped (`in%3Anode-b%3AKIB`);
    - decoded: an inbox msg id stored escaped must still protect an
      effect id that carries the decoded form.
    Derived from the running match (reviewer round 7): adding this list
    in ONE function means a new spelling is a one-line change here and
    the durable tests pin all three forms. A future `delivery_id`
    column on mx_effects would replace string matching entirely.
    """
    var forms = List[String]()
    forms.append(String("msg_id"))
    forms.append(String("replace(msg_id, ':', '%3A')"))
    forms.append(String("replace(msg_id, '%3A', ':')"))
    return forms^


def rollup_and_prune_effects[D: DBStore & Movable & Deinitable](
    mut store: D, older_than_ms: Int, limit: Int
) raises -> Int:
    """Roll resolved effects into mx_billing_daily and delete them with
    their attempts in ONE transaction (a crash cannot double-count).

    Bucketed by the day the effect RESOLVED (completion time, UTC), not
    the prune day. Intents are kept (fail closed); legacy-domain rows are
    never deleted (same floor as prune_resolved_effects). One pruner at a
    time via a TRANSACTION-scoped advisory lock (released by COMMIT or
    ROLLBACK - no session lock state can leak across transactions or
    survive a failed unlock); returns the number of effects removed (0
    when another pruner holds the lock or nothing is due)."""
    _ = store.query(String("BEGIN"), List[DbValue](), MX_DB_TIMEOUT_MS)
    try:
        var lock = store.query(
            String("SELECT pg_try_advisory_xact_lock(8417321)"),
            List[DbValue](),
            MX_DB_TIMEOUT_MS,
        )
        if _value(lock, 0, 0) != String("t"):
            _ = store.query(String("ROLLBACK"), List[DbValue](), MX_DB_TIMEOUT_MS)
            return 0
        # A resolved effect that still belongs to a turn with a
        # non-terminal inbox row must survive however old it is: a crash
        # can leave the turn `processing`, and its replay needs the
        # journaled results. Collect the protecting ids ONCE per tick
        # (non-terminal inbox rows are few) instead of scanning the inbox
        # per candidate effect. Effect ids embed the trigger message id
        # in every spelling the minters produce (see
        # prune_protect_form_sqls), so match all of them.
        var protect_sql = String(
            "CREATE TEMP TABLE mx_prune_protect ON COMMIT DROP AS "
        )
        var forms = prune_protect_form_sqls()
        for fi in range(len(forms)):
            if fi > 0:
                protect_sql += String(" UNION ALL ")
            protect_sql += (
                String("SELECT ")
                + forms[fi].copy()
                + String(" AS form FROM mx_inbox WHERE status NOT IN "
                         "('processed', 'failed', 'dead', 'tombstone', "
                         "'expired')")
            )
        _ = store.query(protect_sql, List[DbValue](), MX_DB_TIMEOUT_MS)
        var params = List[DbValue]()
        params.append(_num(older_than_ms))
        params.append(_num(limit))
        _ = store.query(
            String(
                "CREATE TEMP TABLE mx_prune_batch ON COMMIT DROP AS "
                "SELECT effect_id, COALESCE(updated_ms, created_ms) "
                "AS resolved_ms FROM mx_effects e "
                "WHERE status IN ('done', 'expired', 'fault') "
                "AND COALESCE(updated_ms, created_ms) < $1 "
                "AND COALESCE(updated_ms, created_ms) >= "
                + String(LEGACY_TS_FLOOR_MS)
                + " AND NOT EXISTS (SELECT 1 FROM mx_prune_protect p "
                "WHERE position(p.form in e.effect_id) > 0) "
                "ORDER BY 2 LIMIT $2"
            ),
            params,
            MX_DB_TIMEOUT_MS,
        )
        var counted = store.query(
            String("SELECT count(*) FROM mx_prune_batch"),
            List[DbValue](),
            MX_DB_TIMEOUT_MS,
        )
        if _number(_value(counted, 0, 0)) == 0:
            _ = store.query(String("ROLLBACK"), List[DbValue](), MX_DB_TIMEOUT_MS)
            return 0
        _ = store.query(
            String(
                "INSERT INTO mx_billing_daily(day, effects, attempts, "
                "tokens_in, tokens_out) "
                "SELECT to_char(to_timestamp(b.resolved_ms / 1000) "
                "AT TIME ZONE 'UTC', 'YYYY-MM-DD'), "
                "count(*), COALESCE(sum(a.cnt), 0), "
                "COALESCE(sum(a.tin), 0), COALESCE(sum(a.tout), 0) "
                "FROM mx_prune_batch b "
                "LEFT JOIN (SELECT effect_id, count(*) AS cnt, "
                "sum(tokens_in) AS tin, sum(tokens_out) AS tout "
                "FROM mx_effect_attempts GROUP BY effect_id) a "
                "ON a.effect_id = b.effect_id "
                "GROUP BY 1 "
                "ON CONFLICT (day) DO UPDATE SET "
                "effects = mx_billing_daily.effects + EXCLUDED.effects, "
                "attempts = mx_billing_daily.attempts + EXCLUDED.attempts, "
                "tokens_in = mx_billing_daily.tokens_in + EXCLUDED.tokens_in, "
                "tokens_out = mx_billing_daily.tokens_out + EXCLUDED.tokens_out"
            ),
            List[DbValue](),
            MX_DB_TIMEOUT_MS,
        )
        _ = store.query(
            String(
                "DELETE FROM mx_effect_attempts WHERE effect_id IN "
                "(SELECT effect_id FROM mx_prune_batch)"
            ),
            List[DbValue](),
            MX_DB_TIMEOUT_MS,
        )
        var del_effects = store.query(
            String(
                "DELETE FROM mx_effects WHERE effect_id IN "
                "(SELECT effect_id FROM mx_prune_batch) "
                "RETURNING effect_id"
            ),
            List[DbValue](),
            MX_DB_TIMEOUT_MS,
        )
        var removed = len(del_effects.rows)
        _ = store.query(String("COMMIT"), List[DbValue](), MX_DB_TIMEOUT_MS)
        return removed
    except e:
        try:
            _ = store.query(String("ROLLBACK"), List[DbValue](), MX_DB_TIMEOUT_MS)
        except:
            pass
        raise e


def prune_txn_in_schema[D: DBStore & Movable & Deinitable](
    mut store: D, pg_schema: String, retention_days: Int
) raises -> Int:
    """Prune `mx_txn` in one service schema; seed rows are exempt.

    The host runs this on its maintenance tick because `mx_txn` lives in the
    service's Postgres namespace, not the host namespace.
    """
    var days = retention_days
    if days < 1:
        days = 1
    var params = List[DbValue]()
    params.append(_txt(String(days)))
    var name = String("\"") + pg_schema.replace(String("\""), String("\"\"")) + String("\"")
    var result = store.query(
        String(
            "DELETE FROM "
            + name
            + String(
                ".mx_txn WHERE \"committed_at\" < now() - ($1::text || ' days')::interval "
                "AND \"id\" NOT LIKE 'seed:%' RETURNING \"id\""
            )
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    return len(result.rows)


def _claim_params(claimed_by: String, claimed_epoch: Int) -> List[DbValue]:
    var out = List[DbValue]()
    if claimed_by.byte_length() == 0:
        out.append(DbValue(True, String()))
        out.append(DbValue(True, String()))
    else:
        out.append(DbValue(False, claimed_by.copy()))
        out.append(DbValue(False, String(claimed_epoch)))
    return out^


def plant_effect_intent[D: DBStore & Movable & Deinitable](
    mut store: D,
    effect_id: String,
    actor: String,
    scope: String,
    generation: Int,
    payload_hash: String,
    effect_class: String,
    claimed_by: String,
    claimed_epoch: Int,
    now_ms: Int,
) raises -> Bool:
    """Plant intent row (attempt 0) plus its 'started' attempt row.
    Returns True only when the intent row is new. claimed_by/claimed_epoch
    are NULL in lease-less (scheduler-only) mode."""
    var claim = _claim_params(claimed_by.copy(), claimed_epoch.copy())
    var params = List[DbValue]()
    params.append(_txt(effect_id))
    params.append(_txt(actor))
    params.append(_txt(scope))
    params.append(_num(generation))
    params.append(_txt(payload_hash))
    params.append(_txt(effect_class))
    params.append(_num(now_ms))
    params.append(claim[0].copy())
    params.append(claim[1].copy())
    var result = store.query(
        String(
            "INSERT INTO mx_effects("
            "effect_id, actor, scope, generation, status, created_ms, "
            "payload_hash, effect_class, attempt, claimed_by, claimed_epoch) "
            "VALUES ($1, $2, $3, $4, 'intent', $7, $5, $6, 0, $8, $9) "
            "ON CONFLICT(effect_id) DO NOTHING RETURNING effect_id"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    if len(result.rows) == 0:
        return False
    var params2 = List[DbValue]()
    params2.append(_txt(effect_id))
    params2.append(claim[0].copy())
    params2.append(claim[1].copy())
    params2.append(_num(now_ms))
    _ = store.query(
        String(
            "INSERT INTO mx_effect_attempts("
            "effect_id, attempt, claimed_by, claimed_epoch, started_ms, outcome) "
            "VALUES ($1, 0, $2, $3, $4, 'started') "
            "ON CONFLICT(effect_id, attempt) DO NOTHING"
        ),
        params2,
        MX_DB_TIMEOUT_MS,
    )
    return True


def record_effect_result[D: DBStore & Movable & Deinitable](
    mut store: D,
    effect_id: String,
    actor: String,
    scope: String,
    generation: Int,
    status: String,
    result: String,
    attempt: Int,
    backend: String,
    model: String,
    tokens_in: Int,
    tokens_out: Int,
    now_ms: Int,
    outcome_hint: String = String(""),
) raises -> Bool:
    """First-writer-wins completion across attempts. Returns True when this
    attempt won (the effect row settled on its result); False means another
    attempt already won and this completion is logged with its usage.
    attempt < 0 marks a legacy/log-only completion (no attempt row, no
    won_attempt). Data-modifying CTEs always run, so the attempt row is
    written either way.

    outcome_hint (P2): 'timeout' marks a synthesized overdue timeout
    winning the race (labelled 'timeout', not 'won'); 'late' marks the
    real completion arriving after that synthesis (labelled 'late',
    usage kept). 'lost' keeps meaning another attempt won. A row
    already settled 'won' is never relabelled or overwritten."""
    var params = List[DbValue]()
    params.append(_txt(effect_id))
    params.append(_txt(actor))
    params.append(_txt(scope))
    params.append(_num(generation))
    params.append(_txt(status))
    params.append(_txt(result))
    params.append(_num(attempt))
    params.append(_txt(backend))
    params.append(_txt(model))
    params.append(_num(tokens_in))
    params.append(_num(tokens_out))
    params.append(_num(now_ms))
    params.append(_txt(outcome_hint))
    var settled = store.query(
        String(
            "WITH w AS ("
            "INSERT INTO mx_effects("
            "effect_id, actor, scope, generation, status, result, "
            "created_ms, updated_ms, won_attempt) "
            "VALUES ($1, $2, $3, $4, $5, $6, $12, $12, NULLIF($7, -1)) "
            "ON CONFLICT(effect_id) DO UPDATE SET status = EXCLUDED.status, "
            "result = EXCLUDED.result, won_attempt = EXCLUDED.won_attempt, "
            "updated_ms = EXCLUDED.updated_ms "
            "WHERE mx_effects.status IN ('intent', 'pending') "
            "RETURNING effect_id), a AS ("
            "UPDATE mx_effect_attempts t SET ended_ms = $12, "
            "outcome = CASE WHEN t.outcome = 'won' THEN 'won' "
            "WHEN EXISTS (SELECT 1 FROM w) AND $13 = 'timeout' THEN 'timeout' "
            "WHEN EXISTS (SELECT 1 FROM w) THEN 'won' "
            "WHEN t.outcome = 'timeout' THEN 'late' "
            "ELSE 'lost' END, "
            "backend = CASE WHEN t.outcome = 'won' THEN backend ELSE $8 END, "
            "model = CASE WHEN t.outcome = 'won' THEN model ELSE $9 END, "
            "tokens_in = CASE WHEN t.outcome = 'won' THEN tokens_in ELSE $10 END, "
            "tokens_out = CASE WHEN t.outcome = 'won' THEN tokens_out ELSE $11 END "
            "WHERE t.effect_id = $1 AND t.attempt = $7 "
            "RETURNING t.attempt) "
            "SELECT (SELECT count(*) FROM w) AS won"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    return len(settled.rows) > 0 and _value(settled, 0, 0) == String("1")


def db_now_ms[D: DBStore & Movable & Deinitable](mut store: D) raises -> Int:
    """Read the database clock once; deadlines and expiry compare against it."""
    var result = store.query(
        String("SELECT (extract(epoch from clock_timestamp()) * 1000)::bigint"),
        List[DbValue](),
        MX_DB_TIMEOUT_MS,
    )
    return _number(_value(result, 0, 0))


def record_waiter_intent[D: DBStore & Movable & Deinitable](
    mut store: D,
    effect_id: String,
    actor: String,
    scope: String,
    generation: Int,
    peer: String,
    deadline_ms: Int,
    payload_hash: String,
    now_ms: Int,
) raises -> Bool:
    """Insert a parked ASK waiter; returns True only when the row is new.

    A redelivered turn reuses the row (same effect_id) and keeps the original
    deadline, so the sweep and a late reply still race on one row.
    """
    var params = List[DbValue]()
    params.append(_txt(effect_id))
    params.append(_txt(actor))
    params.append(_txt(scope))
    params.append(_num(generation))
    params.append(_txt(peer))
    params.append(DbValue(deadline_ms <= 0, String(deadline_ms)))
    params.append(DbValue(payload_hash.byte_length() == 0, payload_hash))
    params.append(_num(now_ms))
    var result = store.query(
        String(
            "INSERT INTO mx_effects("
            "effect_id, actor, scope, generation, status, peer, deadline_ms, "
            "payload_hash, created_ms, updated_ms) "
            "VALUES ($1, $2, $3, $4, 'intent', $5, $6, $7, $8, $8) "
            "ON CONFLICT(effect_id) DO NOTHING RETURNING effect_id"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    return len(result.rows) > 0


def load_effect_rows_for_actor[D: DBStore & Movable & Deinitable](
    mut store: D, actor: String
) raises -> List[List[String]]:
    """Effect rows for one actor: effect_id, status, result, payload_hash."""
    var result = store.query(
        String(
            "SELECT effect_id, status, result, payload_hash FROM mx_effects "
            "WHERE actor = $1 ORDER BY effect_id"
        ),
        _params1(actor),
        MX_DB_TIMEOUT_MS,
    )
    var rows = List[List[String]]()
    for row in result.rows:
        var out = List[String]()
        for value in row:
            if value.is_null:
                out.append(String())
            else:
                out.append(value.text.copy())
        rows.append(out^)
    return rows^


def load_effect[D: DBStore & Movable & Deinitable](
    mut store: D, effect_id: String
) raises -> DbResult:
    """Read one effect row: status, result, deadline_ms, peer, payload_hash,
    effect_class, attempt, claimed_by, claimed_epoch, won_attempt."""
    return store.query(
        String(
            "SELECT status, result, deadline_ms, peer, payload_hash, "
            "effect_class, attempt, claimed_by, claimed_epoch, won_attempt "
            "FROM mx_effects WHERE effect_id = $1"
        ),
        _params1(effect_id),
        MX_DB_TIMEOUT_MS,
    )


def complete_effect[D: DBStore & Movable & Deinitable](
    mut store: D,
    effect_id: String,
    status: String,
    result: String,
    now_ms: Int,
) raises -> Bool:
    """Move an intent to a terminal state; one conditional update wins.

    Returns False when a reply or the sweep already completed the row, which
    is how late replies are detected without a second lookup.
    """
    var params = List[DbValue]()
    params.append(_txt(effect_id))
    params.append(_txt(status))
    params.append(_txt(result))
    params.append(_num(now_ms))
    var updated = store.query(
        String(
            "UPDATE mx_effects SET status = $2, result = $3, updated_ms = $4 "
            "WHERE effect_id = $1 AND status = 'intent' RETURNING effect_id"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    return len(updated.rows) > 0


def claim_effect_retry[D: DBStore & Movable & Deinitable](
    mut store: D,
    effect_id: String,
    expected_attempt: Int,
    payload_hash: String,
    claimed_by: String,
    claimed_epoch: Int,
    now_ms: Int,
) raises -> Int:
    """Claim a crashed repeatable intent for a fresh attempt, CAS-style.

    Succeeds only when every predicate holds in one UPDATE: still 'intent',
    class 'repeatable', attempt still == expected_attempt, payload hash
    identical, and the previous owner is dead (no live lease row matches its
    (instance, epoch) at now_ms; NULL claimer is always claimable). The
    previous 'started' attempt rows settle 'abandoned' and the new attempt
    is logged 'started'. Returns the NEW attempt number, 0 when not claimed.
    The caller must execute under the returned attempt."""
    var claim = _claim_params(claimed_by.copy(), claimed_epoch.copy())
    var params = List[DbValue]()
    params.append(_txt(effect_id))
    params.append(_num(expected_attempt))
    params.append(_txt(payload_hash))
    params.append(claim[0].copy())
    params.append(claim[1].copy())
    params.append(_num(now_ms))
    var claimed = store.query(
        String(
            "WITH c AS ("
            "UPDATE mx_effects e SET attempt = e.attempt + 1, result = NULL, "
            "claimed_by = $4, claimed_epoch = $5, updated_ms = $6 "
            "WHERE e.effect_id = $1 AND e.status = 'intent' "
            "AND e.effect_class = 'repeatable' AND e.attempt = $2 "
            "AND e.payload_hash = $3 "
            "AND (e.claimed_by IS NULL OR NOT EXISTS ("
            "SELECT 1 FROM mx_lease l WHERE l.instance = e.claimed_by "
            "AND l.epoch = e.claimed_epoch AND l.lease_until_ms >= $6)) "
            "RETURNING e.effect_id, e.attempt), prev AS ("
            "UPDATE mx_effect_attempts a SET outcome = 'abandoned', "
            "ended_ms = $6 FROM c WHERE a.effect_id = c.effect_id "
            "AND a.outcome = 'started' AND a.attempt < c.attempt "
            "RETURNING a.attempt) "
            "INSERT INTO mx_effect_attempts("
            "effect_id, attempt, claimed_by, claimed_epoch, started_ms, outcome) "
            "SELECT c.effect_id, c.attempt, $4, $5, $6, 'started' FROM c "
            "RETURNING attempt"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    if len(claimed.rows) == 0:
        return 0
    return _number(_value(claimed, 0, 0))


def load_effect_attempts[D: DBStore & Movable & Deinitable](
    mut store: D, effect_id: String
) raises -> List[List[String]]:
    """Attempt rows for one effect: attempt, claimed_by, claimed_epoch,
    started_ms, ended_ms, outcome, backend, model, tokens_in, tokens_out."""
    var result = store.query(
        String(
            "SELECT attempt, claimed_by, claimed_epoch, started_ms, "
            "ended_ms, outcome, backend, model, tokens_in, tokens_out "
            "FROM mx_effect_attempts WHERE effect_id = $1 ORDER BY attempt"
        ),
        _params1(effect_id),
        MX_DB_TIMEOUT_MS,
    )
    var rows = List[List[String]]()
    for row in result.rows:
        var out = List[String]()
        for value in row:
            if value.is_null:
                out.append(String())
            else:
                out.append(value.text.copy())
        rows.append(out^)
    return rows^


def set_expired_result[D: DBStore & Movable & Deinitable](
    mut store: D, effect_id: String, result: String, now_ms: Int
) raises -> Bool:
    """Attach the timeout completion to an already-claimed expired row."""
    var params = List[DbValue]()
    params.append(_txt(effect_id))
    params.append(_txt(result))
    params.append(_num(now_ms))
    var updated = store.query(
        String(
            "UPDATE mx_effects SET result = $2, updated_ms = $3 "
            "WHERE effect_id = $1 AND status = 'expired' AND result IS NULL "
            "RETURNING effect_id"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    return len(updated.rows) > 0


def claim_expired_effects[D: DBStore & Movable & Deinitable](
    mut store: D, now_ms: Int, limit: Int, reclaim_grace_ms: Int = 2000
) raises -> DbResult:
    """Mark due waiters expired and return them; each row is claimed once.

    Also reclaims rows stranded between the claim and the result write
    (status `expired`, no result, unchanged past the grace) - e.g. a DB
    outage right after the claim. Without this the parked turn would
    never resume: the claim only ever selects `intent` rows.
    """
    var params = List[DbValue]()
    params.append(_num(now_ms))
    params.append(_num(limit))
    params.append(_num(now_ms - reclaim_grace_ms))
    return store.query(
        String(
            "UPDATE mx_effects SET status = 'expired', updated_ms = $1 "
            "WHERE effect_id IN ("
            "SELECT effect_id FROM mx_effects "
            "WHERE (status = 'intent' AND deadline_ms IS NOT NULL "
            "AND deadline_ms <= $1) "
            "OR (status = 'expired' AND result IS NULL AND updated_ms <= $3) "
            "ORDER BY deadline_ms LIMIT $2 "
            "FOR UPDATE SKIP LOCKED) "
            "RETURNING effect_id, actor, peer, deadline_ms"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )


def record_effect[
    D: DBStore & Movable & Deinitable
](
    mut store: D,
    effect_id: String,
    actor: String,
    scope: String,
    generation: Int,
    status: String,
    now_ms: Int,
) raises:
    var params = List[DbValue]()
    params.append(_txt(effect_id))
    params.append(_txt(actor))
    params.append(_txt(scope))
    params.append(_num(generation))
    params.append(_txt(status))
    params.append(_num(now_ms))
    _ = store.query(
        String(
            "INSERT INTO mx_effects("
            "effect_id, actor, scope, generation, status, created_ms) "
            "VALUES ($1, $2, $3, $4, $5, $6) "
            # Intent/pending bookkeeping never regresses a completion.
            "ON CONFLICT(effect_id) DO UPDATE SET status = EXCLUDED.status "
            "WHERE mx_effects.status = 'pending'"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )


def save_instance[
    D: DBStore & Movable & Deinitable
](
    mut store: D,
    key: String,
    node: String,
    actor: String,
    snapshot: String,
    generation: Int,
    now_ms: Int,
    expected_version: Int,
) raises -> Bool:
    var update_params = List[DbValue]()
    update_params.append(_txt(key))
    update_params.append(_txt(snapshot))
    update_params.append(_num(generation))
    update_params.append(_num(now_ms))
    update_params.append(_num(expected_version))
    var updated = store.query(
        String(
            "UPDATE mx_instances SET snapshot = $2, generation = $3, "
            "updated_ms = $4, state_version = state_version + 1 "
            "WHERE key = $1 AND state_version = $5 RETURNING state_version"
        ),
        update_params,
        MX_DB_TIMEOUT_MS,
    )
    if len(updated.rows) > 0:
        return True
    if expected_version != 0:
        return False
    var insert_params = List[DbValue]()
    insert_params.append(_txt(key))
    insert_params.append(_txt(node))
    insert_params.append(_txt(actor))
    insert_params.append(_txt(snapshot))
    insert_params.append(_num(generation))
    insert_params.append(_num(now_ms))
    var inserted = store.query(
        String(
            "INSERT INTO mx_instances("
            "key, node, actor, snapshot, generation, updated_ms, state_version) "
            "VALUES ($1, $2, $3, $4, $5, $6, 1) "
            "ON CONFLICT(key) DO NOTHING RETURNING state_version"
        ),
        insert_params,
        MX_DB_TIMEOUT_MS,
    )
    return len(inserted.rows) > 0


def load_instance[D: DBStore & Movable & Deinitable](
    mut store: D, key: String
) raises -> Optional[String]:
    var result = store.query(
        String("SELECT snapshot FROM mx_instances WHERE key = $1"),
        _params1(key),
        MX_DB_TIMEOUT_MS,
    )
    if len(result.rows) == 0:
        return Optional[String]()
    return Optional[String](_value(result, 0, 0))


def save_reply[D: DBStore & Movable & Deinitable](
    mut store: D, corr: String, status: Int, body: String, now_ms: Int
) raises:
    var params = List[DbValue]()
    params.append(_txt(corr))
    params.append(_num(status))
    params.append(_txt(body))
    params.append(_num(now_ms))
    _ = store.query(
        String(
            "INSERT INTO mx_replies(corr, status, body, created_ms) "
            "VALUES ($1, $2, $3, $4) ON CONFLICT(corr) DO UPDATE SET "
            "status = EXCLUDED.status, body = EXCLUDED.body"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )


def load_reply[D: DBStore & Movable & Deinitable](
    mut store: D, corr: String
) raises -> Optional[List[String]]:
    var result = store.query(
        String("SELECT status, body FROM mx_replies WHERE corr = $1"),
        _params1(corr),
        MX_DB_TIMEOUT_MS,
    )
    if len(result.rows) == 0:
        return Optional[List[String]]()
    var out = List[String]()
    out.append(_value(result, 0, 0))
    out.append(_value(result, 0, 1))
    return Optional[List[String]](out^)


def load_idem_key[D: DBStore & Movable & Deinitable](
    mut store: D, key: String
) raises -> String:
    """Stored body hash for an idempotency key, or "" when unseen."""
    var result = store.query(
        String("SELECT body_hash FROM mx_idem_keys WHERE key = $1"),
        _params1(key),
        MX_DB_TIMEOUT_MS,
    )
    if len(result.rows) == 0:
        return String()
    return _value(result, 0, 0)


def record_idem_key[D: DBStore & Movable & Deinitable](
    mut store: D, key: String, body_hash: String, now_ms: Int
) raises -> String:
    """Plant `body_hash` for `key` if unseen and return "" (ours now);
    otherwise return the hash already planted. Same key + different hash
    is the caller's 409 signal."""
    var params = List[DbValue]()
    params.append(_txt(key))
    params.append(_txt(body_hash))
    params.append(_num(now_ms))
    var result = store.query(
        String(
            "INSERT INTO mx_idem_keys(key, body_hash, created_ms) "
            "VALUES ($1, $2, $3) ON CONFLICT(key) DO NOTHING "
            "RETURNING body_hash"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    if len(result.rows) == 1:
        return String()
    return load_idem_key(store, key.copy())


def record_restart[D: DBStore & Movable & Deinitable](
    mut store: D, key: String, now_ms: Int
) raises -> Int:
    _ = store.query(String("BEGIN"), List[DbValue](), MX_DB_TIMEOUT_MS)
    try:
        var row = store.query(
            String("SELECT count FROM mx_restart_counts WHERE key = $1 FOR UPDATE"),
            _params1(key),
            MX_DB_TIMEOUT_MS,
        )
        var count = 1
        if len(row.rows) != 0:
            count = _number(_value(row, 0, 0)) + 1
        _ = store.query(
            String(
                "INSERT INTO mx_restart_counts(key, count, updated_ms) VALUES ($1, $2, $3) "
                "ON CONFLICT(key) DO UPDATE SET count = EXCLUDED.count, "
                "updated_ms = EXCLUDED.updated_ms"
            ),
            _params3_count(key, count, now_ms),
            MX_DB_TIMEOUT_MS,
        )
        _ = store.query(String("COMMIT"), List[DbValue](), MX_DB_TIMEOUT_MS)
        return count
    except e:
        try:
            _ = store.query(String("ROLLBACK"), List[DbValue](), MX_DB_TIMEOUT_MS)
        except:
            pass
        raise e


def _params3_count(key: String, count: Int, now_ms: Int) -> List[DbValue]:
    var out = List[DbValue]()
    out.append(_txt(key))
    out.append(_num(count))
    out.append(_num(now_ms))
    return out^


def _opt_txt(value: String) -> DbValue:
    """NULL when empty, else the text (sentinel for nullable columns)."""
    return DbValue(value.byte_length() == 0, value.copy())


def conv_open[D: DBStore & Movable & Deinitable](
    mut store: D, conv_id: String, actor: String, parent_conv: String,
    fork_seq: Int, now_ms: Int,
) raises -> Bool:
    """Open a conversation idempotently. parent_conv "" / fork_seq < 0 means
    no parent. Returns True when this call inserted the row."""
    var params = List[DbValue]()
    params.append(_txt(conv_id))
    params.append(_txt(actor))
    params.append(_opt_txt(parent_conv))
    params.append(DbValue(fork_seq < 0, String(fork_seq)))
    params.append(_num(now_ms))
    var result = store.query(
        String(
            "INSERT INTO mx_conv(conv_id, actor, parent_conv, fork_seq, created_ms) "
            "VALUES ($1::text, $2::text, $3::text, $4::int, $5::bigint) "
            "ON CONFLICT (conv_id) DO NOTHING RETURNING conv_id"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    return len(result.rows) == 1


def blob_put[D: DBStore & Movable & Deinitable](
    mut store: D, hash: String, bytes_hex: String, now_ms: Int
) raises -> String:
    """Store blob bytes (lowercase hex) under their sha256:<hex> hash; the
    server re-hashes so a caller bug cannot store content under a wrong
    name. Returns "inserted", "exists", or "bad_hash"."""
    var params = List[DbValue]()
    params.append(_txt(hash))
    params.append(_txt(String("\\x") + bytes_hex.copy()))
    params.append(_num(now_ms))
    var result = store.query(
        String(
            "WITH ins AS ("
            "  INSERT INTO mx_blobs(hash, size, bytes, created_ms) "
            "  SELECT $1::text, octet_length($2::bytea)::bigint, $2::bytea, $3::bigint "
            "   WHERE $1::text = 'sha256:' || encode(sha256($2::bytea), 'hex') "
            "  ON CONFLICT (hash) DO NOTHING "
            "  RETURNING hash"
            ") "
            "SELECT CASE "
            "  WHEN EXISTS (SELECT 1 FROM ins) THEN 'inserted' "
            "  WHEN EXISTS (SELECT 1 FROM mx_blobs WHERE hash = $1::text) THEN 'exists' "
            "  ELSE 'bad_hash' "
            "END AS status"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    return _value(result, 0, 0)


def conv_set_retain[D: DBStore & Movable & Deinitable](
    mut store: D, conv_id: String, retain: Bool
) raises -> Bool:
    """Pin/unpin a conversation against transcript export+drop."""
    var params = List[DbValue]()
    params.append(_txt(conv_id))
    params.append(DbValue(False, String("true" if retain else "false")))
    var result = store.query(
        String(
            "UPDATE mx_conv SET retain = $2::boolean WHERE conv_id = $1::text "
            "RETURNING conv_id"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    return len(result.rows) > 0


def transcript_export_candidates[D: DBStore & Movable & Deinitable](
    mut store: D, idle_before_ms: Int, limit: Int
) raises -> DbResult:
    """Conversations idle since before the cutoff and not retain-pinned.

    Rows: conv_id, last_ms (latest transcript activity, else conv
    creation), row_count. Legacy-domain rows (last activity below the
    floor) are never candidates - same protection as the age deletes."""
    var params = List[DbValue]()
    params.append(_num(idle_before_ms))
    params.append(_num(limit))
    return store.query(
        String(
            "SELECT conv_id, last_ms, rows FROM ("
            "SELECT c.conv_id AS conv_id, "
            "COALESCE(max(t.created_ms), c.created_ms) AS last_ms, "
            "count(t.seq) AS rows "
            "FROM mx_conv c LEFT JOIN mx_transcript t "
            "ON t.conv_id = c.conv_id "
            "WHERE c.retain = false "
            "AND NOT EXISTS (SELECT 1 FROM mx_instances i "
            "WHERE position(c.conv_id in i.snapshot) > 0) "
            "GROUP BY c.conv_id, c.created_ms"
            ") s WHERE s.last_ms < $1 AND s.last_ms >= "
            + String(LEGACY_TS_FLOOR_MS)
            + " ORDER BY s.last_ms LIMIT $2"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )


def transcript_delete_exported[D: DBStore & Movable & Deinitable](
    mut store: D, conv_id: String, expected_last_ms: Int, max_seq: Int
) raises -> Int:
    """Delete an exported conversation after re-checking it went idle.

    Under the pruner lock: refuses (returns 0, deletes nothing) when the
    conv was retain-pinned or gained activity past `expected_last_ms`
    since the export read - a row appended in between must never be
    deleted unexported. Returns transcript rows deleted."""
    _ = store.query(String("BEGIN"), List[DbValue](), MX_DB_TIMEOUT_MS)
    try:
        var lock = store.query(
            String("SELECT pg_try_advisory_xact_lock(8417321)"),
            List[DbValue](),
            MX_DB_TIMEOUT_MS,
        )
        if _value(lock, 0, 0) != String("t"):
            _ = store.query(
                String("ROLLBACK"), List[DbValue](), MX_DB_TIMEOUT_MS
            )
            return 0
        var params = List[DbValue]()
        params.append(_txt(conv_id))
        params.append(_num(expected_last_ms))
        params.append(_num(max_seq))
        var guard_params = List[DbValue]()
        guard_params.append(_txt(conv_id))
        var guard_row = store.query(
            String(
                "SELECT c.retain::text, "
                "COALESCE(max(t.created_ms), c.created_ms)::text "
                "FROM mx_conv c LEFT JOIN mx_transcript t "
                "ON t.conv_id = c.conv_id "
                "WHERE c.conv_id = $1::text "
                "GROUP BY c.conv_id, c.created_ms, c.retain"
            ),
            guard_params,
            MX_DB_TIMEOUT_MS,
        )
        if len(guard_row.rows) != 1:
            _ = store.query(
                String("ROLLBACK"), List[DbValue](), MX_DB_TIMEOUT_MS
            )
            return 0
        var retain_txt = _value(guard_row, 0, 0)
        var last_txt = _value(guard_row, 0, 1)
        var ptr_params = List[DbValue]()
        ptr_params.append(_txt(conv_id))
        var ptr = store.query(
            String(
                "SELECT 1 FROM mx_instances i "
                "WHERE position($1::text in i.snapshot) > 0 LIMIT 1"
            ),
            ptr_params,
            MX_DB_TIMEOUT_MS,
        )
        if retain_txt == String("true") or last_txt != String(
            expected_last_ms
        ) or len(ptr.rows) > 0:
            _ = store.query(
                String("ROLLBACK"), List[DbValue](), MX_DB_TIMEOUT_MS
            )
            return 0
        var del_params = List[DbValue]()
        del_params.append(_txt(conv_id))
        del_params.append(_num(max_seq))
        var deleted = store.query(
            String(
                "DELETE FROM mx_transcript WHERE conv_id = $1::text "
                "AND seq <= $2::int RETURNING seq"
            ),
            del_params,
            MX_DB_TIMEOUT_MS,
        )
        _ = store.query(
            String(
                "DELETE FROM mx_conv WHERE conv_id = $1::text "
                "AND retain = false"
            ),
            guard_params,
            MX_DB_TIMEOUT_MS,
        )
        _ = store.query(String("COMMIT"), List[DbValue](), MX_DB_TIMEOUT_MS)
        return len(deleted.rows)
    except e:
        try:
            _ = store.query(
                String("ROLLBACK"), List[DbValue](), MX_DB_TIMEOUT_MS
            )
        except:
            pass
        raise e


def transcript_append[D: DBStore & Movable & Deinitable](
    mut store: D, conv_id: String, seq: Int, step: Int, role: String,
    tool_call_id: String, tool_name: String, content_text: String,
    has_text: Bool, content_ref: String, effect_id: String, attempt: Int,
    now_ms: Int, trigger_id: String = String(""),
) raises -> String:
    """Append one transcript row idempotently (hash-chained server-side).
    Empty tool_call_id/tool_name/content_ref/effect_id/trigger_id and
    attempt < 0 are NULL; content is inline iff has_text, else content_ref
    names a blob. Returns one of: inserted, same, diverged, gap,
    missing_content. effect_id/attempt/trigger_id sit outside the chain
    (crash replay from a different attempt still compares equal; trigger_id
    is the delivery id that caused the appending turn, for cursor resync)."""
    var params = List[DbValue]()
    params.append(_txt(conv_id))
    params.append(_num(seq))
    params.append(_num(step))
    params.append(_txt(role))
    params.append(_opt_txt(tool_call_id))
    params.append(_opt_txt(tool_name))
    params.append(DbValue(not has_text, content_text.copy()))
    params.append(_opt_txt(content_ref))
    params.append(_opt_txt(effect_id))
    params.append(DbValue(attempt < 0, String(attempt)))
    params.append(_num(now_ms))
    params.append(_opt_txt(trigger_id))
    var result = store.query(
        String(
            "WITH prev AS ("
            "  SELECT chain_hash FROM mx_transcript "
            "   WHERE conv_id = $1::text AND seq = $2::int - 1"
            "), blob AS ("
            "  SELECT hash, size FROM mx_blobs WHERE hash = $8::text"
            "), cand AS ("
            "  SELECT CASE WHEN $2::int = 0 THEN 'genesis' "
            "              ELSE (SELECT chain_hash FROM prev) END AS prev_hash, "
            "         CASE WHEN $7::text IS NOT NULL "
            "              THEN 'sha256:' || encode(sha256(convert_to($7::text, 'UTF8')), 'hex') "
            "              ELSE (SELECT hash FROM blob) END AS content_hash, "
            "         CASE WHEN $7::text IS NOT NULL "
            "              THEN octet_length(convert_to($7::text, 'UTF8'))::bigint "
            "              ELSE (SELECT size FROM blob) END AS content_size "
            "), ready AS ("
            "  SELECT c.prev_hash, c.content_hash, c.content_size, "
            "         'sha256:' || encode(sha256(convert_to( "
            "             c.prev_hash || '|' || $3::int::text || '|' || $4::text || '|' || "
            "             coalesce($5::text, '') || '|' || coalesce($6::text, '') || '|' || "
            "             c.content_hash, 'UTF8')), 'hex') AS chain_hash "
            "    FROM cand c "
            "   WHERE c.prev_hash IS NOT NULL AND c.content_hash IS NOT NULL "
            "), ins AS ("
            "  INSERT INTO mx_transcript(conv_id, seq, step, role, tool_call_id, tool_name, "
            "                            content_text, content_ref, content_hash, content_size, "
            "                            effect_id, attempt, prev_hash, chain_hash, created_ms, "
            "                            trigger_id) "
            "  SELECT $1::text, $2::int, $3::int, $4::text, $5::text, $6::text, "
            "         $7::text, $8::text, r.content_hash, r.content_size, "
            "         $9::text, $10::int, r.prev_hash, r.chain_hash, $11::bigint, "
            "         $12::text "
            "    FROM ready r "
            "  ON CONFLICT (conv_id, seq) DO NOTHING "
            "  RETURNING chain_hash"
            ") "
            "SELECT CASE "
            "  WHEN EXISTS (SELECT 1 FROM ins) THEN 'inserted' "
            "  WHEN EXISTS (SELECT 1 FROM ready r JOIN mx_transcript t "
            "                 ON t.conv_id = $1::text AND t.seq = $2::int "
            "                AND t.chain_hash = r.chain_hash) THEN 'same' "
            "  WHEN EXISTS (SELECT 1 FROM ready) THEN 'diverged' "
            "  WHEN $2::int > 0 AND NOT EXISTS (SELECT 1 FROM prev) THEN 'gap' "
            "  ELSE 'missing_content' "
            "END AS status"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    return _value(result, 0, 0)


def transcript_read_range[D: DBStore & Movable & Deinitable](
    mut store: D, conv_id: String, from_seq: Int, to_seq: Int
) raises -> DbResult:
    """Rows seq..to_seq in order. Columns: seq, step, role, tool_call_id,
    tool_name, content_text, content_ref, content_hash, content_size,
    effect_id, attempt, chain_hash, trigger_id."""
    var params = List[DbValue]()
    params.append(_txt(conv_id))
    params.append(_num(from_seq))
    params.append(_num(to_seq))
    return store.query(
        String(
            "SELECT seq, step, role, tool_call_id, tool_name, content_text, "
            "content_ref, content_hash, content_size, effect_id, attempt, chain_hash, "
            "trigger_id "
            "FROM mx_transcript "
            "WHERE conv_id = $1::text AND seq >= $2::int AND seq <= $3::int "
            "ORDER BY seq"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )


def transcript_chain_head[D: DBStore & Movable & Deinitable](
    mut store: D, conv_id: String, seq: Int
) raises -> String:
    """Chain hash at (conv, seq), or "" when no such row."""
    var params = List[DbValue]()
    params.append(_txt(conv_id))
    params.append(_num(seq))
    var result = store.query(
        String(
            "SELECT chain_hash FROM mx_transcript "
            "WHERE conv_id = $1::text AND seq = $2::int"
        ),
        params,
        MX_DB_TIMEOUT_MS,
    )
    if len(result.rows) == 0:
        return String()
    return _value(result, 0, 0)


def transcript_resync_probe[D: DBStore & Movable & Deinitable](
    mut store: D,
    conv_id: String,
    next_seq: Int,
    trigger_id: String,
    marker_text: String,
) raises -> ResyncResult:
    """Cursor-resync probe (P3, derived from the reviewer's turnStartSmart;
    SQL flagged for reconciliation when his draft remainder arrives).
    head_seq: max seq in the conv (-1 when empty). marker_seq: max seq of
    this trigger's own resync marker row (-1 when none). foreign_ahead:
    some row at seq >= next_seq carries a different (or NULL) trigger_id —
    i.e. rows stranded by a faulted turn, not this turn's crash-replay."""


    var params = List[DbValue]()
    params.append(_txt(conv_id))
    params.append(_num(next_seq))
    params.append(_opt_txt(trigger_id))
    params.append(_txt(marker_text))
    var sql = String(
        "SELECT "
        "(SELECT max(seq) FROM mx_transcript WHERE conv_id = $1::text) AS head_seq, "
        "(SELECT max(seq) FROM mx_transcript WHERE conv_id = $1::text "
        " AND trigger_id = $3::text AND role = 'system' AND content_text = $4::text) AS marker_seq, "
        "EXISTS (SELECT 1 FROM mx_transcript WHERE conv_id = $1::text "
        "AND seq >= $2::int AND trigger_id IS DISTINCT FROM $3::text) "
        "AS foreign_ahead"
    )
    var result = store.query(sql, params, MX_DB_TIMEOUT_MS)
    var head_seq = -1
    var marker_seq = -1
    var foreign_ahead = False
    if len(result.rows) > 0 and len(result.rows[0]) >= 3:
        if not result.rows[0][0].is_null:
            head_seq = Int(result.rows[0][0].text.copy())
        if not result.rows[0][1].is_null:
            marker_seq = Int(result.rows[0][1].text.copy())
        if not result.rows[0][2].is_null:
            foreign_ahead = result.rows[0][2].text.copy() == String("t") or result.rows[0][2].text.copy() == String("true")
    return ResyncResult(head_seq, marker_seq, foreign_ahead)


def transcript_blob_get[D: DBStore & Movable & Deinitable](
    mut store: D, hash: String
) raises -> String:
    """Blob bytes as lowercase hex, or "" when absent."""
    var result = store.query(
        String("SELECT encode(bytes, 'hex') FROM mx_blobs WHERE hash = $1::text"),
        _params1(hash),
        MX_DB_TIMEOUT_MS,
    )
    if len(result.rows) == 0:
        return String()
    return _value(result, 0, 0)
