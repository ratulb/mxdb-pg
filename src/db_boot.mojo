"""Namespaced document-schema boot (create/verify), host-owned, fail-closed.

v1: create-if-empty, match-by-semantic-hash-or-reject under advisory xact lock.
No auto-drop. No destructive migration.
"""

from std.collections import List

from mojobox import (
    Schema,
    SchemaMeta,
    catalog_text,
    generate_ddl,
    resolve_pg_schema,
    GENERATOR_VERSION,
)
from mojobox.db_store import DBStore, DbResult, DbValue
from mojobox.fault import fault


def _txt(value: String) -> DbValue:
    return DbValue(False, value.copy())


def _qname(pg_schema: String, name: String) -> String:
    return '"' + pg_schema.replace('"', '""') + '"."' + name.replace('"', '""') + '"'


def _check(result: DbResult) raises:
    if result.error:
        var err = result.error.value().copy()
        var msg = err.code
        if err.subcode.byte_length() > 0:
            msg += ": " + err.subcode
        if err.detail.byte_length() > 0:
            msg += ": " + err.detail
        raise Error(msg)


def _exec[D: DBStore & Movable](mut db: D, sql: String, params: List[DbValue], timeout_ms: Int) raises -> DbResult:
    var result = db.query(sql, params.copy(), timeout_ms)
    _check(result)
    return result^


def _begin[D: DBStore & Movable](mut db: D, timeout_ms: Int) raises:
    _ = _exec(db, "BEGIN", List[DbValue](), timeout_ms)


def _commit[D: DBStore & Movable](mut db: D, timeout_ms: Int) raises:
    _ = _exec(db, "COMMIT", List[DbValue](), timeout_ms)


def _rollback[D: DBStore & Movable](mut db: D, timeout_ms: Int):
    try:
        _ = db.query("ROLLBACK", List[DbValue](), timeout_ms)
    except:
        pass


def _lock[D: DBStore & Movable](mut db: D, pg_schema: String, timeout_ms: Int) raises:
    var params = List[DbValue]()
    params.append(_txt(pg_schema))
    _ = _exec(db, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", params, timeout_ms)


def _schema_exists[D: DBStore & Movable](mut db: D, pg_schema: String, timeout_ms: Int) raises -> Bool:
    var params = List[DbValue]()
    params.append(_txt(pg_schema))
    var result = _exec(
        db,
        "SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = 'mx_meta' LIMIT 1",
        params,
        timeout_ms,
    )
    return len(result.rows) > 0


def _load_meta[D: DBStore & Movable](mut db: D, pg_schema: String, timeout_ms: Int) raises -> SchemaMeta:
    var result = _exec(
        db,
        "SELECT owner_service, dbschema, version, semantic_hash, installed_catalog, generator_version, min_compatible FROM "
        + _qname(pg_schema, "mx_meta") + " WHERE id = 1",
        List[DbValue](),
        timeout_ms,
    )
    if len(result.rows) == 0:
        raise fault("native", "mx_meta row missing for schema '" + pg_schema + "'")
    var row = result.rows[0].copy()
    var meta = SchemaMeta()
    if len(row) < 7: raise Error("mxdb-pg: mx_meta column missing")
    meta.owner_service = row[0].text.copy() if not row[0].is_null else String()
    meta.dbschema = row[1].text.copy() if not row[1].is_null else String()
    meta.version = Int(row[2].text) if not row[2].is_null else 0
    meta.semantic_hash = row[3].text.copy() if not row[3].is_null else String()
    meta.installed_catalog = row[4].text.copy() if not row[4].is_null else String()
    meta.generator_version = row[5].text.copy() if not row[5].is_null else String()
    meta.min_compatible = row[6].text.copy() if not row[6].is_null else String()
    return meta^


def boot_db_schema[D: DBStore & Movable](
    mut db: D,
    service: String,
    schema: Schema,
    timeout_ms: Int = 5000,
) raises -> String:
    if service.byte_length() == 0:
        raise fault("schema", "cannot boot dbschema without service name")
    var pg_schema = resolve_pg_schema(service, schema.name)
    var ddl = generate_ddl(schema, pg_schema, service, GENERATOR_VERSION, GENERATOR_VERSION)
    _begin(db, timeout_ms)
    try:
        _lock(db, pg_schema, timeout_ms)
        if not _schema_exists(db, pg_schema, timeout_ms):
            for stmt in ddl.statements:
                _ = _exec(db, stmt, List[DbValue](), timeout_ms)
            _commit(db, timeout_ms)
            return String("created")
        var installed = _load_meta(db, pg_schema, timeout_ms)
        if installed.owner_service != service:
            raise fault("native", "conflict: mx_meta owner_service mismatch for " + pg_schema)
        if installed.dbschema != schema.name:
            raise fault("native", "conflict: mx_meta dbschema mismatch for " + pg_schema)
        if installed.semantic_hash != schema.hash or installed.installed_catalog != catalog_text(ddl.columns):
            raise fault("native", "conflict: schema drift for " + pg_schema + "; migration required")
        _commit(db, timeout_ms)
        return String("verified")
    except e:
        _rollback(db, timeout_ms)
        raise e
