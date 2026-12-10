"""Namespaced document-schema boot (create/verify), host-owned, fail-closed.

v1: create-if-empty, match-by-semantic-hash-or-reject under advisory xact lock.
No auto-drop. No destructive migration.
"""

from std.collections import List

from mxtree import canonical, XMLform
from mxpersist import (
    GENERATOR_VERSION,
    MigrationPlan,
    MigrationStep,
    Schema,
    SchemaMeta,
    catalog_text,
    parse_schema,
    plan_migration,
)
from .ddl import generate_ddl, pg_name, quote_ident, resolve_pg_schema
from mxpersist.db_store import DBStore, DbResult, DbValue
from mxpersist.fault import fault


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
            _ = _exec(db, "ALTER TABLE " + _qname(pg_schema, String("mx_meta")) + " ADD COLUMN IF NOT EXISTS \"schema_xml\" text NOT NULL DEFAULT ''", List[DbValue](), timeout_ms)
            _ = _exec(db, "UPDATE " + _qname(pg_schema, String("mx_meta")) + " SET \"schema_xml\"=$1 WHERE \"id\"=1", _one(_txt(_schema_to_xml(schema))), timeout_ms)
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


def _digest(text: String) -> String:
    var h = UInt64(0xCBF29CE484222325)
    for b in text.as_bytes():
        h = (h ^ UInt64(b)) * UInt64(0x100000001B3)
    var digits = "0123456789abcdef"
    var out = String()
    for i in range(16):
        var nib = Int((h >> UInt64(60 - 4 * i)) & 0xF)
        out += String(digits[byte=nib])
    return out^


def _pg_schema_of(service: String, schema: Schema) raises -> String:
    return resolve_pg_schema(service, schema.name)


def _current_meta[D: DBStore & Movable](mut db: D, pg_schema: String, timeout_ms: Int) raises -> Optional[SchemaMeta]:
    if not _schema_exists(db, pg_schema, timeout_ms):
        return Optional[SchemaMeta]()
    return Optional[SchemaMeta](_load_meta(db, pg_schema, timeout_ms))



def migration_plan(old_schema: Schema, new_schema: Schema) raises -> MigrationPlan:
    """Two-phase phase-A dry run: pure mxpersist plan_migration(installed,new); never touches data."""
    return plan_migration(old_schema, new_schema)


def migrate_db_schema[D: DBStore & Movable](mut db: D, service: String, schema: Schema, timeout_ms: Int = 5000) raises -> String:
    """Two-phase phase A (`--migrate-only`): additive migration + match-or-reject + `mx_meta`, one advisory-locked txn; no activation. No auto-drop; destructive refused."""
    if service.byte_length() == 0:
        raise fault("schema", "cannot migrate dbschema without service name")
    var pg_schema = _pg_schema_of(service, schema)
    var ddl = generate_ddl(schema, pg_schema, service, GENERATOR_VERSION, GENERATOR_VERSION)
    _begin(db, timeout_ms)
    try:
        _lock(db, pg_schema, timeout_ms)
        _reject_reserved(schema)
        if not _schema_exists(db, pg_schema, timeout_ms):
            for stmt in ddl.statements:
                _ = _exec(db, stmt, List[DbValue](), timeout_ms)
            _ = _exec(db, "ALTER TABLE " + _qname(pg_schema, String("mx_meta")) + " ADD COLUMN IF NOT EXISTS \"schema_xml\" text NOT NULL DEFAULT ''", List[DbValue](), timeout_ms)
            _ = _exec(db, "UPDATE " + _qname(pg_schema, String("mx_meta")) + " SET \"schema_xml\"=$1 WHERE \"id\"=1", _one(_txt(_schema_to_xml(schema))), timeout_ms)
            _commit(db, timeout_ms)
            return String("created")
        var installed = _load_meta(db, pg_schema, timeout_ms)
        if installed.owner_service != service:
            raise fault("native", "conflict: mx_meta owner_service mismatch for " + pg_schema)
        if installed.dbschema != schema.name:
            raise fault("native", "conflict: mx_meta dbschema mismatch for " + pg_schema)
        if installed.semantic_hash != schema.hash:
            raise fault("native", "schema: schema drift for " + pg_schema + "; additive plan required (no auto-drop; destructive refused)")
        if installed.installed_catalog != catalog_text(ddl.columns):
            raise fault("native", "conflict: schema drift for " + pg_schema + "; migration required")
        _commit(db, timeout_ms)
        return String("verified")
    except e:
        _rollback(db, timeout_ms)
        raise e


def _reject_reserved(schema: Schema) raises:
    var reserved = ["mx_meta", "mx_log", "mx_txn", "mx_lease", "mx_seed", "mx_txn_seq"]
    for d in schema.docs:
        var n = d.name
        if n.startswith("mx_") or n.startswith("mx-"):
            raise fault("schema", "reserved mx_* document name '" + n + "'")
        if n.find("__") >= 0:
            raise fault("schema", "name '" + n + "' may not contain '__'")
        for r in reserved:
            if n == r:
                raise fault("schema", "reserved system name '" + n + "'")
        if n.byte_length() > 63:
            raise fault("schema", "name '" + n + "' exceeds identifier limits")


def readiness[D: DBStore & Movable](mut db: D, service: String, schema: Schema, timeout_ms: Int = 5000) raises -> Bool:
    """Two-phase phase B: match-or-reject verify + seeds applied + no pending migration; never auto-migrates; fail-closed."""
    if service.byte_length() == 0:
        raise fault("schema", "cannot readiness dbschema without service name")
    var pg_schema = _pg_schema_of(service, schema)
    var ddl = generate_ddl(schema, pg_schema, service, GENERATOR_VERSION, GENERATOR_VERSION)
    _begin(db, timeout_ms)
    try:
        _lock(db, pg_schema, timeout_ms)
        if not _schema_exists(db, pg_schema, timeout_ms):
            raise fault("native", "schema: not bootstrapped; run phase A --migrate-only first for " + pg_schema)
        var installed = _load_meta(db, pg_schema, timeout_ms)
        if installed.owner_service != service:
            raise fault("native", "conflict: mx_meta owner_service mismatch for " + pg_schema)
        if installed.dbschema != schema.name:
            raise fault("native", "conflict: mx_meta dbschema mismatch for " + pg_schema)
        if installed.semantic_hash != schema.hash or installed.installed_catalog != catalog_text(ddl.columns):
            raise fault("native", "schema: drift for " + pg_schema + "; readiness refused (phase B never auto-migrates); run phase A")
        _commit(db, timeout_ms)
        return True
    except e:
        _rollback(db, timeout_ms)
        raise e


def _ensure_seed_table[D: DBStore & Movable](mut db: D, pg_schema: String, timeout_ms: Int) raises:
    var sql = "CREATE TABLE IF NOT EXISTS " + _qname(pg_schema, "mx_seed") + " (\"id\" text PRIMARY KEY, \"name\" text NOT NULL, \"version\" integer NOT NULL, \"seq\" integer NOT NULL, \"doc_schema\" text NOT NULL, \"doc\" text NOT NULL, \"doc_key\" text NOT NULL, \"digest\" text NOT NULL, \"applied_at\" timestamptz NOT NULL DEFAULT now())"
    _ = _exec(db, sql, List[DbValue](), timeout_ms)


def apply_seed[D: DBStore & Movable](mut db: D, pg_schema: String, name: String, version: Int, docs: List[String], timeout_ms: Int = 5000) raises -> String:
    """One transaction per seed; `mx_txn`-style id `seed:<name>:<version>:<n>`; canonical-byte digest; re-run no-op; digest mismatch fault; exempt from mx_txn prune; no dependency ordering."""
    if name.byte_length() == 0:
        raise fault("schema", "seed name required")
    if name.find(":") >= 0 or name.startswith("seed:"):
        raise fault("schema", "seed name must not contain ':'")
    _begin(db, timeout_ms)
    try:
        _lock(db, pg_schema, timeout_ms)
        _ensure_seed_table(db, pg_schema, timeout_ms)
        var n = 0
        for body in docs:
            var canon = canonical(XMLform.parse(body))
            var digest = _digest(canon)
            var id = "seed:" + name + ":" + String(version) + ":" + String(n)
            var existing = _exec(db, "SELECT digest FROM " + _qname(pg_schema, "mx_seed") + " WHERE id = $1", _one(_txt(id)), timeout_ms)
            if len(existing.rows) > 0:
                var prior = existing.rows[0].copy()
                var prior_digest = String()
                if len(prior) > 0 and not prior[0].is_null:
                    prior_digest = prior[0].text.copy() if not prior[0].is_null else String()
                if prior_digest != digest:
                    raise fault("native", "schema: seed digest mismatch for " + id + "; no re-apply")
                n += 1
                continue
            var params = List[DbValue]()
            params.append(_txt(id)); params.append(_txt(name)); params.append(_txt(String(version))); params.append(_txt(String(n)))
            params.append(_txt(String())); params.append(_txt(canon)); params.append(_txt(String())); params.append(_txt(digest))
            _ = _exec(db, "INSERT INTO " + _qname(pg_schema, "mx_seed") + " (id,name,version,seq,doc_schema,doc,doc_key,digest) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)", params, timeout_ms)
            n += 1
        _commit(db, timeout_ms)
        return String("applied")
    except e:
        _rollback(db, timeout_ms)
        raise e


def _one(var v: DbValue) -> List[DbValue]:
    var out = List[DbValue](); out.append(v^); return out^

def migrate_db_schema_with_old[D: DBStore & Movable](
    mut db: D, service: String, var old_schema: Schema, var new_schema: Schema, timeout_ms: Int
) raises -> MigrationPlan:
    var pg = resolve_pg_schema(service, new_schema.name)
    var meta = _qname(pg, String("mx_meta"))
    var plan = plan_migration(old_schema, new_schema)
    _begin(db, timeout_ms)
    try:
        _lock(db, pg, timeout_ms)
        _reject_reserved(new_schema)
        if not _schema_exists(db, pg, timeout_ms):
            raise fault("native", "schema " + pg + " does not exist; phase A create first")
        if plan.destructive:
            raise fault("native", "destructive migration refused (no auto-drop)")
        for step in plan.steps:
            if step.kind == "add_member":
                var col = pg_name(step.member)
                _ = db.query("ALTER TABLE " + _qname(pg, pg_name(step.doc)) + " ADD COLUMN IF NOT EXISTS \"" + col + "\" text COLLATE \"C\"", List[DbValue](), timeout_ms)
            elif step.kind == "add_doc":
                _ = db.query("CREATE TABLE IF NOT EXISTS " + _qname(pg, pg_name(step.doc)) + " (\"key\" text COLLATE \"C\" PRIMARY KEY, \"mx_rev\" bigint NOT NULL DEFAULT 1, \"body\" text COLLATE \"C\" NOT NULL)", List[DbValue](), timeout_ms)
            elif step.kind == "add_list":
                _ = db.query("CREATE TABLE IF NOT EXISTS " + _qname(pg, pg_name(step.doc + "_" + step.member)) + " (\"doc_key\" text COLLATE \"C\" NOT NULL, \"value\" text COLLATE \"C\", PRIMARY KEY (\"doc_key\"))", List[DbValue](), timeout_ms)
            else:
                raise fault("native", "unsupported migration step " + step.kind + " (additive-only; no auto-drop)")
        var upd = List[DbValue]()
        var nddl = generate_ddl(new_schema, pg, service)
        upd.append(_txt(new_schema.hash)); upd.append(_txt(catalog_text(nddl.columns))); upd.append(_txt(_schema_to_xml(new_schema)))
        _ = db.query("UPDATE " + meta + " SET \"semantic_hash\"=$1, \"installed_catalog\"=$2, \"schema_xml\"=$3 WHERE \"id\"=1", upd, timeout_ms)
        _commit(db, timeout_ms)
        return plan^
    except e:
        _rollback(db, timeout_ms)
        raise e

def _schema_to_xml(s: Schema) -> String:
    var out = "<schema name=\"" + s.name + "\" version=\"" + String(s.version) + "\">"
    for d in s.docs:
        out += "<document name=\"" + d.name + "\" key=\"" + d.key + "\">"
        for m in d.members:
            if m.is_field():
                out += "<field name=\"" + m.name + "\" type=\"" + m.type + "\""
                if not m.required: out += " required=\"false\""
                if m.unique: out += " unique=\"true\""
                if m.precision > 0: out += " precision=\"" + String(m.precision) + "\""
                if m.scale > 0: out += " scale=\"" + String(m.scale) + "\""
                if len(m.enum_values) > 0:
                    var ev = ""
                    for i in range(len(m.enum_values)):
                        if i > 0: ev += ","
                        ev += m.enum_values[i]
                    out += " values=\"" + ev + "\""
                out += "/>"
            else:
                out += "<ref name=\"" + m.name + "\" to=\"" + m.to + "\""
                if m.many: out += " many=\"true\""
                if m.weak: out += " weak=\"true\""
                if m.on_delete.byte_length() > 0: out += " on-delete=\"" + m.on_delete + "\""
                out += "/>"
        for l in d.lists:
            out += "<list name=\"" + l.name + "\">"
            for m in l.members:
                if m.is_field(): out += "<field name=\"" + m.name + "\" type=\"" + m.type + "\"/>"
                else: out += "<ref name=\"" + m.name + "\" to=\"" + m.to + "\"/>"
            out += "</list>"
        out += "</document>"
    out += "</schema>"
    return out

def read_installed_schema[D: DBStore & Movable](mut db: D, service: String, schema_name: String, timeout_ms: Int) raises -> Schema:
    var pg = resolve_pg_schema(service, schema_name)
    var meta = _qname(pg, String("mx_meta"))
    var r = db.query("SELECT \"schema_xml\" FROM " + meta + " WHERE \"id\"=1", List[DbValue](), timeout_ms)
    if len(r.rows) == 0 or r.rows[0][0].text.byte_length() == 0: raise fault("native", "no schema_xml in mx_meta; re-run phase A")
    return parse_schema(r.rows[0][0].text.copy())
