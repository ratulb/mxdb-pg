"""PostgreSQL DDL generation from a Schema (pure text, no I/O).

    var ddl = generate_ddl(schema)                       # legacy unqualified
    var ddl = generate_ddl(schema, "orders_orders")      # one service namespace
    ddl.script()        # the whole script, statements separated by blank lines
    ddl.statements      # one entry per statement
    ddl.columns         # expected catalog lines "table.column:type:notnull|null"
    ddl.meta            # the mx_meta row this script installs

The mapping is the one PostgresDocStore must honor (see docs/ddl.md):

  * One table per document type: the key column, `mx_rev bigint`, `mx_body text`
    (canonical XML, the source of truth), one column per top-level single strong
    link (FK) and one per `unique` field. Nothing else is a column in v1.
  * ALL key and link columns are `text COLLATE "C"`, so Postgres orders and
    compares keys exactly like the engine (bytewise). int and uuid keys carry a
    CHECK for their canonical form. `unique` columns hold the field's canonical
    text, which is 1:1 with the value, so uniqueness equals the engine's.
  * Many-links and list links get a link table `<doc>__<member>` or
    `<doc>__<list>__<member>` with (owner, ord, target). Weak links have no column
    or table: they live only in the body.
  * Every FK and UNIQUE is DEFERRABLE INITIALLY DEFERRED (checked at COMMIT, like
    the engine). restrict -> ON DELETE NO ACTION, cascade -> ON DELETE CASCADE.
  * Explicit constraint and index names contain a '.', which table names never do,
    so they cannot collide with tables. Names over 63 bytes are shortened to 54
    bytes + '_' + 8 hex of their FNV-1a hash.
  * mx_meta, mx_log, mx_txn and mx_lease live inside each service namespace.
    The host durability tables are separate and stay in the host namespace.

When `pg_schema` is non-empty every table, FK target and index target is
qualified and the script starts with `CREATE SCHEMA IF NOT EXISTS`. Pass the
resolved name from `resolve_pg_schema`; never the bare `<dbschema name>`.
"""
from mxpersist import Schema, DocDef, Member, ListDef
from mxpersist.schema import _fnv1a64_hex
from mxpersist.fault import fault
from mxpersist import SchemaMeta, GENERATOR_VERSION, catalog_text

comptime PG_IDENT_MAX = 63

comptime TEXT_C = 'text COLLATE "C"'


def quote_ident(s: String) -> String:
    """Always-quoted identifier (embedded quotes doubled)."""
    return '"' + s.replace('"', '""') + '"'


def pg_name(s: String) -> String:
    """`s`, shortened deterministically if it exceeds Postgres' 63-byte limit."""
    var b = s.as_bytes()
    if len(b) <= PG_IDENT_MAX:
        return s
    var head = String(StringSlice(unsafe_from_utf8=b[:54]))
    var h = _fnv1a64_hex(s)
    return head + "_" + String(StringSlice(unsafe_from_utf8=h.as_bytes()[:8]))


def _sanitize_ident(raw: String) -> String:
    """Lowercase `raw` to `[a-z0-9_]`, prefixing `s_` when it starts illegally."""
    var lower = raw.lower()
    var b = lower.as_bytes()
    var out = String()
    for i in range(len(b)):
        var c = b[i]
        var ok = (c >= 97 and c <= 122) or (c >= 48 and c <= 57) or c == 95
        if ok:
            out += chr(Int(c))
        else:
            out += "_"
    if out.byte_length() == 0:
        out = String("s")
    var first = out.as_bytes()[0]
    if not ((first >= 97 and first <= 122) or first == 95):
        var prev = out
        out = "s_" + prev
    return out^


def resolve_pg_schema(service: String, dbschema: String) raises -> String:
    """Derive the physical namespace `<service>_<dbschema>`.

    Sanitization and truncation both append a stable short hash so two raw
    names that sanitize/truncate to the same text cannot share a namespace.
    """
    if service.byte_length() == 0:
        raise fault("schema", "cannot resolve a namespace without a service name")
    if dbschema.byte_length() == 0:
        raise fault("schema", "cannot resolve a namespace without a dbschema name")
    var raw = service + "_" + dbschema
    var base = _sanitize_ident(raw)
    if base == raw and base.byte_length() <= PG_IDENT_MAX:
        return base^
    var head = base
    if base.byte_length() > 54:
        head = String(StringSlice(unsafe_from_utf8=base.as_bytes()[:54]))
    var h = _fnv1a64_hex(raw)
    return head + "_" + String(StringSlice(unsafe_from_utf8=h.as_bytes()[:8]))


def _qname(pg_schema: String, name: String) -> String:
    if pg_schema.byte_length() == 0:
        return quote_ident(name)
    return quote_ident(pg_schema) + "." + quote_ident(name)


def _sql_literal(s: String) -> String:
    return "'" + s.replace("'", "''") + "'"


struct Ddl(Movable):
    var statements: List[String]
    var columns: List[String]
    var pg_schema: String
    var meta: SchemaMeta

    def __init__(out self):
        self.statements = List[String]()
        self.columns = List[String]()
        self.pg_schema = String()
        self.meta = SchemaMeta()

    def script(self) -> String:
        var out = String()
        for s in self.statements:
            out += s + "\n\n"
        return out^


def _create_table(table: String, items: List[String]) -> String:
    var out = "CREATE TABLE " + table + " (\n"
    for i in range(len(items)):
        out += "  " + items[i]
        out += ",\n" if i < len(items) - 1 else "\n"
    return out + ");"


def _claim(mut used: List[String], name: String, what: String) raises:
    for u in used:
        if u == name:
            raise fault("schema", "generated " + what + " name '" + name + "' collides with another generated name")
    used.append(name)


def _key_check(key: String, type: String) -> String:
    var q = quote_ident(key)
    if type == "int":
        return (
            "CASE WHEN " + q + " ~ '^(0|-?[1-9][0-9]{0,18})$' THEN "
            + "(" + q + ")::numeric BETWEEN -9223372036854775808 AND 9223372036854775807 "
            + "ELSE false END"
        )
    if type == "uuid":
        return q + " ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'"
    return "octet_length(" + q + ") BETWEEN 1 AND 512"


def _target_key(schema: Schema, coll: String) raises -> String:
    var d = schema.doc(coll)
    if not d:
        raise fault("schema", "link target '" + coll + "' does not exist")
    return d.value().key


def _on_delete(m: Member) -> String:
    return "CASCADE" if m.on_delete == "cascade" else "NO ACTION"


def _fk(
    pg_schema: String, table: String, col: String, target: String, tcol: String,
    action: String,
) -> String:
    var cname = pg_name(table + "." + col + ".fk")
    return (
        "ALTER TABLE " + _qname(pg_schema, table) + " ADD CONSTRAINT " + quote_ident(cname)
        + " FOREIGN KEY (" + quote_ident(col) + ") REFERENCES " + _qname(pg_schema, target)
        + " (" + quote_ident(tcol) + ") ON DELETE " + action
        + " DEFERRABLE INITIALLY DEFERRED;"
    )


def _index(pg_schema: String, table: String, name: String, cols: List[String]) -> String:
    var cs = String()
    for i in range(len(cols)):
        cs += quote_ident(cols[i])
        if i < len(cols) - 1:
            cs += ", "
    return (
        "CREATE INDEX " + quote_ident(pg_name(table + "." + name + ".ix"))
        + " ON " + _qname(pg_schema, table) + " (" + cs + ");"
    )


def _system_tables(pg_schema: String) -> List[String]:
    var out = List[String]()
    out.append(_create_table(_qname(pg_schema, "mx_meta"), [
        '"id" integer NOT NULL',
        '"owner_service" text NOT NULL',
        '"dbschema" text NOT NULL',
        '"version" integer NOT NULL',
        '"semantic_hash" text NOT NULL',
        '"installed_catalog" text NOT NULL',
        '"generator_version" text NOT NULL',
        '"min_compatible" text NOT NULL',
        'CONSTRAINT "mx_meta.pk" PRIMARY KEY ("id")',
        'CONSTRAINT "mx_meta.one_row" CHECK ("id" = 1)',
    ]))
    out.append(_create_table(_qname(pg_schema, "mx_log"), [
        '"stream" ' + TEXT_C + " NOT NULL",
        '"seq" bigint NOT NULL',
        '"body" text NOT NULL',
        'CONSTRAINT "mx_log.pk" PRIMARY KEY ("stream", "seq")',
    ]))
    out.append(_create_table(_qname(pg_schema, "mx_txn"), [
        '"id" ' + TEXT_C + " NOT NULL",
        '"seq" bigint GENERATED ALWAYS AS IDENTITY',
        '"request_hash" text NOT NULL',
        '"state" text NOT NULL',
        '"result" text NOT NULL',
        '"committed_at" timestamptz NOT NULL DEFAULT now()',
        'CONSTRAINT "mx_txn.pk" PRIMARY KEY ("id")',
    ]))
    out.append(_create_table(_qname(pg_schema, "mx_lease"), [
        '"name" ' + TEXT_C + " NOT NULL",
        '"owner" text NOT NULL',
        '"epoch" bigint NOT NULL',
        '"expires_at" timestamptz NOT NULL',
        'CONSTRAINT "mx_lease.pk" PRIMARY KEY ("name")',
    ]))
    return out^


def _link_table(
    pg_schema: String,
    mut ddl: Ddl, mut fks: List[String], mut idx: List[String], mut used: List[String],
    owner: String, okey: String, tname: String, target: String, tkey: String,
) raises:
    var t = pg_name(tname)
    _claim(used, t, "table")
    ddl.statements.append(_create_table(_qname(pg_schema, t), [
        '"owner" ' + TEXT_C + " NOT NULL",
        '"ord" integer NOT NULL',
        '"target" ' + TEXT_C + " NOT NULL",
        "CONSTRAINT " + quote_ident(pg_name(t + ".pk")) + ' PRIMARY KEY ("owner", "ord")',
    ]))
    for c in ["owner", "ord", "target"]:
        ddl.columns.append(t + "." + String(c) + ":" + ("integer" if c == "ord" else "text") + ":notnull")
    fks.append(_fk(pg_schema, t, "owner", pg_name(owner), okey, "CASCADE"))
    fks.append(_fk(pg_schema, t, "target", pg_name(target), tkey, "NO ACTION"))
    idx.append(_index(pg_schema, t, "target", ["target", "owner"]))


def generate_ddl(
    schema: Schema,
    pg_schema: String = "",
    owner_service: String = "",
    generator_version: String = GENERATOR_VERSION,
    min_compatible: String = GENERATOR_VERSION,
) raises -> Ddl:
    var ddl = Ddl()
    ddl.pg_schema = pg_schema.copy()
    if pg_schema.byte_length() > 0:
        ddl.statements.append("CREATE SCHEMA IF NOT EXISTS " + quote_ident(pg_schema) + ";")
    for s in _system_tables(pg_schema):
        ddl.statements.append(s)
    var used = List[String]()
    for n in ["mx_meta", "mx_log", "mx_txn", "mx_lease"]:
        used.append(String(n))
    var fks = List[String]()
    var idx = List[String]()
    # document tables
    for d in schema.docs:
        var t = pg_name(d.name)
        _claim(used, t, "table")
        var items = List[String]()
        items.append(quote_ident(d.key) + " " + TEXT_C + " NOT NULL")
        items.append('"mx_rev" bigint NOT NULL')
        items.append('"mx_body" text NOT NULL')
        ddl.columns.append(t + "." + d.key + ":text:notnull")
        ddl.columns.append(t + ".mx_rev:bigint:notnull")
        ddl.columns.append(t + ".mx_body:text:notnull")
        var uniques = List[String]()
        var key_type = String()
        for m in d.members:
            if m.name == d.key:
                key_type = m.type
        for m in d.members:
            if m.is_link() and not m.weak and not m.many:
                items.append(quote_ident(m.name) + " " + TEXT_C + (" NOT NULL" if m.required else ""))
                ddl.columns.append(t + "." + m.name + ":text:" + ("notnull" if m.required else "null"))
                var tk = _target_key(schema, m.to)
                fks.append(_fk(pg_schema, t, m.name, pg_name(m.to), tk, _on_delete(m)))
                idx.append(_index(pg_schema, t, m.name, [m.name, d.key]))
            elif m.is_field() and m.unique and m.name != d.key:
                items.append(quote_ident(m.name) + " " + TEXT_C)
                ddl.columns.append(t + "." + m.name + ":text:null")
                uniques.append(m.name)
        items.append("CONSTRAINT " + quote_ident(pg_name(t + ".pk")) + " PRIMARY KEY (" + quote_ident(d.key) + ")")
        items.append("CONSTRAINT " + quote_ident(pg_name(t + ".key_chk")) + " CHECK (" + _key_check(d.key, key_type) + ")")
        for u in uniques:
            items.append("CONSTRAINT " + quote_ident(pg_name(t + "." + u + ".uq")) + " UNIQUE (" + quote_ident(u) + ") DEFERRABLE INITIALLY DEFERRED")
        ddl.statements.append(_create_table(_qname(pg_schema, t), items))
    # link tables for many-links and list links
    for d in schema.docs:
        for m in d.members:
            if m.is_link() and not m.weak and m.many:
                _link_table(
                    pg_schema, ddl, fks, idx, used, d.name, d.key,
                    d.name + "__" + m.name, m.to, _target_key(schema, m.to),
                )
        for l in d.lists:
            for m in l.members:
                if m.is_link() and not m.weak:
                    _link_table(
                        pg_schema, ddl, fks, idx, used, d.name, d.key,
                        d.name + "__" + l.name + "__" + m.name, m.to,
                        _target_key(schema, m.to),
                    )
    for f in fks:
        ddl.statements.append(f)
    for i in idx:
        ddl.statements.append(i)
    var owner = owner_service
    if owner.byte_length() == 0:
        owner = pg_schema if pg_schema.byte_length() > 0 else schema.name
    var meta = SchemaMeta(
        owner, schema.name, schema.version, schema.hash, catalog_text(ddl.columns),
        generator_version, min_compatible,
    )
    ddl.meta = meta.copy()
    ddl.statements.append(
        "INSERT INTO " + _qname(pg_schema, "mx_meta")
        + ' ("id", "owner_service", "dbschema", "version", "semantic_hash", '
        + '"installed_catalog", "generator_version", "min_compatible") VALUES (1, '
        + _sql_literal(meta.owner_service) + ", "
        + _sql_literal(meta.dbschema) + ", "
        + String(meta.version) + ", "
        + _sql_literal(meta.semantic_hash) + ", "
        + _sql_literal(meta.installed_catalog) + ", "
        + _sql_literal(meta.generator_version) + ", "
        + _sql_literal(meta.min_compatible) + ");"
    )
    return ddl^
