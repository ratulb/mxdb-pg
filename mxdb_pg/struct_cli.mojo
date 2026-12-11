"""Struct DDL CLI: reflect an opt-in Mojo struct and print its DDL.

    mojo run -I . tools/struct_ddl.mojo \
        --struct shop_model.Customer -I tests/struct_fixtures

The struct's module must be importable through the given `-I` paths (a source
directory or a precompiled `.mojoc`). Reflection is compile-time only, so the
CLI writes a small harness under `build/`, compiles and runs it with
`mojo run`, and parses its descriptor output. The struct must conform to
`mxpersist.Persistable`; rule violations surface as the harness's compile
errors.
"""
from std.collections import List
from std.io import FileHandle
from std.os import getenv
from std.subprocess import run

from mxpersist import DocDef, ListDef, Member, Schema
from mxpersist.db_store import DbValue
from mxpersist.schema import _fnv1a64_hex
from .db_store import PostgresDB
from .ddl import generate_ddl
from .net_flare import FlareWire
from .pg_wire import PgClient, PgConfig
from .pool import ConnectionPool

comptime HARNESS_DIR = "build/struct_ddl"
comptime HARNESS_PATH = "build/struct_ddl/harness.mojo"


def usage() -> String:
    return (
        "usage: struct-ddl --struct <module.Type> [-I <path>]... "
        "[--emit ddl|schema] [--pg-schema <name>] [--apply]\n"
        "  -I accepts a source directory or a precompiled .mojoc package\n"
        "  --apply executes the DDL against Postgres (MX_PG_HOST, MX_PG_PORT,\n"
        "          MX_PG_USER, MX_PG_PASSWORD, MX_PG_DATABASE, MX_PG_CA)"
    )


def _is_ident(s: String) -> Bool:
    var b = s.as_bytes()
    if len(b) == 0:
        return False
    for i in range(len(b)):
        var c = b[i]
        var alpha = (c >= 65 and c <= 90) or (c >= 97 and c <= 122) or c == 95
        var digit = c >= 48 and c <= 57
        if i == 0 and not alpha:
            return False
        if not (alpha or digit):
            return False
    return True


def _valid_struct_path(s: String) -> Bool:
    var parts = s.split(".")
    if len(parts) < 2:
        return False
    for p in parts:
        if not _is_ident(String(p)):
            return False
    return True


def _valid_include(s: String) -> Bool:
    var b = s.as_bytes()
    if len(b) == 0 or b[0] == 45:
        return False
    for c in b:
        var ok = (c >= 97 and c <= 122) or (c >= 65 and c <= 90)
        ok = ok or (c >= 48 and c <= 57)
        ok = ok or c == 95 or c == 46 or c == 47 or c == 45 or c == 43
        if not ok:
            return False
    return True


def _abs(path: String) raises -> String:
    """Absolute include path: mojo resolves -I relative to the main file's root.
    """
    if path.startswith("/"):
        return path.copy()
    return String(run("pwd").strip()) + "/" + path


def _search_path(path: String) raises -> String:
    """A directory mojo can search: a `.mojoc` file is passed via its parent."""
    var abs = _abs(path)
    if not abs.endswith(".mojoc"):
        return abs^
    var b = abs.as_bytes()
    var slash = -1
    for i in range(len(b)):
        if b[i] == 47:  # '/'
            slash = i
    if slash <= 0:
        return abs^
    return String(StringSlice(unsafe_from_utf8=b[:slash]))


def _split_struct(path: String) -> Tuple[String, String]:
    var b = path.as_bytes()
    var idx = -1
    for i in range(len(b)):
        if b[i] == 46:
            idx = i
    var module = String(StringSlice(unsafe_from_utf8=b[:idx]))
    var type_name = String(StringSlice(unsafe_from_utf8=b[idx + 1 :]))
    return (module^, type_name^)


def _harness(module: String, type_name: String) -> String:
    return (
        "from mxpersist.struct_schema import Persistable\nfrom "
        + module
        + " import "
        + type_name
        + "\n\n\ndef main():\n    var d = "
        + type_name
        + '.doc_def()\n    print("D|" + d.name + "|" + d.key)\n    for m in'
        ' d.members:\n        print("M|" + m.name + "|" + m.type + "|" + ("1"'
        ' if m.required else "0"))\n'
    )


def _write_harness(text: String) raises:
    _ = run("mkdir -p " + HARNESS_DIR)
    var f = FileHandle(HARNESS_PATH, "w")
    _ = f.write(text)
    f.close()


def _parse_descriptor(text: String) raises -> DocDef:
    var doc = String()
    var key = String()
    var seen_doc = False
    var members = List[Member]()
    for raw in text.split("\n"):
        var line = String(raw)
        if line.startswith("D|"):
            var parts = line.split("|")
            if len(parts) != 3:
                raise Error("struct-ddl: malformed descriptor line: " + line)
            doc = String(parts[1])
            key = String(parts[2])
            seen_doc = True
        elif line.startswith("M|"):
            var parts = line.split("|")
            if len(parts) != 4:
                raise Error("struct-ddl: malformed descriptor line: " + line)
            var name = String(parts[1])
            var type = String(parts[2])
            if type != "text" and type != "int" and type != "bool":
                raise Error("struct-ddl: unsupported descriptor type: " + type)
            var required = String(parts[3]) == "1"
            members.append(
                Member(
                    0,
                    name,
                    type,
                    required,
                    List[String](),
                    0,
                    0,
                    False,
                    String(),
                    False,
                    False,
                    String(),
                )
            )
    if not seen_doc or doc.byte_length() == 0 or key.byte_length() == 0:
        raise Error("struct-ddl: harness produced no document descriptor")
    return DocDef(doc, key, members^, List[ListDef]())


def _schema_semantic_text(d: DocDef) -> String:
    var out = String("doc=") + d.name + ";key=" + d.key + ";"
    for m in d.members:
        out += (
            m.name
            + ":"
            + m.type
            + (":notnull" if m.required else ":null")
            + ";"
        )
    return out^


def schema_of(d: DocDef) -> Schema:
    var s = Schema()
    s.name = d.name.copy()
    s.version = 1
    s.hash = _fnv1a64_hex(_schema_semantic_text(d))
    s.docs.append(d.copy())
    return s^


def run_cli(args: List[String]) raises -> String:
    """Run the CLI on `args` (including argv[0]) and return its output."""
    var struct_path = String()
    var includes = List[String]()
    var emit = String("ddl")
    var pg_schema = String()
    var apply = False
    var i = 1
    while i < len(args):
        var a = args[i]
        if a == "--struct":
            if i + 1 >= len(args):
                raise Error("struct-ddl: --struct needs a value\n" + usage())
            struct_path = args[i + 1].copy()
            i += 2
        elif a == "-I":
            if i + 1 >= len(args):
                raise Error("struct-ddl: -I needs a value\n" + usage())
            includes.append(args[i + 1].copy())
            i += 2
        elif a == "--emit":
            if i + 1 >= len(args):
                raise Error("struct-ddl: --emit needs a value\n" + usage())
            emit = args[i + 1].copy()
            i += 2
        elif a == "--apply":
            apply = True
            i += 1
        elif a == "--pg-schema":
            if i + 1 >= len(args):
                raise Error("struct-ddl: --pg-schema needs a value\n" + usage())
            pg_schema = args[i + 1].copy()
            i += 2
        elif a == "--help" or a == "-h":
            return usage()
        else:
            raise Error("struct-ddl: unknown argument '" + a + "'\n" + usage())
    if struct_path.byte_length() == 0:
        raise Error("struct-ddl: --struct is required\n" + usage())
    if not _valid_struct_path(struct_path):
        raise Error("struct-ddl: invalid struct path '" + struct_path + "'")
    if emit != "ddl" and emit != "schema":
        raise Error("struct-ddl: --emit must be ddl or schema")
    if pg_schema.byte_length() > 0 and not _is_ident(pg_schema):
        raise Error("struct-ddl: invalid --pg-schema '" + pg_schema + "'")
    for inc in includes:
        if not _valid_include(inc):
            raise Error("struct-ddl: invalid -I path '" + inc + "'")

    var module, type_name = _split_struct(struct_path)
    _write_harness(_harness(module, type_name))

    var cmd = String("mojo run")
    for inc in includes:
        cmd += " -I " + _search_path(inc)
    cmd += " " + HARNESS_PATH + " 2>&1; echo RC=$?"
    var out = run(cmd)
    if out.find("RC=0") < 0:
        raise Error("struct-ddl: harness failed:\n" + out)

    var d = _parse_descriptor(out)
    if emit == "schema":
        return _schema_semantic_text(d)
    var s = schema_of(d)
    var ddl = generate_ddl(s, pg_schema)
    if apply:
        _apply(ddl.statements)
    return ddl.script()


def _env_int(name: String, default: String) raises -> Int:
    var v = getenv(name, default)
    var n = 0
    var saw = False
    for c in v.codepoint_slices():
        if c < "0" or c > "9":
            break
        saw = True
        n = n * 10 + (ord(c) - ord("0"))
    if not saw:
        return Int(default)
    return n


def open_db() raises -> PostgresDB[FlareWire]:
    """One pooled connection from the MX_PG_* environment."""
    var host = getenv("MX_PG_HOST", "127.0.0.1")
    var port = _env_int("MX_PG_PORT", "5432")
    var user = getenv("MX_PG_USER", "mxcore_test")
    var database = getenv("MX_PG_DATABASE", "mxcore_test")
    var password = getenv("MX_PG_PASSWORD", "mxcore_test")
    var ca_bundle = getenv("MX_PG_CA", "")
    var wire = FlareWire.connect(host, UInt16(port), 5000, ca_bundle)
    var client = PgClient(wire^, 5000)
    client.connect(
        PgConfig(
            host, user, database, password, FlareWire.random_nonce(), False
        ),
        UInt16(port),
        ca_bundle.copy(),
    )
    var pool = ConnectionPool[FlareWire](1)
    pool.add(client^)
    return PostgresDB[FlareWire](pool^)


def _apply(statements: List[String]) raises:
    var db = open_db()
    try:
        for stmt in statements:
            _ = db.query(stmt, List[DbValue](), 5000)
    except e:
        raise Error("struct-ddl: apply failed: " + String(e))
