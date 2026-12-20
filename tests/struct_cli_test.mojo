from std.collections import List
from std.subprocess import run
from std.testing import assert_true

from mxdb_pg.struct_cli import run_cli


def _args(
    struct_path: String, include: String, emit: String = "ddl"
) -> List[String]:
    var a = List[String]()
    a.append("struct-ddl")
    a.append("--struct")
    a.append(struct_path)
    a.append("-I")
    a.append(include)
    a.append("--emit")
    a.append(emit)
    return a^


def main() raises:
    var out = run_cli(_args("struct_pkg.Customer", "tests"))
    assert_true('CREATE TABLE "customer"' in out, "customer table")
    assert_true('"id" text COLLATE "C" NOT NULL' in out, "key column")
    assert_true(
        'CONSTRAINT "customer.pk" PRIMARY KEY ("id")' in out,
        "primary key",
    )
    assert_true('"customer.key_chk"' in out, "key check")
    assert_true('"age"' not in out, "plain fields stay in mx_body")
    assert_true("mx_meta" in out, "system tables")
    print("  ok   struct DDL from a source directory")

    var schema = run_cli(_args("struct_pkg.Tag", "tests", "schema"))
    assert_true("doc=tag" in schema, "schema emit")
    assert_true("id:int:notnull" in schema, "int key")
    print("  ok   schema emit")

    var built = run(
        "mkdir -p build && mojo precompile tests/struct_pkg -o"
        " build/struct_pkg.mojoc 2>&1; echo RC=$?"
    )
    if "RC=0" not in built:
        raise Error("precompile failed: " + built)
    var from_mojoc = run_cli(
        _args("struct_pkg.Customer", "build/struct_pkg.mojoc")
    )
    assert_true(
        'CREATE TABLE "customer"' in from_mojoc, "table from mojoc"
    )
    print("  ok   struct DDL from a .mojoc package")

    var rejected = False
    try:
        _ = run_cli(_args("../evil.Customer", "tests"))
    except:
        rejected = True
    assert_true(rejected, "invalid struct path rejected")
    var rejected_include = False
    try:
        _ = run_cli(_args("struct_pkg.Customer", "tests; rm -rf /"))
    except:
        rejected_include = True
    assert_true(rejected_include, "invalid include rejected")
    print("  ok   invalid arguments rejected")
    var xml_leak = run(
        "grep -l mxtree tests/struct_pkg/__init__.mojo 2>/dev/null"
    )
    assert_true(
        xml_leak.strip().byte_length() == 0,
        "struct fixture must not import mxtree",
    )
    print("  ok   struct fixture is XMLform-free")
    print("struct cli tests passed")
