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
    assert_true(out.find('CREATE TABLE "customer"') >= 0, "customer table")
    assert_true(out.find('"id" text COLLATE "C" NOT NULL') >= 0, "key column")
    assert_true(
        out.find('CONSTRAINT "customer.pk" PRIMARY KEY ("id")') >= 0,
        "primary key",
    )
    assert_true(out.find('"customer.key_chk"') >= 0, "key check")
    assert_true(out.find('"age"') < 0, "plain fields stay in mx_body")
    assert_true(out.find("mx_meta") >= 0, "system tables")
    print("  ok   struct DDL from a source directory")

    var schema = run_cli(_args("struct_pkg.Tag", "tests", "schema"))
    assert_true(schema.find("doc=tag") >= 0, "schema emit")
    assert_true(schema.find("id:int:notnull") >= 0, "int key")
    print("  ok   schema emit")

    var built = run(
        "mkdir -p build && mojo precompile tests/struct_pkg -o"
        " build/struct_pkg.mojoc 2>&1; echo RC=$?"
    )
    if built.find("RC=0") < 0:
        raise Error("precompile failed: " + built)
    var from_mojoc = run_cli(
        _args("struct_pkg.Customer", "build/struct_pkg.mojoc")
    )
    assert_true(
        from_mojoc.find('CREATE TABLE "customer"') >= 0, "table from mojoc"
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
