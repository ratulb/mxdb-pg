from mozz import fuzz, FuzzConfig

from mxdb_pg.statement_cache import StatementCache


def _assert(ok: Bool, message: String) raises:
    if not ok:
        raise Error(message)


def target(data: List[UInt8]) raises:
    if len(data) < 2:
        return
    try:
        var cache = StatementCache(Int(data[0]) % 6)
        var i = 1
        while i + 2 < len(data):
            var sql = String("q") + String(Int(data[i]) % 8)
            var action = Int(data[i + 1]) % 3
            if action == 0:
                var plan = cache.prepare(sql)
                if plan.close:
                    _ = plan.close.value()
            elif action == 1:
                var found = cache.lookup(sql)
                if found:
                    _ = found.value()
            else:
                cache.invalidate(sql)
            i += 2
    except e:
        _assert(
            String(e).startswith("statement cache:"),
            "assertion failed: unsanitized statement cache error",
        )


def main() raises:
    var seeds = List[List[UInt8]]()
    seeds.append(List[UInt8](length=3, fill=UInt8(0)))
    seeds.append(List[UInt8](length=3, fill=UInt8(1)))
    seeds.append(List[UInt8](length=3, fill=UInt8(2)))
    seeds.append(List[UInt8](length=3, fill=UInt8(3)))
    fuzz(
        target,
        FuzzConfig(
            max_runs=20_000,
            seed=0,
            verbose=False,
            crash_dir=".mozz_crashes/statement-cache",
            corpus_dir="fuzz/corpus/statement-cache",
            max_input_len=96,
        ),
        seeds,
    )
