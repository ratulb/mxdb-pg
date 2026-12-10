from mozz import fuzz, FuzzConfig

from mxdb_pg.session_state import (
    acquire_slot,
    can_acquire,
    fail_slot,
    needs_reset,
    observe_status,
    release_slot,
    SessionSlotState,
)


def _assert(ok: Bool, message: String) raises:
    if not ok:
        raise Error(message)


def target(data: List[UInt8]) raises:
    if len(data) < 2:
        return
    var state = SessionSlotState(Int(data[0]) % 4, UInt8(Int(data[1]) % 4 + 65))
    try:
        var acquired = can_acquire(state)
        if acquired:
            acquire_slot(state)
        observe_status(state, UInt8(Int(data[0]) % 4 + 73))
        var reset = needs_reset(state)
        if not reset:
            release_slot(state)
        else:
            fail_slot(state)
    except e:
        _assert(
            String(e).startswith("pool:"),
            "assertion failed: unsanitized pool error",
        )


def main() raises:
    var seeds = List[List[UInt8]]()
    seeds.append(List[UInt8](length=2, fill=UInt8(0)))
    seeds.append(List[UInt8](length=2, fill=UInt8(1)))
    seeds.append(List[UInt8](length=2, fill=UInt8(2)))
    seeds.append(List[UInt8](length=2, fill=UInt8(3)))
    fuzz(
        target,
        FuzzConfig(
            max_runs=20_000,
            seed=0,
            verbose=False,
            crash_dir=".mozz_crashes/session-state",
            corpus_dir="fuzz/corpus/session-state",
            max_input_len=64,
        ),
        seeds,
    )
