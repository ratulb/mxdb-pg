from mxdb_pg.ports import Wire, WireConnect
from mxdb_pg.pg_wire import PgClient, PgResult, PgValue
from mxdb_pg.session_state import (
    SESSION_IDLE,
    SESSION_IN_USE,
    TX_IDLE,
    SessionSlotState,
    acquire_slot,
    can_acquire,
    fail_slot,
    needs_reset,
    observe_status,
    release_slot,
)

comptime MAX_POOL = 64


struct PoolSlot[W: WireConnect & Deinitable & Movable](Movable):
    var client: PgClient[Self.W]
    var state: SessionSlotState

    def __init__(out self, var client: PgClient[Self.W]):
        self.client = client^
        self.state = SessionSlotState.idle()


struct ConnectionPool[W: WireConnect & Deinitable & Movable](Movable):
    var slots: List[PoolSlot[Self.W]]
    var capacity: Int

    def __init__(out self, capacity: Int) raises:
        if capacity < 1 or capacity > MAX_POOL:
            raise Error("pool: invalid capacity")
        self.slots = List[PoolSlot[Self.W]]()
        self.capacity = capacity

    def add(mut self, var client: PgClient[Self.W]) raises:
        if len(self.slots) >= self.capacity:
            raise Error("pool: at capacity")
        self.slots.append(PoolSlot[Self.W](client^))

    def acquire(mut self) raises -> Int:
        for i in range(len(self.slots)):
            if can_acquire(self.slots[i].state):
                acquire_slot(self.slots[i].state)
                return i
        raise Error("pool: exhausted")

    def state(self, index: Int) raises -> SessionSlotState:
        if index < 0 or index >= len(self.slots):
            raise Error("pool: invalid slot")
        return self.slots[index].state

    def query_simple(mut self, index: Int, sql: String) raises -> PgResult:
        if index < 0 or index >= len(self.slots):
            raise Error("pool: invalid slot")
        if self.slots[index].state.session != SESSION_IN_USE:
            raise Error("pool: slot not leased")
        var result: PgResult
        try:
            result = self.slots[index].client.query_simple(sql)
        except e:
            fail_slot(self.slots[index].state)
            raise e
        observe_status(self.slots[index].state, result.status)
        return result^

    def query_extended(
        mut self, index: Int, sql: String, params: Span[PgValue, _]
    ) raises -> PgResult:
        if index < 0 or index >= len(self.slots):
            raise Error("pool: invalid slot")
        if self.slots[index].state.session != SESSION_IN_USE:
            raise Error("pool: slot not leased")
        var result: PgResult
        try:
            result = self.slots[index].client.query_extended(sql, params)
        except e:
            fail_slot(self.slots[index].state)
            raise e
        observe_status(self.slots[index].state, result.status)
        return result^

    def query_cached(
        mut self, index: Int, sql: String, params: Span[PgValue, _]
    ) raises -> PgResult:
        if index < 0 or index >= len(self.slots):
            raise Error("pool: invalid slot")
        if self.slots[index].state.session != SESSION_IN_USE:
            raise Error("pool: slot not leased")
        var result: PgResult
        try:
            result = self.slots[index].client.query_cached(sql, params)
        except e:
            fail_slot(self.slots[index].state)
            raise e
        observe_status(self.slots[index].state, result.status)
        return result^

    def release(mut self, index: Int) raises:
        if index < 0 or index >= len(self.slots):
            raise Error("pool: invalid slot")
        var state = self.slots[index].state
        if state.session != SESSION_IN_USE:
            raise Error("pool: slot not leased")
        if needs_reset(state):
            try:
                var result = self.slots[index].client.query_simple("ROLLBACK")
                if result.status != TX_IDLE:
                    raise Error("pool: rollback failed")
                observe_status(state, result.status)
            except e:
                fail_slot(state)
                self.slots[index].state = state
                raise e
        release_slot(state)
        self.slots[index].state = state

    def recover_failed(mut self, index: Int) raises:
        if index < 0 or index >= len(self.slots):
            raise Error("pool: invalid slot")
        try:
            _ = self.slots[index].client.query_simple("ROLLBACK")
        except:
            # The connection is dead (server restart, network drop):
            # replace the wire and drop its prepared statements. If
            # the server is still down this fails too and the next
            # recovery pass retries the redial.
            try:
                self.slots[index].client.reconnect()
            except:
                pass
        self.slots[index].state = SessionSlotState(SESSION_IDLE, TX_IDLE)
