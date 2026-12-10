comptime SESSION_IDLE = 0
comptime SESSION_IN_USE = 1
comptime SESSION_FAILED = 2

comptime TX_IDLE = 73
comptime TX_OPEN = 84
comptime TX_FAILED = 69


@fieldwise_init
struct SessionSlotState(Copyable, ImplicitlyCopyable, Movable):
    var session: Int
    var txn: UInt8

    @staticmethod
    def idle() -> SessionSlotState:
        return SessionSlotState(SESSION_IDLE, TX_IDLE)


def valid_txn_status(status: UInt8) -> Bool:
    return status == TX_IDLE or status == TX_OPEN or status == TX_FAILED


def can_acquire(state: SessionSlotState) -> Bool:
    return state.session == SESSION_IDLE and valid_txn_status(state.txn)


def needs_reset(state: SessionSlotState) raises -> Bool:
    if not valid_txn_status(state.txn):
        raise Error("pool: invalid transaction status")
    return state.txn != TX_IDLE


def acquire_slot(mut state: SessionSlotState) raises:
    if not can_acquire(state):
        raise Error("pool: slot unavailable")
    state.session = SESSION_IN_USE


def observe_status(mut state: SessionSlotState, status: UInt8) raises:
    if state.session != SESSION_IN_USE:
        raise Error("pool: status outside lease")
    if not valid_txn_status(status):
        raise Error("pool: invalid transaction status")
    state.txn = status


def fail_slot(mut state: SessionSlotState):
    state.session = SESSION_FAILED


def release_slot(mut state: SessionSlotState) raises:
    if state.session != SESSION_IN_USE:
        raise Error("pool: slot not leased")
    if needs_reset(state):
        raise Error("pool: active transaction")
    state.session = SESSION_IDLE
