"""Postgres SQLSTATE -> workflow fault mapping (pure).

`pg_wire` reports `postgres[STATE]: detail`. This module keeps the taxonomy
decision in one place so the document layer, durable helpers and a future
worker all agree on `native/<subcode>`.
"""

from mxpersist.fault import fault


def sqlstate_of(text: String) -> String:
    var b = text.as_bytes()
    var prefix = "postgres["
    var p = prefix.as_bytes()
    if len(b) < len(p) + 1:
        return String()
    for i in range(len(p)):
        if b[i] != p[i]:
            return String()
    var end = -1
    for i in range(len(p), len(b)):
        if b[i] == 93:
            end = i
            break
        if not (
            (b[i] >= 48 and b[i] <= 57)
            or (b[i] >= 65 and b[i] <= 90)
        ):
            return String()
    if end < 0 or end == len(p):
        return String()
    return String(StringSlice(unsafe_from_utf8=b[len(p) : end]))


def _is_integrity(state: String) -> Bool:
    if state.byte_length() != 5:
        return False
    var b = state.as_bytes()
    return b[0] == 50 and b[1] == 51


def _is_transient(state: String) -> Bool:
    if state.byte_length() != 5:
        return False
    if state.startswith("08"):
        return True  # connection exception
    if state == "40001" or state == "40P01":
        return True  # serialization failure, deadlock
    if state == "57014" or state == "55P03":
        return True  # statement timeout, lock not available
    return False


def subcode_of(state: String) -> String:
    if _is_integrity(state):
        return String("integrity")
    if _is_transient(state):
        return String("transient")
    return String()


def map_pg_error(text: String) -> Error:
    var state = sqlstate_of(text)
    var subcode = subcode_of(state)
    if subcode.byte_length() > 0:
        return fault("native", subcode + ": " + text)
    return fault("native", text)
