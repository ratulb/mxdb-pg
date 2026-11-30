from mozz import fuzz, FuzzConfig

from src.scram import (
    base64_decode,
    base64_encode,
    hmac_sha256,
    pbkdf2_hmac_sha256,
    scram_client_final,
    scram_client_first,
    scram_verify_server_final,
    sha256,
)


def _assert(ok: Bool, message: String) raises:
    if not ok:
        raise Error(message)


def _string(data: Span[UInt8, _]) -> String:
    var out = List[UInt8](capacity=len(data))
    for b in data:
        out.append(b)
    return String(unsafe_from_utf8=Span[UInt8, _](out))


def _equal(a: List[UInt8], b: List[UInt8]) -> Bool:
    if len(a) != len(b):
        return False
    for i in range(len(a)):
        if a[i] != b[i]:
            return False
    return True


def _split3(data: Span[UInt8, _]) -> List[String]:
    var out = List[String](capacity=3)
    var start = 0
    for i in range(len(data)):
        if data[i] == UInt8(0):
            out.append(_string(data[start:i]))
            start = i + 1
            if len(out) == 2:
                break
    out.append(_string(data[start:]))
    return out^


def target(data: List[UInt8]) raises:
    if len(data) == 0:
        return
    var mode = Int(data[0]) % 7
    var payload = Span[UInt8, _](data)[1:]

    if mode == 0:
        var a = sha256(payload)
        var b = sha256(payload)
        _assert(len(a) == 32, "assertion failed: sha256 length")
        _assert(_equal(a, b), "assertion failed: sha256 nondeterministic")
    elif mode == 1:
        var a = hmac_sha256(payload, payload)
        var b = hmac_sha256(payload, payload)
        _assert(len(a) == 32, "assertion failed: hmac length")
        _assert(_equal(a, b), "assertion failed: hmac nondeterministic")
    elif mode == 2:
        if len(payload) < 2:
            return
        var iters = 1 + Int(payload[0] % 8)
        var size = 1 + Int(payload[1] % 64)
        var a = pbkdf2_hmac_sha256(payload, payload, iters, size)
        var b = pbkdf2_hmac_sha256(payload, payload, iters, size)
        _assert(len(a) == size, "assertion failed: pbkdf2 length")
        _assert(_equal(a, b), "assertion failed: pbkdf2 nondeterministic")
    elif mode == 3:
        var encoded = base64_encode(payload)
        var decoded = base64_decode(encoded)
        _assert(
            len(decoded) == len(payload),
            "assertion failed: base64 roundtrip length",
        )
        for i in range(len(payload)):
            _assert(
                decoded[i] == payload[i],
                "assertion failed: base64 roundtrip bytes",
            )
    elif mode == 4:
        try:
            _ = base64_decode(_string(payload))
        except:
            pass
    elif mode == 5:
        var parts = _split3(payload)
        var user = parts[0] if len(parts) > 0 else String("user")
        var nonce = parts[1] if len(parts) > 1 else String(
            "rOprNGfwEbeRWgbNEkqO"
        )
        try:
            var first, state = scram_client_first(user, nonce)
            _assert(
                first.startswith("n,,"),
                "assertion failed: SCRAM client-first prefix",
            )
            _ = state
        except e:
            _assert(
                String(e).startswith("scram:"),
                "assertion failed: unsanitized SCRAM error",
            )
    else:
        if len(payload) == 0:
            return
        var nonce = String("rOprNGfwEbeRWgbNEkqO")
        var password = _string(payload)
        var first, state = scram_client_first("user", nonce)
        _ = first
        var iters = 1 + Int(payload[0] % 8)
        var server_first = (
            String("r=")
            + nonce
            + "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
            + "s=W22ZaJ0SNY7soEsUEjb6gQ==,i="
            + String(iters)
        )
        var final, signature = scram_client_final(state, password, server_first)
        _assert(
            final.byte_length() > 0,
            "assertion failed: empty SCRAM client-final",
        )
        _assert(
            signature.byte_length() == 44,
            "assertion failed: SCRAM signature length",
        )
        scram_verify_server_final(String("v=") + signature, signature)
        try:
            scram_verify_server_final(String("v=AAAA"), signature)
            raise Error("assertion failed: bad SCRAM verifier accepted")
        except e:
            _assert(
                String(e).startswith("scram:"),
                "assertion failed: unsanitized SCRAM verifier error",
            )


def main() raises:
    var seeds = List[List[UInt8]]()
    seeds.append(List[UInt8]())
    seeds.append(List[UInt8](String("pencil").as_bytes()))
    seeds.append(List[UInt8](String("W22ZaJ0SNY7soEsUEjb6gQ==").as_bytes()))
    seeds.append(List[UInt8](String("!!!!").as_bytes()))
    seeds.append(
        List[UInt8](String("user\x00rOprNGfwEbeRWgbNEkqO\x00pencil").as_bytes())
    )
    seeds.append(
        List[UInt8](
            String(
                "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
                + "s=W22ZaJ0SNY7soEsUEjb6gQ==,i=1"
            ).as_bytes()
        )
    )
    fuzz(
        target,
        FuzzConfig(
            max_runs=20_000,
            seed=0,
            verbose=False,
            crash_dir=".mozz_crashes/scram",
            corpus_dir="fuzz/corpus/scram",
            max_input_len=1024,
        ),
        seeds,
    )
