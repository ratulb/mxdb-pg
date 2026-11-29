@always_inline
def _add32(x: UInt32, y: UInt32) -> UInt32:
    return UInt32((Int(x) + Int(y)) & 0xFFFFFFFF)


@always_inline
def _rotr32(x: UInt32, n: Int) -> UInt32:
    var r = UInt32(n)
    return (x >> r) | (x << UInt32(32 - n))


def _sha256_k() -> List[UInt32]:
    var k = List[UInt32](capacity=64)
    k.append(UInt32(0x428A2F98))
    k.append(UInt32(0x71374491))
    k.append(UInt32(0xB5C0FBCF))
    k.append(UInt32(0xE9B5DBA5))
    k.append(UInt32(0x3956C25B))
    k.append(UInt32(0x59F111F1))
    k.append(UInt32(0x923F82A4))
    k.append(UInt32(0xAB1C5ED5))
    k.append(UInt32(0xD807AA98))
    k.append(UInt32(0x12835B01))
    k.append(UInt32(0x243185BE))
    k.append(UInt32(0x550C7DC3))
    k.append(UInt32(0x72BE5D74))
    k.append(UInt32(0x80DEB1FE))
    k.append(UInt32(0x9BDC06A7))
    k.append(UInt32(0xC19BF174))
    k.append(UInt32(0xE49B69C1))
    k.append(UInt32(0xEFBE4786))
    k.append(UInt32(0x0FC19DC6))
    k.append(UInt32(0x240CA1CC))
    k.append(UInt32(0x2DE92C6F))
    k.append(UInt32(0x4A7484AA))
    k.append(UInt32(0x5CB0A9DC))
    k.append(UInt32(0x76F988DA))
    k.append(UInt32(0x983E5152))
    k.append(UInt32(0xA831C66D))
    k.append(UInt32(0xB00327C8))
    k.append(UInt32(0xBF597FC7))
    k.append(UInt32(0xC6E00BF3))
    k.append(UInt32(0xD5A79147))
    k.append(UInt32(0x06CA6351))
    k.append(UInt32(0x14292967))
    k.append(UInt32(0x27B70A85))
    k.append(UInt32(0x2E1B2138))
    k.append(UInt32(0x4D2C6DFC))
    k.append(UInt32(0x53380D13))
    k.append(UInt32(0x650A7354))
    k.append(UInt32(0x766A0ABB))
    k.append(UInt32(0x81C2C92E))
    k.append(UInt32(0x92722C85))
    k.append(UInt32(0xA2BFE8A1))
    k.append(UInt32(0xA81A664B))
    k.append(UInt32(0xC24B8B70))
    k.append(UInt32(0xC76C51A3))
    k.append(UInt32(0xD192E819))
    k.append(UInt32(0xD6990624))
    k.append(UInt32(0xF40E3585))
    k.append(UInt32(0x106AA070))
    k.append(UInt32(0x19A4C116))
    k.append(UInt32(0x1E376C08))
    k.append(UInt32(0x2748774C))
    k.append(UInt32(0x34B0BCB5))
    k.append(UInt32(0x391C0CB3))
    k.append(UInt32(0x4ED8AA4A))
    k.append(UInt32(0x5B9CCA4F))
    k.append(UInt32(0x682E6FF3))
    k.append(UInt32(0x748F82EE))
    k.append(UInt32(0x78A5636F))
    k.append(UInt32(0x84C87814))
    k.append(UInt32(0x8CC70208))
    k.append(UInt32(0x90BEFFFA))
    k.append(UInt32(0xA4506CEB))
    k.append(UInt32(0xBEF9A3F7))
    k.append(UInt32(0xC67178F2))
    return k^


def sha256(data: Span[UInt8, _]) -> List[UInt8]:
    var h0 = UInt32(0x6A09E667)
    var h1 = UInt32(0xBB67AE85)
    var h2 = UInt32(0x3C6EF372)
    var h3 = UInt32(0xA54FF53A)
    var h4 = UInt32(0x510E527F)
    var h5 = UInt32(0x9B05688C)
    var h6 = UInt32(0x1F83D9AB)
    var h7 = UInt32(0x5BE0CD19)

    var msg = List[UInt8](capacity=len(data) + 72)
    for b in data:
        msg.append(b)
    var bit_len = UInt64(len(data)) * 8
    msg.append(UInt8(0x80))
    while len(msg) % 64 != 56:
        msg.append(UInt8(0))
    for i in range(8):
        var shift = UInt64(56 - i * 8)
        msg.append(UInt8(Int((bit_len >> shift) & 0xFF)))

    var k = _sha256_k()
    for off in range(0, len(msg), 64):
        var w = List[UInt32](capacity=64)
        for i in range(16):
            var j = off + i * 4
            w.append(
                (UInt32(msg[j]) << 24)
                | (UInt32(msg[j + 1]) << 16)
                | (UInt32(msg[j + 2]) << 8)
                | UInt32(msg[j + 3])
            )
        for i in range(16, 64):
            var s0 = (
                _rotr32(w[i - 15], 7)
                ^ _rotr32(w[i - 15], 18)
                ^ (w[i - 15] >> 3)
            )
            var s1 = (
                _rotr32(w[i - 2], 17) ^ _rotr32(w[i - 2], 19) ^ (w[i - 2] >> 10)
            )
            w.append(_add32(_add32(w[i - 16], s0), _add32(w[i - 7], s1)))

        var a = h0
        var b = h1
        var c = h2
        var d = h3
        var e = h4
        var f = h5
        var g = h6
        var hh = h7

        for i in range(64):
            var s1e = _rotr32(e, 6) ^ _rotr32(e, 11) ^ _rotr32(e, 25)
            var ch = (e & f) ^ (~e & g)
            var t1 = _add32(_add32(_add32(hh, s1e), ch), _add32(k[i], w[i]))
            var s0a = _rotr32(a, 2) ^ _rotr32(a, 13) ^ _rotr32(a, 22)
            var maj = (a & b) ^ (a & c) ^ (b & c)
            var t2 = _add32(s0a, maj)
            hh = g
            g = f
            f = e
            e = _add32(d, t1)
            d = c
            c = b
            b = a
            a = _add32(t1, t2)

        h0 = _add32(h0, a)
        h1 = _add32(h1, b)
        h2 = _add32(h2, c)
        h3 = _add32(h3, d)
        h4 = _add32(h4, e)
        h5 = _add32(h5, f)
        h6 = _add32(h6, g)
        h7 = _add32(h7, hh)

    var out = List[UInt8](capacity=32)
    var words = List[UInt32](capacity=8)
    words.append(h0)
    words.append(h1)
    words.append(h2)
    words.append(h3)
    words.append(h4)
    words.append(h5)
    words.append(h6)
    words.append(h7)
    for x in words:
        out.append(UInt8(Int(x >> 24) & 0xFF))
        out.append(UInt8(Int(x >> 16) & 0xFF))
        out.append(UInt8(Int(x >> 8) & 0xFF))
        out.append(UInt8(Int(x) & 0xFF))
    return out^


def hmac_sha256(key: Span[UInt8, _], msg: Span[UInt8, _]) -> List[UInt8]:
    var block = List[UInt8](capacity=64)
    if len(key) > 64:
        var hashed = sha256(key)
        for i in range(64):
            block.append(hashed[i])
    else:
        for b in key:
            block.append(b)
    while len(block) < 64:
        block.append(UInt8(0))

    var inner = List[UInt8](capacity=64 + len(msg))
    var outer = List[UInt8](capacity=64 + 32)
    for i in range(64):
        inner.append(UInt8(Int(block[i]) ^ 0x36))
        outer.append(UInt8(Int(block[i]) ^ 0x5C))
    for b in msg:
        inner.append(b)
    var inner_hash = sha256(Span[UInt8, _](inner))
    for b in inner_hash:
        outer.append(b)
    return sha256(Span[UInt8, _](outer))


def pbkdf2_hmac_sha256(
    password: Span[UInt8, _],
    salt: Span[UInt8, _],
    iters: Int,
    out_len: Int = 32,
) raises -> List[UInt8]:
    if iters < 1 or iters > 100_000_000 or out_len < 1 or out_len > 255 * 32:
        raise Error("pbkdf2: invalid parameters")
    var out = List[UInt8]()
    var block = 1
    while len(out) < out_len:
        var msg = List[UInt8](capacity=len(salt) + 4)
        for b in salt:
            msg.append(b)
        msg.append(UInt8((block >> 24) & 0xFF))
        msg.append(UInt8((block >> 16) & 0xFF))
        msg.append(UInt8((block >> 8) & 0xFF))
        msg.append(UInt8(block & 0xFF))
        var u = hmac_sha256(password, Span[UInt8, _](msg))
        var t = u.copy()
        for _ in range(1, iters):
            u = hmac_sha256(password, Span[UInt8, _](u))
            for i in range(32):
                t[i] = UInt8(Int(t[i]) ^ Int(u[i]))
        var take = 32 if 32 < out_len - len(out) else out_len - len(out)
        for i in range(take):
            out.append(t[i])
        block += 1
    return out^


comptime _B64: String = (
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
)


def base64_encode(data: Span[UInt8, _]) -> String:
    var tbl = _B64.as_bytes()
    var out = List[UInt8](capacity=((len(data) + 2) // 3) * 4)
    var i = 0
    while i + 3 <= len(data):
        var a = Int(data[i])
        var b = Int(data[i + 1])
        var c = Int(data[i + 2])
        out.append(tbl[a >> 2])
        out.append(tbl[((a & 3) << 4) | (b >> 4)])
        out.append(tbl[((b & 0xF) << 2) | (c >> 6)])
        out.append(tbl[c & 0x3F])
        i += 3
    if len(data) - i == 1:
        var a = Int(data[i])
        out.append(tbl[a >> 2])
        out.append(tbl[(a & 3) << 4])
        out.append(UInt8(61))
        out.append(UInt8(61))
    elif len(data) - i == 2:
        var a = Int(data[i])
        var b = Int(data[i + 1])
        out.append(tbl[a >> 2])
        out.append(tbl[((a & 3) << 4) | (b >> 4)])
        out.append(tbl[(b & 0xF) << 2])
        out.append(UInt8(61))
    return String(unsafe_from_utf8=Span[UInt8, _](out))


def _b64_value(c: UInt8) raises -> Int:
    if c >= UInt8(65) and c <= UInt8(90):
        return Int(c) - 65
    if c >= UInt8(97) and c <= UInt8(122):
        return Int(c) - 71
    if c >= UInt8(48) and c <= UInt8(57):
        return Int(c) + 4
    if c == UInt8(43):
        return 62
    if c == UInt8(47):
        return 63
    raise Error("scram: invalid base64 character")


def base64_decode(s: String) raises -> List[UInt8]:
    var vals = List[Int](capacity=s.byte_length())
    for c in s.as_bytes():
        if c == UInt8(61):
            break
        vals.append(_b64_value(c))
    if len(vals) % 4 == 1:
        raise Error("scram: invalid base64 length")
    var out = List[UInt8](capacity=(len(vals) * 3) // 4)
    var i = 0
    while i + 4 <= len(vals):
        out.append(UInt8((vals[i] << 2) | (vals[i + 1] >> 4)))
        out.append(UInt8(((vals[i + 1] & 0xF) << 4) | (vals[i + 2] >> 2)))
        out.append(UInt8(((vals[i + 2] & 3) << 6) | vals[i + 3]))
        i += 4
    var left = len(vals) - i
    if left == 2:
        out.append(UInt8((vals[i] << 2) | (vals[i + 1] >> 4)))
    elif left == 3:
        out.append(UInt8((vals[i] << 2) | (vals[i + 1] >> 4)))
        out.append(UInt8(((vals[i + 1] & 0xF) << 4) | (vals[i + 2] >> 2)))
    return out^


def _to_bytes(s: String) -> List[UInt8]:
    var out = List[UInt8](capacity=s.byte_length())
    for b in s.as_bytes():
        out.append(b)
    return out^


def _xor(a: Span[UInt8, _], b: Span[UInt8, _]) raises -> List[UInt8]:
    if len(a) != len(b):
        raise Error("scram: xor length mismatch")
    var out = List[UInt8](capacity=len(a))
    for i in range(len(a)):
        out.append(UInt8(Int(a[i]) ^ Int(b[i])))
    return out^


def _has_forbidden(s: String) -> Bool:
    for b in s.as_bytes():
        if b == UInt8(44) or b == UInt8(61):
            return True
    return False


def _is_digits(s: String) -> Bool:
    if s.byte_length() == 0:
        return False
    for b in s.as_bytes():
        if b < UInt8(48) or b > UInt8(57):
            return False
    return True


@fieldwise_init
struct ScramState(Copyable, ImplicitlyCopyable, Movable):
    var nonce: String
    var client_first_bare: String


def scram_client_first(
    username: String, nonce: String
) raises -> Tuple[String, ScramState]:
    if _has_forbidden(username) or _has_forbidden(nonce):
        raise Error("scram: invalid username or nonce")
    if nonce.byte_length() < 8:
        raise Error("scram: nonce too short")
    var bare = String("n=") + username + ",r=" + nonce
    var first = String("n,,") + bare
    return (first^, ScramState(nonce=nonce, client_first_bare=bare^))


def scram_client_final(
    state: ScramState, password: String, server_first: String
) raises -> Tuple[String, String]:
    var fields = server_first.split(",")
    if len(fields) != 3:
        raise Error("scram: malformed server-first-message")
    if not fields[0].startswith("r="):
        raise Error("scram: server nonce missing")
    if not fields[1].startswith("s="):
        raise Error("scram: salt missing")
    if not fields[2].startswith("i="):
        raise Error("scram: iteration count missing")
    var nonce = String(fields[0][byte=2:])
    if not nonce.startswith(state.nonce):
        raise Error("scram: server nonce does not extend client nonce")
    var salt_s = String(fields[1][byte=2:])
    var iters_s = String(fields[2][byte=2:])
    var salt = base64_decode(salt_s)
    var iters = Int(iters_s) if _is_digits(iters_s) else 0
    if iters < 1:
        raise Error("scram: invalid iteration count")

    var client_final_wo_proof = String("c=biws,r=") + nonce
    var auth = (
        state.client_first_bare
        + ","
        + server_first
        + ","
        + client_final_wo_proof
    )
    var pw = _to_bytes(password)
    var salted = pbkdf2_hmac_sha256(
        Span[UInt8, _](pw), Span[UInt8, _](salt), iters
    )
    var client_key = hmac_sha256(
        Span[UInt8, _](salted), _to_bytes("Client Key")
    )
    var stored_key = sha256(Span[UInt8, _](client_key))
    var server_key = hmac_sha256(
        Span[UInt8, _](salted), _to_bytes("Server Key")
    )
    var auth_bytes = _to_bytes(auth)
    var client_signature = hmac_sha256(
        Span[UInt8, _](stored_key), Span[UInt8, _](auth_bytes)
    )
    var proof = _xor(
        Span[UInt8, _](client_key), Span[UInt8, _](client_signature)
    )
    var server_signature = hmac_sha256(
        Span[UInt8, _](server_key), Span[UInt8, _](auth_bytes)
    )
    var client_final = (
        client_final_wo_proof + ",p=" + base64_encode(Span[UInt8, _](proof))
    )
    return (client_final^, base64_encode(Span[UInt8, _](server_signature)))


def scram_verify_server_final(
    server_final: String, expected_b64: String
) raises:
    if not server_final.startswith("v="):
        raise Error("scram: server-final-message missing verifier")
    if server_final[byte=2:] != expected_b64:
        raise Error("scram: server signature mismatch")
