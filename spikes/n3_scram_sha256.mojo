from std.ffi import OwnedDLHandle
from std.testing import assert_equal

from flare.crypto import hmac_sha256
from flare.crypto.base64 import base64_decode, base64_encode
from flare.utils.dylib import dl_sym, find_flare_lib


def _nibble(n: Int) -> UInt8:
    if n < 10:
        return UInt8(48 + n)
    return UInt8(87 + n)


def _bytes(s: String) -> List[UInt8]:
    var out = List[UInt8]()
    for b in s.as_bytes():
        out.append(b)
    return out^


def _hex(data: Span[UInt8, _]) -> String:
    var out = List[UInt8](capacity=len(data) * 2)
    for b in data:
        out.append(_nibble(Int(b) >> 4))
        out.append(_nibble(Int(b) & 0xF))
    return String(unsafe_from_utf8=Span[UInt8, _](out))


def _xor(a: Span[UInt8, _], b: Span[UInt8, _]) -> List[UInt8]:
    var out = List[UInt8](capacity=len(a))
    for i in range(len(a)):
        out.append(UInt8(Int(a[i]) ^ Int(b[i])))
    return out^


def _sha256(data: Span[UInt8, _]) raises -> List[UInt8]:
    var lib = OwnedDLHandle(find_flare_lib("tls"))
    var fn_sha256 = dl_sym[def(Int, Int, Int) thin abi("C") -> Int](lib, "SHA256")
    var digest = List[UInt8](capacity=32)
    digest.resize(32, 0)
    _ = fn_sha256(
        Int(data.unsafe_ptr()),
        Int(len(data)),
        Int(digest.unsafe_ptr()),
    )
    return digest^


def _pbkdf2_hmac_sha256(
    password: Span[UInt8, _], salt: Span[UInt8, _], iters: Int, out_len: Int = 32
) raises -> List[UInt8]:
    if iters < 1 or out_len < 1 or out_len > 255 * 32:
        raise Error("pbkdf2: bad iteration count or output length")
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
        var pw = List[UInt8](capacity=len(password))
        for b in password:
            pw.append(b)
        var u = hmac_sha256(pw, msg)
        var t = u.copy()
        for _ in range(1, iters):
            u = hmac_sha256(pw, u)
            for i in range(32):
                t[i] = UInt8(Int(t[i]) ^ Int(u[i]))
        var take = 32 if 32 < out_len - len(out) else out_len - len(out)
        for i in range(take):
            out.append(t[i])
        block += 1
    return out^


def main() raises:
    var password = _bytes("pencil")
    var salt = base64_decode("W22ZaJ0SNY7soEsUEjb6gQ==")

    var salted = _pbkdf2_hmac_sha256(Span[UInt8, _](password), Span[UInt8, _](salt), 4096)
    assert_equal(
        _hex(Span[UInt8, _](salted)),
        "c4a49510323ab4f952cac1fa99441939e78ea74d6be81ddf7096e87513dc615d",
    )

    var client_key = hmac_sha256(salted, _bytes("Client Key"))
    var stored_key = _sha256(Span[UInt8, _](client_key))
    var server_key = hmac_sha256(salted, _bytes("Server Key"))
    assert_equal(
        base64_encode(Span[UInt8, _](stored_key)),
        "WG5d8oPm3OtcPnkdi4Uo7BkeZkBFzpcXkuLmtbsT4qY=",
    )
    assert_equal(
        base64_encode(Span[UInt8, _](server_key)),
        "wfPLwcE6nTWhTAmQ7tl2KeoiWGPlZqQxSrmfPwDl2dU=",
    )

    var client_first_bare = String("n=user,r=rOprNGfwEbeRWgbNEkqO")
    var nonce = String("rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0")
    var server_first = String("r=") + nonce + ",s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
    var client_final_wo_proof = String("c=biws,r=") + nonce
    var auth = client_first_bare + "," + server_first + "," + client_final_wo_proof
    var auth_bytes = _bytes(auth)

    var client_signature = hmac_sha256(stored_key, auth_bytes)
    var client_proof = _xor(Span[UInt8, _](client_key), Span[UInt8, _](client_signature))
    assert_equal(
        base64_encode(Span[UInt8, _](client_proof)),
        "dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=",
    )

    var server_signature = hmac_sha256(server_key, auth_bytes)
    assert_equal(
        base64_encode(Span[UInt8, _](server_signature)),
        "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=",
    )
