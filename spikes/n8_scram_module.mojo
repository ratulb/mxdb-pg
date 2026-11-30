from std.testing import assert_equal

from src.scram import (
    base64_encode,
    hmac_sha256,
    scram_client_first,
    scram_client_final,
    scram_verify_server_final,
)


def main() raises:
    var nonce = String("rOprNGfwEbeRWgbNEkqO")
    var server_nonce = nonce + "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0"
    var server_first = (
        String("r=") + server_nonce + ",s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
    )

    var first, state = scram_client_first("user", nonce)
    assert_equal(first, "n,,n=user,r=rOprNGfwEbeRWgbNEkqO")

    var final, signature = scram_client_final(state, "pencil", server_first)
    assert_equal(
        final,
        "c=biws,r="
        + server_nonce
        + ",p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=",
    )
    assert_equal(signature, "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")
    scram_verify_server_final(String("v=") + signature, signature)

    var long_key = String("")
    for _ in range(80):
        long_key += "a"
    var message = String("test")
    var digest = hmac_sha256(
        Span[UInt8, _](long_key.as_bytes()),
        Span[UInt8, _](message.as_bytes()),
    )
    assert_equal(
        base64_encode(Span[UInt8, _](digest)),
        "p+sWHgvY/cG5eHo33FHxb4IecULcTYZTWLouo504/Aw=",
    )
