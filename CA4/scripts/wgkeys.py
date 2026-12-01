# WireGuard keys, made with Python only (no "wg" program needed on the laptop).
#
# A WireGuard key pair is a Curve25519 key pair: the private key is 32 random bytes, the public key is the X25519 function applied to the private
# key and the base point 9. Both are written as base64. The function below is the one in RFC 7748 section 5, and tests/test_probe_keys_edge.py checks it
# against the test vectors of that RFC (including the Alice and Bob keys of section 6.1), so a mistake here cannot go unnoticed.
#
# It is not constant-time Python and it does not need to be: it runs once, on the owner's computer, to make a key. The key it makes is then used by
# the WireGuard in the Linux kernel, which is constant-time.

import base64
import secrets

P = 2**255 - 19
A24 = 121665
BASE_POINT = (9).to_bytes(32, "little")


def _clamp(scalar):
    """The three bit changes that RFC 7748 (and wg genkey) apply to a private key."""
    b = bytearray(scalar)
    b[0] &= 248
    b[31] &= 127
    b[31] |= 64
    return bytes(b)


def x25519(scalar, u):
    """RFC 7748: the X25519 function. scalar and u are 32 bytes; the answer is 32 bytes."""
    k = int.from_bytes(_clamp(scalar), "little")
    x1 = int.from_bytes(u, "little") & ((1 << 255) - 1)
    x2, z2, x3, z3 = 1, 0, x1, 1
    swap = 0

    for t in reversed(range(255)):
        k_t = (k >> t) & 1
        swap ^= k_t

        if swap:
            x2, x3 = x3, x2
            z2, z3 = z3, z2

        swap = k_t

        a = (x2 + z2) % P
        aa = a * a % P
        b = (x2 - z2) % P
        bb = b * b % P
        e = (aa - bb) % P
        c = (x3 + z3) % P
        d = (x3 - z3) % P
        da = d * a % P
        cb = c * b % P
        x3 = (da + cb) ** 2 % P
        z3 = x1 * (da - cb) ** 2 % P
        x2 = aa * bb % P
        z2 = e * (aa + A24 * e) % P

    if swap:
        x2, x3 = x3, x2
        z2, z3 = z3, z2

    return (x2 * pow(z2, P - 2, P) % P).to_bytes(32, "little")


def generate_private():
    """A new private key, as base64 text (like the output of wg genkey)."""
    return base64.b64encode(_clamp(secrets.token_bytes(32))).decode()


def public_from_private(private_b64):
    """The public key that belongs to a private key (like wg pubkey)."""
    private = base64.b64decode(private_b64)

    if len(private) != 32:
        raise ValueError("a WireGuard key is 32 bytes (44 characters of base64)")

    return base64.b64encode(x25519(private, BASE_POINT)).decode()
