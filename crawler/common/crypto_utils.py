import hashlib
import hmac
import os

import coincurve
import ecdsa
from ecdsa.util import sigdecode_string, sigencode_string
from Crypto.Hash import keccak
from eth_keys import keys as eth_keys


def keccak256(data: bytes) -> bytes:
    h = keccak.new(digest_bits=256)
    h.update(data)
    return h.digest()


def new_privkey() -> bytes:
    return os.urandom(32)


def pubkey_uncompressed(privkey: bytes) -> bytes:
    """64-byte uncompressed public key (x || y, no 0x04 prefix)."""
    pub = coincurve.PublicKey.from_valid_secret(privkey)
    return pub.format(compressed=False)[1:]


def pubkey_compressed(privkey: bytes) -> bytes:
    pub = coincurve.PublicKey.from_valid_secret(privkey)
    return pub.format(compressed=True)


def compressed_to_uncompressed(pubkey33: bytes) -> bytes:
    return coincurve.PublicKey(pubkey33).format(compressed=False)[1:]


def uncompressed_to_compressed(pubkey64: bytes) -> bytes:
    return coincurve.PublicKey(b"\x04" + pubkey64).format(compressed=True)


def node_id_from_pubkey(pubkey: bytes) -> bytes:
    """ENR/discv4/discv5 node id = keccak256(64-byte uncompressed pubkey)."""
    if len(pubkey) == 33:
        pubkey = compressed_to_uncompressed(pubkey)
    elif len(pubkey) == 65:
        pubkey = pubkey[1:]
    return keccak256(pubkey)


# discv4: recoverable secp256k1 signatures

def sign_recoverable(msg_hash: bytes, privkey: bytes) -> bytes:
    """65-byte r||s||v signature (v is 0/1 recovery id)."""
    sig = eth_keys.PrivateKey(privkey).sign_msg_hash(msg_hash)
    return sig.to_bytes()


def recover_pubkey(msg_hash: bytes, sig65: bytes) -> bytes:
    """Recover the 64-byte uncompressed pubkey from a recoverable signature."""
    sig = eth_keys.Signature(sig65)
    pub = sig.recover_public_key_from_msg_hash(msg_hash)
    return pub.to_bytes()


# discv5 / ENR: raw (non-recoverable) secp256k1 signatures

def sign_raw(msg_hash: bytes, privkey: bytes) -> bytes:
    """64-byte r||s signature, no recovery id."""
    sk = ecdsa.SigningKey.from_string(privkey, curve=ecdsa.SECP256k1)
    return sk.sign_digest_deterministic(msg_hash, hashfunc=hashlib.sha256, sigencode=sigencode_string)


def verify_raw(pubkey: bytes, msg_hash: bytes, sig64: bytes) -> bool:
    if len(pubkey) == 33:
        pubkey = compressed_to_uncompressed(pubkey)
    elif len(pubkey) == 65:
        pubkey = pubkey[1:]
    vk = ecdsa.VerifyingKey.from_string(pubkey, curve=ecdsa.SECP256k1)
    try:
        return vk.verify_digest(sig64, msg_hash, sigdecode=sigdecode_string)
    except ecdsa.BadSignatureError:
        return False


# discv5 handshake: ECDH + HKDF

def ecdh_compressed(pubkey: bytes, privkey: bytes) -> bytes:
    """33-byte compressed point resulting from pubkey * privkey (no hashing)."""
    if len(pubkey) == 64:
        pubkey = b"\x04" + pubkey
    pub = coincurve.PublicKey(pubkey)
    shared = pub.multiply(privkey, update=False)
    return shared.format(compressed=True)


def hkdf_extract(salt: bytes, ikm: bytes) -> bytes:
    return hmac.new(salt, ikm, hashlib.sha256).digest()


def hkdf_expand(prk: bytes, info: bytes, length: int = 32) -> bytes:
    t = b""
    okm = b""
    counter = 1
    while len(okm) < length:
        t = hmac.new(prk, t + info + bytes([counter]), hashlib.sha256).digest()
        okm += t
        counter += 1
    return okm[:length]
