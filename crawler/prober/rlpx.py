"""
RLPx handshake + eth Hello/Status exchange.
Verifies a TCP-reachable node is an Ethereum execution client and extracts
client_version (from Hello) and network_id (from eth Status).
"""

import asyncio
import hashlib
import hmac as _hmac
import os
import struct
import zlib

import snappy

import rlp

from common import blocklist
from common.forkid import CURRENT_FORK_HASH
from Crypto.Cipher import AES
from Crypto.Hash import keccak as _keccak
from coincurve import PublicKey as _CoinPub
from ecdsa import SECP256k1 as _SECP256k1
from ecdsa.keys import VerifyingKey as _VK
from eth_keys import keys as _eth_keys

MAINNET_NETWORK_ID = 1
MAINNET_GENESIS = bytes.fromhex(
    "d4e56740f876aef8c010b86a40d5f56745a118d0906a34e69aec8c0db1cb8fa3"
)

# A recent mainnet head, so that clients do not drop us as a useless peer that is still at genesis.
# Updated at runtime from reth RPC; falls back to this constant if unavailable.
_HEAD_HASH = bytes.fromhex(
    "e1e2202885610c8c173e843f202f6e725ec07d8926b6a7eb7526398ba0a1acdf"
)


def update_head_hash(h: bytes) -> None:
    global _HEAD_HASH
    _HEAD_HASH = h

# Our own Status advertises mainnet's current fork ID from the table generated from go-ethereum
# (common/mainnet_forks.json via tools/mainnet-forkids).
_FORK_HASH = CURRENT_FORK_HASH


# Crypto helpers

def _keccak256(data: bytes) -> bytes:
    h = _keccak.new(digest_bits=256)
    h.update(data)
    return h.digest()


def _pubkey64(privkey: bytes) -> bytes:
    return _CoinPub.from_secret(privkey).format(compressed=False)[1:]


def _sign(msg_hash: bytes, privkey: bytes) -> bytes:
    return _eth_keys.PrivateKey(privkey).sign_msg_hash(msg_hash).to_bytes()


def _ecdh_x(our_priv: bytes, their_pub65: bytes) -> bytes:
    """Raw x-coordinate of ECDH shared point (32 bytes)."""
    priv_int = int.from_bytes(our_priv, "big")
    vk = _VK.from_string(their_pub65[1:], curve=_SECP256k1)
    shared = vk.pubkey.point * priv_int
    return shared.x().to_bytes(32, "big")


# ECIES

def _kdf(z: bytes) -> tuple[bytes, bytes]:
    """ANSI X9.63 KDF with one round.
    go-ethereum's concatKDF divides by hash.BlockSize() = 64, so reps = 0 and it runs one iteration.
    Output: 32 bytes. Ke = first 16, Km_raw = last 16."""
    k = hashlib.sha256(b"\x00\x00\x00\x01" + z).digest()
    return k[:16], k[16:32]


def _ecies_enc(remote_pub64: bytes, msg: bytes, s2: bytes = b"") -> bytes:
    eph_priv  = os.urandom(32)
    eph_pub65 = b"\x04" + _pubkey64(eph_priv)
    ke, km_raw = _kdf(_ecdh_x(eph_priv, b"\x04" + remote_pub64))
    mk = hashlib.sha256(km_raw).digest()   # Km = SHA256(Km_raw)
    iv = os.urandom(16)
    ct = AES.new(ke, AES.MODE_CTR, nonce=b"", initial_value=iv).encrypt(msg)
    mac = _hmac.new(mk, iv + ct + s2, hashlib.sha256).digest()   # 32-byte MAC
    return eph_pub65 + iv + ct + mac   # overhead: 65 + 16 + 32 = 113 bytes


def _ecies_dec(our_priv: bytes, data: bytes, s2: bytes = b"") -> bytes:
    eph_pub65 = data[:65]
    iv        = data[65:81]
    ct        = data[81:-32]   # 32-byte MAC at end
    mac       = data[-32:]
    ke, km_raw = _kdf(_ecdh_x(our_priv, eph_pub65))
    mk = hashlib.sha256(km_raw).digest()
    exp = _hmac.new(mk, iv + ct + s2, hashlib.sha256).digest()
    if not _hmac.compare_digest(exp, mac):
        raise ValueError("ECIES MAC fail")
    return AES.new(ke, AES.MODE_CTR, nonce=b"", initial_value=iv).decrypt(ct)


# Auth / Ack

_ECIES_OVERHEAD = 65 + 16 + 32   # eph_pub65 + IV + 32-byte MAC


def _build_auth(our_priv: bytes, remote_pub64: bytes) -> tuple[bytes, bytes, bytes]:
    """Returns (auth_message, init_nonce, eph_priv).

    EIP-8 format: 2-byte-prefix || ECIES(RLP([sig, pub, nonce, 4]) + pad, s2=prefix).
    Modern clients (geth 1.1+) send and expect EIP-8 exclusively.
    """
    eph_priv  = os.urandom(32)
    nonce     = os.urandom(32)
    our_pub64 = _pubkey64(our_priv)

    static_x = _ecdh_x(our_priv, b"\x04" + remote_pub64)
    token    = bytes(a ^ b for a, b in zip(static_x, nonce))
    sig      = _sign(token, eph_priv)

    # EIP-8 body: RLP([sig, pub, nonce, version]) and at least 100 bytes of random padding
    body_rlp = rlp.encode([sig, our_pub64, nonce, 4])
    pad      = os.urandom(100)
    body     = body_rlp + pad

    ct_size  = len(body) + _ECIES_OVERHEAD
    prefix   = struct.pack(">H", ct_size)          # 2-byte big-endian size
    ct       = _ecies_enc(remote_pub64, body, s2=prefix)
    return prefix + ct, nonce, eph_priv


def _parse_ack(our_priv: bytes, prefix: bytes, ct: bytes) -> tuple[bytes, bytes]:
    """Returns (remote_eph_pub64, recip_nonce) from an EIP-8 ack.

    prefix: 2-byte size prefix (used as s2 for MAC).
    ct: ECIES ciphertext (len = uint16(prefix) bytes).
    Falls back to legacy if EIP-8 fails.
    """
    try:
        body = _ecies_dec(our_priv, ct, s2=prefix)
        # EIP-8 body: RLP([eph_pub64, nonce, version]) plus padding, hence strict=False
        dec  = rlp.decode(body, strict=False)
        return bytes(dec[0]), bytes(dec[1])
    except Exception:
        # Legacy ack: 210-byte raw ECIES(eph_pub64 || nonce || version), no prefix/s2
        body = _ecies_dec(our_priv, prefix + ct)
        return body[:64], body[64:96]


# Frame codec

class _Codec:
    """RLPx symmetric frame codec (AES-256-CTR + running Keccak-256 MACs)."""

    class _RunKeccak:
        """Running Keccak-256 state with non-destructive snapshot.

        PyCryptodome's Keccak_Hash doesn't support copy(), so we accumulate
        chunks and re-hash from scratch each time we need a snapshot.
        For a single handshake (2-3 frames) this is negligible overhead.
        """
        __slots__ = ("_chunks",)

        def __init__(self, *init_chunks: bytes):
            self._chunks: list[bytes] = list(init_chunks)

        def update(self, data: bytes) -> None:
            self._chunks.append(data)

        def snap(self) -> bytes:
            h = _keccak.new(digest_bits=256)
            for c in self._chunks:
                h.update(c)
            return h.digest()

    def __init__(self, aes_sec, mac_sec, eg_seed, auth_msg, ig_seed, ack_msg):
        self._enc = AES.new(aes_sec, AES.MODE_CTR, nonce=b"", initial_value=0)
        self._dec = AES.new(aes_sec, AES.MODE_CTR, nonce=b"", initial_value=0)
        self._mac_ecb = AES.new(mac_sec, AES.MODE_ECB)
        self._eg = self._RunKeccak(eg_seed, auth_msg)
        self._ig = self._RunKeccak(ig_seed, ack_msg)

    def _snap(self, s: "_RunKeccak") -> bytes:
        return s.snap()

    def encode(self, pkt_type: int, payload: bytes) -> bytes:
        body = rlp.encode(pkt_type) + payload

        hdr = struct.pack(">I", len(body))[1:] + bytes([0xC2, 0x80, 0x80]) + b"\x00" * 10
        hdr_enc = self._enc.encrypt(hdr)

        snap = self._snap(self._eg)
        seed = bytes(a ^ b for a, b in zip(self._mac_ecb.encrypt(snap[:16]), hdr_enc))
        self._eg.update(seed)
        hdr_mac = self._snap(self._eg)[:16]

        pad = (16 - len(body) % 16) % 16
        body_enc = self._enc.encrypt(body + b"\x00" * pad)

        self._eg.update(body_enc)
        snap2 = self._snap(self._eg)
        seed2 = bytes(a ^ b for a, b in zip(self._mac_ecb.encrypt(snap2[:16]), snap2[:16]))
        self._eg.update(seed2)
        body_mac = self._snap(self._eg)[:16]

        return hdr_enc + hdr_mac + body_enc + body_mac

    def read_header(self, data: bytes) -> int:
        hdr_enc, hdr_mac = data[:16], data[16:32]
        snap = self._snap(self._ig)
        seed = bytes(a ^ b for a, b in zip(self._mac_ecb.encrypt(snap[:16]), hdr_enc))
        self._ig.update(seed)
        exp = self._snap(self._ig)[:16]
        if not _hmac.compare_digest(hdr_mac, exp):
            raise ValueError("header MAC fail")
        hdr = self._dec.decrypt(hdr_enc)
        return int.from_bytes(hdr[:3], "big")

    def read_body(self, enc: bytes, mac: bytes, size: int) -> bytes:
        self._ig.update(enc)
        snap = self._snap(self._ig)
        seed = bytes(a ^ b for a, b in zip(self._mac_ecb.encrypt(snap[:16]), snap[:16]))
        self._ig.update(seed)
        exp = self._snap(self._ig)[:16]
        if not _hmac.compare_digest(mac, exp):
            raise ValueError("body MAC fail")
        return self._dec.decrypt(enc)[:size]


def _make_codec(eph_priv, remote_eph64, init_nonce, recip_nonce, auth_msg, ack_msg) -> _Codec:
    eph_x      = _ecdh_x(eph_priv, b"\x04" + remote_eph64)
    shared_sec = _keccak256(eph_x + _keccak256(recip_nonce + init_nonce))
    aes_sec    = _keccak256(eph_x + shared_sec)
    mac_sec    = _keccak256(eph_x + aes_sec)
    eg_seed    = bytes(a ^ b for a, b in zip(mac_sec, recip_nonce))
    ig_seed    = bytes(a ^ b for a, b in zip(mac_sec, init_nonce))
    return _Codec(aes_sec, mac_sec, eg_seed, auth_msg, ig_seed, ack_msg)


# Message encode / decode

_HELLO_ID      = 0x00
_DISCONNECT_ID = 0x01
_ETH_STATUS_ID = 0x10   # eth base = 16 (after 16 p2p slots)

_OUR_CAPS = [[b"eth", 68]]


def _hello_payload(our_pub64: bytes) -> bytes:
    return rlp.encode([5, b"eth-topo-crawler", _OUR_CAPS, 0, our_pub64])


def _status_payload() -> bytes:
    return rlp.encode([68, MAINNET_NETWORK_ID, b"", _HEAD_HASH, MAINNET_GENESIS,
                       [_FORK_HASH, b""]])


def _pkt_type(frame: bytes) -> int:
    b = frame[0]
    if b == 0x80:
        return 0        # RLP encoding of integer 0 = Hello
    return b if b < 0x80 else -1


def _parse_hello(frame: bytes) -> dict | None:
    try:
        dec = rlp.decode(frame[1:])
        caps = []
        for c in dec[2]:
            name = c[0].decode() if isinstance(c[0], bytes) else str(c[0])
            ver  = int.from_bytes(c[1], "big") if isinstance(c[1], bytes) and c[1] else 0
            caps.append([name, ver])
        return {"client_version": dec[1].decode("utf-8", errors="replace"), "caps": caps}
    except Exception:
        return None


def _parse_status(frame: bytes) -> dict | None:
    try:
        payload = frame[1:]
        # DevP2P v5 enables snappy compression for all sub-protocol messages
        # (code >= 16). If the payload doesn't start with an RLP list marker,
        # it's snappy-compressed (raw snappy with varint uncompressed-length prefix).
        if payload and payload[0] < 0xc0:
            payload = snappy.decompress(payload)
        dec = rlp.decode(payload, strict=False)
        if not isinstance(dec, list) or len(dec) < 2:
            return None
        ver = int.from_bytes(dec[0], "big") if dec[0] else 0
        nid = int.from_bytes(dec[1], "big") if dec[1] else 0
        # eth/64-68: [version, networkid, td, head, genesis, forkid]; eth/69+: [version, networkid, genesis,
        # forkid, earliest, latest, latesthash]
        gi, fi = (2, 3) if ver >= 69 else (4, 5)
        gen = bytes(dec[gi]) if len(dec) > gi and dec[gi] else None
        fork_hash = fork_next = None
        if len(dec) > fi and isinstance(dec[fi], list) and len(dec[fi]) >= 2:
            fork_hash = bytes(dec[fi][0])
            fork_next = int.from_bytes(dec[fi][1], "big") if dec[fi][1] else 0
        return {"network_id": nid, "genesis": gen, "fork_hash": fork_hash, "fork_next": fork_next}
    except Exception:
        return None


# Frame reading

async def _read_frame(reader: asyncio.StreamReader, codec: _Codec, timeout: float) -> bytes:
    hdr = await asyncio.wait_for(reader.readexactly(32), timeout=timeout)
    size = codec.read_header(hdr)
    if size > 0x100000:
        raise ValueError(f"frame too large: {size}")
    pad  = (16 - size % 16) % 16
    rest = await asyncio.wait_for(reader.readexactly(size + pad + 16), timeout=timeout)
    return codec.read_body(rest[:size + pad], rest[size + pad:], size)


# Entry point

async def rlpx_probe(
    ip: str,
    tcp_port: int,
    our_priv: bytes,
    remote_pub64: bytes,
    timeout: float = 10.0,
) -> dict | None:
    """
    Perform RLPx handshake, Hello exchange, and eth Status exchange.
    Returns {'client_version': str, 'network_id': int | None, 'genesis', 'fork_hash', 'fork_next'} or None on
    failure; the Status fields are None if no Status was received.
    remote_pub64: 64-byte uncompressed public key of the remote node.
    """
    if blocklist.blocked(ip):
        return None
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(ip, tcp_port), timeout=4.0
        )
    except Exception:
        return None

    try:
        our_pub64 = _pubkey64(our_priv)

        auth_msg, init_nonce, eph_priv = _build_auth(our_priv, remote_pub64)
        writer.write(auth_msg)
        await asyncio.wait_for(writer.drain(), 4.0)

        # An EIP-8 ack starts with its size as uint16, a legacy ack is 210 bytes without prefix.
        # Read 2 bytes and check whether they look like a size prefix.
        first2 = await asyncio.wait_for(reader.readexactly(2), 8.0)
        ack_size = struct.unpack(">H", first2)[0]
        if ack_size > _ECIES_OVERHEAD:
            # EIP-8: read the rest of the ack
            ack_ct = await asyncio.wait_for(reader.readexactly(ack_size), 8.0)
            ack_msg = first2 + ack_ct
            remote_eph64, recip_nonce = _parse_ack(our_priv, first2, ack_ct)
        else:
            # Legacy: first2 are the start of a 210-byte raw ECIES message
            rest = await asyncio.wait_for(reader.readexactly(208), 8.0)
            ack_msg = first2 + rest
            body = _ecies_dec(our_priv, ack_msg)
            remote_eph64, recip_nonce = body[:64], body[64:96]
        codec = _make_codec(eph_priv, remote_eph64, init_nonce, recip_nonce, auth_msg, ack_msg)

        # Send Hello at once, but Status only after the remote Hello: the remote eth handler starts
        # after the Hello exchange, and an early Status ends in DiscProtocolError.
        writer.write(codec.encode(_HELLO_ID, _hello_payload(our_pub64)))
        await asyncio.wait_for(writer.drain(), 4.0)

        result = {"client_version": None, "network_id": None, "genesis": None, "fork_hash": None, "fork_next": None}
        status_sent = False
        deadline = asyncio.get_event_loop().time() + timeout

        for _ in range(8):
            remaining = deadline - asyncio.get_event_loop().time()
            if remaining <= 0:
                break
            try:
                frame = await _read_frame(reader, codec, min(remaining, 8.0))
            except Exception:
                break

            pt = _pkt_type(frame)

            if pt == _HELLO_ID:
                info = _parse_hello(frame)
                if info:
                    result["client_version"] = info["client_version"]
                    has_eth = any(c[0] == "eth" for c in info["caps"])
                    if has_eth and not status_sent:
                        writer.write(codec.encode(_ETH_STATUS_ID, snappy.compress(_status_payload())))
                        await asyncio.wait_for(writer.drain(), 4.0)
                        status_sent = True
                    elif not has_eth:
                        result["network_id"] = 0   # no eth capability, so not an Ethereum node
                        break
                    if result["network_id"] is not None:
                        break

            elif pt == _ETH_STATUS_ID:
                info = _parse_status(frame)
                if info:
                    result.update(info)
                if result["client_version"] is not None:
                    break

            elif pt == _DISCONNECT_ID:
                break

        return result if result["client_version"] else None

    except Exception:
        return None
    finally:
        try:
            writer.close()
            await asyncio.wait_for(writer.wait_closed(), 1.0)
        except Exception:
            pass
