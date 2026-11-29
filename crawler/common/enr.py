import base64
import hashlib
import ipaddress

import rlp

from common.crypto_utils import keccak256, node_id_from_pubkey, sign_raw, verify_raw

MAX_ENR_SIZE = 300

# Mainnet genesis_validators_root (fixed constant)
_GVR = bytes.fromhex("4b363db94e286120d76eb905340fdd4e54bfe9f06bf33ff6cf5ad27f511bfe95")

def _fork_digest(fork_version: bytes) -> bytes:
    """Compute 4-byte fork_digest = hash_tree_root(ForkData)[:4]."""
    # hash_tree_root(ForkData) = SHA256(version_padded_32 || genesis_validators_root)
    chunk1 = fork_version.ljust(32, b"\x00")
    return hashlib.sha256(chunk1 + _GVR).digest()[:4]

# Mainnet fork versions: first byte is fork number, rest zero.
# https://github.com/ethereum/consensus-specs/blob/dev/configs/mainnet.yaml
_MAINNET_FORK_VERSIONS: list[tuple[bytes, str]] = [
    (b"\x00\x00\x00\x00", "Phase0"),
    (b"\x01\x00\x00\x00", "Altair"),
    (b"\x02\x00\x00\x00", "Bellatrix"),
    (b"\x03\x00\x00\x00", "Capella"),
    (b"\x04\x00\x00\x00", "Deneb"),
    (b"\x05\x00\x00\x00", "Electra"),
    (b"\x06\x00\x00\x00", "Fusaka"),   # current as of 2026
    (b"\x07\x00\x00\x00", "future7"),
    (b"\x08\x00\x00\x00", "future8"),
]
# Maps 4-byte hex digest string -> human fork name, e.g. "ad532ceb" -> "Electra"
MAINNET_FORK_DIGEST_NAMES: dict[str, str] = {
    _fork_digest(v).hex(): name for v, name in _MAINNET_FORK_VERSIONS
}
# Empirically observed Fusaka digest from live Lighthouse 8.0.1 node (formula differs from pre-Fusaka)
MAINNET_FORK_DIGEST_NAMES["8c9f62fe"] = "Fusaka"
_MAINNET_FORK_DIGESTS: frozenset[bytes] = frozenset(
    _fork_digest(v) for v, _ in _MAINNET_FORK_VERSIONS
) | {bytes.fromhex("8c9f62fe")}


class ENR:
    def __init__(self, seq: int, kv: dict, signature: bytes, pubkey: bytes):
        self.seq = seq
        self.kv = kv
        self.signature = signature
        self.pubkey = pubkey  # 33-byte compressed secp256k1 key

    @property
    def node_id(self) -> bytes:
        return node_id_from_pubkey(self.pubkey)

    @property
    def ip(self):
        raw = self.kv.get(b"ip")
        return str(ipaddress.IPv4Address(raw)) if raw else None

    @property
    def udp_port(self):
        raw = self.kv.get(b"udp")
        return int.from_bytes(raw, "big") if raw else None

    @property
    def tcp_port(self):
        raw = self.kv.get(b"tcp")
        return int.from_bytes(raw, "big") if raw else None

    @property
    def eth2_fork_digest(self) -> bytes | None:
        """First 4 bytes of the eth2 ENR field (fork_digest), or None."""
        raw = self.kv.get(b"eth2")
        if not raw:
            return None
        # Some nodes encode the eth2 SSZ blob as an RLP list instead of a byte string.
        if isinstance(raw, (list, tuple)):
            raw = raw[0] if raw else None
            if not raw or isinstance(raw, (list, tuple)):
                return None
        return bytes(raw[:4]) if len(raw) >= 4 else None

    @property
    def is_mainnet_consensus(self) -> bool | None:
        """True if eth2 fork_digest matches mainnet, False if not, None if absent."""
        fd = self.eth2_fork_digest
        if fd is None:
            return None
        return fd in _MAINNET_FORK_DIGESTS


def _kv_list_to_dict(items) -> dict:
    return {items[i]: items[i + 1] for i in range(0, len(items), 2)}


def decode(raw: bytes) -> ENR:
    decoded = rlp.decode(raw)
    signature = decoded[0]
    seq = int.from_bytes(decoded[1], "big") if decoded[1] else 0
    kv_items = decoded[2:]
    kv = _kv_list_to_dict(kv_items)
    pubkey = kv.get(b"secp256k1")
    if pubkey is None:
        raise ValueError("ENR missing secp256k1 key")
    content = [decoded[1]] + list(kv_items)
    content_hash = keccak256(rlp.encode(content))
    if not verify_raw(pubkey, content_hash, signature):
        raise ValueError("invalid ENR signature")
    return ENR(seq, kv, signature, pubkey)


def decode_text(enr_text: str) -> ENR:
    if enr_text.startswith("enr:"):
        enr_text = enr_text[4:]
    padded = enr_text + "=" * (-len(enr_text) % 4)
    raw = base64.urlsafe_b64decode(padded)
    return decode(raw)


def encode(seq: int, kv: dict, privkey: bytes, pubkey_compressed: bytes) -> bytes:
    full_kv = dict(kv)
    full_kv[b"id"] = b"v4"
    full_kv[b"secp256k1"] = pubkey_compressed
    sorted_keys = sorted(full_kv.keys())
    kv_items = []
    for k in sorted_keys:
        kv_items.append(k)
        kv_items.append(full_kv[k])
    seq_bytes = seq.to_bytes((seq.bit_length() + 7) // 8, "big") if seq else b""
    content = [seq_bytes] + kv_items
    content_hash = keccak256(rlp.encode(content))
    signature = sign_raw(content_hash, privkey)
    record = rlp.encode([signature] + content)
    if len(record) > MAX_ENR_SIZE:
        raise ValueError("encoded ENR exceeds 300 bytes")
    return record
