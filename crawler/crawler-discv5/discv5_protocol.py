import os

import rlp
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from common.crypto_utils import ecdh_compressed, hkdf_expand, hkdf_extract

PROTOCOL_ID = b"discv5"
VERSION = b"\x00\x01"

FLAG_MESSAGE = 0
FLAG_WHOAREYOU = 1
FLAG_HANDSHAKE = 2

MSG_PING = 0x01
MSG_PONG = 0x02
MSG_FINDNODE = 0x03
MSG_NODES = 0x04

STATIC_HEADER_LEN = 23


def _aesctr(key: bytes, iv: bytes, data: bytes) -> bytes:
    cipher = Cipher(algorithms.AES(key), modes.CTR(iv))
    enc = cipher.encryptor()
    return enc.update(data) + enc.finalize()


def new_nonce() -> bytes:
    return os.urandom(12)


def new_masking_iv() -> bytes:
    return os.urandom(16)


def build_static_header(flag: int, nonce: bytes, authdata: bytes) -> bytes:
    return PROTOCOL_ID + VERSION + bytes([flag]) + nonce + len(authdata).to_bytes(2, "big")


def build_random_packet(src_id: bytes, dest_id: bytes, nonce: bytes) -> tuple[bytes, bytes]:
    """Initial packet sent when we have no session. Returns (packet, nonce)."""
    authdata = src_id
    static_header = build_static_header(FLAG_MESSAGE, nonce, authdata)
    header = static_header + authdata
    masking_iv = new_masking_iv()
    masking_key = dest_id[:16]
    masked_header = _aesctr(masking_key, masking_iv, header)
    # Message content is unreadable garbage anyway since no session key exists yet.
    message = os.urandom(44)
    return masking_iv + masked_header + message, nonce


def parse_packet_header(packet: bytes, my_node_id: bytes):
    """Unmask + parse the header of an incoming packet. Returns dict or None."""
    if len(packet) < 63:
        return None
    masking_iv = packet[:16]
    rest = packet[16:]
    masking_key = my_node_id[:16]
    cipher = Cipher(algorithms.AES(masking_key), modes.CTR(masking_iv))
    dec = cipher.decryptor()
    static_header = dec.update(rest[:STATIC_HEADER_LEN])
    if static_header[0:6] != PROTOCOL_ID:
        return None
    flag = static_header[8]
    nonce = static_header[9:21]
    authdata_size = int.from_bytes(static_header[21:23], "big")
    if len(rest) < STATIC_HEADER_LEN + authdata_size:
        return None
    authdata = dec.update(rest[STATIC_HEADER_LEN:STATIC_HEADER_LEN + authdata_size])
    message_ct = rest[STATIC_HEADER_LEN + authdata_size:]
    return {
        "masking_iv": masking_iv,
        "static_header": static_header,
        "flag": flag,
        "nonce": nonce,
        "authdata": authdata,
        "message_ct": message_ct,
    }


def parse_whoareyou_authdata(authdata: bytes):
    id_nonce = authdata[:16]
    enr_seq = int.from_bytes(authdata[16:24], "big")
    return id_nonce, enr_seq


def parse_handshake_authdata(authdata: bytes):
    src_id = authdata[:32]
    sig_size = authdata[32]
    eph_key_size = authdata[33]
    off = 34
    id_signature = authdata[off:off + sig_size]
    off += sig_size
    eph_pubkey = authdata[off:off + eph_key_size]
    off += eph_key_size
    record = authdata[off:] if off < len(authdata) else b""
    return src_id, id_signature, eph_pubkey, record


def compute_challenge_data(masking_iv: bytes, static_header: bytes, authdata: bytes) -> bytes:
    return masking_iv + static_header + authdata


def derive_session_keys(ephemeral_privkey: bytes, dest_pubkey: bytes, node_id_a: bytes, node_id_b: bytes, challenge_data: bytes):
    secret = ecdh_compressed(dest_pubkey, ephemeral_privkey)
    kdf_info = b"discovery v5 key agreement" + node_id_a + node_id_b
    prk = hkdf_extract(challenge_data, secret)
    key_data = hkdf_expand(prk, kdf_info, 32)
    return key_data[:16], key_data[16:]  # initiator_key, recipient_key


def id_signature_input(challenge_data: bytes, ephemeral_pubkey: bytes, node_id_b: bytes) -> bytes:
    return b"discovery v5 identity proof" + challenge_data + ephemeral_pubkey + node_id_b


def build_handshake_packet(
    src_id: bytes,
    dest_id: bytes,
    nonce: bytes,
    id_signature: bytes,
    ephemeral_pubkey: bytes,
    enr_record: bytes,
    initiator_key: bytes,
    message_type: int,
    message_data: bytes,
):
    authdata = src_id + bytes([len(id_signature)]) + bytes([len(ephemeral_pubkey)]) + id_signature + ephemeral_pubkey + enr_record
    static_header = build_static_header(FLAG_HANDSHAKE, nonce, authdata)
    header = static_header + authdata
    masking_iv = new_masking_iv()
    masking_key = dest_id[:16]
    masked_header = _aesctr(masking_key, masking_iv, header)
    message_pt = bytes([message_type]) + message_data
    message_ad = masking_iv + header
    message_ct = AESGCM(initiator_key).encrypt(nonce, message_pt, message_ad)
    return masking_iv + masked_header + message_ct


def build_ordinary_packet(src_id: bytes, dest_id: bytes, nonce: bytes, key: bytes, message_type: int, message_data: bytes) -> bytes:
    authdata = src_id
    static_header = build_static_header(FLAG_MESSAGE, nonce, authdata)
    header = static_header + authdata
    masking_iv = new_masking_iv()
    masking_key = dest_id[:16]
    masked_header = _aesctr(masking_key, masking_iv, header)
    message_pt = bytes([message_type]) + message_data
    message_ad = masking_iv + header
    message_ct = AESGCM(key).encrypt(nonce, message_pt, message_ad)
    return masking_iv + masked_header + message_ct


def decrypt_message(key: bytes, nonce: bytes, message_ct: bytes, masking_iv: bytes, static_header: bytes, authdata: bytes):
    message_ad = masking_iv + static_header + authdata
    pt = AESGCM(key).decrypt(nonce, message_ct, message_ad)
    return pt[0], pt[1:]


def encode_findnode(request_id: bytes, distances: list[int]) -> bytes:
    return rlp.encode([request_id, distances])


def decode_nodes(message_data: bytes):
    decoded = rlp.decode(message_data)
    request_id, total, enrs = decoded
    total = int.from_bytes(total, "big") if total else 0
    return request_id, total, [rlp.encode(item) for item in enrs]


def encode_ping(request_id: bytes, enr_seq: int) -> bytes:
    seq_bytes = enr_seq.to_bytes((enr_seq.bit_length() + 7) // 8, "big") if enr_seq else b""
    return rlp.encode([request_id, seq_bytes])
