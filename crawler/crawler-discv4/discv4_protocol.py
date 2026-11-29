import socket
import time

import rlp

from common.crypto_utils import keccak256, recover_pubkey, sign_recoverable

PING = 0x01
PONG = 0x02
FINDNODE = 0x03
NEIGHBORS = 0x04
ENR_REQUEST = 0x05
ENR_RESPONSE = 0x06

EXPIRATION_SECONDS = 20


def ip_to_bytes(ip: str) -> bytes:
    return socket.inet_aton(ip)


def bytes_to_ip(b: bytes) -> str:
    if len(b) == 4:
        return socket.inet_ntoa(b)
    if len(b) == 16:
        return socket.inet_ntop(socket.AF_INET6, b)
    return ""


def encode_packet(packet_type: int, data: bytes, privkey: bytes) -> bytes:
    sig = sign_recoverable(keccak256(bytes([packet_type]) + data), privkey)
    payload = sig + bytes([packet_type]) + data
    pkt_hash = keccak256(payload)
    return pkt_hash + payload


def decode_packet(packet: bytes):
    """Returns (packet_type, packet_data, sender_pubkey) or None if malformed."""
    if len(packet) < 98:
        return None
    pkt_hash = packet[:32]
    if keccak256(packet[32:]) != pkt_hash:
        return None
    sig = packet[32:97]
    packet_type = packet[97]
    packet_data = packet[98:]
    try:
        sender_pubkey = recover_pubkey(keccak256(bytes([packet_type]) + packet_data), sig)
    except Exception:
        return None
    return packet_type, packet_data, sender_pubkey


def build_ping(my_ip: str, my_udp_port: int, my_tcp_port: int, target_ip: str, target_udp_port: int) -> bytes:
    expiration = int(time.time()) + EXPIRATION_SECONDS
    frm = [ip_to_bytes(my_ip), my_udp_port, my_tcp_port]
    to = [ip_to_bytes(target_ip), target_udp_port, 0]
    return rlp.encode([4, frm, to, expiration])


def build_pong(target_ip: str, target_udp_port: int, ping_hash: bytes) -> bytes:
    expiration = int(time.time()) + EXPIRATION_SECONDS
    to = [ip_to_bytes(target_ip), target_udp_port, 0]
    return rlp.encode([to, ping_hash, expiration])


def build_findnode(target_pubkey64: bytes) -> bytes:
    expiration = int(time.time()) + EXPIRATION_SECONDS
    return rlp.encode([target_pubkey64, expiration])


def build_enr_request() -> bytes:
    expiration = int(time.time()) + EXPIRATION_SECONDS
    return rlp.encode([expiration])


def parse_enr_response(packet_data: bytes):
    """Returns (request_hash, eth_fork_id) or None if unparseable; eth_fork_id is (hash_bytes4, next) or None."""
    try:
        outer = rlp.decode(packet_data)
        request_hash = bytes(outer[0])
        # outer[1] is the ENR record: rlp already decoded it as a nested list
        # [signature, seq, k, v, k, v, ...]
        enr_fields = outer[1]
        if isinstance(enr_fields, (bytes, bytearray)):
            # Some implementations embed ENR as opaque bytes; re-decode.
            enr_fields = rlp.decode(bytes(enr_fields))
        # skip signature (index 0) and seq (index 1)
        kv = enr_fields[2:]
        eth_value = None
        for i in range(0, len(kv) - 1, 2):
            k = kv[i]
            if not isinstance(k, (list, tuple)) and bytes(k) == b"eth":
                eth_value = kv[i + 1]
                break
        if eth_value is None:
            return (request_hash, None)
        # Wire format: rlp([[fork_hash_bytes4, fork_next_uint64]]) (EIP-2124 ENR entry, go-ethereum style)
        # After outer ENR decode, eth_value is [[hash, next]] (already decoded).
        def _get_fork_id(v):
            if isinstance(v, (list, tuple)):
                inner = v[0]
                pair = inner if isinstance(inner, (list, tuple)) else v   # [[hash, next]] or [hash, next]
                nxt = bytes(pair[1]) if len(pair) > 1 else b""
                return (bytes(pair[0]), int.from_bytes(nxt, "big") if nxt else 0)
            return _get_fork_id(rlp.decode(bytes(v)))
        return (request_hash, _get_fork_id(eth_value))
    except Exception:
        return None


def parse_neighbors(packet_data: bytes):
    decoded = rlp.decode(packet_data)
    nodes_raw = decoded[0]
    result = []
    for n in nodes_raw:
        ip_b, udp_port_b, tcp_port_b, pubkey = n
        if len(ip_b) != 4:
            continue  # our crawler is IPv4-only; skip IPv6-only neighbor entries
        ip = bytes_to_ip(ip_b)
        udp_port = int.from_bytes(udp_port_b, "big") if udp_port_b else 0
        tcp_port = int.from_bytes(tcp_port_b, "big") if tcp_port_b else 0
        if ip and udp_port:
            result.append((ip, udp_port, tcp_port, pubkey))
    return result
