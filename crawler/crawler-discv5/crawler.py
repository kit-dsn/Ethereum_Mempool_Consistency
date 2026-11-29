import asyncio
import logging
import os
import sys
import time
import hashlib

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import discv5_protocol as proto
from bootnodes import load_bootnode_enrs
from cryptography.exceptions import InvalidTag

from common import blocklist, db, enr
from common.crypto_utils import new_privkey, node_id_from_pubkey, pubkey_compressed, sign_raw

logging.basicConfig(level=logging.INFO, format="%(asctime)s discv5 %(message)s")
log = logging.getLogger("discv5")

SEND_DELAY = 0.01
REVISIT_INTERVAL = 120
HANDSHAKE_TTL = 8
FINDNODE_DISTANCES = list(range(256, 240, -1))
MY_UDP_PORT = 9000


class NodeStub:
    """Minimal stand-in for an ENR object, seeded from DB rows at startup."""
    def __init__(self, ip, udp_port, pubkey_hex):
        self.ip = ip
        self.udp_port = udp_port
        self.pubkey = bytes.fromhex(pubkey_hex) if pubkey_hex and len(pubkey_hex) == 66 else None
        self.tcp_port = None
        self.seq = 0
        self.eth2_fork_digest = None
        self.is_mainnet_consensus = None


class Discv5Crawler(asyncio.DatagramProtocol):
    def __init__(self, privkey: bytes, pool):
        self.privkey = privkey
        self.pubkey = pubkey_compressed(privkey)
        self.node_id = node_id_from_pubkey(self.pubkey)
        self.enr_seq = 1
        self.enr_record = enr.encode(self.enr_seq, {b"udp": MY_UDP_PORT.to_bytes(2, "big")}, privkey, self.pubkey)
        self.pool = pool
        self.transport = None

        self.known_enr: dict[str, enr.ENR] = {}
        self.sessions: dict[str, tuple] = {}        # node_id_hex -> (initiator_key, recipient_key, ip, port)
        self.pending_handshakes: dict[bytes, tuple] = {}  # nonce -> ctx
        self.last_attempt: dict[str, float] = {}
        self.frontier: asyncio.Queue = asyncio.Queue()
        self.queued: set[str] = set()

        self._stat_whoareyou = 0
        self._stat_nodes_msg = 0
        self._stat_enr_ok = 0
        self._stat_enr_fail = 0
        self._stat_enr_new = 0

    def connection_made(self, transport):
        self.transport = transport

    def send(self, packet: bytes, addr):
        if blocklist.blocked(addr[0]):
            return
        try:
            self.transport.sendto(packet, addr)
        except OSError as e:
            log.warning("send failed to %s: %s", addr, e)

    def enqueue(self, node_id_hex: str):
        if node_id_hex == self.node_id.hex():
            return
        if time.time() - self.last_attempt.get(node_id_hex, 0) < REVISIT_INTERVAL:
            return
        if node_id_hex in self.queued:
            return
        self.queued.add(node_id_hex)
        self.frontier.put_nowait(node_id_hex)

    def datagram_received(self, data: bytes, addr):
        parsed = proto.parse_packet_header(data, self.node_id)
        if parsed is None:
            return
        if parsed["flag"] == proto.FLAG_WHOAREYOU:
            self._handle_whoareyou(parsed, addr)
        elif parsed["flag"] == proto.FLAG_MESSAGE:
            self._handle_ordinary(parsed, addr)
        # FLAG_HANDSHAKE incoming (someone handshaking with us): not supported, we don't act as responder.

    def _handle_whoareyou(self, parsed, addr):
        self._stat_whoareyou += 1
        ctx = self.pending_handshakes.pop(parsed["nonce"], None)
        if ctx is None:
            return
        peer_node_id_hex, peer_pubkey, ip, port, message_type, message_data = ctx
        id_nonce, their_enr_seq = proto.parse_whoareyou_authdata(parsed["authdata"])
        challenge_data = proto.compute_challenge_data(parsed["masking_iv"], parsed["static_header"], parsed["authdata"])

        ephemeral_priv = new_privkey()
        ephemeral_pub = pubkey_compressed(ephemeral_priv)
        peer_node_id = bytes.fromhex(peer_node_id_hex)
        initiator_key, recipient_key = proto.derive_session_keys(
            ephemeral_priv, peer_pubkey, self.node_id, peer_node_id, challenge_data
        )
        sig_input = proto.id_signature_input(challenge_data, ephemeral_pub, peer_node_id)
        id_signature = sign_raw(hashlib.sha256(sig_input).digest(), self.privkey)
        record_to_send = self.enr_record if their_enr_seq < self.enr_seq else b""

        packet = proto.build_handshake_packet(
            self.node_id, peer_node_id, proto.new_nonce(),
            id_signature, ephemeral_pub, record_to_send,
            initiator_key, message_type, message_data,
        )
        self.send(packet, (ip, port))
        self.sessions[peer_node_id_hex] = (initiator_key, recipient_key, ip, port)

    def _handle_ordinary(self, parsed, addr):
        src_id = parsed["authdata"]
        src_id_hex = src_id.hex()
        session = self.sessions.get(src_id_hex)
        if session is None:
            return
        _initiator_key, recipient_key, ip, port = session
        try:
            message_type, message_data = proto.decrypt_message(
                recipient_key, parsed["nonce"], parsed["message_ct"],
                parsed["masking_iv"], parsed["static_header"], parsed["authdata"],
            )
        except InvalidTag:
            self.sessions.pop(src_id_hex, None)
            return

        if message_type == proto.MSG_NODES:
            self._stat_nodes_msg += 1
            _request_id, _total, enr_raw_list = proto.decode_nodes(message_data)
            asyncio.ensure_future(self._store_nodes(src_id_hex, ip, port, enr_raw_list))

    async def _store_nodes(self, src_id_hex: str, src_ip: str, src_port: int, enr_raw_list: list[bytes]):
        # the queried node may never have been in another node's FINDNODE answer, so its own row
        # (from_node of the edges) is written here as well
        src_peer = self.known_enr.get(src_id_hex)
        if src_peer is not None:
            fd = src_peer.eth2_fork_digest
            await db.upsert_node(
                self.pool, src_id_hex, "discv5", src_peer.ip or src_ip, src_peer.tcp_port, src_peer.udp_port or src_port,
                enr_seq=src_peer.seq, pubkey=src_peer.pubkey.hex(),
                is_mainnet=src_peer.is_mainnet_consensus,
                fork_digest=fd.hex() if fd else None,
            )
        for raw in enr_raw_list:
            try:
                node_enr = enr.decode(raw)
                self._stat_enr_ok += 1
                nid_hex = node_enr.node_id.hex()
                is_new = nid_hex not in self.known_enr
                if is_new:
                    self._stat_enr_new += 1
                self.known_enr[nid_hex] = node_enr
                fd = node_enr.eth2_fork_digest
                await db.upsert_node_and_edge(
                    self.pool, nid_hex, "discv5", node_enr.ip, node_enr.tcp_port, node_enr.udp_port, src_id_hex,
                    enr_seq=node_enr.seq, pubkey=node_enr.pubkey.hex(),
                    is_mainnet=node_enr.is_mainnet_consensus,
                    fork_digest=fd.hex() if fd else None,
                )
                self.enqueue(nid_hex)
            except Exception as exc:
                self._stat_enr_fail += 1
                log.debug("ENR process fail (%s): %s", type(exc).__name__, exc)

    def initiate_findnode(self, node_id_hex: str):
        peer = self.known_enr.get(node_id_hex)
        if peer is None or peer.ip is None or peer.udp_port is None or peer.pubkey is None:
            return
        addr = (peer.ip, peer.udp_port)
        request_id = os.urandom(4)
        message_data = proto.encode_findnode(request_id, FINDNODE_DISTANCES)

        session = self.sessions.get(node_id_hex)
        if session is not None:
            initiator_key, _recipient_key, ip, port = session
            packet = proto.build_ordinary_packet(
                self.node_id, bytes.fromhex(node_id_hex), proto.new_nonce(),
                initiator_key, proto.MSG_FINDNODE, message_data,
            )
            self.send(packet, (ip, port))
            return

        nonce = proto.new_nonce()
        packet, _ = proto.build_random_packet(self.node_id, bytes.fromhex(node_id_hex), nonce)
        self.pending_handshakes[nonce] = (node_id_hex, peer.pubkey, peer.ip, peer.udp_port, proto.MSG_FINDNODE, message_data)
        self.send(packet, addr)

    async def crawl_loop(self):
        while True:
            node_id_hex = await self.frontier.get()
            self.queued.discard(node_id_hex)
            self.last_attempt[node_id_hex] = time.time()
            self.initiate_findnode(node_id_hex)
            await asyncio.sleep(SEND_DELAY)

    async def reap_pending_handshakes(self):
        while True:
            await asyncio.sleep(5)
            now = time.time()
            # nonces don't carry a timestamp themselves; piggyback a sweep keyed by insertion order
            if len(self.pending_handshakes) > 5000:
                self.pending_handshakes.clear()

    async def revisit_loop(self):
        while True:
            for node_id_hex in list(self.known_enr.keys()):
                self.enqueue(node_id_hex)
            log.info(
                "known=%d queue=%d sessions=%d | whoareyou=%d nodes_msg=%d enr_ok=%d enr_fail=%d enr_new=%d",
                len(self.known_enr), self.frontier.qsize(), len(self.sessions),
                self._stat_whoareyou, self._stat_nodes_msg,
                self._stat_enr_ok, self._stat_enr_fail, self._stat_enr_new,
            )
            await asyncio.sleep(REVISIT_INTERVAL)


async def main():
    pool = await db.create_pool()
    privkey = new_privkey()

    loop = asyncio.get_running_loop()
    transport, protocol = await loop.create_datagram_endpoint(
        lambda: Discv5Crawler(privkey, pool),
        local_addr=("0.0.0.0", MY_UDP_PORT),
    )
    log.info("crawler node id: %s", protocol.node_id.hex())

    bootnode_enrs = load_bootnode_enrs()
    for node_enr in bootnode_enrs:
        nid_hex = node_enr.node_id.hex()
        protocol.known_enr[nid_hex] = node_enr
        protocol.enqueue(nid_hex)
    log.info("seeded %d bootnodes", len(bootnode_enrs))

    # Load all known discv5 nodes from DB so revisit_loop covers them immediately.
    rows = await pool.fetch(
        "SELECT node_id, host(ip) AS ip, udp_port, pubkey FROM nodes "
        "WHERE protocol = 'discv5' AND ip IS NOT NULL AND udp_port IS NOT NULL"
    )
    seeded = 0
    for r in rows:
        nid = r["node_id"]
        if nid not in protocol.known_enr:
            protocol.known_enr[nid] = NodeStub(r["ip"], r["udp_port"], r["pubkey"] or "")
            seeded += 1
    log.info("seeded %d nodes from DB, starting crawl", seeded)

    await asyncio.gather(
        protocol.crawl_loop(),
        protocol.reap_pending_handshakes(),
        protocol.revisit_loop(),
    )


if __name__ == "__main__":
    asyncio.run(main())
