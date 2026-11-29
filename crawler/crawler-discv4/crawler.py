import asyncio
import logging
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import rlp
import discv4_protocol as proto
from bootnodes import load_bootnodes

from common import blocklist, db
from common.forkid import fork_id_str, mainnet_by_fork_id
from common.crypto_utils import keccak256, new_privkey, pubkey_uncompressed

logging.basicConfig(level=logging.INFO, format="%(asctime)s discv4 %(message)s")
log = logging.getLogger("discv4")

SEND_DELAY = 0.02          # seconds between outbound packets
REVISIT_INTERVAL = 300     # re-ping a bonded node at most every 5 minutes
PONG_TIMEOUT = 8
FINDNODE_TARGETS_PER_NODE = 5
PENDING_PING_TTL = 15
ENR_REQUEST_TTL = 15

# Mainnet is decided by the EIP-2124 fork ID (hash and next) in the node's ENR "eth" entry, against the fork list
# generated from go-ethereum (common/forkid.py). A hash alone is not enough: Ethereum Classic shares mainnet's
# genesis-era fork IDs.


def node_id_hex(pubkey: bytes) -> str:
    return keccak256(pubkey).hex()


class Discv4Crawler(asyncio.DatagramProtocol):
    def __init__(self, privkey: bytes, pool):
        self.privkey = privkey
        self.my_pubkey = pubkey_uncompressed(privkey)
        self.pool = pool
        self.transport = None
        self.bonded: dict[str, tuple] = {}       # node_id -> (ip, port, pubkey)
        self.last_attempt: dict[str, float] = {}
        self.pending_pings: dict[bytes, tuple] = {}  # ping_hash -> (ip, port, pubkey, node_id, ts)
        self.frontier: asyncio.Queue = asyncio.Queue()
        self.queued: set[str] = set()
        # discv4's endpoint proof is bidirectional: a peer only answers FINDNODE once
        # both sides have proven reachability (each side received a PONG from the other).
        self.bond_state: dict[str, dict] = {}    # node_id -> {"they_pong": bool, "we_pong": bool}
        self.findnodes_sent: set[str] = set()
        self.enr_sent: set[str] = set()
        # enr_packet_hash -> node_id; cleared after TTL
        self.pending_enr: dict[bytes, tuple[str, float]] = {}
        self._enr_mainnet: int = 0

    def connection_made(self, transport):
        self.transport = transport

    def send(self, packet: bytes, addr):
        if blocklist.blocked(addr[0]):
            return
        try:
            self.transport.sendto(packet, addr)
        except OSError as e:
            log.warning("send failed to %s: %s", addr, e)

    def enqueue(self, pubkey: bytes, ip: str, port: int):
        nid = node_id_hex(pubkey)
        if nid == node_id_hex(self.my_pubkey):
            return
        last = self.last_attempt.get(nid, 0)
        if time.time() - last < REVISIT_INTERVAL:
            return
        if nid in self.queued:
            return
        self.queued.add(nid)
        self.frontier.put_nowait((pubkey, ip, port))

    def datagram_received(self, data: bytes, addr):
        decoded = proto.decode_packet(data)
        if decoded is None:
            return
        packet_type, packet_data, sender_pubkey = decoded
        sender_ip = addr[0]
        sender_node_id = node_id_hex(sender_pubkey)
        pkt_hash = data[:32]

        if packet_type == proto.PING:
            pong = proto.build_pong(sender_ip, addr[1], pkt_hash)
            self.send(proto.encode_packet(proto.PONG, pong, self.privkey), addr)
            self.enqueue(sender_pubkey, sender_ip, addr[1])
            asyncio.ensure_future(self._on_we_pong(sender_node_id, sender_ip, addr[1], sender_pubkey))

        elif packet_type == proto.PONG:
            # PONG's data carries the hash of the PING it answers; match against that.
            # Real-world nodes append an optional enr-seq 4th field, so decode loosely.
            try:
                decoded = rlp.decode(packet_data)
                ping_hash = decoded[1]
            except Exception:
                return
            ctx = self.pending_pings.pop(ping_hash, None)
            if ctx is None:
                return
            ip, port, pubkey, nid, _ts = ctx
            self.bonded[nid] = (ip, port, pubkey)
            asyncio.ensure_future(self._on_they_pong(nid, ip, port, pubkey))

        elif packet_type == proto.NEIGHBORS:
            nodes = proto.parse_neighbors(packet_data)
            for ip, udp_port, tcp_port, pubkey in nodes:
                nid = node_id_hex(pubkey)
                asyncio.ensure_future(db.upsert_node_and_edge(
                    self.pool, nid, "discv4", ip, tcp_port or None, udp_port, sender_node_id, pubkey=pubkey.hex(),
                ))
                self.enqueue(pubkey, ip, udp_port)

        elif packet_type == proto.ENR_REQUEST:
            # we publish no ENR of our own, so ENR requests stay unanswered
            pass

        elif packet_type == proto.ENR_RESPONSE:
            parsed = proto.parse_enr_response(packet_data)
            if parsed is not None:
                request_hash, fork_id = parsed
                ctx = self.pending_enr.pop(request_hash, None)
                if ctx is not None and fork_id is not None:
                    nid, _ = ctx
                    verdict = mainnet_by_fork_id(*fork_id)
                    if verdict:
                        self._enr_mainnet += 1
                        log.info("ENR mainnet confirmed %s fork=%s (total=%d)",
                                 nid[:12], fork_id_str(*fork_id), self._enr_mainnet)
                    asyncio.ensure_future(self._mark_mainnet(nid, fork_id_str(*fork_id), verdict))

    async def _on_we_pong(self, nid: str, ip: str, port: int, pubkey: bytes):
        await db.upsert_node(self.pool, nid, "discv4", ip, None, port, pubkey=pubkey.hex())
        state = self.bond_state.setdefault(nid, {"they_pong": False, "we_pong": False})
        state["we_pong"] = True
        await self._maybe_bond_complete(nid, ip, port)

    async def _on_they_pong(self, nid: str, ip: str, port: int, pubkey: bytes):
        await db.upsert_node(self.pool, nid, "discv4", ip, None, port, pubkey=pubkey.hex())
        state = self.bond_state.setdefault(nid, {"they_pong": False, "we_pong": False})
        state["they_pong"] = True
        await self._maybe_bond_complete(nid, ip, port)

    async def _mark_mainnet(self, nid: str, fork_id: str, verdict: bool | None):
        """Store the node's ENR fork ID and the mainnet verdict (None: genesis-era ID shared with Ethereum Classic,
        which leaves an earlier verdict in place)."""
        await self.pool.execute(
            """UPDATE nodes SET eth_fork_id = $2, is_mainnet = COALESCE($3, is_mainnet),
                      network_id = CASE WHEN $3 THEN 1 ELSE network_id END
               WHERE node_id = $1""",
            nid, fork_id, verdict,
        )

    async def _maybe_bond_complete(self, nid: str, ip: str, port: int):
        state = self.bond_state.get(nid)
        if not (state and state["they_pong"] and state["we_pong"]):
            return
        if nid not in self.findnodes_sent:
            self.findnodes_sent.add(nid)
            await self.send_findnodes(nid, ip, port)
        # ENR request after full mutual bond so the remote honours it.
        if nid not in self.enr_sent:
            self.enr_sent.add(nid)
            enr_data = proto.build_enr_request()
            enr_packet = proto.encode_packet(proto.ENR_REQUEST, enr_data, self.privkey)
            req_hash = enr_packet[:32]
            self.pending_enr[req_hash] = (nid, time.time())
            self.send(enr_packet, (ip, port))

    async def send_findnodes(self, nid: str, ip: str, port: int):
        for _ in range(FINDNODE_TARGETS_PER_NODE):
            target = pubkey_uncompressed(new_privkey())
            data = proto.build_findnode(target)
            self.send(proto.encode_packet(proto.FINDNODE, data, self.privkey), (ip, port))
            await asyncio.sleep(SEND_DELAY)

    async def crawl_loop(self):
        my_ip, my_port = "0.0.0.0", 30303
        while True:
            pubkey, ip, port = await self.frontier.get()
            nid = node_id_hex(pubkey)
            self.queued.discard(nid)
            self.last_attempt[nid] = time.time()
            ping_data = proto.build_ping(my_ip, my_port, my_port, ip, port)
            packet = proto.encode_packet(proto.PING, ping_data, self.privkey)
            ping_hash = packet[:32]
            self.pending_pings[ping_hash] = (ip, port, pubkey, nid, time.time())
            self.send(packet, (ip, port))
            await asyncio.sleep(SEND_DELAY)

    async def reap_pending_pings(self):
        while True:
            await asyncio.sleep(5)
            now = time.time()
            expired = [h for h, (_, _, _, _, ts) in self.pending_pings.items() if now - ts > PENDING_PING_TTL]
            for h in expired:
                self.pending_pings.pop(h, None)
            expired_enr = [h for h, (_, ts) in self.pending_enr.items() if now - ts > ENR_REQUEST_TTL]
            for h in expired_enr:
                self.pending_enr.pop(h, None)

    async def revisit_loop(self):
        """Periodically re-queue known bonded peers so the graph stays live."""
        while True:
            await asyncio.sleep(REVISIT_INTERVAL)
            for nid, (ip, port, pubkey) in list(self.bonded.items()):
                self.enqueue(pubkey, ip, port)


async def main():
    pool = await db.create_pool()
    privkey_hex = os.environ.get("CRAWLER_PRIVKEY", "").strip()
    if privkey_hex:
        privkey = bytes.fromhex(privkey_hex)
        log.info("using stable CRAWLER_PRIVKEY")
    else:
        privkey = new_privkey()
        log.warning("CRAWLER_PRIVKEY not set -- generated ephemeral key (listener will not match)")
    log.info("crawler node id: %s", node_id_hex(pubkey_uncompressed(privkey)))

    loop = asyncio.get_running_loop()
    transport, protocol = await loop.create_datagram_endpoint(
        lambda: Discv4Crawler(privkey, pool),
        local_addr=("0.0.0.0", 30303),
    )

    for pubkey, ip, port in load_bootnodes():
        protocol.enqueue(pubkey, ip, port)

    log.info("seeded %d bootnodes, loading known nodes from DB...", len(load_bootnodes()))

    # Seed from DB so we don't start from scratch after a restart.
    rows = await pool.fetch(
        "SELECT pubkey, ip, udp_port FROM nodes WHERE protocol='discv4' AND ip IS NOT NULL AND pubkey IS NOT NULL AND last_seen > now() - interval '7 days' LIMIT 60000"
    )
    seeded = 0
    for row in rows:
        try:
            pk = bytes.fromhex(row["pubkey"])
            protocol.enqueue(pk, str(row["ip"]), row["udp_port"] or 30303)
            seeded += 1
        except Exception:
            pass
    log.info("enqueued %d nodes from DB for rescan", seeded)

    await asyncio.gather(
        protocol.crawl_loop(),
        protocol.reap_pending_pings(),
        protocol.revisit_loop(),
    )


if __name__ == "__main__":
    asyncio.run(main())
