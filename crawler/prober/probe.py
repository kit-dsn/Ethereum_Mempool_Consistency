"""
Liveness prober: re-contacts every known node at most once per 24 hours.

discv4 nodes: sends a PING and waits for a PONG (5 s timeout).
              If alive, also attempts a TCP connect to the RLPx port.
discv5 nodes: sends 32 random bytes to trigger WHOAREYOU; any UDP response
              within 5 s is treated as alive.

Results are stored in nodes.is_alive, nodes.last_verified, nodes.tcp_open.
The 24-hour guard lives in the SQL query, so the prober loops continuously
but never re-checks a node that was verified less than 24 hours ago.
"""

import asyncio
import json
import logging
import os
import sys
import urllib.error
import urllib.request

import rlp

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common import blocklist, db
from discv4_protocol import PONG, build_ping, decode_packet, encode_packet
import rlpx as _rlpx
from rlpx import rlpx_probe
from common.forkid import fork_id_str, mainnet_by_status

logging.basicConfig(level=logging.INFO, format="%(asctime)s prober %(message)s")
log = logging.getLogger("prober")

RETH_RPC_URL = os.environ.get("RETH_RPC_URL", "")

_PRIV_KEY_HEX = os.environ.get("PROBER_KEY", "")
PRIV_KEY = bytes.fromhex(_PRIV_KEY_HEX) if len(_PRIV_KEY_HEX) == 64 else os.urandom(32)

LOCAL_UDP_V4 = 30304  # distinct from the crawler's 30303
LOCAL_UDP_V5 = 9001   # distinct from the crawler's 9000

CONCURRENCY = 600
PROBE_TIMEOUT = 3.0
RLPX_TIMEOUT = 6.0
BATCH_SIZE = 5000
CYCLE_SLEEP = 5
RLPX_SWEEP_BATCH = 2000   # nodes per RLPx-only sweep
RLPX_SWEEP_SLEEP = 30     # seconds between sweeps

_OUR_PRIV = os.urandom(32)   # ephemeral identity for RLPx handshakes


def _sync_fetch_head_hash(url: str) -> bytes | None:
    payload = json.dumps({
        "jsonrpc": "2.0", "method": "eth_getBlockByNumber",
        "params": ["latest", False], "id": 1,
    }).encode()
    req = urllib.request.Request(url, data=payload,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            data = json.load(resp)
        h = data["result"]["hash"]
        return bytes.fromhex(h.removeprefix("0x"))
    except Exception as exc:
        log.warning("head hash fetch failed: %s", exc)
        return None


async def _refresh_head_hash(loop: asyncio.AbstractEventLoop) -> None:
    if not RETH_RPC_URL:
        return
    h = await loop.run_in_executor(None, _sync_fetch_head_hash, RETH_RPC_URL)
    if h and len(h) == 32:
        _rlpx.update_head_hash(h)
        log.info("head hash updated to %s", h.hex())


# Protocol handlers

class V4Prober(asyncio.DatagramProtocol):
    """Sends discv4 PINGs and resolves futures when matching PONGs arrive."""

    def __init__(self):
        self.transport = None
        self._pending: dict[bytes, asyncio.Future] = {}

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        result = decode_packet(data)
        if result is None:
            return
        pkt_type, pkt_data, _ = result
        if pkt_type != PONG:
            return
        try:
            ping_hash = rlp.decode(pkt_data)[1]
        except Exception:
            return
        fut = self._pending.pop(ping_hash, None)
        if fut and not fut.done():
            fut.set_result(True)

    def error_received(self, exc):
        pass

    async def ping(self, ip: str, port: int) -> bool:
        if blocklist.blocked(ip):
            return False
        ping_data = build_ping("0.0.0.0", LOCAL_UDP_V4, LOCAL_UDP_V4, ip, port)
        packet = encode_packet(0x01, ping_data, PRIV_KEY)
        ping_hash = packet[:32]
        loop = asyncio.get_running_loop()
        fut: asyncio.Future = loop.create_future()
        self._pending[ping_hash] = fut
        try:
            self.transport.sendto(packet, (ip, port))
        except Exception:
            self._pending.pop(ping_hash, None)
            return False
        try:
            await asyncio.wait_for(asyncio.shield(fut), PROBE_TIMEOUT)
            return True
        except (asyncio.TimeoutError, asyncio.CancelledError):
            self._pending.pop(ping_hash, None)
            return False


class V5Prober(asyncio.DatagramProtocol):
    """Sends garbage bytes to trigger WHOAREYOU; any response = alive."""

    def __init__(self):
        self.transport = None
        self._pending: dict[tuple, list[asyncio.Future]] = {}

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        futs = self._pending.pop(addr, [])
        for fut in futs:
            if not fut.done():
                fut.set_result(True)

    def error_received(self, exc):
        pass

    async def probe(self, ip: str, port: int) -> bool:
        if blocklist.blocked(ip):
            return False
        key = (ip, port)
        loop = asyncio.get_running_loop()
        fut: asyncio.Future = loop.create_future()
        self._pending.setdefault(key, []).append(fut)
        try:
            self.transport.sendto(os.urandom(32), (ip, port))
        except Exception:
            lst = self._pending.get(key, [])
            if fut in lst:
                lst.remove(fut)
            return False
        try:
            await asyncio.wait_for(asyncio.shield(fut), PROBE_TIMEOUT)
            return True
        except (asyncio.TimeoutError, asyncio.CancelledError):
            lst = self._pending.get(key, [])
            if fut in lst:
                lst.remove(fut)
            return False


async def _tcp_open(ip: str, port: int) -> bool:
    if blocklist.blocked(ip):
        return False
    try:
        _, writer = await asyncio.wait_for(asyncio.open_connection(ip, port), 5.0)
        writer.close()
        try:
            await asyncio.wait_for(writer.wait_closed(), 1.0)
        except Exception:
            pass
        return True
    except Exception:
        return False


# Main loop

async def probe_row(
    row, sem: asyncio.Semaphore, v4: V4Prober, v5: V5Prober
) -> tuple[str, bool, bool | None, str | None, int | None, dict | None]:
    """Returns (node_id, alive, tcp_open, client_version, network_id, status) where status is the rlpx_probe
    result (None without a handshake)."""
    nid   = row["node_id"]
    proto = row["protocol"]
    ip    = row["ip"]
    udp   = row["udp_port"] or (30303 if proto == "discv4" else 9000)
    tcp   = row["tcp_port"]

    client_version = None
    network_id     = None
    info           = None

    async with sem:
        if proto == "discv4":
            alive = await v4.ping(ip, udp)
            tcp_open = (await _tcp_open(ip, tcp)) if alive and tcp else None

            # RLPx handshake: only for live nodes with a known pubkey and open TCP port
            pubkey_hex = row.get("pubkey") or ""
            if alive and tcp_open and tcp and len(pubkey_hex) == 128:
                remote_pub64 = bytes.fromhex(pubkey_hex)
                info = await rlpx_probe(ip, tcp, _OUR_PRIV, remote_pub64, RLPX_TIMEOUT)
                if info:
                    client_version = info.get("client_version")
                    network_id     = info.get("network_id")
        else:
            alive    = await v5.probe(ip, udp)
            tcp_open = None

    return (nid, alive, tcp_open, client_version, network_id, info if client_version is not None else None)


async def write_rlpx(pool, nid: str, info: dict) -> None:
    """Store Hello/Status results. Mainnet is decided by network ID, genesis and EIP-2124 fork ID together
    (common/forkid.py): Ethereum Classic also uses network ID 1 and mainnet's genesis. Without a Status (for
    example no common eth version) the verdict is unknown and does not overwrite one from the node's ENR."""
    fh, fn = info.get("fork_hash"), info.get("fork_next")
    await pool.execute(
        """UPDATE nodes SET client_version = $2, network_id = COALESCE($3, network_id),
                  is_mainnet = COALESCE($4, is_mainnet), eth_fork_id = COALESCE($5, eth_fork_id)
           WHERE node_id = $1""",
        nid, info.get("client_version"), info.get("network_id"),
        mainnet_by_status(info.get("network_id"), info.get("genesis"), fh, fn),
        fork_id_str(fh, fn) if fh is not None and fn is not None else None,
    )


async def rlpx_sweep(pool, sem: asyncio.Semaphore) -> None:
    """
    Dedicated sweep: nodes with tcp_open=true and pubkey known but is_mainnet still NULL.
    Skips the UDP ping, goes straight to RLPx to fill in client_version / network_id.
    Runs as a background task alongside the main prober loop.
    """
    log.info("rlpx_sweep started")
    while True:
        rows = await pool.fetch(
            """
            SELECT node_id, host(ip) AS ip, tcp_port, pubkey
            FROM nodes
            WHERE tcp_open = true
              AND is_mainnet IS NULL
              AND pubkey IS NOT NULL AND length(pubkey) = 128
              AND ip IS NOT NULL
            ORDER BY last_seen DESC
            LIMIT $1
            """,
            RLPX_SWEEP_BATCH,
        )
        if not rows:
            await asyncio.sleep(RLPX_SWEEP_SLEEP)
            continue

        log.info("rlpx_sweep: probing %d candidates", len(rows))
        t0 = asyncio.get_event_loop().time()

        async def _do_rlpx(row):
            async with sem:
                pub = bytes.fromhex(row["pubkey"])
                info = await rlpx_probe(row["ip"], row["tcp_port"] or 30303,
                                        _OUR_PRIV, pub, RLPX_TIMEOUT)
            return row["node_id"], info

        raw = await asyncio.gather(*[_do_rlpx(r) for r in rows], return_exceptions=True)
        hits = 0
        for item in raw:
            if isinstance(item, Exception):
                continue
            nid, info = item
            if not info:
                continue
            await write_rlpx(pool, nid, info)
            hits += 1

        elapsed = asyncio.get_event_loop().time() - t0
        log.info("rlpx_sweep: %d/%d handshakes succeeded in %.1fs", hits, len(rows), elapsed)
        await asyncio.sleep(RLPX_SWEEP_SLEEP)


async def run():
    pool = await db.create_pool()
    loop = asyncio.get_running_loop()

    v4_transport, v4_proto = await loop.create_datagram_endpoint(
        V4Prober, local_addr=("0.0.0.0", LOCAL_UDP_V4)
    )
    v5_transport, v5_proto = await loop.create_datagram_endpoint(
        V5Prober, local_addr=("0.0.0.0", LOCAL_UDP_V5)
    )

    sem = asyncio.Semaphore(CONCURRENCY)
    log.info("prober started - v4 on :%d, v5 on :%d", LOCAL_UDP_V4, LOCAL_UDP_V5)
    await _refresh_head_hash(loop)

    sweep_task = asyncio.create_task(rlpx_sweep(pool, sem))

    _head_refresh_counter = 0
    try:
        while True:
            # a failed cycle (database or RPC error) is logged and the next one starts
            try:
                _head_refresh_counter += 1
                if _head_refresh_counter % 10 == 0:
                    await _refresh_head_hash(loop)
                rows = await pool.fetch(
                    """
                    SELECT node_id, protocol, host(ip) AS ip, udp_port, tcp_port, pubkey
                    FROM nodes
                    WHERE ip IS NOT NULL
                      AND protocol = 'discv4'
                      AND (last_verified IS NULL
                           OR last_verified < now() - interval '24 hours')
                    ORDER BY last_verified NULLS FIRST
                    LIMIT $1
                    """,
                    BATCH_SIZE,
                )

                if not rows:
                    log.info("all nodes verified within 24 h - sleeping %ds", CYCLE_SLEEP)
                    await asyncio.sleep(CYCLE_SLEEP)
                    continue

                log.info("probing %d nodes", len(rows))
                t0 = loop.time()

                raw = await asyncio.gather(
                    *[probe_row(r, sem, v4_proto, v5_proto) for r in rows],
                    return_exceptions=True,
                )

                results = [r for r in raw if not isinstance(r, Exception)]

                alive_ids      = [r[0] for r in results if r[1]]
                dead_ids       = [r[0] for r in results if not r[1]]
                tcp_open_ids   = [r[0] for r in results if r[2] is True]
                tcp_closed_ids = [r[0] for r in results if r[2] is False]
                rlpx_results   = [(r[0], r[5]) for r in results if r[3] is not None]

                if alive_ids:
                    await pool.execute(
                        "UPDATE nodes SET is_alive = true,  last_verified = now() WHERE node_id = ANY($1::text[])",
                        alive_ids,
                    )
                if dead_ids:
                    await pool.execute(
                        "UPDATE nodes SET is_alive = false, last_verified = now() WHERE node_id = ANY($1::text[])",
                        dead_ids,
                    )
                if tcp_open_ids:
                    await pool.execute(
                        "UPDATE nodes SET tcp_open = true  WHERE node_id = ANY($1::text[])",
                        tcp_open_ids,
                    )
                if tcp_closed_ids:
                    await pool.execute(
                        "UPDATE nodes SET tcp_open = false WHERE node_id = ANY($1::text[])",
                        tcp_closed_ids,
                    )

                # Write RLPx results (client_version, network_id, fork ID, is_mainnet) individually
                for nid, info in rlpx_results:
                    await write_rlpx(pool, nid, info)

                elapsed = loop.time() - t0
                log.info(
                    "cycle done in %.1fs - alive %d / dead %d / tcp-open %d / rlpx-verified %d",
                    elapsed, len(alive_ids), len(dead_ids), len(tcp_open_ids), len(rlpx_results),
                )
                await asyncio.sleep(CYCLE_SLEEP)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("prober cycle failed; retrying after %ds", CYCLE_SLEEP)
                await asyncio.sleep(CYCLE_SLEEP)
    finally:
        # the sweep task holds a pool connection: stop it before closing the pool, and bound
        # pool.close() so that a stuck connection cannot block the shutdown
        sweep_task.cancel()
        try:
            await asyncio.wait_for(sweep_task, timeout=10)
        except BaseException:
            pass
        v4_transport.close()
        v5_transport.close()
        try:
            await asyncio.wait_for(pool.close(), timeout=15)
        except BaseException:
            log.warning("pool.close did not finish in 15s; exiting anyway")


if __name__ == "__main__":
    asyncio.run(run())
