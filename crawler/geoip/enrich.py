import asyncio
import ipaddress
import logging
import os
import sys

import httpx

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common import db

logging.basicConfig(level=logging.INFO, format="%(asctime)s geoip %(message)s")
log = logging.getLogger("geoip")

BATCH_URL = "http://ip-api.com/batch?fields=status,country,city,lat,lon,isp,hosting,query"
BATCH_SIZE = 100
POLL_INTERVAL = 10
BATCH_DELAY = 2  # stay comfortably under ip-api's free-tier rate limit


def is_public(ip: str) -> bool:
    try:
        addr = ipaddress.ip_address(ip)
    except ValueError:
        return False
    return not (addr.is_private or addr.is_loopback or addr.is_link_local or addr.is_reserved or addr.is_multicast)


async def run():
    pool = await db.create_pool()
    client = httpx.AsyncClient(timeout=10, headers={"User-Agent": "eth-topology-crawler/1.0"})

    while True:
        # Two kinds of pending work share this query: fresh nodes that have never
        # been geolocated (lat IS NULL), and already-geolocated nodes that still
        # need the is_datacenter backfill (added after the initial rollout).
        rows = await pool.fetch(
            "SELECT node_id, host(ip) AS ip FROM nodes WHERE ip IS NOT NULL AND (lat IS NULL OR is_datacenter IS NULL) LIMIT $1",
            BATCH_SIZE,
        )
        candidates = [r["ip"] for r in rows if is_public(r["ip"])]
        invalid_ids = [r["node_id"] for r in rows if not is_public(r["ip"])]

        if invalid_ids:
            # Mark unroutable/private addresses so we stop re-selecting them every poll.
            await pool.execute(
                "UPDATE nodes SET lat = 0, lon = 0, country = 'n/a', is_datacenter = false WHERE node_id = ANY($1::text[])",
                invalid_ids,
            )

        if not candidates:
            await asyncio.sleep(POLL_INTERVAL)
            continue

        unique_ips = list(dict.fromkeys(candidates))
        try:
            resp = await client.post(BATCH_URL, json=unique_ips)
            resp.raise_for_status()
            results = resp.json()
        except Exception as e:
            log.warning("ip-api batch request failed: %s", e)
            await asyncio.sleep(BATCH_DELAY * 5)
            continue

        updated = 0
        for r in results:
            if r.get("status") != "success":
                continue
            await pool.execute(
                """
                UPDATE nodes SET country = $1, city = $2, lat = $3, lon = $4, isp = $5, is_datacenter = $6
                WHERE ip = $7::inet
                """,
                r.get("country"), r.get("city"), r.get("lat"), r.get("lon"), r.get("isp"), r.get("hosting"), r.get("query"),
            )
            updated += 1

        log.info("resolved %d/%d ips this batch", updated, len(unique_ips))
        await asyncio.sleep(BATCH_DELAY)


if __name__ == "__main__":
    asyncio.run(run())
