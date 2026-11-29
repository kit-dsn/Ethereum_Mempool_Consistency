"""Re-derive nodes.is_mainnet from the stored fork ID (nodes.eth_fork_id) and network ID.

Run after regenerating common/mainnet_forks.json (tools/mainnet-forkids) and after changes to common/forkid.py,
so that stored verdicts follow the current rule without contacting the nodes again:
  DATABASE_URL=postgresql://crawler:...@127.0.0.1:5432/topology .venv/bin/python tools/reclassify_mainnet.py
"""
import os
import sys
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common.forkid import MAINNET_NETWORK_ID, mainnet_by_fork_id  # noqa: E402


def main():
    with psycopg.connect(os.environ["DATABASE_URL"]) as con:
        rows = con.execute("SELECT node_id, network_id, eth_fork_id, is_mainnet FROM nodes "
                           "WHERE eth_fork_id IS NOT NULL").fetchall()
        changes = []
        for nid, network_id, fid, old in rows:
            h, n = fid.split("/")
            verdict = False if network_id not in (None, MAINNET_NETWORK_ID) else mainnet_by_fork_id(bytes.fromhex(h), int(n))
            if verdict is not None and verdict != old:
                changes.append((verdict, nid))
        with con.cursor() as cur:
            cur.executemany("UPDATE nodes SET is_mainnet = %s WHERE node_id = %s", changes)
        con.commit()
        print(f"{len(rows)} nodes with a stored fork ID, {len(changes)} verdicts changed")


if __name__ == "__main__":
    main()
