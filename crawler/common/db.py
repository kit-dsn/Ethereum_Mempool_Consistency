import os

import asyncpg

DSN = os.environ.get(
    "DATABASE_URL",
    "postgresql://crawler:crawler@postgres:5432/topology",
)


async def create_pool(min_size: int = 2, max_size: int = 10) -> asyncpg.Pool:
    return await asyncpg.create_pool(DSN, min_size=min_size, max_size=max_size)


async def upsert_node(
    pool: asyncpg.Pool,
    node_id: str,
    protocol: str,
    ip: str | None,
    tcp_port: int | None,
    udp_port: int | None,
    enr_seq: int | None = None,
    pubkey: str | None = None,
    is_mainnet: bool | None = None,
    fork_digest: str | None = None,
):
    await pool.execute(
        """
        INSERT INTO nodes (node_id, protocol, ip, tcp_port, udp_port, enr_seq, pubkey,
                           is_mainnet, fork_digest, first_seen, last_seen, is_alive)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, now(), now(), true)
        ON CONFLICT (node_id) DO UPDATE SET
            ip = COALESCE(EXCLUDED.ip, nodes.ip),
            tcp_port = COALESCE(EXCLUDED.tcp_port, nodes.tcp_port),
            udp_port = COALESCE(EXCLUDED.udp_port, nodes.udp_port),
            enr_seq = COALESCE(EXCLUDED.enr_seq, nodes.enr_seq),
            pubkey = COALESCE(EXCLUDED.pubkey, nodes.pubkey),
            is_mainnet = COALESCE(EXCLUDED.is_mainnet, nodes.is_mainnet),
            fork_digest = COALESCE(EXCLUDED.fork_digest, nodes.fork_digest),
            last_seen = now(),
            is_alive = true
        """,
        node_id, protocol, ip, tcp_port, udp_port, enr_seq, pubkey, is_mainnet, fork_digest,
    )


async def upsert_edge(pool: asyncpg.Pool, from_node: str, to_node: str, protocol: str):
    if from_node == to_node:
        return
    await pool.execute(
        """
        INSERT INTO edges (from_node, to_node, protocol, last_seen)
        VALUES ($1, $2, $3, now())
        ON CONFLICT (from_node, to_node) DO UPDATE SET last_seen = now()
        """,
        from_node, to_node, protocol,
    )


async def upsert_node_and_edge(
    pool: asyncpg.Pool,
    node_id: str,
    protocol: str,
    ip: str | None,
    tcp_port: int | None,
    udp_port: int | None,
    edge_from: str,
    enr_seq: int | None = None,
    pubkey: str | None = None,
    is_mainnet: bool | None = None,
    fork_digest: str | None = None,
):
    await upsert_node(pool, node_id, protocol, ip, tcp_port, udp_port, enr_seq, pubkey, is_mainnet, fork_digest)
    await upsert_edge(pool, edge_from, node_id, protocol)


async def get_known_node_ids(pool: asyncpg.Pool, protocol: str) -> set[str]:
    rows = await pool.fetch("SELECT node_id FROM nodes WHERE protocol = $1", protocol)
    return {r["node_id"] for r in rows}
