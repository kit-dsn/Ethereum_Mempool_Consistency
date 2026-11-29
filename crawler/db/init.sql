CREATE TABLE IF NOT EXISTS nodes (
  node_id      TEXT PRIMARY KEY,
  protocol     TEXT NOT NULL CHECK (protocol IN ('discv4', 'discv5')),
  enr_seq      BIGINT,
  pubkey       TEXT,
  ip           INET,
  tcp_port     INT,
  udp_port     INT,
  country      TEXT,
  city         TEXT,
  lat          DOUBLE PRECISION,
  lon          DOUBLE PRECISION,
  isp          TEXT,
  is_datacenter  BOOLEAN,
  last_verified  TIMESTAMPTZ,
  tcp_open       BOOLEAN,
  client_version TEXT,
  network_id     BIGINT,
  is_mainnet     BOOLEAN,        -- EIP-2124 fork ID check (common/forkid.py); NULL = not verified
  eth_fork_id    TEXT,           -- execution-layer fork ID "hash/next" from ENR or eth Status
  fork_digest    TEXT,
  first_seen     TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_seen      TIMESTAMPTZ NOT NULL DEFAULT now(),
  is_alive       BOOLEAN NOT NULL DEFAULT true
);

CREATE TABLE IF NOT EXISTS edges (
  from_node TEXT NOT NULL REFERENCES nodes(node_id) ON DELETE CASCADE,
  to_node   TEXT NOT NULL REFERENCES nodes(node_id) ON DELETE CASCADE,
  protocol  TEXT NOT NULL CHECK (protocol IN ('discv4', 'discv5')),
  last_seen TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (from_node, to_node)
);

CREATE INDEX IF NOT EXISTS nodes_geo_idx ON nodes (lat, lon) WHERE lat IS NOT NULL;
CREATE INDEX IF NOT EXISTS nodes_pending_geo_idx ON nodes (node_id) WHERE lat IS NULL;
CREATE INDEX IF NOT EXISTS nodes_protocol_idx ON nodes (protocol);
CREATE INDEX IF NOT EXISTS edges_to_node_idx ON edges (to_node);

-- Nodes that actively initiated an RLPx (TCP) connection to us.
-- Unlike the nodes/edges tables (which record DHT routing-table entries),
-- rows here represent genuine devp2p session attempts.
CREATE TABLE IF NOT EXISTS incoming_connections (
  remote_node_id  TEXT PRIMARY KEY,         -- keccak256(static_pub64)
  remote_pubkey   TEXT,                     -- hex 64-byte uncompressed static pubkey
  remote_ip       INET NOT NULL,
  remote_port     INT NOT NULL,
  client_version  TEXT,                     -- from Hello
  network_id      BIGINT,                   -- from ETH Status (1=mainnet)
  connect_count   INT NOT NULL DEFAULT 1,   -- total times connected to us
  first_seen      TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_seen       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS incoming_ip_idx ON incoming_connections (remote_ip);
CREATE INDEX IF NOT EXISTS incoming_last_seen_idx ON incoming_connections (last_seen DESC);

-- The monitor keeps its measurement data in Parquet files under its data root, not in Postgres;
-- it reads only the node list from here.

-- columns added after the first deployment
ALTER TABLE nodes ADD COLUMN IF NOT EXISTS eth_fork_id TEXT;
