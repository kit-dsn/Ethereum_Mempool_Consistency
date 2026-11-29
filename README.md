# Ethereum mempool consistency

Code and aggregated results for the paper "How Consistent Are Ethereum's Mempools?".

The measurement has three parts:

- a crawler that finds Ethereum mainnet nodes through discv4 and discv5 and records their client type,
- a monitor that connects to as many of these nodes as possible, asks them whether they hold sampled
  transactions (M1), records which node forwards which transaction (M2), and compares its own view with a local reth
  node and with Mempool Dumpster (M3),
- analysis scripts that compute every number, table and figure of the paper from the monitor's data.

`docs/client-source-references.md` lists, for every cell of Table II, the client code it is based on.

If you only want to check the numbers of the paper, step 5 is enough: it recomputes them from the aggregated results
in `analysis/data/` within a few seconds.

## Layout

```
crawler/                 discv4 and discv5 crawlers, prober (RLPx Hello and Status), geolocation, Postgres schema
monitor/observer/        the monitoring node (Go, built on the go-ethereum p2p stack)
monitor/aggregator/      turns the raw Parquet streams into per-window and hourly tables (Python, DuckDB)
monitor/config.yaml      configuration of observer and aggregator
analysis/                scripts behind the paper, results in data/, numbers.tex and figures/
docs/client-source-references.md  source references for the client behavior in Table II
docker-compose.yml       Postgres and the crawler services
```

## Requirements

- Linux with Docker and Docker Compose
- Go 1.25 (the build script asks for toolchain go1.25.1 and lets Go download it if needed)
- Python 3.12
- pm2 (`npm install -g pm2`), if observer and aggregator should restart by themselves
- a synced Ethereum mainnet execution node with a consensus client. We used reth v2.7.0 with Lighthouse. The node
  must serve HTTP JSON-RPC with the namespaces `eth`, `admin`, `debug` and `txpool`, for reth for example
  `--http --http.api eth,admin,debug,txpool`. The observer reads the head, blocks, account states and the pool of the
  node from it, and adds the node as a static peer.
- disk space: the monitor writes about 1.3 GB of raw data per day. The analysis of 30 days needs several hours and up
  to about 550 GB of temporary space for DuckDB.

## Step 0: Python environment

All Python commands below expect a virtual environment `.venv` in the repository root; pm2 starts the aggregator
from it as well.

```
python3.12 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

## Step 1: Crawler

```
cp .env.example .env
```

In `.env`, set a database password and a crawler key (`python3 -c "import os; print(os.urandom(32).hex())"`). Set
`RETH_RPC_URL` to the JSON-RPC address of your node as the prober container sees it; on the host itself, that is
`http://host.docker.internal:<port>`. Then

```
touch blocklist.txt               # IP addresses or CIDR networks that no component may contact, one per line
docker compose up -d --build
docker compose logs -f crawler-discv4
```

The crawlers store every node they find in Postgres. The prober checks which nodes are reachable and runs the RLPx
handshake to learn their client version, network and fork ID; the geolocation service looks up their addresses at
ip-api.com. After a few hours, the node table should hold several thousand verified mainnet nodes:

```
docker compose exec postgres psql -U crawler -d eth_topology \
  -c "SELECT count(*) FILTER (WHERE is_mainnet), count(*) FILTER (WHERE client_version IS NOT NULL) FROM nodes"
```

(use the user and database name from your `.env`).

## Step 2: Configure the monitor

Edit `monitor/config.yaml`:

- `data_root`: directory for all data of observer and aggregator; create it first (`mkdir -p`)
- `reth.rpc_url` and `reth.p2p_port`: JSON-RPC address and P2P port of your node
- `ntp.server`: an NTP server; the observer measures its clock offset against it
- `p2p.listen_addr`: the observer's own P2P port (default 30311, TCP and UDP)

All other values are those of the measurement in the paper.

## Step 3: Run the observer

```
cd monitor
./build-observer.sh               # runs the tests, builds observer/observer, archives the sources in <data_root>/runs/src
./observer/observer -config config.yaml
```

The observer logs to stdout. Within a minute it should report `observer started` and connect to the first nodes;
`<data_root>/live/snapshot.json` shows the current number of connections. Raw data appear under `<data_root>/raw/`
once the first five-minute window is closed. Ctrl+C stops the observer after it has written the open files.

For a longer measurement, start observer and aggregator with pm2 instead:

```
cd monitor
pm2 start ecosystem.config.js
pm2 logs mc-observer
```

## Step 4: Run the aggregator

The aggregator processes each five-minute window of raw data about 15 minutes after the window ended, writes the
derived tables to `<data_root>/agg/`, exports the node list of the crawler to the observer
(`<data_root>/state/candidates.txt`, read with the credentials in `.env`) and merges the files of a day once the day
is over. Under pm2 it runs continuously (see step 3); a single cycle can be run by hand:

```
cd monitor/aggregator
../../.venv/bin/python -m mc_agg.main --config ../config.yaml --once
```

`run_capped.sh`, which pm2 uses, limits the address space of the aggregator (`MC_AGG_VLIMIT_KB`, default 20 GB);
`MC_AGG_DUCKDB_MEMORY` and `MC_AGG_DUCKDB_THREADS` limit DuckDB.

The comparison with Mempool Dumpster (M3) runs once a day, for example from cron:

```
30 6 * * * cd <repo>/monitor/aggregator && <repo>/.venv/bin/python -m mc_agg.dumpster --config <repo>/monitor/config.yaml
```

It downloads the previous day's file of Mempool Dumpster, keeps only aggregate numbers and deletes the download.

## Step 5: Analysis

From the aggregated results in `analysis/data/`, this command recomputes `analysis/numbers.tex`, the macros with every
number of the paper, and Figures 2 to 4:

```
.venv/bin/python analysis/analysis.py --from-json
```

A full run needs the raw data of the measurement period (2026-10-25 00:00 to 2026-11-24 00:00 UTC) under `data_root`,
the crawler database and a node that still holds the state of the period. Run the steps in this order from the
repository root:

```
.venv/bin/python analysis/crawler_mix.py   --from 2026-10-25T00:00:00 --to 2026-11-24T00:00:00
.venv/bin/python analysis/class_check.py   --from 2026-10-25T00:00:00 --to 2026-11-24T00:00:00
.venv/bin/python analysis/class_f_check.py --from 2026-10-25T00:00:00 --to 2026-11-24T00:00:00
.venv/bin/python analysis/analysis.py      --from 2026-10-25T00:00:00 --to 2026-11-24T00:00:00
.venv/bin/python analysis/analysis.py      --threshold
```

- `crawler_mix.py` takes a snapshot of the client mix in the crawler database (Table I) and must cover the same period
  as `analysis.py`. It runs psql through `docker compose exec`; set `COMPOSE` if your compose command differs, for
  example `COMPOSE=docker-compose`.
- `class_check.py` and `class_f_check.py` write intermediate files with transaction hashes to `<data_root>/paper/`;
  `MC_PAPER_DATA` points them elsewhere.
- `analysis.py` writes `analysis/data/results.json`, `analysis/numbers.tex` and all figures to `analysis/figures/`.

DuckDB is limited by environment variables: `MC_DUCKDB_MEMORY` (default 12GB), `MC_DUCKDB_THREADS`, `MC_DUCKDB_TEMP`
(spill directory) and `MC_DUCKDB_MAX_TEMP` (spill limit). For the 30 days of the paper we used 5 GB of memory, four
threads and up to 650 GB of spill space. With `MC_PAPER_CHECKPOINT` set to a file, an interrupted run continues from
its last finished step. To try the whole chain quickly, use a single day as period.

The raw data are not part of this repository, as they contain node identifiers.

## Data and privacy

Everything of the monitor is stored below `data_root`:

```
raw/<stream>/date=YYYY-MM-DD/   tx, ann, probe, probe_round, block, block_tx, session, heartbeat (Parquet)
agg/                            derived tables of the aggregator
state/                          node key, IP pseudonym key, dial candidates, discovery database
runs/<run_id>.json              configuration and code version of every observer run
```

IP addresses of other nodes never enter the monitor's data. Session rows carry a pseudonym instead, the first 8 bytes
of HMAC-SHA256 under a key in `state/ipkey` (see `monitor/observer/pseudonym.go`); addresses in error messages are
replaced the same way. Node IDs are stored as they are, since the analysis needs them to tell nodes apart. The crawler
database keeps the addresses, because the crawler and the observer need them to connect. Addresses in `blocklist.txt`
are never contacted.

## Tests

```
cd monitor/observer && go test ./...
cd monitor/aggregator && ../../.venv/bin/python -m pytest
```
