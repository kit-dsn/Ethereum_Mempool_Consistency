"""Numbers, tables and figures of the paper, computed from the stored measurement data.

Every number in the paper text comes from numbers.tex, which this script writes; nothing is typed in by hand.

usage (from the repository root):
  python analysis/crawler_mix.py --from 2026-10-25T00:00:00 --to 2026-11-24T00:00:00
  python analysis/analysis.py --from 2026-10-25T00:00:00 --to 2026-11-24T00:00:00
  python analysis/analysis.py --from-json      # numbers.tex and figures again from data/results.json
writes analysis/data/results.json, analysis/numbers.tex and analysis/figures/*.pdf
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
import re
import sys
import tempfile
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "monitor" / "aggregator"))

import duckdb  # noqa: E402
import matplotlib  # noqa: E402

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from mc_agg import evaluate, query  # noqa: E402
from mc_agg.config import load  # noqa: E402
from mc_agg.rawio import NS, files  # noqa: E402
from mc_agg.windows import FAST_INCLUSION_S  # noqa: E402  (shared with the aggregator)

# DuckDB claims 80 % of the RAM by default, more than a host that also runs a full node has free, and the kernel then
# kills the run. Every connection, including those that mc_agg opens, gets a limit and spills to disk instead.
DUCKDB_MEMORY = os.environ.get("MC_DUCKDB_MEMORY", "12GB")
os.environ.setdefault("MC_SPLIT_UNIONS", "1")  # mc_agg.query: one query per part of a union, less memory
DUCKDB_TEMP = os.environ.get("MC_DUCKDB_TEMP", str(Path(tempfile.gettempdir()) / "mc-paper-duckdb"))
_duckdb_connect = duckdb.connect


_BASE = None


def _connect_limited(*args, **kwargs):
    """One in-memory DuckDB database per process; every connect() returns a new connection (cursor) to it. Memory
    limit, threads and spill directory are settings of the database, so they bound this script as a whole and not
    each of the several connections that it and mc_agg hold at once. TEMP tables stay local to each connection."""
    global _BASE
    if args or kwargs:  # a database file: a database of its own
        return _duckdb_connect(*args, **kwargs)
    if _BASE is None:
        Path(DUCKDB_TEMP).mkdir(parents=True, exist_ok=True)
        _BASE = _duckdb_connect()
        _BASE.sql(f"SET memory_limit = '{DUCKDB_MEMORY}'")
        # a spill directory per process: DuckDB 1.4 names its spill files without an instance id
        # (duckdb_temp_storage_DEFAULT-0.tmp), so two databases that spill into one directory overwrite each other's
        # blocks (segmentation fault or wrong results)
        _BASE.sql(f"SET temp_directory = '{DUCKDB_TEMP}/{os.getpid()}'")
        _BASE.sql("SET preserve_insertion_order = false")  # results never rely on it; queries that need an order state it
        if os.environ.get("MC_DUCKDB_MAX_TEMP"):  # spill limit; DuckDB's default is 90 % of the free disk space
            _BASE.sql(f"SET max_temp_directory_size = '{os.environ['MC_DUCKDB_MAX_TEMP']}'")
        if os.environ.get("MC_DUCKDB_THREADS"):  # fewer threads hold less memory in the large joins
            _BASE.sql(f"SET threads = {int(os.environ['MC_DUCKDB_THREADS'])}")
    return _BASE.cursor()


duckdb.connect = _connect_limited


def paper_dir(cfg) -> Path:
    """Intermediate files of class_check.py and class_f_check.py (transaction hashes, outside the repository);
    MC_PAPER_DATA points test runs elsewhere."""
    return Path(os.environ["MC_PAPER_DATA"]) if os.environ.get("MC_PAPER_DATA") else cfg.root / "paper"

HOUR = 3600 * NS
CLIENTS = ["geth", "reth", "nethermind", "besu", "erigon"]
CLIENT_LABEL = {"geth": "Geth", "reth": "reth", "nethermind": "Nethermind", "besu": "Besu", "erigon": "Erigon"}
SLOT = ["C0", "C1", "C2", "C3", "C4"]  # matplotlib default colour cycle, fixed slot per entity
CLIENT_COLOR = dict(zip(CLIENTS, SLOT))
CLASS_ORDER = ["E", "U", "N", "R", "F"]
CLASS_COLOR = dict(zip(CLASS_ORDER, SLOT))
# classes in the figures of Section V-B: fixed colour, marker and line style per class; class C in black as the
# reference class
CLASS_FIG = ["C", "E", "U", "N", "F", "R"]
CLASS_STYLE = {"C": ("black", "o", "-"), "E": ("C0", "s", "--"), "U": ("C1", "^", "-."), "N": ("C2", "D", ":"),
               "F": ("C4", "v", (0, (5, 1, 1, 1))), "R": ("C3", "X", (0, (3, 1, 1, 1, 1, 1))),
               # class E split by predecessors (Fig. 4): up to 15 as class E itself, 16 or more in a colour of its own
               "EPending": ("C0", "s", "--"), "EDeep": ("C5", "p", "--")}
MARKERS = ["o", "s", "^", "D", "v"]
STYLES = ["-", "--", "-.", ":", (0, (5, 1, 1, 1))]
AGE_WORD = {0: "Zero", 1: "One", 2: "Two", 3: "Three", 4: "Four", 5: "Five", 10: "Ten", 30: "Thirty", 60: "Sixty", 120: "OneTwenty", 300: "ThreeHundred"}
# age of the headline values (s): FOCIL committee members stop collecting inclusion lists 3 s before the next slot
# (EIP-7805, view freeze at t = 9 s) and FairFIL counts a transaction as public if it propagated 3 s before the slot.
# A question for age 3 is sent 3 to 4 s after first sight (config_version 4 and later).
HEAD_AGE = 3
HOURLY_MIN_TX = 30  # hours with fewer class transactions are left out of the daily figure of the classes
FIRST_S = 4  # the curves of the first seconds cover send ages below this, so they include the question at HEAD_AGE
MERGE_K = (1, 2, 3, 16)  # number of random active nodes whose mempools are merged (merged_miss)
# shares of the informative nodes for below_shares: FairFIL holds a block producer accountable only for transactions
# that a majority of the committee observed 3 s before the slot (arXiv:2607.22040, Lemma 9), and nearly all nodes
BELOW = (0.5, 0.9)
MODEL_DEGREE = 25  # smallest default peer limit of the five clients (Besu DEFAULT_MAX_PEERS)
# forwarding model (forwarding_model, not part of the paper): default peer limits (Geth node/defaults.go MaxPeers 50, reth
# peers/config.rs 100 outbound + 30 inbound, Nethermind NetworkConfig.cs MaxActivePeers 50, Besu DEFAULT_MAX_PEERS 25,
# Erigon nodecfg/defaults.go MaxPeers 64); neighbours a forwarding node passes a transaction to by push or announcement
# (Table II: all other nodes, Erigon 3 pushes + 6 announcements) and by push alone (ceil/round of sqrt(n), Nethermind
# none, Erigon 3); which clients forward each class (Table II)
CLIENT_DEGREE = {"geth": 50, "reth": 130, "nethermind": 50, "besu": 25, "erigon": 64}
FANOUT_ALL = {"geth": 49, "reth": 129, "nethermind": 49, "besu": 24, "erigon": 9}
FANOUT_PUSH = {"geth": 8, "reth": 11, "nethermind": 0, "besu": 5, "erigon": 3}
FORWARDERS = {"C": ("geth", "reth", "nethermind", "besu", "erigon"), "U": ("geth", "nethermind", "besu"),
              "N": ("nethermind", "besu"), "F": ("besu",)}
BINS_QUARTER = "ABCDEFGHIJKLMNOP"  # macro suffix per 0.25 s bin up to FIRST_S


def _ts(s: str) -> int:
    t = dt.datetime.fromisoformat(s)
    if t.tzinfo is None:
        t = t.replace(tzinfo=dt.timezone.utc)
    return int(t.timestamp() * 1e9)


def _src(fs):
    return "read_parquet([" + ",".join(f"'{f}'" for f in fs) + "], union_by_name=true)"


def _raw(cfg, stream: str, a: int, b: int) -> str:
    """Rows of a raw stream with its time column in [a, b). files() only selects the day partitions, which also hold
    rows outside the range (later sightings of the same hash, data written after the period)."""
    from mc_agg.rawio import TIME_COL
    tc = TIME_COL[stream]
    cond = f" WHERE {tc} >= {a} AND {tc} < {b}" if tc else ""
    return f"(SELECT * FROM {_src(files(cfg.root, stream, a, b))}{cond})"


def _agg(cfg, table: str, col: str, a: int, b: int) -> str:
    """Rows of a derived table with `col` in [a, b) (see _raw)."""
    return f"(SELECT * FROM {_src(query._files(cfg.root, table, a, b))} WHERE {col} >= {a} AND {col} < {b})"



def cluster_ci(sums, counts, rng, reps=1000):
    """95% interval of sum(sums) / sum(counts) when whole clusters (senders, nodes, blocks) are resampled."""
    import numpy as np
    if not counts:
        return None, None
    s = np.asarray(sums, dtype=float)
    n = np.asarray(counts, dtype=float)
    boot = np.empty(reps)
    for c in range(0, reps, 50):  # blocks of 50 replicates keep the index matrix small for many clusters
        idx = rng.integers(0, len(n), size=(min(50, reps - c), len(n)))
        boot[c:c + len(idx)] = s[idx].sum(axis=1) / n[idx].sum(axis=1)
    return float(np.quantile(boot, 0.025)), float(np.quantile(boot, 0.975))


def rounds_analysis(con, cfg, start, end, min_up):
    rf = query._files(cfg.root, "rounds", start, end)
    src = _src(rf)
    w = f"sent_ns >= {start} AND sent_ns < {end} AND up_s >= {min_up}"
    out = {}
    # sampled transactions by class at their first probe round (age 1 s)
    out["first_round_classes"] = dict(con.sql(
        f"SELECT class_t, count(*) FROM {src} WHERE {w} AND age_idx = 0 GROUP BY 1").fetchall())
    out["n_sampled_tx"] = con.sql(f"SELECT count(DISTINCT hash) FROM {src} WHERE {w}").fetchone()[0]
    out["n_rounds"] = con.sql(f"SELECT count(*) FROM {src} WHERE {w}").fetchone()[0]
    out["n_rounds_counted"] = con.sql(
        f"SELECT count(*) FROM {src} WHERE {w} AND n_ans > 0 AND class_t NOT IN ('included', 'unknown')").fetchone()[0]
    out["answers_counted"] = con.sql(f"SELECT sum(n_ans) FROM {src} WHERE {w}").fetchone()[0]
    out["mean_answering_peers_E"] = con.sql(
        f"SELECT avg(n_ans) FROM {src} WHERE {w} AND class_t = 'E' AND n_ans > 0").fetchone()[0]
    # per-transaction coverage distribution, class E, per age
    dist = {}
    for age_idx, age in enumerate(cfg.ages):
        r = con.sql(f"""SELECT count(*), avg((cov >= 0.999999)::int), avg((cov >= 0.9)::int), avg((cov < 0.5)::int),
                               quantile_cont(cov, 0.1), quantile_cont(cov, 0.5)
                        FROM {src} WHERE {w} AND class_t = 'E' AND age_idx = {age_idx} AND n_ans > 0""").fetchone()
        dist[str(age)] = dict(zip(["n", "share_full", "share_ge90", "share_lt50", "p10", "p50"], r))
    out["pertx_E"] = dist
    ecdf = {}
    for age in (0, 1, HEAD_AGE):
        k = cfg.ages.index(age)
        ecdf[str(age)] = [x[0] for x in con.sql(f"""SELECT cov FROM {src} WHERE {w} AND class_t = 'E'
                                                    AND age_idx = {k} AND n_ans > 0 ORDER BY cov""").fetchall()]
    out["ecdf_E"] = ecdf
    # actual send age of each probe round: the dispatcher runs once per second, so a round of nominal age a
    # is sent between a and a + 1 s after first sight
    out["send_age"] = {str(cfg.ages[k]): dict(zip(["n", "mean", "p05", "p95"], r)) for k, *r in con.sql(f"""
        SELECT age_idx, count(*), avg((sent_ns - first_seen_ns) / 1e9), quantile_cont((sent_ns - first_seen_ns) / 1e9, 0.05),
               quantile_cont((sent_ns - first_seen_ns) / 1e9, 0.95)
        FROM {src} WHERE {w} AND n_ans > 0 AND class_t NOT IN ('included', 'unknown') GROUP BY 1 ORDER BY 1""").fetchall()}
    # the first seconds: class-E coverage of the first rounds binned by actual send age (0.25 s bins)
    out["first_seconds_E"] = [dict(zip(["bin_s", "n", "mean", "sd"], r)) for r in con.sql(f"""
        SELECT floor((sent_ns - first_seen_ns) / 2.5e8) * 0.25, count(*), avg(cov), stddev_samp(cov)
        FROM {src} WHERE {w} AND class_t = 'E' AND n_ans > 0 AND (sent_ns - first_seen_ns) < {FIRST_S * NS}
        GROUP BY 1 ORDER BY 1""").fetchall()]
    # the same in 100 ms steps, for the figure
    out["first_seconds_E_fine"] = [dict(zip(["bin_s", "n", "mean", "sd"], r)) for r in con.sql(f"""
        SELECT round(floor((sent_ns - first_seen_ns) / 1e8) * 0.1, 1), count(*), avg(cov), stddev_samp(cov)
        FROM {src} WHERE {w} AND class_t = 'E' AND n_ans > 0 AND (sent_ns - first_seen_ns) < {FIRST_S * NS}
        GROUP BY 1 ORDER BY 1""").fetchall()]
    # the first seconds per client: class-E coverage among that client's peers, rounds binned by send age
    fs_client = {}
    for c in CLIENTS:
        fs_client[c] = [dict(zip(["bin_s", "n", "mean"], x)) for x in con.sql(f"""
            SELECT floor((sent_ns - first_seen_ns) / 2.5e8) * 0.25, count(*), avg(n_held_{c}::DOUBLE / n_ans_{c})
            FROM {src} WHERE {w} AND class_t = 'E' AND n_ans_{c} > 0 AND (sent_ns - first_seen_ns) < {FIRST_S * NS}
            GROUP BY 1 ORDER BY 1""").fetchall()]
    out["first_seconds_E_client"] = fs_client
    # fixed cohort: class-E transactions with a counted round at each of the ages 0, 1, 2, 5 s, so that the curve
    # is not shaped by transactions leaving the sample through inclusion (survivorship across ages)
    ks = [cfg.ages.index(a) for a in (0, 1, 2, 5)]
    out["cohort_E"] = [dict(zip(["age_s", "n", "mean"], r)) for r in con.sql(f"""
        WITH c AS (SELECT hash FROM {src} WHERE {w} AND class_t = 'E' AND n_ans > 0 AND age_idx IN ({",".join(map(str, ks))})
                   GROUP BY 1 HAVING count(DISTINCT age_idx) = {len(ks)})
        SELECT age_target_s, count(*), avg(cov) FROM {src} JOIN c USING (hash)
        WHERE {w} AND age_idx IN ({",".join(map(str, ks))}) GROUP BY 1 ORDER BY 1""").fetchall()]
    # nonce depth (position in the sender's chain at first sight), class E at HEAD_AGE, overall and per client:
    # Geth evicts senders above 16 pending transactions first when its pool is full (legacypool truncatePending,
    # AccountSlots 16); reth also guarantees 16 slots per sender; Nethermind has no per-sender limit
    tf = _raw(cfg, "tx", start - 600 * NS, end)
    per_client = ", ".join(f"avg(r.n_held_{c}::DOUBLE / r.n_ans_{c}) FILTER (WHERE r.n_ans_{c} > 0) AS {c}" for c in CLIENTS)
    out["by_depth_Eh"] = [dict(zip(["bin", "n", "mean"] + CLIENTS, r)) for r in con.sql(f"""
        SELECT CASE WHEN (t.nonce::BIGINT - t.acct_nonce::BIGINT) <= 0 THEN 'a: 0' WHEN (t.nonce::BIGINT - t.acct_nonce::BIGINT) < 4 THEN 'b: 1-3'
                    WHEN (t.nonce::BIGINT - t.acct_nonce::BIGINT) < 16 THEN 'c: 4-15' WHEN (t.nonce::BIGINT - t.acct_nonce::BIGINT) < 64 THEN 'd: 16-63'
                    ELSE 'e: >= 64' END, count(*), avg(r.cov), {per_client}
        FROM {src} r JOIN {tf} t ON t.hash = r.hash AND t.first_seen_ns = r.first_seen_ns
        WHERE r.sent_ns >= {start} AND r.sent_ns < {end} AND r.up_s >= {min_up} AND r.class_t = 'E'
          AND r.age_idx = {cfg.ages.index(HEAD_AGE)} AND r.n_ans > 0 AND t.acct_nonce IS NOT NULL
        GROUP BY 1 ORDER BY 1""").fetchall()]
    # 95% interval of the all-clients column from resampling senders within each bin
    import numpy as np
    rng = np.random.default_rng(1)
    groups = defaultdict(list)
    for b, sm, n in con.sql(f"""
        SELECT CASE WHEN d <= 0 THEN 'a: 0' WHEN d < 4 THEN 'b: 1-3' WHEN d < 16 THEN 'c: 4-15' WHEN d < 64 THEN 'd: 16-63'
                    ELSE 'e: >= 64' END, sum(cov), count(*)
        FROM (SELECT r.cov, t."from" sender, t.nonce::BIGINT - t.acct_nonce::BIGINT d FROM {src} r JOIN {tf} t ON t.hash = r.hash AND t.first_seen_ns = r.first_seen_ns
              WHERE r.sent_ns >= {start} AND r.sent_ns < {end} AND r.up_s >= {min_up} AND r.class_t = 'E'
                AND r.age_idx = {cfg.ages.index(HEAD_AGE)} AND r.n_ans > 0 AND t.acct_nonce IS NOT NULL)
        GROUP BY 1, sender ORDER BY 1, sender""").fetchall():
        groups[b].append((sm, n))
    for row in out["by_depth_Eh"]:
        g = groups.get(row["bin"], [])
        row["lo"], row["hi"] = cluster_ci([x[0] for x in g], [x[1] for x in g], rng)
        row["senders"] = len(g)
    # class E coverage at HEAD_AGE by priority fee and by fee-cap headroom over the next base fee
    kh = cfg.ages.index(HEAD_AGE)
    out["by_tip_Eh"] = [dict(zip(["bin", "n", "mean"], r)) for r in con.sql(f"""
        SELECT CASE WHEN tip_cap < 1e7 THEN 'a: < 0.01' WHEN tip_cap < 1e8 THEN 'b: 0.01-0.1'
                    WHEN tip_cap < 1e9 THEN 'c: 0.1-1' WHEN tip_cap < 1e10 THEN 'd: 1-10' ELSE 'e: >= 10' END,
               count(*), avg(cov)
        FROM {src} WHERE {w} AND class_t = 'E' AND age_idx = {kh} AND n_ans > 0 GROUP BY 1 ORDER BY 1""").fetchall()]
    # our own node's pool at the 1 s round for class-E transactions, by nonce depth (reth guarantees 16 slots per
    # sender): validates the classifier where the slot limit does not apply and shows the limit on our own node
    k1 = cfg.ages.index(1)
    out["reth_by_depth_E1"] = [dict(zip(["deep", "reth_subpool", "n"], r)) for r in con.sql(f"""
        SELECT (t.nonce::BIGINT - t.acct_nonce::BIGINT) >= 16, r.reth_subpool, count(*)
        FROM {src} r JOIN {tf} t ON t.hash = r.hash AND t.first_seen_ns = r.first_seen_ns
        WHERE r.sent_ns >= {start} AND r.sent_ns < {end} AND r.up_s >= {min_up} AND r.class_t = 'E'
          AND r.age_idx = {k1} AND t.acct_nonce IS NOT NULL GROUP BY 1, 2 ORDER BY 1, 2""").fetchall()]
    out["by_tip_Eh_shallow"] = [dict(zip(["bin", "n", "mean"], r)) for r in con.sql(f"""
        SELECT CASE WHEN r.tip_cap < 1e7 THEN 'a: < 0.01' WHEN r.tip_cap < 1e8 THEN 'b: 0.01-0.1'
                    WHEN r.tip_cap < 1e9 THEN 'c: 0.1-1' WHEN r.tip_cap < 1e10 THEN 'd: 1-10' ELSE 'e: >= 10' END,
               count(*), avg(r.cov)
        FROM {src} r JOIN {tf} t ON t.hash = r.hash AND t.first_seen_ns = r.first_seen_ns
        WHERE r.sent_ns >= {start} AND r.sent_ns < {end} AND r.up_s >= {min_up} AND r.class_t = 'E'
          AND r.age_idx = {kh} AND r.n_ans > 0 AND t.acct_nonce IS NOT NULL
          AND t.nonce::BIGINT - t.acct_nonce::BIGINT < 16 GROUP BY 1 ORDER BY 1""").fetchall()]
    out["by_headroom_Eh"] = [dict(zip(["bin", "n", "mean"], r)) for r in con.sql(f"""
        SELECT CASE WHEN fee_cap < 1.1 * next_base_fee THEN 'a: < 1.1' WHEN fee_cap < 1.5 * next_base_fee THEN 'b: 1.1-1.5'
                    WHEN fee_cap < 2 * next_base_fee THEN 'c: 1.5-2' WHEN fee_cap < 5 * next_base_fee THEN 'd: 2-5'
                    ELSE 'e: >= 5' END, count(*), avg(cov)
        FROM {src} WHERE {w} AND class_t = 'E' AND age_idx = {kh} AND n_ans > 0 GROUP BY 1 ORDER BY 1""").fetchall()]
    out["by_type_Eh"] = [dict(zip(["type", "n", "mean"], r)) for r in con.sql(f"""
        SELECT tx_type, count(*), avg(cov) FROM {src} WHERE {w} AND class_t = 'E' AND age_idx = {kh} AND n_ans > 0
        GROUP BY 1 ORDER BY 1""").fetchall()]
    # transactions that change class between rounds (class is evaluated at probe time)
    # first and last class per transaction; arg_min_null/arg_max_null instead of a list per hash, which DuckDB cannot spill
    out["class_changes"] = dict(con.sql(f"""
        WITH t AS (SELECT hash, arg_min_null(class_t, age_idx) c0, arg_max_null(class_t, age_idx) c1 FROM {src} WHERE {w} GROUP BY 1)
        SELECT c0 || '->' || c1, count(*) FROM t WHERE c0 <> c1 GROUP BY 1
        ORDER BY 2 DESC LIMIT 12""").fetchall())
    return out


def peer_analysis(con, cfg, start, end, min_up, age=HEAD_AGE, min_answers=50):
    """Per-peer hold rate of class-E transactions at one probe age, with the same answer filters as the
    aggregator (five clients, not our node, head lag at most max_peer_lag_blocks)."""
    k = cfg.ages.index(age)
    rf = _agg(cfg, "rounds", "sent_ns", start, end)
    pf = _raw(cfg, "probe", start, end + 60 * NS)
    sf = _raw(cfg, "session", start - 7 * 86400 * NS, end)
    lag = int(cfg.agg["max_peer_lag_blocks"])
    rows = con.sql(f"""
        WITH r AS (SELECT hash, head_block, sent_ns r_sent FROM {rf} WHERE sent_ns >= {start} AND sent_ns < {end}
                     AND up_s >= {min_up} AND class_t = 'E' AND age_idx = {k}),
             s AS (SELECT peer, any_value(client_name) client, bool_or(is_self) self FROM {sf} GROUP BY 1)
        SELECT p.peer, s.client, count(*) n, avg((p.result = 'held')::int) rate
        FROM {pf} p JOIN r ON r.hash = p.hash AND abs(p.sent_ns - r.r_sent) < {10 * NS} JOIN s USING (peer)
        WHERE p.age_target_s = {float(age)} AND p.result IN ('held', 'not_held') AND NOT s.self
          AND s.client IN ({",".join(f"'{c}'" for c in CLIENTS)})
          AND (p.peer_head = 0 OR r.head_block <= p.peer_head + {lag})
        GROUP BY 1, 2 HAVING count(*) >= {min_answers}""").fetchall()
    per = defaultdict(list)
    for peer, client, n, rate in rows:
        per[client].append(rate)
    # how much of the shortfall the near-empty nodes explain: coverage of the same rounds without peers whose
    # hold rate over the period is below 0.5
    low = [p for p, _, _, rate in rows if rate < 0.5]
    lowl = ",".join(f"'{p}'" for p in low) or "''"
    without = con.sql(f"""
        WITH r AS (SELECT hash, head_block, sent_ns r_sent FROM {rf} WHERE sent_ns >= {start} AND sent_ns < {end}
                     AND up_s >= {min_up} AND class_t = 'E' AND age_idx = {k}),
             s AS (SELECT peer, any_value(client_name) client, bool_or(is_self) self FROM {sf} GROUP BY 1),
             a AS (SELECT p.hash, p.peer, (p.result = 'held')::int h FROM {pf} p JOIN r ON r.hash = p.hash AND abs(p.sent_ns - r.r_sent) < {10 * NS} JOIN s USING (peer)
                   WHERE p.age_target_s = {float(age)} AND p.result IN ('held', 'not_held') AND NOT s.self
                     AND s.client IN ({",".join(f"'{c}'" for c in CLIENTS)})
                     AND (p.peer_head = 0 OR r.head_block <= p.peer_head + {lag}))
        SELECT avg(c_all), avg(c_wo), count(*) FROM (
            SELECT hash, avg(h) c_all, avg(h) FILTER (WHERE peer NOT IN ({lowl})) c_wo FROM a GROUP BY 1)""").fetchone()
    # decomposition of the shortfall: per-transaction coverage with and without the near-empty nodes, split by
    # nonce depth below / at least 16 (per-sender slot limit of Geth and reth)
    tf = _raw(cfg, "tx", start - 600 * NS, end)
    decomp = [dict(zip(["deep", "n_tx", "cov_all", "cov_without_low"], x)) for x in con.sql(f"""
        WITH r AS (SELECT hash, head_block, sent_ns r_sent FROM {rf} WHERE sent_ns >= {start} AND sent_ns < {end}
                     AND up_s >= {min_up} AND class_t = 'E' AND age_idx = {k}),
             s AS (SELECT peer, any_value(client_name) client, bool_or(is_self) self FROM {sf} GROUP BY 1),
             d AS (SELECT DISTINCT ON (hash) hash, (nonce::BIGINT - acct_nonce::BIGINT) >= 16 deep FROM {tf}
                   WHERE acct_nonce IS NOT NULL ORDER BY hash, first_seen_ns),
             a AS (SELECT p.hash, p.peer, (p.result = 'held')::int h FROM {pf} p JOIN r ON r.hash = p.hash AND abs(p.sent_ns - r.r_sent) < {10 * NS} JOIN s USING (peer)
                   WHERE p.age_target_s = {float(age)} AND p.result IN ('held', 'not_held') AND NOT s.self
                     AND s.client IN ({",".join(f"'{c}'" for c in CLIENTS)})
                     AND (p.peer_head = 0 OR r.head_block <= p.peer_head + {lag})),
             t AS (SELECT hash, avg(h) c_all, avg(h) FILTER (WHERE peer NOT IN ({lowl})) c_wo FROM a GROUP BY 1)
        SELECT d.deep, count(*), avg(c_all), avg(c_wo) FROM t JOIN d USING (hash) GROUP BY 1 ORDER BY 1""").fetchall()]
    summ = {}
    for c in CLIENTS:
        v = sorted(per.get(c, []))
        if v:
            summ[c] = {"n_peers": len(v), "p10": v[int(0.1 * (len(v) - 1))], "median": v[len(v) // 2],
                       "p90": v[int(0.9 * (len(v) - 1))], "min": v[0], "share_ge_0_99": sum(x >= 0.99 for x in v) / len(v)}
    allv = sorted(r for _, _, _, r in rows)
    return {"age_s": age, "min_answers": min_answers, "per_client": summ, "rates": {c: sorted(v) for c, v in per.items()},
            "n_low_peers": len(low), "low_peers": [{"client": c, "n": n, "rate": rt}  # no node IDs (ethics section)
                                                   for p, c, n, rt in rows if rt < 0.5],
            "cov_all": without[0], "cov_without_low": without[1], "n_tx": without[2], "decomposition": decomp,
            "n_peers": len(allv), "share_ge_0_99": sum(x >= 0.99 for x in allv) / len(allv) if allv else None,
            "share_lt_0_9": sum(x < 0.9 for x in allv) / len(allv) if allv else None}


def paper_class(cls: str, conflict: str, depth: str) -> str:
    """SQL for the class of the paper (Section III-A) from what the aggregator stores per transaction: its class (B, R,
    N, F, U, E; R for a used nonce or a version that outbids it by 10 %), whether a competing version reached us or was
    included, and the depth below the sender's next nonce at first sight. Class R takes every transaction with a
    competing version, whatever its price; class E splits into C (no predecessor) and E (at least one). With these
    inputs, class C equals the aggregator's clean transactions minus the fast-inclusion rule, which the callers apply
    to every class."""
    return f"""CASE WHEN {cls} = 'B' THEN 'B' WHEN {cls} = 'R' OR {conflict} THEN 'R'
                    WHEN {cls} = 'E' AND {depth} = 0 THEN 'C' WHEN {cls} = 'E' AND {depth} >= 1 THEN 'E'
                    WHEN {cls} IN ('N', 'F', 'U') THEN {cls} END"""


def reach_fixed(con, cfg, a, b):
    """agg/reach with the class of class_check.py for transactions that the observer took for class N: the observer forgets
    a sender's transactions after 10 minutes, so its class N can rest on predecessors it knew earlier. Class U loses the
    transactions that the observer put there because of a tip cap of zero (rule removed on 2026-11-25). Other classes
    stay as the observer determined them, as a gap of milliseconds within a burst of one sender is no gap."""
    k = paper_dir(cfg) / "class_first.parquet"
    con.sql(f"""CREATE TEMP TABLE IF NOT EXISTS reach_fix AS SELECT r.* REPLACE (
                    CASE WHEN k.cls IS NOT NULL AND ((r.class_sel = 'N' AND k.pred) OR (r.class_sel = 'U' AND k.zt)) THEN k.cls
                         ELSE r.class_sel END AS class_sel)
                FROM {_agg(cfg, "reach", "first_seen_ns", a, b)} r LEFT JOIN read_parquet('{k}') k
                ON k.hash = r.hash AND k.first_seen_ns = r.first_seen_ns""")
    return "reach_fix"


def rounds_fixed(con, cfg, a, b):
    """agg/rounds with the class of class_check.py where it exists (transactions with a predecessor, and class U with a
    tip cap of zero, see reach_fixed)."""
    k = paper_dir(cfg) / "class_rounds.parquet"
    con.sql(f"""CREATE TEMP TABLE IF NOT EXISTS rounds_fix AS SELECT r.* REPLACE (
                    CASE WHEN k.cls IS NOT NULL AND (k.pred OR r.class_t = 'U') THEN k.cls ELSE r.class_t END AS class_t)
                FROM {_agg(cfg, "rounds", "sent_ns", a, b)} r LEFT JOIN read_parquet('{k}') k
                ON k.hash = r.hash AND k.first_seen_ns = r.first_seen_ns AND k.age_target_s = r.age_target_s::DOUBLE""")
    return "rounds_fix"


def zt_clean(con, cfg, a, b):
    """Temp table: first sights that count as class C since the rule "tip cap of zero is class U" was removed (2026-11-25)
    but that the aggregator's flags of class C (clean, clean_sel) do not contain, as agg/ still follows the old rule."""
    k = paper_dir(cfg) / "class_first.parquet"
    con.sql(f"""CREATE TEMP TABLE IF NOT EXISTS zt_clean AS SELECT r.hash, r.first_seen_ns
                FROM {_agg(cfg, "reach", "first_seen_ns", a, b)} r JOIN read_parquet('{k}') k
                ON k.hash = r.hash AND k.first_seen_ns = r.first_seen_ns
                WHERE r.class_sel = 'U' AND k.zt AND k.cls = 'E' AND r.depth = 0 AND NOT coalesce(r.has_conflict, false)
                  AND (r.incl_lead_s IS NULL OR r.incl_lead_s > {FAST_INCLUSION_S})""")
    return "zt_clean"


def propagation(con, cfg, q, start, end):
    """Propagation times of class C as in query.timing (b), with the transactions of zt_clean."""
    zc = zt_clean(con, cfg, start - 600 * NS, end)
    out = {}
    w = f"""first_seen_ns >= {start} AND first_seen_ns < {end} AND up_s >= {q.min_up} AND n_spread >= 10
            AND ((class_sel = 'E' AND clean_sel) OR (hash, first_seen_ns) IN (SELECT hash, first_seen_ns FROM {zc}))"""
    for s, col in (("0.5", "t50_ms"), ("0.9", "t90_ms"), ("0.99", "t99_ms")):
        cnt = ", ".join(f"count({col}) FILTER (WHERE {col} <= {g})" for g in q.PROPAGATION_GRID_MS)
        n, nr, med, p10, p90, *c = con.sql(f"""SELECT count(*), count({col}), median({col}), quantile_cont({col}, 0.1),
            quantile_cont({col}, 0.9), {cnt} FROM {_src(query._files(cfg.root, "m2tx", start, end))} WHERE {w}""").fetchone()
        out[s] = {"n_tx": n, "reached": nr / n if n else None, "median_ms": med, "p10_ms": p10, "p90_ms": p90,
                  "points": [{"t_ms": g, "share": (x / n if n else None)} for g, x in zip(q.PROPAGATION_GRID_MS, c)]}
    return out


def first_only(con, cfg, start, alias="r"):
    """SQL condition: the row is the first sighting of its hash in all recorded data. agg/reach looks back only 24 hours
    for an earlier sighting, so a long-pending transaction announced again after more than a day passed as new, with a
    misleading age and class (classes N, R and F above all)."""
    con.sql(f"""CREATE TEMP TABLE IF NOT EXISTS first_ever AS SELECT hash, min(first_seen_ns) m
                FROM {_raw(cfg, "tx", start - 14 * 86400 * NS, start + 60 * 86400 * NS)} GROUP BY 1""")
    return f"({alias}.hash, {alias}.first_seen_ns) IN (SELECT hash, m FROM first_ever)"


def fresh_keep(con, cfg, start, end, min_up, bad=()):
    """Temp table fs_keep: the agg/reach rows of first_sight_classes and forwarding_curves (first sight, no re-sighting,
    no inclusion within FAST_INCLUSION_S, hour not left out) with the class of the paper; rows without a class are
    dropped."""
    rf = reach_fixed(con, cfg, start - 600 * NS, end)
    pc = paper_class("r.class_sel", "coalesce(r.has_conflict, false)", "r.depth")
    keep = (f"r.first_seen_ns >= {start} AND r.first_seen_ns < {end} AND r.up_s >= {min_up} AND NOT r.resighted AND {first_only(con, cfg, start)} "
            f"AND (r.incl_lead_s IS NULL OR r.incl_lead_s > {FAST_INCLUSION_S}) AND {hour_ok('r.first_seen_ns', bad)}")
    con.sql(f"""CREATE TEMP TABLE IF NOT EXISTS fs_keep AS SELECT * FROM (SELECT r.hash, r.first_seen_ns, r.depth, {pc} pc
                FROM {rf} r WHERE {keep}) WHERE pc IS NOT NULL""")
    return "fs_keep"


def m2_daywise(con, cfg, start, end, min_up, select):
    """`select` (first column the group, then count(*) and sums) over agg/m2tx m joined with fs_keep r, one UTC day of
    first sight at a time, with the columns added up over the days. The join of the whole period exceeded DuckDB's
    memory limit. The result is the same, as both tables are joined on first_seen_ns."""
    acc = {}
    for c0 in range(start, end, 86400 * NS):
        c1 = min(c0 + 86400 * NS, end)
        for k, *v in con.sql(f"""SELECT {select} FROM {_agg(cfg, "m2tx", "first_seen_ns", c0, c1)} m
                JOIN (SELECT * FROM fs_keep WHERE first_seen_ns >= {c0} AND first_seen_ns < {c1}) r
                  ON r.hash = m.hash AND r.first_seen_ns = m.first_seen_ns
                WHERE m.up_s >= {min_up} GROUP BY 1""").fetchall():
            a = acc.setdefault(k, [0] * len(v))
            acc[k] = [x + (y or 0) for x, y in zip(a, v)]
    return [(k, *v) for k, v in acc.items()]


def first_sight_classes(con, cfg, start, end, min_up, bad=()):
    """Per class of the paper at first sight (agg/reach), without re-sightings and without transactions that a block
    included within FAST_INCLUSION_S after our first sight: the fresh transactions, and the share of each client's M2
    peers that announced or sent the transaction to us within 10 s (agg/m2tx; Table of forwarding). Class E is split
    at 16 predecessors, the per-sender limit of Geth, reth and Erigon."""
    fk = fresh_keep(con, cfg, start, end, min_up, bad)
    out = {"fresh": dict(con.sql(f"SELECT pc, count(*) FROM {fk} GROUP BY 1").fetchall())}
    cl = cfg.clients
    sums = ", ".join(f"sum(m.n_elig_{c}), sum(m.n_rcv_10_{c})" for c in cl)
    rows = m2_daywise(con, cfg, start, end, min_up, f"""CASE WHEN pc = 'E' AND r.depth >= 16 THEN 'EDeep' WHEN pc = 'E' THEN 'EPending' ELSE pc END cat,
               count(*), sum(m.n_elig), sum(m.n_rcv_10), {sums}""")
    out["forwarding"] = []
    for cat, n, el, rc, *per in rows:
        d = {"category": cat, "n_tx": n, "all": rc / el if el else None}
        for i, c in enumerate(cl):
            d[c] = per[2 * i + 1] / per[2 * i] if per[2 * i] else None
        out["forwarding"].append(d)
    return out


def unexpected_forwarding(con, cfg, start, end, min_up, bad=()):
    """Forwarding within 10 s (M2, cohort of first_sight_classes) of class N and U transactions by whether they stayed in
    their class. Class N: when the last predecessor (account nonce to nonce - 1) first reached us; 'open' means after the
    10 s, so the gap stayed open at nodes that do not learn predecessors before us. Class U: whether the base fee of the
    next block reached the fee cap within the 10 s (block headers from our node); 'open' means it did not."""
    import urllib.request
    rf = reach_fixed(con, cfg, start - 600 * NS, end)
    mf = _agg(cfg, "m2tx", "first_seen_ns", start, end)
    tx = _raw(cfg, "tx", start - 6 * 3600 * NS, end + 3600 * NS)
    pc = paper_class("r.class_sel", "coalesce(r.has_conflict, false)", "r.depth")
    keep = (f"r.first_seen_ns >= {start} AND r.first_seen_ns < {end} AND r.up_s >= {min_up} AND NOT r.resighted AND {first_only(con, cfg, start)} "
            f"AND (r.incl_lead_s IS NULL OR r.incl_lead_s > {FAST_INCLUSION_S}) AND {hour_ok('r.first_seen_ns', bad)}")
    cl = cfg.clients
    cols = ", ".join(f"m.n_elig_{c}, m.n_rcv_10_{c}" for c in cl)
    con.sql(f"""CREATE OR REPLACE TEMP TABLE uf AS SELECT r.pc, m.hash, m.first_seen_ns, {cols}
        FROM {mf} m JOIN (SELECT r.hash, r.first_seen_ns, r.depth, {pc} pc FROM {rf} r WHERE {keep}) r ON r.hash = m.hash AND r.first_seen_ns = m.first_seen_ns
        WHERE m.up_s >= {min_up} AND r.pc IN ('N', 'U')""")
    con.sql(f"""CREATE OR REPLACE TEMP TABLE uft AS SELECT hash, any_value("from") f, any_value(nonce)::BIGINT nonce,
        any_value(acct_nonce)::BIGINT an, any_value(fee_cap)::HUGEINT fee_cap FROM {tx} WHERE hash IN (SELECT hash FROM uf) GROUP BY 1""")
    con.sql(f"""CREATE OR REPLACE TEMP TABLE ufp AS SELECT "from" f, nonce::BIGINT nonce, min(first_seen_ns) fs FROM {tx}
        WHERE "from" IN (SELECT f FROM uft) GROUP BY 1, 2""")
    con.sql("""CREATE OR REPLACE TEMP TABLE ufg AS SELECT t.hash, t.nonce - t.an need, count(p.nonce) have, max(p.fs) last_fs
        FROM uft t LEFT JOIN ufp p ON p.f = t.f AND p.nonce >= t.an AND p.nonce < t.nonce GROUP BY 1, 2""")
    share = ", ".join(f"sum(n_rcv_10_{c}) / nullif(sum(n_elig_{c}), 0)" for c in cl)
    out = {"N": {}, "U": {}}
    for b, n, *v in con.sql(f"""SELECT CASE WHEN g.have < g.need THEN 'unseen' WHEN g.last_fs < u.first_seen_ns THEN 'before'
            WHEN g.last_fs <= u.first_seen_ns + {10 * NS} THEN 'within' ELSE 'open' END, count(*), {share}
            FROM uf u JOIN ufg g USING (hash) WHERE u.pc = 'N' GROUP BY 1""").fetchall():
        out["N"][b] = {"n_tx": n, **dict(zip(cl, v))}
    blocks = query._files(cfg.root, "blocks", start - 60 * NS, end + 60 * NS)
    lo, hi = con.sql(f"SELECT min(number), max(number) FROM {_src(blocks)}").fetchone()
    heads = []
    for a in range(lo - 2, hi + 3, 200):
        body = [{"jsonrpc": "2.0", "id": i, "method": "eth_getBlockByNumber", "params": [hex(i), False]}
                for i in range(a, min(a + 200, hi + 3))]
        req = urllib.request.Request(cfg.raw["reth"]["rpc_url"], json.dumps(body).encode(), {"content-type": "application/json"})
        for x in json.load(urllib.request.urlopen(req, timeout=120)):
            if x.get("result"):
                h = x["result"]
                heads.append((int(h["number"], 16), int(h["timestamp"], 16), int(h["baseFeePerGas"], 16)))
    con.sql("CREATE OR REPLACE TEMP TABLE ufb (number BIGINT, ts BIGINT, bf HUGEINT)")
    con.executemany("INSERT INTO ufb VALUES (?, ?, ?)", heads)
    con.sql(f"""CREATE OR REPLACE TEMP TABLE ufm AS SELECT u.hash, min(n.bf) minbf FROM uf u
        JOIN ufb b ON b.ts * {NS} > u.first_seen_ns AND b.ts * {NS} <= u.first_seen_ns + {10 * NS}
        JOIN ufb n ON n.number = b.number + 1 WHERE u.pc = 'U' GROUP BY 1""")
    for b, n, *v in con.sql(f"""SELECT CASE WHEN coalesce(m.minbf <= t.fee_cap, false) THEN 'pending' ELSE 'open' END, count(*), {share}
            FROM uf u JOIN uft t USING (hash) LEFT JOIN ufm m USING (hash) WHERE u.pc = 'U' GROUP BY 1""").fetchall():
        out["U"][b] = {"n_tx": n, **dict(zip(cl, v))}
    return out


def forwarding_curves(con, cfg, start, end, min_up, bad=()):
    """M2: per class of the paper, the share of each client's M2 peers that announced or sent a transaction to us up to
    each time of m2_grid_s, with the selection of first_sight_classes (figure of the forwarding times)."""
    fresh_keep(con, cfg, start, end, min_up, bad)
    grid = [float(g) for g in cfg.agg["m2_grid_s"]]
    cl = cfg.clients
    key = [f"{g:g}".replace(".", "p") for g in grid]
    rcv = ", ".join(f"sum(m.n_rcv_{k}_{c})" for k in key for c in cl)
    rows = m2_daywise(con, cfg, start, end, min_up, f"""pc, count(*), {", ".join(f"sum(m.n_elig_{c})" for c in cl)}, {rcv}""")
    out = {"grid": grid}
    for cat, n, *v in rows:
        el, rc = v[:len(cl)], v[len(cl):]
        out[cat] = {c: [rc[i * len(cl) + j] / el[j] if el[j] else None for i in range(len(grid))] for j, c in enumerate(cl)}
        out[cat]["nodes"] = {c: el[j] / n for j, c in enumerate(cl)}
    return out


def low_nodes(con, cfg, r):
    """Class C per node at HEAD_AGE (M1), only aggregates: how the misses concentrate on few nodes with at least 50
    responses, whether these nodes miss steadily or in phases (five-minute intervals in which a node missed at least
    half of the transactions), their response times, and the share of Besu and Erigon nodes."""
    answer_level(con, cfg, r["from"], r["to"], r["min_uptime_s"], bad=r["excluded_hours"], only_e=True)
    pc = paper_class("cls", "has_conflict", "depth")
    con.sql(f"""CREATE OR REPLACE TEMP TABLE cn AS SELECT hash, peer, client, h, rtt, sent_ns, peer_head FROM ansx
                WHERE NOT fast AND {pc} = 'C'""")
    con.sql("""CREATE OR REPLACE TEMP TABLE pn AS SELECT peer, count(*) n, sum(1 - h) m, avg(h) c, median(rtt) rtt
               FROM cn GROUP BY 1 HAVING count(*) >= 50""")
    con.sql("CREATE OR REPLACE TEMP TABLE lowp AS SELECT peer FROM pn WHERE c < 0.9")
    con.sql(f"CREATE OR REPLACE TEMP TABLE bk AS SELECT peer, sent_ns // {300 * NS} w, count(*) n, sum(1 - h) m FROM cn GROUP BY 1, 2")
    nodes, ge99, low, miss, miss_low = con.sql("""SELECT count(*), sum((c >= 0.99)::int), sum((c < 0.9)::int), sum(m),
                                                   sum(m) FILTER (WHERE c < 0.9) FROM pn""").fetchone()
    without = con.sql("""SELECT avg(b) FROM (SELECT hash, avg(h) FILTER (WHERE peer NOT IN (SELECT peer FROM lowp)) b
                         FROM cn GROUP BY 1)""").fetchone()[0]
    bad = "peer IN (SELECT peer FROM lowp)"
    in_bad, bad_low = con.sql(f"""SELECT sum(m) FILTER (WHERE m >= 0.5 * n) / sum(m), avg((m >= 0.5 * n)::int)
                                  FROM bk WHERE {bad}""").fetchone()
    bad_rest = con.sql(f"SELECT avg((m >= 0.5 * n)::int) FROM bk WHERE NOT ({bad})").fetchone()[0]
    rtt_low, rtt_rest = (con.sql(f"SELECT median(rtt) FROM pn WHERE {w}").fetchone()[0] for w in ("c < 0.9", "c >= 0.9"))
    resp_be, miss_be = con.sql("""SELECT avg((client IN ('besu', 'erigon'))::int),
                                  sum(1 - h) FILTER (WHERE client IN ('besu', 'erigon')) / sum(1 - h) FROM cn""").fetchone()
    known, unknown = con.sql("""SELECT avg(h) FILTER (WHERE peer_head > 0), avg(h) FILTER (WHERE peer_head = 0)
                                FROM cn WHERE client = 'erigon'""").fetchone()
    # the same for other thresholds of the share of held class C transactions per node
    by_thr = {}
    for thr in (0.5, 0.75, 0.9):
        con.sql(f"CREATE OR REPLACE TEMP TABLE lowt AS SELECT peer FROM pn WHERE c < {thr}")
        n_t, miss_t = con.sql(f"SELECT count(*), sum(m) FROM pn WHERE c < {thr}").fetchone()
        wo_t = con.sql("""SELECT avg(b) FROM (SELECT hash, avg(h) FILTER (WHERE peer NOT IN (SELECT peer FROM lowt)) b
                          FROM cn GROUP BY 1)""").fetchone()[0]
        inb_t = con.sql("""SELECT sum(m) FILTER (WHERE m >= 0.5 * n) / sum(m) FROM bk
                           WHERE peer IN (SELECT peer FROM lowt)""").fetchone()[0]
        by_thr[str(thr)] = {"low": n_t, "miss_share": (miss_t or 0) / miss, "cons_without": wo_t, "misses_in_bad": inb_t}
    return {"by_threshold": by_thr,
            "nodes": nodes, "ge99": ge99, "low": low, "miss_share": miss_low / miss, "cons_without": without,
            "misses_in_bad": in_bad, "bad_low": bad_low, "bad_rest": bad_rest, "rtt_low": rtt_low, "rtt_rest": rtt_rest,
            "resp_share_besu_erigon": resp_be, "miss_share_besu_erigon": miss_be, "erigon_head_known": known,
            "erigon_head_unknown": unknown}


SLOT0 = 1606824023  # start of slot 0 of the beacon chain (s)
THRESHOLDS = (0, 1, 2, 3)  # FairFIL Check 3: a validator rejects if more listed transactions than this are unknown to it


def threshold_blocks(con, cfg, start, end, min_up, bad=(), share=0.9):
    """FairFIL (arXiv:2607.22040, Algorithm 2, Check 3) lets a validator vote against a block if the block's list of
    censored transactions holds more transactions unknown to the validator than its threshold k; a majority of such votes
    rejects the block. Worst case: the list holds every fresh transaction of the set that was first seen in the slot (the
    count of slot_miss). The block is then rejected falsely if more than half of the informative nodes lack more than k of
    these transactions at HEAD_AGE.

    M1 asks only about a sample, so each slot gets a pseudo-block: as many sampled transactions of the set as fresh ones
    were first seen in the slot, those whose first sight is closest to the start of the slot. An informative node that
    answered at least `share` of them counts with the number it lacked among its answers. Lower bound without this
    assumption: the sampled transactions first seen in the slot itself (a node lacking more than k of them lacks more than
    k of the slot's transactions), over every node that answered any of them. Needs ansx of answer_level(only_e=True)."""
    import numpy as np
    kh = cfg.ages.index(HEAD_AGE)
    rf = reach_fixed(con, cfg, start - 600 * NS, end)
    pc = paper_class("r.class_sel", "coalesce(r.has_conflict, false)", "r.depth")
    keep = (f"r.first_seen_ns >= {start} AND r.first_seen_ns < {end} AND r.up_s >= {min_up} AND NOT r.resighted AND {first_only(con, cfg, start)} "
            f"AND (r.incl_lead_s IS NULL OR r.incl_lead_s > {FAST_INCLUSION_S}) AND {hour_ok('r.first_seen_ns', bad)}")
    sets = {"CE": "(pc = 'C' OR (pc = 'E' AND depth <= 15))", "Incl": "pc IN ('C', 'E')"}
    badset = set(bad)
    first, last = (start // NS - SLOT0) // 12, (end // NS - SLOT0 - 1) // 12
    slots = np.array([s for s in range(first, last + 1) if (SLOT0 + 12 * s) * NS // HOUR * HOUR not in badset], dtype=np.int64)
    t0 = (SLOT0 + 12 * slots) * NS
    blocks = {int(x[0]) for x in con.sql(f"""SELECT DISTINCT (slot_ns // {NS} - {SLOT0}) // 12
                                            FROM {_agg(cfg, "blocks", "slot_ns", start, end)}""").fetchall()}
    has_block = np.array([int(s) in blocks for s in slots])
    # fresh transactions per slot (all of them, agg/reach) for both sets, before the answer tables are freed
    K_of = {}
    for name, cond in sets.items():
        cnt = dict(con.sql(f"""SELECT s, count(*) FROM (SELECT (r.first_seen_ns // {NS} - {SLOT0}) // 12 s, r.depth, {pc} pc
                               FROM {rf} r WHERE {keep}) WHERE {cond} GROUP BY 1""").fetchall())
        K_of[name] = np.array([cnt.get(int(s), 0) for s in slots], dtype=np.int64)
    con.sql(f"""CREATE OR REPLACE TEMP TABLE tb AS SELECT hash, peer, h::TINYINT h, fs, (pc = 'C' OR depth <= 15) ce
                FROM (SELECT hash, peer, h, fs, depth, {paper_class("cls", "has_conflict", "depth")} pc FROM ansx
                      WHERE age_idx = {kh} AND NOT fast) WHERE pc IN ('C', 'E')""")
    for t in ("ansx", "ans", "rounds_fix", "txf", "incl", "incl_slot", "actw", "actp"):
        con.sql(f"DROP TABLE IF EXISTS {t}")
    con.sql("""CREATE OR REPLACE TEMP TABLE tbi AS SELECT hash, fs, ce, (row_number() OVER (ORDER BY fs, hash) - 1)::INTEGER i
               FROM (SELECT hash, min(fs) fs, bool_and(ce) ce FROM tb GROUP BY 1)""")
    tx_all = con.sql("SELECT fs, ce FROM tbi ORDER BY i").fetchnumpy()
    fs_all, ce_all = tx_all["fs"].astype(np.int64), np.asarray(tx_all["ce"], dtype=bool)
    rows = con.sql("""SELECT (dense_rank() OVER (ORDER BY t.peer) - 1)::INTEGER p, i.i, (1 - t.h)::TINYINT m
                      FROM tb t JOIN tbi i USING (hash) ORDER BY 1, 2""").fetchnumpy()
    p_all, ix_all, m_all = np.asarray(rows["p"], np.int32), np.asarray(rows["i"], np.int32), np.asarray(rows["m"], np.int8)
    del rows
    con.sql("DROP TABLE tb")
    con.sql("DROP TABLE tbi")
    con.sql("SET memory_limit='4GB'")  # the rest runs in numpy
    out = {}
    for name in ("Incl", "CE"):  # all of C and E first, then the subset, so that the full arrays can be freed
        K = K_of[name]
        if name == "CE":  # the subset with up to 15 predecessors, indexed anew in the order of first sight
            newi = (np.cumsum(ce_all) - 1).astype(np.int32)
            sel = ce_all[ix_all]
            p, m = p_all[sel], m_all[sel]
            del p_all, m_all
            ix = newi[ix_all[sel]]
            del ix_all, sel
            fs = fs_all[ce_all]
        else:
            p, ix, m, fs = p_all, ix_all, m_all, fs_all
        M = len(fs)
        mid = np.searchsorted(fs, t0)
        lo = np.clip(mid - K // 2, 0, None)
        hi = np.minimum(lo + K, M)
        lo = np.maximum(hi - K, 0)
        lo_r, hi_r = mid, np.searchsorted(fs, t0 + 12 * NS)
        need = np.ceil(share * K).astype(np.int64)
        n_eval = np.zeros(len(slots), np.int64)
        lb_den = np.zeros(len(slots), np.int64)
        bad_k = {k: np.zeros(len(slots), np.int64) for k in THRESHOLDS}
        lb_k = {k: np.zeros(len(slots), np.int64) for k in THRESHOLDS}
        cut = np.flatnonzero(np.diff(p)) + 1
        for a, b in zip(np.concatenate([[0], cut]), np.concatenate([cut, [len(p)]])):
            tx = ix[a:b]
            cm = np.concatenate([[0], np.cumsum(m[a:b], dtype=np.int64)])
            s0 = np.searchsorted(t0, fs[tx[0]] - 3600 * NS)
            s1 = np.searchsorted(t0, fs[tx[-1]] + 3600 * NS)
            x, y = np.searchsorted(tx, lo[s0:s1]), np.searchsorted(tx, hi[s0:s1])
            ev = (K[s0:s1] > 0) & (y - x >= need[s0:s1])
            mis = cm[y] - cm[x]
            n_eval[s0:s1] += ev
            for k in THRESHOLDS:
                bad_k[k][s0:s1] += ev & (mis > k)
            x, y = np.searchsorted(tx, lo_r[s0:s1]), np.searchsorted(tx, hi_r[s0:s1])
            mis = cm[y] - cm[x]
            lb_den[s0:s1] += y > x
            for k in THRESHOLDS:
                lb_k[k][s0:s1] += mis > k
        ok = n_eval > 0
        frac1 = np.where(ok, bad_k[1] / np.maximum(n_eval, 1), np.nan)
        d = {"slots": int(len(slots)), "blocks": int(has_block.sum()), "sampled_tx": M, "fresh_per_slot": float(K.mean()),
             "eval_nodes_median": float(np.median(n_eval[ok])), "slots_evaluated": int(ok.sum()),
             "share_lacking_gt1": {"median": float(np.nanmedian(frac1)), "p99": float(np.nanpercentile(frac1, 99)),
                                   "max": float(np.nanmax(frac1))}}
        for k in THRESHOLDS:
            rej = ok & (2 * bad_k[k] > n_eval)
            lb = (lb_den > 0) & (2 * lb_k[k] > lb_den)
            days = {}
            for s in slots[rej & has_block]:
                days[str((SLOT0 + 12 * int(s)) // 86400)] = days.get(str((SLOT0 + 12 * int(s)) // 86400), 0) + 1
            d[str(k)] = {"rejected_blocks": int((rej & has_block).sum()), "share_blocks": float((rej & has_block).sum() / has_block.sum()),
                         "rejected_slots": int(rej.sum()), "lower_bound_blocks": int((lb & has_block).sum()),
                         "lower_bound_share": float((lb & has_block).sum() / has_block.sum()), "per_day": days,
                         "hours": len({(SLOT0 + 12 * int(s)) // 3600 for s in slots[rej & has_block]})}
        out[name] = d
    return out


def slot_miss(con, cfg, start, end, min_up, classes, bad=()):
    """Transactions of classes C and E that an average eligible node lacks per 12-s slot at HEAD_AGE: the fresh
    transactions of each class first seen in the slot (all of them, agg/reach) times one minus the consistency of the
    class in that hour (M1)."""
    import numpy as np
    rf = reach_fixed(con, cfg, start - 600 * NS, end)
    pc = paper_class("r.class_sel", "coalesce(r.has_conflict, false)", "r.depth")
    keep = (f"r.first_seen_ns >= {start} AND r.first_seen_ns < {end} AND r.up_s >= {min_up} AND NOT r.resighted AND {first_only(con, cfg, start)} "
            f"AND (r.incl_lead_s IS NULL OR r.incl_lead_s > {FAST_INCLUSION_S}) AND {hour_ok('r.first_seen_ns', bad)}")
    rows = con.sql(f"""SELECT (first_seen_ns // {NS} - {SLOT0}) // 12 s, pc, count(*)
                       FROM (SELECT r.first_seen_ns, {pc} pc FROM {rf} r WHERE {keep}) WHERE pc IN ('C', 'E')
                       GROUP BY 1, 2""").fetchall()
    miss = {c: {p["t_ns"]: 1 - p["cov"] for p in classes[c]["hourly"]} for c in ("C", "E")}
    mean = {c: 1 - classes[c]["level"]["cov"] for c in ("C", "E")}
    badset = set(bad)
    first, last = (start // NS - SLOT0) // 12, (end // NS - SLOT0 - 1) // 12
    lack = {}
    for s in range(first, last + 1):
        t = (SLOT0 + 12 * s) * NS
        if t // HOUR * HOUR not in badset:
            lack[s] = 0.0
    for s, c, n in rows:
        if s in lack:
            lack[s] += n * miss[c].get((SLOT0 + 12 * s) * NS // HOUR * HOUR, mean[c])
    v = np.array(list(lack.values()))
    day = {}
    for s, x in lack.items():
        day.setdefault((SLOT0 + 12 * s) // 86400, []).append(x)
    dm = [sum(x) / len(x) for x in day.values()]
    # 95% interval of the mean: resampling hours, as slots of one hour share the hourly consistency
    hours = {}
    for s, x in lack.items():
        hours.setdefault((SLOT0 + 12 * s) // 3600, []).append(x)
    hs = np.array([sum(x) for x in hours.values()])
    hn = np.array([len(x) for x in hours.values()])
    rng = np.random.default_rng(1)
    idx = rng.integers(0, len(hs), (2000, len(hs)))
    boot = hs[idx].sum(axis=1) / hn[idx].sum(axis=1)
    return {"slots": len(v), "mean": float(v.mean()), "median": float(np.median(v)), "p99": float(np.percentile(v, 99)),
            "p025": float(np.percentile(v, 2.5)), "p95": float(np.percentile(v, 95)), "p975": float(np.percentile(v, 97.5)),
            "mean_lo": float(np.percentile(boot, 2.5)), "mean_hi": float(np.percentile(boot, 97.5)),
            "max": float(v.max()), "below_two": float((v < 2).mean()), "day_mean_min": min(dm), "day_mean_max": max(dm)}


def _level(con, table, cond, k, reps, seed):
    """Mean per-transaction coverage at the question with age index k, with a 95% interval from resampling senders."""
    import numpy as np
    rows = con.sql(f"""SELECT sender, sum(c), count(*) FROM (SELECT hash, any_value(sender) sender, avg(h) c FROM {table}
                        WHERE age_idx = {k} AND {cond} GROUP BY 1) GROUP BY 1 ORDER BY 1""").fetchall()
    if not rows:
        return {"n_tx": 0, "cov": None}
    sm = [x[1] for x in rows]
    n = [x[2] for x in rows]
    lo, hi = cluster_ci(sm, n, np.random.default_rng(seed), reps)  # same seed: equal groups get equal intervals
    return {"n_tx": int(sum(n)), "cov": float(sum(sm) / sum(n)), "lo": lo, "hi": hi, "senders": len(rows)}


ANST_SETS = ("true", "active", "active_prev", "active_period")  # activity definitions of answer_level


def answer_level(con, cfg, start, end, min_up, reps=1000, seed=1, bad=(), only_f=False, only_e=False, own=False):
    """Analyses on single peer answers to class-E probe rounds, with the aggregator's answer filters (five clients,
    not our node, head lag at most max_peer_lag_blocks, held/not held only).

    The groups were defined after a first look at the data had shown the gap to full coverage. Each follows a rule in
    the client code (Section III of the paper); the sensitivity variants show how much the results depend on them:
      active         - the peer announced or sent us any recorded transaction outside a session's first 10 s in the
                       same five-minute window as the transaction's first sight (the definition the aggregator uses
                       for propagation times). Variants: previous window (no overlap with the measured
                       transaction), whole period, and no filter.
      no conflict    - no other transaction of the same sender and nonce was seen.
      next nonce     - the transaction is the sender's next nonce (depth 0), so a block can include it without any
                       earlier transaction.
      not fast       - no canonical block whose slot began at most FAST_INCLUSION_S after our first sight included
                       the transaction.
    """
    import numpy as np
    kh = cfg.ages.index(HEAD_AGE)
    W5 = 300 * NS
    rf = rounds_fixed(con, cfg, start, end)
    # first sightings only: the observer forgets a hash after tx_seen_memory_s, and a long-pending transaction that is
    # announced again later is selected anew with a misleading age (agg/reach marks it as re-sighted)
    rsf = reach_fixed(con, cfg, start - 600 * NS, end)
    pf = _raw(cfg, "probe", start, end + 60 * NS)
    sf = _raw(cfg, "session", start - 7 * 86400 * NS, end)
    af = _raw(cfg, "ann", start - W5, end)
    tf = _raw(cfg, "tx", start - 3600 * NS, end + 3600 * NS)
    lag = int(cfg.agg["max_peer_lag_blocks"])
    clients = ",".join(f"'{c}'" for c in CLIENTS)
    rng = np.random.default_rng(seed)
    # pid numbers the nodes in the order of their identifiers: ans stores pid instead of the long identifier (same groups,
    # same order), which keeps the answer table within the spill limit over weeks of data. For the same reason ans and
    # ansx store the sender as its rank in the order of the addresses (txf.sid: same groups, and the same order for the
    # resampling of senders), and ans the transaction as hash(hash), the 64-bit key of ansc
    con.sql(f"""CREATE OR REPLACE TEMP TABLE sp AS SELECT peer, any_value(client_name) client, bool_or(is_self) self,
                row_number() OVER (ORDER BY peer) pid FROM {sf} GROUP BY 1""")
    con.sql(f"""CREATE OR REPLACE TEMP TABLE actw AS SELECT DISTINCT peer, t_ns // {W5} w FROM {af}
                WHERE t_ns >= {start - W5} AND t_ns < {end} AND ms_since_session >= 10000""")
    con.sql(f"""CREATE OR REPLACE TEMP TABLE actp AS SELECT DISTINCT peer FROM actw WHERE w >= {start // W5}""")
    # competing versions: any other hash with the same sender and nonce that we saw or that a canonical
    # block included, also one that never reached us
    bt = _raw(cfg, "block_tx", start - 3600 * NS, end + 3600 * NS)
    bk = _agg(cfg, "blocks", "slot_ns", start - 3600 * NS, end + 3600 * NS)
    con.sql(f"""CREATE OR REPLACE TEMP TABLE incl AS SELECT t.hash, t."from" sender, t.nonce, b.slot_ns FROM {bt} t
                JOIN {bk} b ON b.number = t.block_number AND b.hash = t.block_hash""")
    con.sql("CREATE OR REPLACE TEMP TABLE incl_slot AS SELECT hash, min(slot_ns) slot_ns FROM incl GROUP BY 1")
    # per transaction the fields of our first sighting; a transaction has a competing version if its sender and nonce
    # occur with at least two hashes. Grouped in steps instead of DISTINCT ON and a self-join over all sightings,
    # which DuckDB cannot spill over weeks of data (same rows)
    con.sql(f"""CREATE OR REPLACE TEMP TABLE txt AS SELECT hash, any_value("from") sender, any_value(nonce) nonce,
                       arg_min_null(acct_nonce, first_seen_ns) acct_nonce, arg_min_null(pool_nonce, first_seen_ns) pool_nonce
                FROM {tf} WHERE acct_nonce IS NOT NULL GROUP BY hash""")
    con.sql(f"""CREATE OR REPLACE TEMP TABLE sibk AS SELECT sender, nonce FROM (
                  SELECT DISTINCT hash, sender, nonce FROM (SELECT hash, "from" sender, nonce FROM {tf}
                                                            UNION ALL SELECT hash, sender, nonce FROM incl))
                GROUP BY sender, nonce HAVING count(*) > 1""")
    con.sql("""CREATE OR REPLACE TEMP TABLE txf AS
        SELECT t.hash, t.sender, t.nonce::BIGINT - t.acct_nonce::BIGINT depth, (k.sender IS NOT NULL) has_conflict,
               (t.pool_nonce IS NOT NULL AND t.pool_nonce >= t.nonce) backed, dense_rank() OVER (ORDER BY t.sender) sid
        FROM txt t LEFT JOIN sibk k ON k.sender = t.sender AND k.nonce = t.nonce""")
    con.sql("DROP TABLE txt")
    con.sql("DROP TABLE sibk")
    # ans: class E at all eligible nodes; ansx: classes U, N, F and R at active nodes only (Table of classes, figures)
    tables = ((("ansx", "'F'", True),) if only_f else (("ansx", "'E'", True),) if only_e
              else (("ans", "'E'", False), ("ansx", "'U', 'N', 'F', 'R'", True)))
    # half a UTC day of queries at a time: each row belongs to the half of its query (r.sent_ns), and the lookup tables
    # are cut to the hashes and five-minute windows of that half, so that the joins fit the DuckDB memory limit over
    # weeks of data. The conditions are those of a single query over the whole period.
    first_only(con, cfg, start, "x")  # creates first_ever
    for table, classes, only_active in tables:
        for i, c0 in enumerate(range(start, end, 43200 * NS)):
            c1 = min(c0 + 43200 * NS, end)
            con.sql(f"""CREATE OR REPLACE TEMP TABLE al_r AS SELECT hash, age_idx, age_target_s, sent_ns, first_seen_ns,
                            head_block, clean agg_clean, class_t cls FROM {rf}
                        WHERE sent_ns >= {c0} AND sent_ns < {c1} AND up_s >= {min_up} AND class_t IN ({classes})
                          {f"AND age_idx = {kh}" if only_e else ""} AND {hour_ok("first_seen_ns", bad)}""")
            con.sql("CREATE OR REPLACE TEMP TABLE al_h AS SELECT DISTINCT hash FROM al_r")
            con.sql(f"""CREATE OR REPLACE TEMP TABLE al_rs AS SELECT x.hash, x.first_seen_ns FROM {rsf} x
                        WHERE x.hash IN (SELECT hash FROM al_h) AND NOT x.resighted
                          AND (x.hash, x.first_seen_ns) IN (SELECT hash, m FROM first_ever WHERE hash IN (SELECT hash FROM al_h))""")
            con.sql("CREATE OR REPLACE TEMP TABLE al_txf AS SELECT * FROM txf WHERE hash IN (SELECT hash FROM al_h)")
            con.sql("CREATE OR REPLACE TEMP TABLE al_isl AS SELECT * FROM incl_slot WHERE hash IN (SELECT hash FROM al_h)")
            # first sight at most 300 s before the query, and the window before it for active_prev
            con.sql(f"""CREATE OR REPLACE TEMP TABLE al_aw AS SELECT * FROM actw
                        WHERE w >= {(c0 - 600 * NS) // W5 - 1} AND w <= {c1 // W5 + 1}""")
            pfc = _raw(cfg, "probe", max(start, c0 - 10 * NS), min(end + 60 * NS, c1 + 10 * NS))
            verb = f"CREATE OR REPLACE TEMP TABLE {table} AS" if i == 0 else f"INSERT INTO {table}"
            con.sql(f"""{"CREATE OR REPLACE TEMP TABLE al_ans AS" if table == "ans" else verb}
        SELECT p.hash, r.age_idx, r.cls, {"sp.pid" if table == "ans" else "p.peer"} peer, sp.client, (p.result = 'held')::int h, (p.sent_ns - r.first_seen_ns) / 1e9 sa, r.agg_clean,
               {"p.rtt_ms rtt, p.sent_ns, greatest(r.head_block - p.peer_head, 0) lag, p.peer_head," if only_e else ""}
               r.first_seen_ns fs,
               (aw.peer IS NOT NULL) active, (ap.peer IS NOT NULL) active_prev, (aq.peer IS NOT NULL) active_period,
               txf.sid sender, txf.depth, txf.has_conflict, txf.backed,
               coalesce(isl.slot_ns - r.first_seen_ns <= {FAST_INCLUSION_S * NS}, false) fast
        FROM {pfc} p
        JOIN al_r r ON r.hash = p.hash AND r.age_target_s = p.age_target_s::DOUBLE
        JOIN al_rs rs ON rs.hash = r.hash AND rs.first_seen_ns = r.first_seen_ns
        JOIN sp ON sp.peer = p.peer JOIN al_txf txf ON txf.hash = p.hash
        LEFT JOIN al_isl isl ON isl.hash = p.hash
        LEFT JOIN al_aw aw ON aw.peer = p.peer AND aw.w = r.first_seen_ns // {W5}
        LEFT JOIN al_aw ap ON ap.peer = p.peer AND ap.w = r.first_seen_ns // {W5} - 1
        LEFT JOIN actp aq ON aq.peer = p.peer
        WHERE abs(p.sent_ns - r.sent_ns) < {10 * NS} AND p.result IN ('held', 'not_held') AND {"sp.self" if own else "NOT sp.self"}
          AND sp.client IN ({clients}) AND (p.peer_head = 0 OR r.head_block <= p.peer_head + {lag})
          AND (isl.slot_ns IS NULL OR isl.slot_ns > r.sent_ns)
          {"AND aw.peer IS NOT NULL" if only_active and not own else ""}""")
            if table == "ans":
                con.sql(f"{verb} SELECT * REPLACE (hash(hash) AS hash) FROM al_ans")
                # anst: the answers of ans summed per transaction and age, for each activity definition; the levels below
                # read anst, because grouping all answers of weeks by transaction anew for each level does not fit the
                # memory limit (same values)
                con.sql(f"""{"CREATE OR REPLACE TEMP TABLE anst AS" if i == 0 else "INSERT INTO anst"}
                    SELECT hash, age_idx, any_value(sender) sender, any_value(fs) fs, any_value(depth) depth,
                           any_value(has_conflict) has_conflict, any_value(fast) fast, bool_or(coalesce(agg_clean, false)) agg_clean,
                           {", ".join(f"(count(*) FILTER (WHERE {c}))::INTEGER n_{c}, coalesce(sum(h) FILTER (WHERE {c}), 0)::INTEGER s_{c}"
                                      for c in ANST_SETS)},
                           any_value(sa) FILTER (WHERE active AND sa < {FIRST_S}) sa_first,
                           (count(*) FILTER (WHERE active AND sa < {FIRST_S}))::INTEGER n_first,
                           coalesce(sum(h) FILTER (WHERE active AND sa < {FIRST_S}), 0)::INTEGER s_first
                    FROM al_ans GROUP BY 1, 2""")
    for t in ("al_r", "al_h", "al_rs", "al_txf", "al_isl", "al_aw", "al_ans"):
        con.sql(f"DROP TABLE IF EXISTS {t}")
    if only_f:
        return class_f_outputs(con, cfg, reps, seed)
    if only_e:
        return class_e_outputs(con, cfg)
    out = {}
    # nodes: silent = never announced during the period (a node property); answers outside active windows
    out["peers"] = dict(zip(["peers", "active", "silent", "answers", "answers_silent", "answers_inactive_window"],
                            con.sql("""
        SELECT count(DISTINCT peer), count(DISTINCT peer) FILTER (WHERE active_period),
               count(DISTINCT peer) FILTER (WHERE NOT active_period), count(*), count(*) FILTER (WHERE NOT active_period),
               count(*) FILTER (WHERE NOT active) FROM ans""").fetchone()))
    out["silent_by_client"] = [dict(zip(["client", "peers", "rate"], r)) for r in con.sql("""
        SELECT client, count(DISTINCT peer), avg(h) FROM ans WHERE NOT active_period AND age_idx >= 1
        GROUP BY 1 ORDER BY 2 DESC""").fetchall()]
    rates = con.sql(f"""SELECT peer, client, active_period, count(*) n, avg(h) FROM ans WHERE age_idx = {kh}
                         GROUP BY 1, 2, 3 HAVING count(*) >= 50""").fetchall()
    out["peer_rates"] = [{"client": c, "active": bool(a), "n": n, "rate": r} for _, c, a, n, r in rates]
    out["silent_low"] = sum(1 for _, _, a, _, r in rates if not a and r < 0.1)
    out["active_low"] = sum(1 for _, _, a, _, r in rates if a and r < 0.5)
    out["silent_with_rates"] = sum(1 for _, _, a, _, _ in rates if not a)
    out["peers_with_rates"] = len(rates)

    def per_tx(peer_cond, tx_cond, k=kh):
        """Coverage c per transaction at age index k over the answers with peer_cond (one of ANST_SETS), as a subquery."""
        return (f"(SELECT hash, any_value(sender) sender, any_value(fs) fs, sum(s_{peer_cond}) / sum(n_{peer_cond}) c, sum(n_{peer_cond}) n, "
                f"sum(s_{peer_cond}) s FROM anst WHERE age_idx = {k} AND n_{peer_cond} > 0 AND {tx_cond} GROUP BY hash)")

    def level(peer_cond, tx_cond, k=kh):
        """As _level, from anst."""
        rows = con.sql(f"SELECT sender, sum(c), count(*) FROM {per_tx(peer_cond, tx_cond, k)} GROUP BY 1 ORDER BY 1").fetchall()
        if not rows:
            return {"n_tx": 0, "cov": None}
        sm = [x[1] for x in rows]
        n = [x[2] for x in rows]
        lo, hi = cluster_ci(sm, n, np.random.default_rng(seed), reps)
        return {"n_tx": int(sum(n)), "cov": float(sum(sm) / sum(n)), "lo": lo, "hi": hi, "senders": len(rows)}

    clean_tx = "NOT has_conflict AND depth = 0 AND NOT fast"

    def hourly(peer_cond, tx_cond):
        """Mean per-transaction coverage at HEAD_AGE per hour of first sight (figure: one box per day)."""
        return [dict(zip(["t_ns", "cov", "n_tx"], row)) for row in con.sql(f"""
            SELECT fs // {HOUR} * {HOUR} h_ns, avg(c), count(*) FROM {per_tx(peer_cond, tx_cond)}
            GROUP BY 1 ORDER BY 1""").fetchall()]

    out["hourly"] = {"clean": hourly("active", clean_tx), "all_e": hourly("true", "TRUE")}
    out["levels"] = {
        "all": level("true", "TRUE"),
        "active": level("active", "TRUE"),
        "active_noconf": level("active", "NOT has_conflict"),
        "active_noconf_next": level("active", "NOT has_conflict AND depth = 0"),
        "clean": level("active", clean_tx),
        "pending": level("active", "NOT has_conflict AND depth BETWEEN 1 AND 15"),
        "conflict": level("active", "has_conflict"),
        "deep": level("active", "NOT has_conflict AND depth >= 16"),
    }
    # sensitivity: activity definition (all class E, and clean transactions) and depth threshold
    out["sens_activity"] = {name: {"all_e": level(cond, "TRUE"), "clean": level(cond, clean_tx)}
                            for name, cond in (("none", "true"), ("window", "active"), ("previous", "active_prev"),
                                               ("period", "active_period"))}
    # sensitivity: the question at 2, 4 or 10 s instead of HEAD_AGE. Questions stop when a transaction is included, so
    # later questions cover fewer and different transactions; "paired" restricts both ages to the transactions that
    # were asked about at both, which separates the effect of the age from that of the changed sample.
    out["sens_age"] = {}
    for age in (1, 2, HEAD_AGE, 4, 10):
        k = cfg.ages.index(age)
        both = f"hash IN (SELECT hash FROM anst WHERE age_idx = {k} INTERSECT SELECT hash FROM anst WHERE age_idx = {kh})"
        out["sens_age"][age] = {"all_e": level("true", "TRUE", k), "clean": level("active", clean_tx, k),
                                "paired_all_e": level("true", both, k), "paired_all_e_head": level("true", both, kh),
                                "paired_clean": level("active", f"{clean_tx} AND {both}", k),
                                "paired_clean_head": level("active", f"{clean_tx} AND {both}", kh)}

    clean = "active AND " + clean_tx
    # the aggregator's class C (rounds.clean) must agree with the definition above, up to the horizon in which it looks
    # for competing versions (one hour before the window to 10 minutes after it, here the whole period +- 1 hour)
    out["agg_clean_check"] = dict(zip(["rounds", "both", "only_here", "only_agg"], con.sql(f"""
        SELECT count(*), count(*) FILTER (WHERE c AND a), count(*) FILTER (WHERE c AND NOT a), count(*) FILTER (WHERE a AND NOT c)
        FROM (SELECT hash, any_value({clean_tx}) c, bool_or(agg_clean) a FROM anst WHERE age_idx = {kh} GROUP BY 1)""").fetchone()))
    # speed for clean transactions at active peers: by probe age and by send time in the first three seconds
    out["clean_by_age"] = [dict(zip(["age_s", "n_tx", "cov", "share_ge99"], r)) for r in con.sql(f"""
        SELECT age_idx, count(*), avg(c), avg((c >= 0.99)::int) FROM (SELECT hash(hash), age_idx, sum(s_active) / sum(n_active) c
        FROM anst WHERE {clean_tx} AND n_active > 0 GROUP BY 1, 2) GROUP BY 1 ORDER BY 1""").fetchall()]
    for row in out["clean_by_age"]:
        row["age_s"] = cfg.ages[row["age_s"]]
    first_tx = (f"(SELECT hash(hash), age_idx, any_value(sa_first) sa, sum(s_first) / sum(n_first) c FROM anst "
                f"WHERE {clean_tx} AND n_first > 0 GROUP BY 1, 2)")
    out["clean_first_seconds"] = [dict(zip(["bin_s", "n", "cov"], r)) for r in con.sql(f"""
        SELECT floor(sa * 4) / 4, count(*), avg(c) FROM {first_tx} GROUP BY 1 ORDER BY 1""").fetchall()]
    out["clean_first_seconds_client"] = {c: [dict(zip(["bin_s", "n", "cov"], r)) for r in con.sql(f"""
        SELECT floor(sa * 4) / 4, count(*), avg(h) FROM ans WHERE {clean} AND client = '{c}' AND sa < {FIRST_S}
        GROUP BY 1 ORDER BY 1""").fetchall()] for c in CLIENTS}
    # the same in 100 ms steps, for the figures
    out["clean_first_seconds_fine"] = [dict(zip(["bin_s", "n", "cov"], r)) for r in con.sql(f"""
        SELECT round(floor(sa * 10) / 10, 1), count(*), avg(c) FROM {first_tx} GROUP BY 1 ORDER BY 1""").fetchall()]
    out["clean_first_seconds_client_fine"] = {c: [dict(zip(["bin_s", "n", "cov"], r)) for r in con.sql(f"""
        SELECT round(floor(sa * 10) / 10, 1), count(*), avg(h) FROM ans WHERE {clean} AND client = '{c}' AND sa < {FIRST_S}
        GROUP BY 1 ORDER BY 1""").fetchall()] for c in CLIENTS}
    # what remains from HEAD_AGE on, per client: miss rate with a 95% interval from resampling nodes, and the spread over
    # nodes (nodes with at least 50 answers)
    per = defaultdict(list)
    for c, n, m in con.sql(f"""SELECT client, count(*), sum(1 - h) FROM ans WHERE {clean} AND age_idx >= {kh}
                               GROUP BY client, peer ORDER BY client, peer""").fetchall():
        per[c].append((n, m))
    out["clean_miss_by_client"] = []
    for c in CLIENTS:
        v = per.get(c)
        if not v:
            continue
        n = [x[0] for x in v]
        m = [x[1] for x in v]
        lo, hi = cluster_ci(m, n, rng, reps)
        node = sorted(mm / nn for nn, mm in v if nn >= 50)
        out["clean_miss_by_client"].append({
            "client": c, "peers": len(v), "answers": int(sum(n)), "miss": float(sum(m) / sum(n)), "lo": lo, "hi": hi,
            "nodes_50": len(node), "node_median": node[len(node) // 2] if node else None,
            "nodes_over_10pct": sum(1 for x in node if x > 0.1)})
    # attribution of the remaining misses to clients and to peers that missed more than 10% of clean transactions
    out["clean_attribution"] = dict(zip(["misses", "besu_erigon", "low_peer_misses", "low_peers", "peers",
                                         "low_peers_besu_erigon"], con.sql(f"""
        WITH pr AS (SELECT peer, client, count(*) n, sum(1 - h) m FROM ans WHERE {clean} AND age_idx >= {kh}
                    GROUP BY 1, 2 HAVING count(*) >= 50)
        SELECT sum(m), sum(m) FILTER (WHERE client IN ('besu', 'erigon')), sum(m) FILTER (WHERE m > 0.1 * n),
               count(*) FILTER (WHERE m > 0.1 * n), count(*),
               count(*) FILTER (WHERE m > 0.1 * n AND client IN ('besu', 'erigon')) FROM pr""").fetchone()))
    out["clean_concentration"] = dict(zip(["misses", "misses_in_bad", "bad_tx", "n_tx"], con.sql(f"""
        SELECT sum(m), sum(m) FILTER (WHERE m >= 0.1 * n), count(*) FILTER (WHERE m >= 0.1 * n), count(*)
        FROM (SELECT n, n - s m FROM {per_tx("active", clean_tx)})""").fetchone()))
    # coverage weighted by what a block producer earns: each transaction counts with the largest priority fee it can
    # pay at the question, min(tip cap, fee cap - next base fee) x gas limit (gas used is unknown before execution)
    con.sql(f"""CREATE OR REPLACE TEMP TABLE tipw AS
        SELECT r.hash, greatest(least(r.tip_cap, r.fee_cap - r.next_base_fee), 0) * t.gas_limit::DOUBLE w
        FROM {rf} r JOIN (SELECT hash, first_seen_ns, any_value(gas_limit) gas_limit FROM {tf} GROUP BY 1, 2) t
          ON t.hash = r.hash AND t.first_seen_ns = r.first_seen_ns
        WHERE r.sent_ns >= {start} AND r.sent_ns < {end} AND r.up_s >= {min_up} AND r.class_t = 'E' AND r.age_idx = {kh}""")
    out["tip_weighted"] = {name: dict(zip(["n_tx", "cov", "cov_weighted"], con.sql(f"""
        WITH c AS (SELECT hash, c FROM {per_tx(*cond)})
        SELECT count(*), avg(c), sum(c * w) / sum(w) FROM c JOIN tipw USING (hash)""").fetchone()))
        for name, cond in (("clean", ("active", clean_tx)), ("all_e", ("true", "TRUE")))}
    con.sql("DROP TABLE anst")
    out["classes"] = class_outputs(con, cfg, reps, seed)
    return out


def forwarding_model(shares, cls, fanout, admit=None):
    """Multi-type branching process of the forwarding model. shares: share of nodes per client; a
    neighbour runs client c with probability pi_c = s_c d_c / sum s d (random graph with the default peer limits,
    configuration model); a node of client c that holds and forwards a class-cls transaction passes the transaction to
    fanout[c] neighbours, and a neighbour of client c' forwards it on if c' forwards the class and admits it (probability
    admit[c'], default 1). Returns the largest mean growth factor and, per forwarding client c, the probability q_c that
    the spread starting at such a node stops, i.e. that eventually only non-forwarding nodes hold the transaction: the
    smallest solution of q_c = (1 - sum_c' pi_c' a_c' (1 - q_c'))^fanout[c], by iteration from 0."""
    fwd = FORWARDERS[cls]
    a = {c: (admit or {}).get(c, 1.0) for c in fwd}
    tot = sum(shares[c] * CLIENT_DEGREE[c] for c in CLIENT_DEGREE)
    pi = {c: shares[c] * CLIENT_DEGREE[c] / tot for c in CLIENT_DEGREE}
    q = {c: 0.0 for c in fwd}
    for _ in range(1_000_000):
        base = 1 - sum(pi[c] * a[c] * (1 - q[c]) for c in fwd)
        qn = {c: base ** fanout[c] for c in fwd}
        if max(abs(qn[c] - q[c]) for c in fwd) < 1e-13:
            q = qn
            break
        q = qn
    v = {c: 1.0 for c in fwd}  # largest eigenvalue of the mean matrix fanout[c] * pi_c' * a_c' by power iteration
    lam = 0.0
    for _ in range(500):
        w = {c: sum(fanout[c] * pi[cc] * a[cc] * v[cc] for cc in fwd) for c in fwd}
        lam = max(w.values())
        if lam == 0:
            break
        v = {c: w[c] / lam for c in fwd}
    return {"pi": pi, "growth": lam, "q": q}


def merged_miss(con, cond, k, reps, seed):
    """Share of transactions that none of m random active nodes held at the question with age index k, for each m in
    MERGE_K: per transaction exact, drawing m distinct nodes from the n active nodes that answered, h of which held it
    (hypergeometric, no independence between nodes assumed), C(n-h, m) / C(n, m); then the mean over transactions with
    a 95% interval from resampling senders. Transactions with fewer than m answering nodes are left out for this m."""
    import numpy as np
    rows = con.sql(f"""SELECT any_value(sender), count(*), sum(h) FROM ansc WHERE age_idx = {k} AND {cond}
                        GROUP BY hash""").fetchall()
    out = {}
    for m in MERGE_K:
        per = {}
        for s, n, h in rows:
            n, h = int(n), int(round(h))
            if n < m:
                continue
            q = 1.0
            for i in range(m):  # C(n-h, m) / C(n, m) as a product, 0 once fewer than m nodes lack it
                q *= max(n - h - i, 0) / (n - i)
            a = per.setdefault(s, [0.0, 0])
            a[0] += q
            a[1] += 1
        sm = [v[0] for v in per.values()]
        cnt = [v[1] for v in per.values()]
        if not cnt:
            out[str(m)] = {"n_tx": 0, "miss": None, "lo": None, "hi": None}
            continue
        lo, hi = cluster_ci(sm, cnt, np.random.default_rng(seed), reps)
        out[str(m)] = {"n_tx": int(sum(cnt)), "miss": float(sum(sm) / sum(cnt)), "lo": lo, "hi": hi}
    return out


BELOW_SETS = (("C", "pcls = 'C'"), ("EPending", "pcls = 'E' AND depth BETWEEN 1 AND 15"),
              ("EDeep", "pcls = 'E' AND depth >= 16"),
              ("CE", "(pcls = 'C' OR (pcls = 'E' AND depth BETWEEN 1 AND 15))"),
              ("Incl", "pcls IN ('C', 'E')"))


def below_shares(con, kh, reps=1000, seed=1):
    """Share of transactions that fewer than b of the informative nodes held at the question with age index kh, for each
    b in BELOW (and, for the majority, also at most half), from ansc, with a 95% interval from resampling senders: class
    C, class E with 1 to 15 and with 16 or more predecessors, C with E up to 15 predecessors, and all of C and E. Also the
    number of answering nodes per transaction."""
    import numpy as np
    out = {}
    for name, cond in BELOW_SETS:
        con.sql(f"""CREATE OR REPLACE TEMP TABLE bl AS SELECT hash, any_value(sender) sender, avg(h) c, count(*) n
                    FROM ansc WHERE age_idx = {kh} AND {cond} GROUP BY 1""")
        n_tx, n_med, n_p01, n_min = con.sql("SELECT count(*), median(n), quantile_disc(n, 0.01), min(n) FROM bl").fetchone()
        d = {"n_tx": n_tx, "nodes_median": n_med, "nodes_p01": n_p01, "nodes_min": n_min}
        tests = [(str(b), f"c < {b}") for b in BELOW] + [("le0.5", "c <= 0.5")]
        for key, test in tests:
            rows = con.sql(f"SELECT sender, sum(({test})::int), count(*) FROM bl GROUP BY 1 ORDER BY 1").fetchall()
            sm = [x[1] for x in rows]
            cnt = [x[2] for x in rows]
            lo, hi = cluster_ci(sm, cnt, np.random.default_rng(seed), reps)
            d[key] = {"share": sum(sm) / sum(cnt), "n": int(sum(sm)), "lo": lo, "hi": hi}
            # the same for transactions that at least 10 informative nodes answered
            d[key]["share_n10"] = con.sql(f"SELECT avg(({test})::int) FROM bl WHERE n >= 10").fetchone()[0]
        out[name] = d
    return out


def build_ansc(con, source):
    """Answers per class of the paper (paper_class) from `source`, without transactions that a block included within
    FAST_INCLUSION_S after our first sight."""
    # hash is hash(hash) (ANSC_COLS of ans, ANSC_COLS_X of ansx): ansc only groups and counts transactions, and a 64-bit key instead of the 66-character hash keeps the
    # table within the spill limit over weeks of data (drop_funded matches the same key)
    con.sql(f"""CREATE OR REPLACE TEMP TABLE ansc AS
        SELECT hash, age_idx, sender, client, h, sa, fs, depth, {paper_class("cls", "has_conflict", "depth")} pcls
        FROM {source} WHERE NOT fast""")


def drop_funded(con, cfg, kh):
    """Questions that class_f_check.py found funded at the block of the question are not class F: the observer reads a
    sender's balance only once, around first sight. Returns the class F transactions at HEAD_AGE before
    and after."""
    path = paper_dir(cfg) / "class_f_funded.json"
    if not path.exists():
        return None
    count = f"SELECT count(DISTINCT hash) FROM ansc WHERE pcls = 'F' AND age_idx = {kh}"
    before = con.sql(count).fetchone()[0]
    con.sql("CREATE OR REPLACE TEMP TABLE f_funded (hash VARCHAR, age_idx INTEGER)")
    con.executemany("INSERT INTO f_funded VALUES (?, ?)", json.loads(path.read_text()))
    con.sql("DELETE FROM ansc WHERE pcls = 'F' AND (hash, age_idx) IN (SELECT hash(hash), age_idx FROM f_funded)")
    return {"before": before, "after": con.sql(count).fetchone()[0]}


def class_block(con, cfg, cond, kh, reps, seed):
    """One class at active nodes from ansc: coverage at HEAD_AGE with a 95% interval, the mean coverage per question with
    its mean send age, the first FIRST_S seconds in 100 ms steps, the mean per hour of first sight, and the mean per client."""
    return {
        "level": _level(con, "ansc", cond, kh, reps, seed),
        "by_age": [dict(zip(["age_s", "send_s", "n_tx", "cov"], (cfg.ages[k], sa, n, cv))) for k, sa, n, cv in con.sql(f"""
            SELECT age_idx, avg(sa), count(*), avg(c) FROM (SELECT hash, age_idx, avg(sa) sa, avg(h) c FROM ansc
            WHERE {cond} GROUP BY 1, 2) GROUP BY 1 ORDER BY 1""").fetchall()],
        "first_seconds_fine": [dict(zip(["bin_s", "n", "cov"], r)) for r in con.sql(f"""
            SELECT round(floor(sa * 10) / 10, 1), count(*), avg(c) FROM (SELECT hash, age_idx, min(sa) sa,
            avg(h) c FROM ansc WHERE {cond} AND sa < {FIRST_S} GROUP BY 1, 2) GROUP BY 1 ORDER BY 1""").fetchall()],
        "hourly": [dict(zip(["t_ns", "cov", "n_tx"], r)) for r in con.sql(f"""
            SELECT h_ns, avg(c), count(*) FROM (SELECT hash, min(fs) // {HOUR} * {HOUR} h_ns, avg(h) c FROM ansc
            WHERE age_idx = {kh} AND {cond} GROUP BY 1) GROUP BY 1 ORDER BY 1""").fetchall()],
        "client": dict(con.sql(f"""SELECT client, avg(c) FROM (SELECT hash, client, avg(h) c FROM ansc
            WHERE age_idx = {kh} AND {cond} GROUP BY 1, 2) GROUP BY 1""").fetchall())}


ANSC_COLS = "hash, age_idx, sender, client, h, sa, fs, depth, has_conflict, cls, fast"  # ans: hash is already hash(hash)
ANSC_COLS_X = ANSC_COLS.replace("hash,", "hash(hash) hash,", 1)  # ansx stores the transaction hash itself
E_DEPTH = (("EPending", "pcls = 'E' AND depth BETWEEN 1 AND 15"), ("EDeep", "pcls = 'E' AND depth >= 16"))


def hourly_of(con, cond, kh):
    """Mean coverage per hour of first sight at the question with age index kh."""
    return [dict(zip(["t_ns", "cov", "n_tx"], r)) for r in con.sql(f"""
        SELECT h_ns, avg(c), count(*) FROM (SELECT hash, min(fs) // {HOUR} * {HOUR} h_ns, avg(h) c FROM ansc
        WHERE age_idx = {kh} AND {cond} GROUP BY 1) GROUP BY 1 ORDER BY 1""").fetchall()]


def class_e_outputs(con, cfg):
    """Class E split by predecessors, per hour, from the answer table of answer_level(only_e=True)."""
    kh = cfg.ages.index(HEAD_AGE)
    build_ansc(con, f"(SELECT {ANSC_COLS_X} FROM ansx)")
    return {k: hourly_of(con, cond, kh) for k, cond in E_DEPTH}


def class_outputs(con, cfg, reps, seed):
    """Every class of the paper at active nodes, from the answer tables of answer_level (class at the question, see
    paper_class; transactions that a block included within FAST_INCLUSION_S after our first sight are left out).
    Class E is also given for 1 to 15 and for 16 or more predecessors (levels only)."""
    kh = cfg.ages.index(HEAD_AGE)
    build_ansc(con, f"(SELECT {ANSC_COLS} FROM ans WHERE active UNION ALL SELECT {ANSC_COLS_X} FROM ansx)")
    con.sql("DROP TABLE ans")  # nothing reads ans after this point; frees its spill for the remaining steps
    funded = drop_funded(con, cfg, kh)
    out = {c: class_block(con, cfg, f"pcls = '{c}'", kh, reps, seed) for c in CLASS_FIG}
    out["F"]["funded"] = funded
    out["EPending"] = {"level": _level(con, "ansc", "pcls = 'E' AND depth BETWEEN 1 AND 15", kh, reps, seed)}
    out["EDeep"] = {"level": _level(con, "ansc", "pcls = 'E' AND depth >= 16", kh, reps, seed)}
    for k, cond in (("EPending", "pcls = 'E' AND depth BETWEEN 1 AND 15"), ("EDeep", "pcls = 'E' AND depth >= 16")):
        out[k]["client"] = dict(con.sql(f"""SELECT client, avg(c) FROM (SELECT hash, client, avg(h) c FROM ansc
            WHERE age_idx = {kh} AND {cond} GROUP BY 1, 2) GROUP BY 1""").fetchall())
    for k, cond in E_DEPTH:
        out[k]["hourly"] = hourly_of(con, cond, kh)
    out["C"]["merged"] = merged_miss(con, "pcls = 'C'", kh, reps, seed)
    out["EPending"]["merged"] = merged_miss(con, "pcls = 'E' AND depth BETWEEN 1 AND 15", kh, reps, seed)
    return out


def class_f_outputs(con, cfg, reps, seed):
    """Class F alone, from the answer table of answer_level(only_f=True)."""
    kh = cfg.ages.index(HEAD_AGE)
    build_ansc(con, f"(SELECT {ANSC_COLS_X} FROM ansx)")
    funded = drop_funded(con, cfg, kh)
    return class_block(con, cfg, "pcls = 'F'", kh, reps, seed) | {"funded": funded}


def inclusion_timing(con, cfg, start, end, min_up):
    """Is coverage below one because transactions are included quickly? Class-E questions at HEAD_AGE by the time from the
    question to the slot of the including block; for transactions never included, whether another transaction with
    the same sender and nonce was included and whether (and when) we had seen it."""
    kh = cfg.ages.index(HEAD_AGE)
    rf = _agg(cfg, "rounds", "sent_ns", start, end)
    bk = _agg(cfg, "blocks", "slot_ns", start - 3600 * NS, end + 6 * 3600 * NS)
    bt = _raw(cfg, "block_tx", start - 3600 * NS, end + 6 * 3600 * NS)
    tf = _raw(cfg, "tx", start - 3600 * NS, end + 3600 * NS)
    con.sql(f"""CREATE OR REPLACE TEMP TABLE it_r AS SELECT hash, sent_ns, n_ans, n_held, cov FROM {rf}
                WHERE sent_ns >= {start} AND sent_ns < {end} AND up_s >= {min_up} AND class_t = 'E' AND n_ans > 0 AND age_idx = {kh}""")
    con.sql(f"""CREATE OR REPLACE TEMP TABLE it_inc AS SELECT t.hash, t."from" sender, t.nonce, b.slot_ns FROM {bt} t
                JOIN {bk} b ON b.number = t.block_number AND b.hash = t.block_hash""")
    con.sql(f"""CREATE OR REPLACE TEMP TABLE it_seen AS SELECT hash, min(first_seen_ns) fs, any_value("from") sender, any_value(nonce) nonce
                FROM {tf} GROUP BY 1""")
    con.sql("""CREATE OR REPLACE TEMP TABLE it_x AS
        SELECT r.*, (o.slot_ns - r.sent_ns) / 1e9 til, w.winner_fs, (w.hash IS NOT NULL) lost
        FROM it_r r LEFT JOIN (SELECT hash, min(slot_ns) slot_ns FROM it_inc GROUP BY 1) o USING (hash)
        LEFT JOIN (SELECT t.hash, min(s2.fs) winner_fs FROM it_seen t JOIN it_inc i ON i.sender = t.sender AND i.nonce = t.nonce
                   AND i.hash <> t.hash LEFT JOIN it_seen s2 ON s2.hash = i.hash GROUP BY 1) w USING (hash)""")
    tot_q, tot_m = con.sql("SELECT count(*), sum(n_ans - n_held) FROM it_x").fetchone()
    bins = [dict(zip(["bin", "n", "cov", "misses"], r)) for r in con.sql("""
        SELECT CASE WHEN til IS NULL THEN 'never' WHEN til < 0 THEN 'after' WHEN til < 2 THEN '0-2' WHEN til < 6 THEN '2-6'
                    WHEN til < 12 THEN '6-12' WHEN til < 60 THEN '12-60' ELSE '60+' END, count(*), avg(cov), sum(n_ans - n_held)
        FROM it_x GROUP BY 1""").fetchall()]
    lost = [dict(zip(["winner", "n", "cov"], r)) for r in con.sql("""
        SELECT CASE WHEN winner_fs IS NULL THEN 'never' WHEN winner_fs < sent_ns THEN 'before' ELSE 'after' END, count(*), avg(cov)
        FROM it_x WHERE til IS NULL AND lost GROUP BY 1""").fetchall()]
    return {"questions": tot_q, "misses": tot_m, "bins": bins, "lost": lost}


def serve_check(con, cfg, start, end, min_up, bad=()):
    """Does a node hand out a transaction it holds? Clean transactions (the aggregator's class C) at the questions at
    0 s and HEAD_AGE, answers of eligible nodes split by whether that node had announced or sent the transaction to us
    after our first sight and before the question, i.e. demonstrably held it. A not-held answer of such a node means
    that it dropped the transaction in between or did not hand it out. Also the answer delay, which motivates the
    5 s reply timeout."""
    ks = [cfg.ages.index(0), cfg.ages.index(HEAD_AGE)]
    rf = _agg(cfg, "rounds", "sent_ns", start, end)
    pf = _raw(cfg, "probe", start, end + 60 * NS)
    sf = _raw(cfg, "session", start - 7 * 86400 * NS, end)
    lag = int(cfg.agg["max_peer_lag_blocks"])
    clients = ",".join(f"'{c}'" for c in CLIENTS)
    con.sql(f"""CREATE OR REPLACE TEMP TABLE sc_r AS SELECT hash, age_idx, age_target_s, sent_ns, first_seen_ns, head_block
                FROM {rf} WHERE sent_ns >= {start} AND sent_ns < {end} AND up_s >= {min_up}
                  AND ((class_t = 'E' AND clean) OR (class_t = 'U' AND fee_cap::HUGEINT >= next_base_fee::HUGEINT AND
                       (hash, first_seen_ns) IN (SELECT hash, first_seen_ns FROM {zt_clean(con, cfg, start - 600 * NS, end)})))
                  AND age_idx IN ({",".join(map(str, ks))}) AND {hour_ok("first_seen_ns", bad)}""")
    # one UTC day at a time (joins over weeks exceed the memory limit): sc_p by the day of the query, sc_a by the day of
    # the first sight, with the answers and deliveries that can belong to it
    con.sql(f"CREATE OR REPLACE TEMP TABLE sc_s AS SELECT peer, any_value(client_name) client, bool_or(is_self) self FROM {sf} GROUP BY 1")
    day = 86400 * NS
    for i, c0 in enumerate(range(start, end, day)):
        c1 = min(c0 + day, end)
        pfc = _raw(cfg, "probe", max(start, c0 - 10 * NS), min(end + 60 * NS, c1 + 10 * NS))
        con.sql(f"""{"CREATE OR REPLACE TEMP TABLE sc_p AS" if i == 0 else "INSERT INTO sc_p"}
            SELECT p.hash, r.first_seen_ns, r.age_idx, p.peer, p.sent_ns, (p.result = 'held')::int h, s.client
            FROM {pfc} p JOIN (SELECT * FROM sc_r WHERE sent_ns >= {c0} AND sent_ns < {c1}) r
              ON r.hash = p.hash AND r.age_target_s = p.age_target_s::DOUBLE
            JOIN sc_s s ON s.peer = p.peer
            WHERE abs(p.sent_ns - r.sent_ns) < {10 * NS} AND p.result IN ('held', 'not_held') AND NOT s.self
              AND s.client IN ({clients}) AND (p.peer_head = 0 OR r.head_block <= p.peer_head + {lag})""")
    # first delivery by each node within the same sighting (a hash seen again after the observer's memory has a later
    # first sight, and an earlier delivery says nothing about the node's pool now)
    lo = con.sql("SELECT min(first_seen_ns) FROM sc_r").fetchone()[0]
    for i, c0 in enumerate(range(min(lo, start), end, day)):
        c1 = c0 + day
        afc = _raw(cfg, "ann", max(start - 60 * NS, c0 - 1000000), min(end + 60 * NS, c1 + 400 * NS))
        con.sql(f"""{"CREATE OR REPLACE TEMP TABLE sc_a AS" if i == 0 else "INSERT INTO sc_a"}
            SELECT r.hash, r.first_seen_ns, a.peer, min(a.t_ns) t_ns
            FROM {afc} a JOIN (SELECT DISTINCT hash, first_seen_ns FROM sc_r WHERE first_seen_ns >= {c0} AND first_seen_ns < {c1}) r
              ON a.hash = r.hash AND a.t_ns >= r.first_seen_ns - 1000000 AND a.t_ns < r.first_seen_ns + {400 * NS}
            GROUP BY 1, 2, 3""")
    rows = con.sql("""
        SELECT p.age_idx, p.client, (a.t_ns IS NOT NULL AND a.t_ns < p.sent_ns) known, count(*), sum(1 - h),
               count(DISTINCT p.peer) FILTER (WHERE h = 0)
        FROM sc_p p LEFT JOIN sc_a a ON a.hash = p.hash AND a.first_seen_ns = p.first_seen_ns AND a.peer = p.peer
        GROUP BY 1, 2, 3 ORDER BY 1, 2, 3""").fetchall()
    out = {"rows": [dict(zip(["age_s", "client", "known", "n", "not_held", "nodes_with_miss"], r)) for r in rows]}
    for x in out["rows"]:
        x["age_s"] = cfg.ages[x["age_s"]]
    out["miss_nodes_head"] = con.sql(f"""
        SELECT count(DISTINCT p.peer) FROM sc_p p JOIN sc_a a ON a.hash = p.hash AND a.first_seen_ns = p.first_seen_ns
          AND a.peer = p.peer WHERE a.t_ns < p.sent_ns AND p.h = 0 AND p.age_idx = {ks[1]}""").fetchone()[0]
    # quantiles over billions of answers from a histogram of the values: DuckDB keeps every value of a quantile
    # aggregate in memory and cannot spill them; hist_quantile computes the same values as quantile_disc/quantile_cont
    rh = con.sql(f"""SELECT rtt_ms, count(*) FROM {pf} WHERE sent_ns >= {start} AND sent_ns < {end}
                     AND result IN ('held', 'not_held') GROUP BY 1 ORDER BY 1""").fetchall()
    rv = [(v, c) for v, c in rh if v is not None]
    out["rtt"] = {"n": sum(c for _, c in rh), "median_ms": hist_quantile(rv, 0.5, disc=True),
                  "p99_ms": hist_quantile(rv, 0.99, disc=True)}
    # hashes per request: the load that the 5% sample puts on a node. req_id counts per connection, so the send time is
    # part of the key; otherwise requests of different connections to a node merge
    # one UTC day at a time and the node as a number: all hashes of a request share its send time, so each request
    # lies within one day, and the histograms of the days add up to the one of the period
    con.sql(f"""CREATE OR REPLACE TEMP TABLE sc_pid AS SELECT peer, row_number() OVER () pid FROM (
                    SELECT DISTINCT peer FROM {pf} WHERE sent_ns >= {start} AND sent_ns < {end})""")
    # also the requests per node and second of sending: the dispatcher bundles all queries due for a node in one tick
    # into one request unless they exceed 128 hashes or 64 KiB; a second with several requests to a node needed a split
    # (or holds two ticks, so the share of single-request seconds is a lower bound)
    hist, per_sec = defaultdict(int), defaultdict(int)
    for c0 in range(start, end, 86400 * NS):
        c1 = min(c0 + 86400 * NS, end)
        con.sql(f"""CREATE OR REPLACE TEMP TABLE sc_req AS SELECT d.pid, p.req_id, p.sent_ns, count(*) n
                    FROM {_raw(cfg, "probe", c0, c1)} p JOIN sc_pid d USING (peer) GROUP BY 1, 2, 3""")
        for v, c in con.sql("SELECT n, count(*) FROM sc_req GROUP BY 1").fetchall():
            hist[v] += c
        for v, c in con.sql(f"""SELECT k, count(*) FROM (SELECT pid, sent_ns // {NS} sec, count(*) k FROM sc_req
                                GROUP BY 1, 2) GROUP BY 1""").fetchall():
            per_sec[v] += c
        con.sql("DROP TABLE sc_req")
    nh = sorted(hist.items())
    nreq = sum(c for _, c in nh)
    out["request_hashes"] = {"requests": nreq, "mean": sum(v * c for v, c in nh) / nreq if nreq else None,
                             "p99": hist_quantile(nh, 0.99, disc=False), "max": max(hist) if hist else None,
                             "node_seconds": sum(per_sec.values()), "node_seconds_single": per_sec.get(1, 0)}
    return out


def informative_breakdown(con, cfg, start, end, min_up, bad=()):
    """Why a connected node is not informative for a query at HEAD_AGE (includable transactions, Section V-A), per query
    and then averaged, in the order of the conditions of Section IV-B: another client type or our own node (first),
    not connected since our first sight (second: not queried, or disconnected before the answer), no answer, head lag
    above max_peer_lag_blocks (fourth), no forwarding in the five-minute interval (third). Connected nodes from the
    heartbeat before the query. Needs the temp tables sp, actw, incl_slot and first_ever of answer_level."""
    kh = cfg.ages.index(HEAD_AGE)
    W5 = 300 * NS
    lag = int(cfg.agg["max_peer_lag_blocks"])
    clients = ",".join(f"'{c}'" for c in CLIENTS)
    rf = rounds_fixed(con, cfg, start, end)
    first = first_only(con, cfg, start, "r")
    own = "coalesce(sp.self, false)"
    ok = f"(NOT {own} AND coalesce(sp.client IN ({clients}), false))"
    ans = "p.result IN ('held', 'not_held')"
    syn = f"(p.peer_head = 0 OR r.head_block <= p.peer_head + {lag})"
    for i, c0 in enumerate(range(start, end, 86400 * NS)):
        c1 = min(c0 + 86400 * NS, end)
        con.sql(f"""CREATE OR REPLACE TEMP TABLE br_r AS SELECT r.hash, r.age_target_s, r.sent_ns, r.first_seen_ns, r.head_block
                    FROM {rf} r WHERE r.sent_ns >= {c0} AND r.sent_ns < {c1} AND r.up_s >= {min_up} AND r.class_t = 'E'
                      AND r.age_idx = {kh} AND {hour_ok("r.first_seen_ns", bad)} AND {first}""")
        pfc = _raw(cfg, "probe", max(start, c0 - 10 * NS), min(end + 60 * NS, c1 + 10 * NS))
        verb = "CREATE OR REPLACE TEMP TABLE brk AS" if i == 0 else "INSERT INTO brk"
        con.sql(f"""{verb} SELECT r.hash, r.sent_ns, count(*) queried,
                   count(*) FILTER (WHERE {own}) own,
                   count(*) FILTER (WHERE NOT {own} AND NOT {ok}) other,
                   count(*) FILTER (WHERE {ok} AND p.result = 'disconnected') gone,
                   count(*) FILTER (WHERE {ok} AND p.result NOT IN ('held', 'not_held', 'disconnected')) noans,
                   count(*) FILTER (WHERE {ok} AND {ans} AND NOT {syn}) lagged,
                   count(*) FILTER (WHERE {ok} AND {ans} AND {syn} AND aw.peer IS NULL) inactive,
                   count(*) FILTER (WHERE {ok} AND {ans} AND {syn} AND aw.peer IS NOT NULL) informative
            FROM {pfc} p JOIN br_r r ON r.hash = p.hash AND r.age_target_s = p.age_target_s::DOUBLE
              AND abs(p.sent_ns - r.sent_ns) < {10 * NS}
            LEFT JOIN sp ON sp.peer = p.peer
            LEFT JOIN actw aw ON aw.peer = p.peer AND aw.w = r.first_seen_ns // {W5}
            LEFT JOIN incl_slot isl ON isl.hash = r.hash
            WHERE isl.slot_ns IS NULL OR isl.slot_ns > r.sent_ns
            GROUP BY 1, 2""")
    con.sql("DROP TABLE IF EXISTS br_r")
    cols = ["queries", "connected", "queried", "own", "other", "gone", "noans", "lagged", "inactive", "informative"]
    row = con.sql("""SELECT count(*), avg(h.peers), avg(b.queried), avg(b.own), avg(b.other), avg(b.gone), avg(b.noans), avg(b.lagged),
                            avg(b.inactive), avg(b.informative)
                     FROM brk b ASOF JOIN hbt h ON b.sent_ns >= h.ns WHERE h.peers > 0""").fetchone()
    out = dict(zip(cols, row))
    out["not_queried"] = out["connected"] - out["queried"]
    con.sql("DROP TABLE IF EXISTS brk")
    return out


def connections_check(con, cfg, start, end, min_up, bad=()):
    """Section V-A: connected nodes over time (heartbeats; mean and the central 95 % of the heartbeat values), the mean
    number of simultaneous connections implied by the recorded connections (time inside the period of every closed
    connection, our own node left out), the size of the M2 sample, the share of the connected nodes that were informative
    for a query at HEAD_AGE (all four conditions of Section IV-B, includable transactions; connected nodes from the
    heartbeat before the query), and the share of the includable transactions that our own full node held at HEAD_AGE."""
    out = {}
    kh = cfg.ages.index(HEAD_AGE)
    hb = _raw(cfg, "heartbeat", start, end)
    mean, q = con.sql(f"SELECT avg(peers), quantile_cont(peers, [0.025, 0.975]) FROM {hb}").fetchone()
    out["peers"] = {"mean": mean, "lo": q[0], "hi": q[1]}
    src = cfg.root / "raw" / "session"
    secs = con.sql(f"""SELECT sum(least(ns, {end}) - greatest(connect_ns, {start})) / 1e9
                       FROM read_parquet('{src}/date=*/*.parquet')
                       WHERE event = 'disconnect' AND NOT is_self AND ns > {start} AND connect_ns < {end}""").fetchone()[0]
    out["session_concurrent"] = secs / ((end - start) / NS)
    out["m2_sampled"] = con.sql(f"""SELECT count(DISTINCT hash) FROM {_raw(cfg, "tx", start, end)}
                                    WHERE m2_sampled AND first_seen_ns >= {start} AND first_seen_ns < {end}""").fetchone()[0]
    answer_level(con, cfg, start, end, min_up, bad=bad, only_e=True)
    con.sql(f"CREATE OR REPLACE TEMP TABLE hbt AS SELECT ns, peers FROM {hb} ORDER BY ns")
    out["breakdown"] = informative_breakdown(con, cfg, start, end, min_up, bad)
    con.sql(f"""CREATE OR REPLACE TEMP TABLE qinf AS SELECT hash, min(sent_ns) sent_ns, count(*) n FROM ansx
                WHERE age_idx = {kh} AND NOT fast AND NOT has_conflict GROUP BY 1""")
    n, inf, conn, ratio = con.sql("""SELECT count(*), avg(q.n), avg(h.peers), avg(q.n / h.peers) FROM qinf q
                                     ASOF JOIN hbt h ON q.sent_ns >= h.ns WHERE h.peers > 0""").fetchone()
    out["informative"] = {"queries": n, "mean": inf, "connected_mean": conn, "ratio": ratio}
    answer_level(con, cfg, start, end, min_up, bad=bad, only_e=True, own=True)  # ansc: answers of our own node
    out["self"] = {c: {"n": n, "held": h} for c, n, h in con.sql(f"""SELECT coalesce(pcls, 'CE'), count(*), avg(h) FROM ansc
        WHERE age_idx = {kh} AND pcls IN ('C', 'E') GROUP BY ROLLUP(pcls)""").fetchall()}
    for t in ("hbt", "qinf"):
        con.sql(f"DROP TABLE IF EXISTS {t}")
    return out


def warmup_rate(con, cfg, start, end):
    """Announcements per connection and second since the connection opened (session warm-up of 10 s):
    for each second k < 120 the recorded announcements and pushes with ms_since_session in [k, k + 1) s, and the
    connections that lasted beyond k + 1 s. One UTC day of connections at a time; our own full node is left out."""
    ann, alive = defaultdict(int), defaultdict(int)
    for c0 in range(start, end, 86400 * NS):
        c1 = min(c0 + 86400 * NS, end)
        sf = _src(files(cfg.root, "session", c0, c1 + 86400 * NS))
        con.sql(f"""CREATE OR REPLACE TEMP TABLE wu_dur AS SELECT peer, connect_ns, (max(ns) - connect_ns) / 1e9 d,
                        bool_or(coalesce(is_self, false)) self FROM {sf}
                    WHERE connect_ns >= {c0} AND connect_ns < {c1} AND connect_ns > 0 GROUP BY 1, 2""")
        for k, n in con.sql("""SELECT k, count(*) FROM wu_dur, range(0, 120) t(k) WHERE d > k + 1 AND NOT self
                               GROUP BY 1""").fetchall():
            alive[int(k)] += n
        con.sql("CREATE OR REPLACE TEMP TABLE wu_self AS SELECT DISTINCT peer FROM wu_dur WHERE self")
        for k, n in con.sql(f"""SELECT ms_since_session // 1000 k, count(*) FROM {_raw(cfg, "ann", c0, c1)}
                                WHERE ms_since_session >= 0 AND ms_since_session < 120000
                                  AND peer NOT IN (SELECT peer FROM wu_self) GROUP BY 1""").fetchall():
            ann[int(k)] += n
    con.sql("DROP TABLE IF EXISTS wu_dur")
    con.sql("DROP TABLE IF EXISTS wu_self")
    return {"ann": dict(sorted(ann.items())), "alive": dict(sorted(alive.items()))}


def hist_quantile(hist, q, disc):
    """Quantile q of the data given as sorted (value, count) pairs, as DuckDB computes it: quantile_disc takes the
    value at 0-based position ceil(n q) - 1, quantile_cont interpolates linearly at position (n - 1) q."""
    n = sum(c for _, c in hist)
    if not n:
        return None

    def at(i):
        acc = 0
        for v, c in hist:
            acc += c
            if i < acc:
                return v

    if disc:
        return at(max(0, math.ceil(n * q) - 1))
    rn = (n - 1) * q
    lo, hi = math.floor(rn), math.ceil(rn)
    a, b = at(lo), at(hi)
    return a + (rn - lo) * (b - a)


def fan_out(con, cfg, start, end):
    """Share of a peer's first deliveries of small type-2 transactions (M2 cohort) that were full pushes rather
    than announcements, per client: the push fan-out rules in Table 1 predict 1/sqrt(n) for Geth and Besu with n
    peers, 3 of 9 for Erigon (3 full, 6 announced) and 0 for Nethermind (remote transactions are announced)."""
    tf = _raw(cfg, "tx", start, end)
    af = _raw(cfg, "ann", start, end + 60 * NS)
    sf = _raw(cfg, "session", start - 7 * 86400 * NS, end)
    return [dict(zip(["client", "peers", "median", "p10", "p90"], r)) for r in con.sql(f"""
        WITH m2 AS (SELECT DISTINCT hash FROM {tf} WHERE m2_sampled AND NOT m1_sampled AND fresh AND type = 2 AND size < 4096
                      AND first_seen_ns >= {start} AND first_seen_ns < {end}),
             a AS (SELECT a.peer, a.kind FROM {af} a JOIN m2 USING (hash) WHERE a.ms_since_session >= 10000),
             pp AS (SELECT peer, count(*) n, avg((kind = 'full')::int) f FROM a GROUP BY 1 HAVING count(*) >= 200),
             s AS (SELECT peer, any_value(client_name) client, bool_or(is_self) self FROM {sf} GROUP BY 1)
        SELECT client, count(*), median(f), quantile_cont(f, 0.1), quantile_cont(f, 0.9) FROM pp JOIN s USING (peer)
        WHERE NOT self AND client IN ({",".join(f"'{c}'" for c in CLIENTS)}) GROUP BY 1 ORDER BY 2 DESC""").fetchall()]


def sender_bootstrap(con, cfg, start, end, min_up, ages=(0, 1, HEAD_AGE, 5, 30), reps=2000, seed=1):
    """95% interval of class-E mean coverage from a bootstrap over senders: transactions of one sender (often a
    bot sending bursts) can be correlated, which the normal approximation over transactions ignores."""
    import numpy as np
    rf = _agg(cfg, "rounds", "sent_ns", start, end)
    tf = _raw(cfg, "tx", start - 600 * NS, end)
    rng = np.random.default_rng(seed)
    out = {}
    for age in ages:
        k = cfg.ages.index(age)
        rows = con.sql(f"""SELECT t."from", sum(r.cov), count(*) FROM {rf} r JOIN {tf} t ON t.hash = r.hash AND t.first_seen_ns = r.first_seen_ns
                           WHERE r.sent_ns >= {start} AND r.sent_ns < {end} AND r.up_s >= {min_up}
                             AND r.class_t = 'E' AND r.age_idx = {k} AND r.n_ans > 0 GROUP BY 1 ORDER BY 1""").fetchall()
        if not rows:
            continue
        s = np.array([x[1] for x in rows], dtype=float)
        n = np.array([x[2] for x in rows], dtype=float)
        boot = np.empty(reps)
        for c in range(0, reps, 50):  # blocks of 50 replicates: the full reps x senders index matrix exceeds the memory cap
            idx = rng.integers(0, len(rows), size=(min(50, reps - c), len(rows)))
            boot[c:c + len(idx)] = s[idx].sum(axis=1) / n[idx].sum(axis=1)
        out[str(age)] = {"mean": float(s.sum() / n.sum()), "lo": float(np.quantile(boot, 0.025)),
                         "hi": float(np.quantile(boot, 0.975)), "n_tx": int(n.sum()), "n_senders": len(rows),
                         "max_tx_per_sender": int(n.max())}
    return out


def m2_spread(con, cfg, start, end, min_up):
    """Spread duration from announcements: per class-E transaction of the M2 cohort, the first grid time at which
    at least a share q of its eligible peers had announced or sent it (censored above the last grid point)."""
    mf = query._files(cfg.root, "m2tx", start, end)
    if not mf:
        return {}
    grid = [float(g) for g in cfg.agg["m2_grid_s"]]
    cols = [f"n_rcv_{g:g}".replace(".", "p") for g in grid]
    rows = con.sql(f"""SELECT n_elig, {", ".join(cols)} FROM {_src(mf)}
                       WHERE first_seen_ns >= {start} AND first_seen_ns < {end} AND up_s >= {min_up}
                         AND class_sel = 'E' AND n_elig > 0""").fetchall()
    out = {"n_tx": len(rows), "grid_s": grid}
    for q in (0.5, 0.9):
        reached = [0] * len(grid)
        for n_elig, *rcv in rows:
            for i, x in enumerate(rcv):
                if x >= q * n_elig:
                    reached[i] += 1
                    break
        cum, acc = [], 0
        for v in reached:
            acc += v
            cum.append(acc / len(rows) if rows else None)
        out[str(q)] = cum  # share of transactions that reached q of their peers by each grid time
    return out


def propagation_ci(con, cfg, start, end, min_up, reps=1000, seed=1, bad=()):
    """95% intervals for the propagation-time summaries of query.timing (same rows: M2 cohort, class C, at least
    10 eligible active non-Erigon peers): median time to 50% and 90% of peers, and the share of transactions that
    reached 99% within 30 s, from resampling senders."""
    import numpy as np
    mf = query._files(cfg.root, "m2tx", start, end)
    tf = _raw(cfg, "tx", start - 600 * NS, end)
    rows = con.sql(f"""SELECT t.sender, m.t50_ms, m.t90_ms, m.t99_ms FROM {_src(mf)} m
        JOIN (SELECT hash, any_value("from") sender FROM {tf} GROUP BY 1) t USING (hash)
        WHERE m.first_seen_ns >= {start} AND m.first_seen_ns < {end} AND m.up_s >= {min_up} AND m.n_spread >= 10
          AND ((m.class_sel = 'E' AND m.clean_sel) OR (m.hash, m.first_seen_ns) IN (SELECT hash, first_seen_ns FROM {zt_clean(con, cfg, start - 600 * NS, end)})) AND {hour_ok("m.first_seen_ns", bad)}
        ORDER BY m.hash, m.first_seen_ns""").fetchall()
    senders = {}
    sid = np.array([senders.setdefault(r[0], len(senders)) for r in rows])
    out = {"n_tx": len(rows), "senders": len(senders)}
    pv = np.full(len(senders), 1 / len(senders))

    def weights():  # draws per sender, in blocks of 50 replicates; the same seed gives every column the same draws
        rng = np.random.default_rng(seed)
        for c in range(0, reps, 50):
            yield from rng.multinomial(len(senders), pv, size=min(50, reps - c))

    for k, col in (("0.5", 1), ("0.9", 2), ("0.99", 3)):
        v = np.array([np.nan if r[col] is None else float(r[col]) for r in rows])
        ok = ~np.isnan(v)
        order = np.argsort(v[ok])
        vs, ss = v[ok][order], sid[ok][order]
        meds, reached = [], []
        for w in weights():
            wt = w[ss]
            cw = np.cumsum(wt)
            meds.append(vs[np.searchsorted(cw, cw[-1] / 2)])
            reached.append(wt.sum() / w[sid].sum())
        out[k] = {"median_ms": float(np.median(vs)), "median_lo": float(np.quantile(meds, 0.025)),
                  "median_hi": float(np.quantile(meds, 0.975)), "reached": float(ok.mean()),
                  "reached_lo": float(np.quantile(reached, 0.025)), "reached_hi": float(np.quantile(reached, 0.975))}
    return out


def private_ci(con, cfg, start, end, m3_min_up, seed=1):
    """95% intervals for the private-flow shares of query.private from resampling blocks."""
    import numpy as np
    fs = query._files(cfg.root, "blocks", start, end)
    rows = con.sql(f"""SELECT n_txs, n_seen_before, private_share FROM {_src(fs)}
                       WHERE slot_ns >= {start} AND slot_ns < {end} AND up_s >= {m3_min_up} ORDER BY slot_ns""").fetchall()
    rng = np.random.default_rng(seed)
    ntx = [r[0] for r in rows]
    lo, hi = cluster_ci([r[0] - r[1] for r in rows], ntx, rng)
    sh = [r[2] for r in rows if r[2] is not None]
    blo, bhi = cluster_ci(sh, [1] * len(sh), rng)
    return {"n_blocks": len(rows), "pooled_lo": lo, "pooled_hi": hi, "block_mean_lo": blo, "block_mean_hi": bhi}


def representativeness(per_client_cov, observer_peers, path=HERE / "data" / "crawler_mix.json"):
    """Client mix of the observer's peers in the analysis period (observer_peers: distinct nodes per client) against
    the reachable mainnet nodes recorded by the topology crawler (fixed snapshot written by crawler_mix.py), and
    class-E coverage at HEAD_AGE reweighted to either mix. The reweighting assumes that nodes of one client hold the
    same transactions whether or not we reach them. The overlap of observer and crawler nodes needs node IDs, which
    only crawler_mix.py reads; it refers to the period that crawler_mix.py was run for (overlap_hours), which must be
    the analysis period."""
    if not path.exists():
        return {}
    mix = json.loads(path.read_text())
    cl = mix["clients"]
    crawl = sum(cl[c]["crawler"] for c in CLIENTS)
    obs = sum(observer_peers.get(c, 0) for c in CLIENTS)
    cov = {x["client"]: x["mean"] for x in per_client_cov}
    t0, t1 = (dt.datetime.fromisoformat(mix[k]) for k in ("from_utc", "to_utc"))
    out = {"snapshot_utc": mix["snapshot_utc"], "crawler_nodes": crawl, "mainnet_nodes": mix["mainnet_total"], "observer_nodes": obs,
           "overlap_hours": (t1 - t0).total_seconds() / 3600,
           "observer_in_crawler": sum(cl[c]["observer_in_crawler"] for c in CLIENTS), "clients": {}}
    for c in CLIENTS:
        out["clients"][c] = {"crawler_share": cl[c]["crawler"] / crawl, "observer_share": observer_peers.get(c, 0) / obs,
                             "reached_share": cl[c]["observer_in_crawler"] / cl[c]["crawler"] if cl[c]["crawler"] else None,
                             "cov_Eh": cov.get(c), "crawler": cl[c]["crawler"]}
        for k in ("analysed", "with_version", "on_analysed_line", "most_common", "most_common_n", "continents"):
            out["clients"][c][k] = cl[c].get(k)
    out["crawler_other"] = cl.get("other", {}).get("crawler", 0)
    out["crawler_unknown"] = mix.get("unknown")  # mainnet nodes without a recorded client version (Table I)
    out["cov_Eh_observer_mix"] = sum(out["clients"][c]["observer_share"] * cov[c] for c in CLIENTS)
    out["cov_Eh_crawler_mix"] = sum(out["clients"][c]["crawler_share"] * cov[c] for c in CLIENTS)
    return out


def body_path_mix(con, cfg, start, end):
    """Class mix of M1 transactions by where their body came from: our node or a full push, versus a fetch from a
    peer. Explains why the classified part of the M2 cohort (bodies only via the default path) has more class E."""
    tf = _raw(cfg, "tx", start, end)
    return [dict(zip(["path", "n", "E", "N", "U", "R"], r)) for r in con.sql(f"""
        SELECT CASE WHEN body_src IN ('rpc', 'full') THEN 'node_or_push' ELSE 'peer_fetch' END, count(*),
               avg((class_at_select = 'E')::int), avg((class_at_select = 'N')::int),
               avg((class_at_select = 'U')::int), avg((class_at_select = 'R')::int)
        FROM {tf} WHERE first_seen_ns >= {start} AND first_seen_ns < {end} AND m1_sampled AND fresh
          AND class_at_select <> '' GROUP BY 1 ORDER BY 1""").fetchall()]


def population(con, cfg, start, end):
    sf = _raw(cfg, "session", start, end)
    r = con.sql(f"""SELECT client_name, count(DISTINCT peer), count(*) FILTER (WHERE event = 'connect')
                    FROM {sf} WHERE ns >= {start} AND ns < {end} AND NOT is_self GROUP BY 1 ORDER BY 2 DESC""").fetchall()
    eth = con.sql(f"""SELECT eth_version, count(DISTINCT peer) FROM {sf} WHERE ns >= {start} AND ns < {end}
                      AND NOT is_self AND event = 'connect' GROUP BY 1 ORDER BY 1""").fetchall()
    total = con.sql(f"SELECT count(DISTINCT peer) FROM {sf} WHERE ns >= {start} AND ns < {end} AND NOT is_self").fetchone()[0]
    return {"distinct_peers": {c: n for c, n, _ in r}, "sessions": {c: s for c, _, s in r},
            "distinct_total": total,  # a node that changed its client name counts once here, in every client above
            "eth_versions": {str(v): n for v, n in eth}}


STALE_HEAD_S = 60  # our node's head older than this (five missed slots): its chain state is outdated


def handshakes(con, cfg, start, end):
    """Failed connection attempts of the observer by reason, summed from the heartbeats of the period (Section IV-A:
    why the observer holds a few hundred connections at a time), and the configured connection limit."""
    tot = {}
    for (j,) in con.sql(f"""SELECT hs_fail_reasons FROM {_raw(cfg, "heartbeat", start, end)} WHERE ns >= {start} AND ns < {end}
                            AND hs_fail_reasons IS NOT NULL AND hs_fail_reasons <> ''""").fetchall():
        for k, v in json.loads(j).items():
            # network errors carry the remote address ("read tcp a.b.c.d:p->..."): keep only the kind of error, as
            # results.json must hold no addresses
            k = re.split(r"\s(?:tcp|tcp4|tcp6|udp)\s", k)[0] if re.search(r"\d+\.\d+\.\d+\.\d+|\[[0-9a-fA-F:]+\]", k) else k
            tot[k] = tot.get(k, 0) + v
    return {"reasons": tot, "failed": sum(tot.values()), "max_peers": int(cfg.raw["p2p"]["max_peers"])}


def outage_windows(cfg, start, end):
    """Heartbeat outages of the observer inside the period (agg/gaps) and times in which our node lagged behind the
    chain (head older than STALE_HEAD_S, from the head time until the last such heartbeat), each extended by
    min_uptime_s, during which first sights are excluded: the classes rest on the chain state of our node."""
    up = int(cfg.agg["min_uptime_s"]) * NS
    con = duckdb.connect()
    out = []
    gp = cfg.root / "agg" / "gaps" / "gaps.parquet"
    if gp.exists():
        out += con.sql(f"""SELECT start_ns, end_ns FROM read_parquet('{gp}') WHERE kind = 'outage'
                           AND end_ns >= {start} AND start_ns < {end} ORDER BY 1""").fetchall()
    rows = con.sql(f"""SELECT ns, head_age_ms FROM {_raw(cfg, "heartbeat", start - 86400 * NS, end)}
                       WHERE ns >= {start - 86400 * NS} AND ns < {end} AND head_age_ms > {STALE_HEAD_S * 1000}
                       ORDER BY ns""").fetchall()
    cur = None
    for ns, age in rows:
        a = ns - int(age) * 1_000_000
        if cur and a <= cur[1] + 60 * NS:
            cur[1] = ns
        else:
            cur = [a, ns]
            out.append(cur)
    return sorted((int(a), int(b) + up) for a, b in out if b + up >= start and a < end)


def excluded_hours(outages, start, end):
    """UTC hours of the period that overlap an outage. The classes rest on the chain state that the observer reads from
    our node, which is unreliable around an outage (stale state turns executable transactions into class N), so all
    results per class leave these hours out, as the daily figure always did."""
    return [h for h in range(start // HOUR * HOUR, end, HOUR) if any(a < h + HOUR and b > h for a, b in outages)]


def hour_ok(col, bad):
    """SQL condition: the time `col` (ns) lies outside the hours `bad` (excluded_hours)."""
    return f"{col} // {HOUR} * {HOUR} NOT IN ({','.join(map(str, bad))})" if bad else "TRUE"


def session_lengths(cfg, start, end):
    """Connections of the observer that ended inside the period (Section IV-A: churn). A connection lasts from the eth
    handshake to the disconnect; those shorter than one minute are mostly rejected right away with "too many peers"
    and count separately. The observer never ends a connection itself, so every reason comes from the remote node or
    the network. Geth disconnects a random node with "useless peer" every 3 to 7 minutes once full (eth/dropper.go).
    Our own node is excluded."""
    src = cfg.root / "raw" / "session"
    con = duckdb.connect()
    con.sql(f"""CREATE TEMP TABLE d AS SELECT client_name, reason, (ns - connect_ns) / {60 * NS} AS mins
                FROM read_parquet('{src}/date=*/*.parquet')
                WHERE event = 'disconnect' AND NOT is_self AND ns >= {start} AND ns < {end}""")
    n, med = con.sql("SELECT count(*), quantile_cont(mins, 0.5) FROM d WHERE mins >= 1").fetchone()
    total, short, short_tmp = con.sql("""SELECT count(*), count(*) FILTER (WHERE mins < 1),
                                         count(*) FILTER (WHERE mins < 1 AND reason = 'too many peers') FROM d""").fetchone()
    geth, geth_useless = con.sql("""SELECT count(*), count(*) FILTER (WHERE reason = 'useless peer')
                                    FROM d WHERE mins >= 1 AND client_name = 'geth'""").fetchone()
    # established connections in the period, and those to a node never connected before (since the first recorded run)
    connects, first = con.sql(f"""WITH c AS (SELECT peer, ns FROM read_parquet('{src}/date=*/*.parquet')
                                             WHERE event = 'connect' AND NOT is_self AND ns < {end}),
                                       f AS (SELECT peer, min(ns) AS f FROM c GROUP BY 1)
                                  SELECT (SELECT count(*) FROM c WHERE ns >= {start}),
                                         (SELECT count(*) FROM f WHERE f >= {start})""").fetchone()
    return {"n": n, "median_min": med, "per_hour": n / ((end - start) / HOUR), "total": total, "short": short,
            "short_too_many": short_tmp, "geth": geth, "geth_useless": geth_useless, "connects": connects,
            "first_connects": first, "days": (end - start) / (86400 * NS)}


def dumpster_period(cfg, start, end):
    """Mempool Dumpster cross-check for the analysis period. If the period consists of whole UTC days and the
    daily job (mc_agg.dumpster) has written all of them, the daily aggregates are summed; delay quantiles cannot be
    summed, so the daily medians are kept. Otherwise the period result data/dumpster_crosscheck.json is used."""
    base = cfg.root / "external" / "mempool-dumpster" / "results"
    day = 86400 * NS
    days = []
    if start % day == 0 and end % day == 0:
        days = [dt.datetime.fromtimestamp(t / NS, dt.timezone.utc).strftime("%Y-%m-%d") for t in range(start, end, day)]
    if days and all((base / f"{d}.json").exists() for d in days):
        js = [json.loads((base / f"{d}.json").read_text()) for d in days]
        out = {"from_ns": start, "to_ns": end, "days": days, "source": "daily"}
        for k in ("dumpster", "blocks", "dumpster_side"):
            out[k] = {f: sum(j[k][f] for j in js) for f in js[0][k]}
        rename = {"E, in a block": "in a block before first sight"}  # label of mc_agg.dumpster before 2026-10-27
        cls = {}
        for j in js:
            for c in j["classes"]:
                name = rename.get(c["class"], c["class"])
                acc = cls.setdefault(name, {"class": name, "n": 0, "in_dumpster": 0, "included": 0,
                                            "included_not_in_dumpster": 0})
                for f in ("n", "in_dumpster", "included", "included_not_in_dumpster"):
                    acc[f] += c.get(f, 0)
        out["classes"] = sorted(cls.values(), key=lambda c: -c["n"])
        out["delay_ms"] = {"n": sum(j["delay_ms"]["n"] for j in js), "daily_median": [j["delay_ms"]["median"] for j in js]}
        return out
    p = HERE / "data" / "dumpster_crosscheck.json"
    return {**json.loads(p.read_text()), "source": "period"} if p.exists() else {}


# ------------------------------------------------------------------------------------------------ figures

AGE_TICKS = [0.5, 1, 2, 5, 10, 30, 60, 120, 300]
WIDTH = 3.5  # IEEE column width (in)


def plot_style():
    """Plain journal style: serif text like the paper body, ticks inside on all four sides, light dotted grid,
    square legend frame. Fonts are embedded as TrueType."""
    plt.rcParams.update({
        "font.family": "serif", "font.serif": ["Liberation Serif", "Times New Roman", "DejaVu Serif"],
        "mathtext.fontset": "stix", "font.size": 8, "axes.labelsize": 8, "legend.fontsize": 7,
        "xtick.labelsize": 7, "ytick.labelsize": 7, "axes.linewidth": 0.6, "lines.linewidth": 1.0,
        "lines.markersize": 3, "xtick.direction": "in", "ytick.direction": "in", "xtick.top": True,
        "ytick.right": True, "xtick.major.width": 0.6, "ytick.major.width": 0.6, "xtick.minor.visible": False,
        "axes.grid": True, "grid.linestyle": ":", "grid.linewidth": 0.4, "grid.color": "0.7",
        "legend.fancybox": False, "legend.edgecolor": "black", "legend.framealpha": 1.0,
        "legend.borderpad": 0.3, "legend.handlelength": 2.4, "patch.linewidth": 0.5, "pdf.fonttype": 42})


def age_axis(ax, label="Time after first observation (s)"):
    ax.set_xscale("log")
    ax.set_xticks(AGE_TICKS)
    ax.set_xticklabels([f"{t:g}" for t in AGE_TICKS])
    ax.minorticks_off()
    ax.set_xlabel(label)


def _save(fig, path, gap_in=None, left_in=None):
    fig.tight_layout(pad=0.2)
    if left_in is not None:  # extra left margin in inches: tight_layout left the y label of Fig. 3 partly outside
        d = left_in / fig.get_figwidth()
        for ax in fig.axes:
            p = ax.get_position()
            ax.set_position([p.x0 + d, p.y0, p.width - d, p.height])
    if gap_in is not None:  # distance between two stacked panels, in inches
        lo, up = sorted(fig.axes, key=lambda a: a.get_position().y0)
        h = fig.get_figheight()
        add = gap_in / h - (up.get_position().y0 - lo.get_position().y1)
        pu, pl = up.get_position(), lo.get_position()
        up.set_position([pu.x0, pu.y0 + add / 2, pu.width, pu.height - add / 2])
        lo.set_position([pl.x0, pl.y0, pl.width, pl.height - add / 2])
    fig.savefig(path)
    plt.close(fig)


# every class keeps the colour and marker of CLASS_STYLE, as in Fig. 3
DAILY_PANELS = ((("C", "C"), ("EPending", "E, 1-15")),
                (("EDeep", "E, $\\geq$16"), ("U", "U"), ("R", "R"), ("N", "N")))
DAILY_MIN_TX = 5  # hours with fewer transactions of a class are left out of the daily figure
DAILY_GAP_IN = 0.30  # distance between the two panels (in), room for the label of panel (b)


def fig_daily(classes, outages, path):
    """Hourly consistency at HEAD_AGE per UTC day: median (marker), interquartile range (thick bar) and 10th to 90th
    percentile (thin bar) of the hours; hours that overlap an outage window or hold fewer than DAILY_MIN_TX transactions
    of the class are left out."""
    import numpy as np

    def vals(c, d):
        return [p["cov"] for p in classes[c]["hourly"] if p["n_tx"] >= DAILY_MIN_TX
                and dt.datetime.fromtimestamp(p["t_ns"] / NS, dt.timezone.utc).date() == d
                and not any(a < p["t_ns"] + HOUR and b > p["t_ns"] for a, b in outages)]
    days = sorted({dt.datetime.fromtimestamp(p["t_ns"] / NS, dt.timezone.utc).date() for p in classes["C"]["hourly"]})
    fig, (top, bot) = plt.subplots(2, 1, sharex=True, figsize=(WIDTH, 2.25), gridspec_kw={"hspace": 0.12, "height_ratios": [1, 2]})
    handles = []
    for ax, panel in ((top, DAILY_PANELS[0]), (bot, DAILY_PANELS[1])):
        step = 0.2
        for i, (c, label) in enumerate(panel):
            col, mk, _ = CLASS_STYLE[c]
            off = (i - (len(panel) - 1) / 2) * step
            for k, d in enumerate(days):
                v = vals(c, d)
                if len(v) < 3:
                    continue
                p10, q1, med, q3, p90 = np.percentile(v, [10, 25, 50, 75, 90])
                ax.plot([k + off] * 2, [p10, p90], color=col, lw=0.5, solid_capstyle="butt", zorder=2)
                ax.plot([k + off] * 2, [q1, q3], color=col, lw=1.6, solid_capstyle="butt", zorder=3)
                ax.plot(k + off, med, marker=mk, ms=3, color=col, mec=col if mk in "xX+" else "white", mew=0.3, ls="none",
                        zorder=4)
            handles.append(matplotlib.lines.Line2D([], [], color=col, marker=mk, ms=3.5, lw=1.6, label=label))
        ax.grid(axis="x", visible=False)
    top.set_ylim(0.96, 1.0)
    top.set_yticks([0.96, 0.98, 1.0])
    bot.set_ylim(0, 1)
    top.tick_params(axis="x", labelbottom=False)
    bot.set_xlim(-0.6, len(days) - 0.4)
    bot.set_xticks(range(len(days)))
    # month only below the first labelled day of each month, the year only below the first label; beyond 20 days only
    # every second day is labelled, as two-digit labels of neighbouring days touch at this width
    step = 2 if len(days) > 20 else 1
    labels, last = [], None
    for i, d in enumerate(days):
        if i % step:
            labels.append("")
        else:
            labels.append(d.strftime("%-d\n%b %Y") if last is None else d.strftime("%-d\n%b") if d.month != last.month
                          else d.strftime("%-d"))
            last = d
    bot.set_xticklabels(labels)
    fig.supylabel("Hourly consistency", fontsize=8, x=0.02)
    leg = top.legend(handles=handles, loc="lower right", bbox_to_anchor=(1.0, 1.0), ncol=6, frameon=False,
                     columnspacing=0.8, handlelength=1.2, handletextpad=0.3, borderaxespad=0.1)
    fig.canvas.draw()
    # panel labels above each panel, referred to in the caption; (a) on the level of the legend of the classes
    lb = leg.get_window_extent().transformed(top.transAxes.inverted())
    top.text(0.0, (lb.y0 + lb.y1) / 2, "(a)", transform=top.transAxes, fontsize=8, ha="left", va="center")
    bot.text(0.0, 1.03, "(b)", transform=bot.transAxes, fontsize=8, ha="left", va="bottom")
    fig.canvas.draw()
    _save(fig, path, gap_in=DAILY_GAP_IN)


def fig_classes(classes, path):
    """Mean coverage per class at active nodes for every query, plotted at the mean send age of the query (points
    with at least 100 transactions: at late ages only long-lived, atypical transactions remain)."""
    fig, ax = plt.subplots(figsize=(WIDTH, 1.5))
    for c in CLASS_FIG:
        col, mk, ls = CLASS_STYLE[c]
        pts = [p for p in classes[c]["by_age"] if p["cov"] is not None and p["n_tx"] >= 100 and p["send_s"] > 0.3]
        if pts:
            ax.plot([p["send_s"] for p in pts], [p["cov"] for p in pts], color=col, ls=ls, marker=mk, label=c)
    age_axis(ax)
    ax.set_ylim(0, 1)
    ax.set_ylabel("Consistency")
    ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=6, frameon=False, columnspacing=1.0,
              handlelength=2.6, handletextpad=0.4)
    _save(fig, path, left_in=0.08)


def fig_clients(cov_client, m2, act, path):
    fig, axes = plt.subplots(1, 2, figsize=(2 * WIDTH, 2.0), sharey=True)
    for i, c in enumerate(CLIENTS):
        pts = [p for p in cov_client.get(c, []) if p.get("mean") is not None and p["n"] >= 30]
        if pts:
            axes[0].plot([act[str(p["age_s"])] for p in pts], [p["mean"] for p in pts], color=CLIENT_COLOR[c],
                         ls=STYLES[i], marker=MARKERS[i], label=CLIENT_LABEL[c])
        mp = [p for p in m2.get(c, []) if p.get("mean") is not None and p["n"] >= 30]
        if mp:
            axes[1].plot([p["t_s"] for p in mp], [p["mean"] for p in mp], color=CLIENT_COLOR[c], ls=STYLES[i],
                         marker=MARKERS[i], label=CLIENT_LABEL[c])
    axes[0].set_ylim(0, 1)
    age_axis(axes[0])
    axes[1].set_xscale("log")
    axes[1].set_xticks([0.25, 0.5, 1, 2, 5, 10, 30])
    axes[1].set_xticklabels(["0.25", "0.5", "1", "2", "5", "10", "30"])
    axes[1].minorticks_off()
    axes[1].set_xlabel("Time after first observation (s)")
    axes[0].set_ylabel("Mean coverage, class E")
    axes[0].legend(loc="lower left")
    _save(fig, path)


def fig_ecdf(ecdf, path):
    fig, ax = plt.subplots(figsize=(WIDTH, 1.75))
    for i, age in enumerate(("0", "1", str(HEAD_AGE))):
        v = ecdf.get(age, [])
        if v:
            n = len(v)
            ax.step(v, [(j + 1) / n for j in range(n)], where="post", color=SLOT[i], ls=STYLES[i],
                    label=f"query at {age} s")
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.set_xlabel("Coverage of a class-E transaction")
    ax.set_ylabel("Share of transactions")
    ax.legend(loc="upper left")
    _save(fig, path)


def fig_peers(rates, path):
    """Share of class-E transactions each peer held at HEAD_AGE, one box per client (whiskers: 5th and 95th
    percentile, points: peers outside)."""
    fig, ax = plt.subplots(figsize=(WIDTH, 1.75))
    data = [[r["rate"] for r in rates if r["client"] == c] for c in CLIENTS]
    ax.boxplot(data, whis=(5, 95), widths=0.5, medianprops={"color": "black", "linewidth": 1.0},
               flierprops={"marker": "o", "markersize": 2.5, "markerfacecolor": "none", "markeredgewidth": 0.5})
    ax.set_xticks(range(1, len(CLIENTS) + 1))
    ax.set_xticklabels([f"{CLIENT_LABEL[c]} ({len(d)})" for c, d in zip(CLIENTS, data)])
    ax.grid(axis="x", visible=False)
    ax.tick_params(axis="x", top=False)
    ax.set_ylim(-0.02, 1.02)
    ax.set_ylabel(f"Share held at {HEAD_AGE} s, class E")
    _save(fig, path)


def fig_first_seconds(classes, path):
    """Mean coverage per class at active nodes in the first FIRST_S seconds, the queries grouped by their send age in
    steps of 100 ms (bins with at least 30 transactions)."""
    fig, ax = plt.subplots(figsize=(WIDTH, 1.5))
    for c in CLASS_FIG:
        col, _, ls = CLASS_STYLE[c]
        pts = [b for b in classes[c]["first_seconds_fine"] if b["n"] >= 30]
        if pts:
            ax.plot([b["bin_s"] + 0.05 for b in pts], [b["cov"] for b in pts], color=col, ls=ls, label=c)
    ax.set_xlim(0, FIRST_S)
    ax.set_ylim(0, 1)
    ax.set_xlabel("Time after first observation (s)")
    ax.set_ylabel("Consistency")
    ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=6, frameon=False, columnspacing=1.0,
              handlelength=2.6, handletextpad=0.4)
    _save(fig, path)


def fig_forwarding(fg, t90_ms, path):
    """M2: share of the nodes of each client that forwarded a class C transaction to us over the time since our first
    observation; the vertical line marks the median of T_0.9."""
    g = fg["grid"]
    fig, ax = plt.subplots(figsize=(WIDTH, 1.55))
    for i, c in enumerate(CLIENTS):
        ax.plot(g, fg["C"][c], color=CLIENT_COLOR[c], ls=STYLES[i], marker=MARKERS[i], ms=3,
                label=f"{CLIENT_LABEL[c]}\n({fg['C']['nodes'][c]:.0f})")
    ax.axvline(t90_ms / 1000, color="0.35", lw=0.7)
    ax.text(t90_ms / 1000 * 1.04, 0.32, r"$T_{0.9}$", fontsize=7, color="0.2")
    ax.set_xscale("log")
    ax.set_xlim(g[0], g[-1])
    ax.set_xticks(g)
    ax.set_xticklabels([f"{x:g}" for x in g])
    ax.minorticks_off()
    ax.set_ylim(0, 1)
    ax.set_xlabel("Time after first observation (s)")
    ax.set_ylabel("Share of nodes")
    ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=5, frameon=False, columnspacing=0.8,
              handlelength=2.0, handletextpad=0.3)
    fig.tight_layout(pad=0.2)
    fig.subplots_adjust(left=fig.subplotpars.left + 0.03)  # keep the y label inside the low figure
    fig.savefig(path)
    plt.close(fig)


def fig_timing(fs_client, path):
    """Coverage of clean class-E transactions among the gossip-active peers of each client in the first 3 s
    (M1, rounds binned by measured send time)."""
    fig, ax = plt.subplots(figsize=(WIDTH, 1.75))
    for i, c in enumerate(CLIENTS):
        pts = [b for b in fs_client.get(c, []) if b["n"] >= 30]
        if pts:
            ax.plot([b["bin_s"] + 0.05 for b in pts], [b["cov"] for b in pts], color=CLIENT_COLOR[c], ls=STYLES[i],
                    label=CLIENT_LABEL[c])
    ax.set_xlim(0, FIRST_S)
    ax.set_xlabel("Time after first observation (s)")
    ax.set_ylabel("Coverage, class C")
    ax.legend(loc="lower right")
    _save(fig, path)


def fig_missing(mc, path):
    """Clean transactions at HEAD_AGE by the number of answering peers that did not hold them: over all peers, and without
    the peers that missed more than 10% of the clean questions of the hour."""
    if not mc.get("n_all"):
        return
    import numpy as np
    buckets = mc["buckets"]
    x = np.arange(len(buckets))
    fig, ax = plt.subplots(figsize=(WIDTH, 1.7))
    for i, (v, lab, face, hatch) in enumerate((("all", "all nodes", "0.55", None),
                                               ("without_bad", "without nodes that hold almost nothing", "white", "////"))):
        tot = mc[f"n_{v}"]
        ax.bar(x + (i - 0.5) * 0.36, [mc[v].get(b, 0) / tot for b in buckets], width=0.36, color=face,
               edgecolor="black", hatch=hatch, label=lab)
    ax.set_xticks(x)
    ax.set_xticklabels(["0", "1", "2–3", "4–10", ">10"])
    ax.grid(axis="x", visible=False)
    ax.tick_params(axis="x", top=False)
    ax.set_xlabel("Nodes that did not hold the transaction")
    ax.set_ylabel("Share of transactions")
    ax.set_ylim(0, 1)
    ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=2, columnspacing=1.0)
    _save(fig, path)


def fig_propagation(prop, path):
    """Propagation time: share of class-E transactions (M2 cohort) whose announcements had reached us from 50%,
    90% and 99% of their eligible gossip-active peers (without Erigon) by time t after first sight."""
    fig, ax = plt.subplots(figsize=(WIDTH, 1.75))
    for i, q in enumerate(("0.5", "0.9", "0.99")):
        v = prop.get(q)
        if v:
            ax.plot([p["t_ms"] / 1000 for p in v["points"]], [p["share"] for p in v["points"]], color=SLOT[i],
                    ls=STYLES[i], marker=MARKERS[i], markersize=2.5, label=f"{int(round(float(q) * 100))}% of nodes")
    ax.set_xscale("log")
    ax.set_xticks([0.01, 0.1, 1, 10, 30])
    ax.set_xticklabels(["0.01", "0.1", "1", "10", "30"])
    ax.minorticks_off()
    ax.set_ylim(0, 1)
    ax.set_xlabel("Time after first observation (s)")
    ax.set_ylabel("Share of transactions")
    ax.legend(loc="lower right")
    _save(fig, path)


def fig_hourly(series1, series5, path):
    fig, ax = plt.subplots(figsize=(WIDTH, 1.75))
    for i, (s, lab) in enumerate(((series1, "1 s"), (series5, f"{HEAD_AGE} s"))):
        pts = [p for p in s if p.get("mean") is not None and p["n"] >= 30]
        if pts:
            x = [dt.datetime.fromtimestamp(p["t_ns"] / NS, dt.timezone.utc) for p in pts]
            ax.plot(x, [p["mean"] for p in pts], color=SLOT[i], ls=STYLES[i], marker=MARKERS[i], label=f"age {lab}")
    ax.xaxis.set_major_formatter(matplotlib.dates.DateFormatter("%H:%M", tz=dt.timezone.utc))
    ax.set_xlabel("Hour (UTC)")
    ax.set_ylabel("Mean coverage, class E")
    ax.legend(loc="lower right")
    _save(fig, path)


# ------------------------------------------------------------------------------------------------ numbers

def fmt(v, d=3):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return "n/a"
    if isinstance(v, float):
        return f"{v:.{d}f}"
    # thin space as thousands separator from five digits on, as siunitx does by default
    return f"{v:,}".replace(",", "\\,") if abs(v) >= 10000 else str(v)


def ci(v, lo, hi, d=3, scale=1.0, unit=""):
    """A value with its 95% interval as superscript and subscript deviations, e.g. $0.986^{+0.001}_{-0.001}$. Up to two
    more decimals are used if the smaller deviation would otherwise round to zero."""
    if v is None or lo is None or hi is None:
        return "n/a"
    dev = min(hi - v, v - lo) * scale
    for _ in range(2):
        if dev <= 0 or round(dev, d) > 0:
            break
        d += 1
    return f"${scale * v:.{d}f}^{{+{scale * (hi - v):.{d}f}}}_{{-{scale * (v - lo):.{d}f}}}${unit}"


def pct(v, d=1):
    return "n/a" if v is None else f"{100 * v:.{d}f}\\,\\%"


def numbers(r) -> dict:
    N = {}
    ev, cov = r["evaluation"], r["coverage"]
    N["PeriodStart"] = r["from_utc"]
    N["PeriodEnd"] = r["to_utc"]
    N["PeriodHours"] = f"{r['hours']:.0f}" if abs(r["hours"] - round(r["hours"])) < 1e-6 else f"{r['hours']:.1f}"
    N["ExcludedHours"] = str(len(r.get("excluded_hours", [])))  # hours left out: outage of the observer or stale head
    days = round(r["hours"] / 24)  # whole days of the period, as a word in the text
    words = "zero one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen nineteen".split()
    words += ["twenty"] + [f"twenty-{w}" for w in words[1:10]] + ["thirty"] + [f"thirty-{w}" for w in words[1:10]]
    N["PeriodDaysWord"] = dict(enumerate(words)).get(days, str(days))
    p = ev.get("peers", {})
    N["PeersMean"] = f"{p.get('mean', 0):.0f}"
    N["PeersMin"] = fmt(p.get("min"))
    N["PeersMax"] = fmt(p.get("max"))
    hs = r.get("handshakes")
    if hs:
        N["MaxPeersCfg"] = str(hs["max_peers"])
        N["HandshakeFailMillion"] = f"{hs['failed'] / 1e6:.1f}"
        N["HandshakeTooManyShare"] = pct(hs["reasons"].get("remote: too many peers", 0) / hs["failed"], 0)
    N["EthSixtyNineNodes"] = fmt(r["population"]["eth_versions"].get("69", 0))
    for c in CLIENTS + ["other"]:
        N[f"PeersMean{c.capitalize()}"] = f"{p.get('mean_by_client', {}).get(c, 0):.0f}"
    pop = r["population"]
    N["DistinctPeers"] = fmt(pop["distinct_total"])
    if r.get("sessions", {}).get("median_min") is not None:
        N["SessionMedianMin"] = fmt(round(r["sessions"]["median_min"]))
    se = r.get("sessions", {})
    if se.get("per_hour") is not None:
        N["SessionCount"] = fmt(se["n"])
        N["SessionPerHour"] = f"{se['per_hour']:.0f}"
        N["SessionTurnoverShare"] = pct(se["per_hour"] / p["mean"], 0)  # share of the mean connections ending per hour
        N["SessionShortShare"] = pct(se["short"] / se["total"], 0)
        N["SessionShortTooManyShare"] = pct(se["short_too_many"] / se["short"], 0)
        N["SessionGethUselessShare"] = pct(se["geth_useless"] / se["geth"], 0)
    if se.get("connects"):
        N["ConnectCount"] = fmt(se["connects"])
        if hs:
            N["ConnectAttemptsMillion"] = f"{(hs['failed'] + se['connects']) / 1e6:.1f}"
        N["FirstConnectShare"] = pct(se["first_connects"] / se["connects"], 0)
        N["NewNodesPerDay"] = f"{se['first_connects'] / se['days']:.0f}"
    for c in CLIENTS:
        N[f"DistinctPeers{c.capitalize()}"] = fmt(pop["distinct_peers"].get(c, 0))
    tx = ev.get("transactions", {})
    N["TxSeen"] = fmt(r["tx_distinct"]["seen"])  # distinct hashes; the heartbeat counters count every sighting
    N["TxSeenMillion"] = f"{tx.get('seen', 0) / 1e6:.1f}"
    N["TxFresh"] = fmt(tx.get("fresh"))
    N["FreshShare"] = pct(tx.get("fresh_share"))
    N["TxSampled"] = fmt(r["tx_distinct"]["sampled"])
    cn = r.get("connections")
    if cn:
        N["MTwoSampled"] = fmt(cn["m2_sampled"])
        N["PeersLo"] = fmt(round(cn["peers"]["lo"]))
        N["PeersHi"] = fmt(round(cn["peers"]["hi"]))
        N["SessionConcurrent"] = f"{cn['session_concurrent']:.0f}"
        N["InformativeShare"] = pct(cn["informative"]["ratio"], 0)
        N["InformativeMean"] = f"{cn['informative']['mean']:.0f}"
        N["SelfCovIncl"] = pct(cn["self"]["CE"]["held"], 1)
        N["SelfCovC"] = pct(cn["self"]["C"]["held"], 2)
        bk = cn.get("breakdown")
        if bk:  # shares of the connected nodes per query (Section V-A)
            for k, name in (("other", "Other"), ("lagged", "Lag"), ("inactive", "Inactive"), ("noans", "NoAns")):
                N[f"Brk{name}Share"] = pct(bk[k] / bk["connected"], 1)
    N["SampledShare"] = pct(tx.get("sampled_share_of_fresh"), 2)
    pr = ev.get("probes", {})
    N["AnswerRate"] = pct(pr.get("answer_rate"), 2)
    N["ProbeAnswered"] = fmt(pr.get("answered"))
    N["ProbeNoReply"] = fmt(pr.get("no_reply"))
    N["ProbeTruncated"] = fmt(pr.get("truncated"))
    ra = r["rounds"]
    N["SampledTxCounted"] = fmt(ra["n_sampled_tx"])
    N["Rounds"] = fmt(ra["n_rounds"])
    N["RoundsCounted"] = fmt(ra["n_rounds_counted"])
    N["AnswersCounted"] = fmt(ra["answers_counted"])
    N["MeanAnsweringPeersE"] = f"{ra['mean_answering_peers_E']:.0f}" if ra["mean_answering_peers_E"] else "n/a"
    frc = ra["first_round_classes"]
    tot = sum(frc.values()) or 1
    for k, v in frc.items():
        key = {"included": "Included", "unknown": "Unknown"}.get(k, k)
        N[f"FirstRound{key}"] = fmt(v)
        N[f"FirstRound{key}Share"] = pct(v / tot)
    for cls in CLASS_ORDER:
        for pnt in cov.get(cls, []):
            w = AGE_WORD[int(pnt["age_s"])]
            N[f"Cov{cls}{w}"] = fmt(pnt["mean"])
            N[f"Cov{cls}{w}Lo"] = fmt(pnt["ci_lo"])
            N[f"Cov{cls}{w}Hi"] = fmt(pnt["ci_hi"])
            N[f"Cov{cls}{w}N"] = fmt(pnt["n"])
    for age, d in ra["send_age"].items():
        w = AGE_WORD[int(float(age))]
        N[f"SendAge{w}Mean"] = fmt(d["mean"], 2)
        N[f"SendAge{w}Pninetyfive"] = fmt(d["p95"], 2)
    for b in ra["first_seconds_E"]:
        key = BINS_QUARTER[int(round(b["bin_s"] / 0.25))]
        N[f"FirstSecE{key}"] = fmt(b["mean"])
        N[f"FirstSecE{key}N"] = fmt(b["n"])
    for c, bins in ra["first_seconds_E_client"].items():
        for b in bins:
            key = BINS_QUARTER[int(round(b["bin_s"] / 0.25))]
            N[f"FirstSecE{c.capitalize()}{key}"] = fmt(b["mean"])
    for age, d in r.get("sender_boot_E", {}).items():
        w = AGE_WORD[int(float(age))]
        N[f"BootE{w}Lo"] = fmt(d["lo"])
        N[f"BootE{w}Hi"] = fmt(d["hi"])
        N[f"BootE{w}Senders"] = fmt(d["n_senders"])
        N[f"BootE{w}MaxPerSender"] = fmt(d["max_tx_per_sender"])
    for b in r.get("body_path_mix", []):
        key = "Node" if b["path"] == "node_or_push" else "Fetch"
        N[f"BodyPath{key}N"] = fmt(b["n"])
        for cls in ("E", "N", "U", "R"):
            N[f"BodyPath{key}{cls}"] = pct(b[cls])
    A = r["answers"]
    N["AnsPeers"] = fmt(A["peers"]["peers"])
    N["AnsActive"] = fmt(A["peers"]["active"])
    N["AnsSilent"] = fmt(A["peers"]["silent"])
    N["AnsSilentAnswerShare"] = pct(A["peers"]["answers_silent"] / A["peers"]["answers"])
    N["PeersWithRates"] = fmt(A["peers_with_rates"])
    N["SilentWithRates"] = fmt(A["silent_with_rates"])
    N["SilentLow"] = fmt(A["silent_low"])
    N["ActiveLow"] = fmt(A["active_low"])
    for x in A["silent_by_client"]:
        N[f"Silent{x['client'].capitalize()}"] = fmt(x["peers"])
    for key, lv in A["levels"].items():
        k = {"all": "All", "active": "Active", "active_noconf": "ActiveNoConf", "active_noconf_next": "ActiveNext",
             "clean": "Clean", "conflict": "Conflict", "deep": "Deep", "pending": "Pending"}[key]
        N[f"Lvl{k}N"] = fmt(lv["n_tx"])
        N[f"Lvl{k}Cov"] = fmt(lv["cov"])
        N[f"Lvl{k}CovPct"] = pct(lv["cov"])
        if "lo" in lv:
            N[f"Lvl{k}Lo"] = fmt(lv["lo"])
            N[f"Lvl{k}Hi"] = fmt(lv["hi"])
            N[f"Lvl{k}Senders"] = fmt(lv["senders"])
    # Table of classes: every class at active nodes (class C is class E with clean_tx)
    for c, d in A.get("classes", {}).items():
        lv = d["level"]
        N[f"ClassAct{c}N"] = fmt(lv["n_tx"])
        N[f"ClassAct{c}Cov"] = fmt(lv["cov"])
        N[f"ClassAct{c}CovPct"] = pct(lv["cov"])
        if "lo" in lv:
            # 95% interval from resampling hours (Table of classes): the misses of a few nodes come in bursts that hit
            # every transaction of a period, so hours, not senders, are the independent units. The hourly values add up
            # exactly to the level (same transactions and answers); lv["lo"], lv["hi"] resample senders.
            import numpy as np
            hl = [p for p in d.get("hourly", []) if p["n_tx"]]
            lo, hi = cluster_ci([p["cov"] * p["n_tx"] for p in hl], [p["n_tx"] for p in hl], np.random.default_rng(1), 1000) \
                if hl else (lv["lo"], lv["hi"])
            N[f"ClassAct{c}Lo"] = fmt(lo)
            N[f"ClassAct{c}Hi"] = fmt(hi)
            N[f"ClassAct{c}Senders"] = fmt(lv["senders"])
            N[f"ClassAct{c}CovCI"] = ci(lv["cov"], lo, hi)
            N[f"ClassAct{c}CovPctCI"] = ci(lv["cov"], lo, hi, 1, 100, "\\,\\%")
        if c in ("EPending", "EDeep"):
            N[f"ClassAct{c}Share"] = pct(lv["n_tx"] / A["classes"]["E"]["level"]["n_tx"])
        for cl, v in d.get("client", {}).items():
            N[f"ClassAct{c}Client{cl.capitalize()}"] = fmt(v)
        if d.get("client"):  # lowest and highest mean coverage among the five clients
            N[f"ClassAct{c}ClientMin"] = fmt(min(d["client"].values()))
            N[f"ClassAct{c}ClientMax"] = fmt(max(d["client"].values()))
    fu = A.get("classes", {}).get("F", {}).get("funded")
    if fu and fu["before"]:
        N["ClassFFundedShare"] = pct(1 - fu["after"] / fu["before"], 0)
    nall = A["levels"]["all"]["n_tx"] or 1
    # share of the difference between all-peer class-E coverage and one that each step of Table 4 accounts for, in the
    # order of the table
    L = A["levels"]
    steps = [("Active", "all", "active"), ("Conflict", "active", "active_noconf"),
             ("Pending", "active_noconf", "active_noconf_next"), ("Fast", "active_noconf_next", "clean")]
    gap = 1 - L["all"]["cov"]
    for k, a, b in steps:
        N[f"Gap{k}Share"] = pct((L[b]["cov"] - L[a]["cov"]) / gap, 0)
    N["GapRemainShare"] = pct((1 - L["clean"]["cov"]) / gap, 0)
    # "at least" in abstract and introduction needs the value rounded down
    N["LvlCleanCovFloorPct"] = f"{math.floor(100 * L['clean']['cov'])}\\,\\%"
    N["CleanMissMaxNodeMedian"] = pct(max(x["node_median"] for x in A["clean_miss_by_client"]), 2)
    N["CleanMissMaxOther"] = pct(max(x["miss"] for x in A["clean_miss_by_client"] if x["client"] in ("geth", "reth", "nethermind")))
    for key in ("conflict", "deep", "pending", "clean"):
        k = {"conflict": "Conflict", "deep": "Deep", "pending": "Pending", "clean": "Clean"}[key]
        N[f"Lvl{k}Share"] = pct(A["levels"][key]["n_tx"] / nall)
    for b in A["clean_by_age"]:
        w = AGE_WORD[int(b["age_s"])]
        N[f"CleanCov{w}"] = fmt(b["cov"])
        N[f"CleanGeNinetyNine{w}"] = pct(b["share_ge99"])
    # plateau of class-C coverage from the query at 1 s to the query at 5 s (justifies reporting the query at HEAD_AGE)
    plateau = [x["cov"] for x in A["clean_by_age"] if 1 <= x["age_s"] <= 5]
    N["CleanPlateauMin"], N["CleanPlateauMax"] = fmt(min(plateau)), fmt(max(plateau))
    for b in A["clean_first_seconds"]:
        N[f"CleanFirstSec{BINS_QUARTER[int(round(b['bin_s'] / 0.25))]}"] = fmt(b["cov"])
    for c, bins in A["clean_first_seconds_client"].items():
        for b in bins:
            N[f"CleanFirstSec{c.capitalize()}{BINS_QUARTER[int(round(b['bin_s'] / 0.25))]}"] = fmt(b["cov"])
    N["AnsInactiveWindowShare"] = pct(A["peers"]["answers_inactive_window"] / A["peers"]["answers"])
    N["AnsInactiveFromSilentShare"] = pct(A["peers"]["answers_silent"] / A["peers"]["answers_inactive_window"], 0)
    word = {"none": "None", "window": "Window", "previous": "Previous", "period": "Period"}
    for name, d in A["sens_activity"].items():
        for sub, sk in (("all_e", "All"), ("clean", "Clean")):
            lv = d[sub]
            N[f"SensAct{word[name]}{sk}Cov"] = fmt(lv["cov"])
            N[f"SensAct{word[name]}{sk}CovCI"] = ci(lv["cov"], lv["lo"], lv["hi"])
            N[f"SensAct{word[name]}{sk}Lo"] = fmt(lv["lo"])
            N[f"SensAct{word[name]}{sk}Hi"] = fmt(lv["hi"])
            N[f"SensAct{word[name]}{sk}N"] = fmt(lv["n_tx"])
    cl = [A["sens_activity"][k]["clean"]["cov"] for k in ("window", "previous", "period")]
    N["SensActCleanMaxDiff"] = fmt(max(cl) - min(cl))
    # activity variants that select gossiping peers: largest spread of the clean value
    N["SensCleanMaxDiff"] = fmt(max(cl) - min(cl))
    for age, d in A["sens_age"].items():
        w = AGE_WORD[int(age)]
        for sub, sk in (("all_e", "All"), ("clean", "Clean"), ("paired_all_e", "PairedAll"),
                        ("paired_all_e_head", "PairedAllHead"), ("paired_clean", "PairedClean"),
                        ("paired_clean_head", "PairedCleanHead")):
            N[f"SensAge{w}{sk}Cov"] = fmt(d[sub]["cov"])
            N[f"SensAge{w}{sk}N"] = fmt(d[sub]["n_tx"])
    # largest difference of the clean value at 1, 2, 4 and 10 s to the one at HEAD_AGE, on the same transactions,
    # rounded up because the text says "at most"
    N["SensAgeCleanMaxDiff"] = fmt(math.ceil(1000 * max(abs(d["paired_clean"]["cov"] - d["paired_clean_head"]["cov"])
                                                        for age, d in A["sens_age"].items() if age != HEAD_AGE)) / 1000)
    N["SensAgeAllMaxDiffEarly"] = fmt(math.ceil(1000 * max(abs(d["paired_all_e"]["cov"] - d["paired_all_e_head"]["cov"])
                                                           for age, d in A["sens_age"].items() if age in (1, 2, 4))) / 1000)
    for x in A["clean_miss_by_client"]:
        k = x["client"].capitalize()
        N[f"CleanMiss{k}"] = pct(x["miss"])
        N[f"CleanMiss{k}Lo"] = pct(x["lo"])
        N[f"CleanMiss{k}Hi"] = pct(x["hi"])
        N[f"CleanMiss{k}Peers"] = fmt(x["peers"])
        N[f"CleanMiss{k}NodesFifty"] = fmt(x["nodes_50"])
        N[f"CleanMiss{k}NodeMedian"] = pct(x["node_median"], 2)
        N[f"CleanMiss{k}NodesOverTen"] = fmt(x["nodes_over_10pct"])
    ca = A["clean_attribution"]
    N["CleanAttrBesuErigonShare"] = pct(ca["besu_erigon"] / ca["misses"] if ca["misses"] else None, 0)
    N["CleanAttrLowPeerShare"] = pct(ca["low_peer_misses"] / ca["misses"] if ca["misses"] else None, 0)
    N["CleanAttrLowPeers"] = fmt(ca["low_peers"])
    N["CleanAttrLowPeersBesuErigon"] = fmt(ca["low_peers_besu_erigon"])
    N["CleanAttrPeers"] = fmt(ca["peers"])
    cc = A["clean_concentration"]
    N["CleanMisses"] = fmt(cc["misses"])
    N["CleanMissesInBadShare"] = pct(cc["misses_in_bad"] / cc["misses"] if cc["misses"] else None, 0)
    N["CleanBadTx"] = fmt(cc["bad_tx"])
    N["CleanTxN"] = fmt(cc["n_tx"])
    for x in r["fan_out"]:
        k = x["client"].capitalize()
        N[f"FanOut{k}Median"] = pct(x["median"])
        N[f"FanOut{k}Peers"] = fmt(x["peers"])
        if x["median"]:
            N[f"FanOut{k}ImpliedPeers"] = fmt(round(1 / x["median"] ** 2))
    def ms(v):
        if v is None:
            return "n/a"
        return f"{v:.0f}\\,ms" if v < 1000 else f"{v / 1000:.2f}\\,s"
    for q, qk in (("0.5", "Fifty"), ("0.9", "Ninety"), ("0.99", "NinetyNine")):
        v = r["propagation_E"].get(q)
        if not v:
            continue
        N[f"Prop{qk}N"] = fmt(v["n_tx"])
        N[f"Prop{qk}Median"] = ms(v["median_ms"])
        N[f"Prop{qk}Pten"] = ms(v["p10_ms"])
        N[f"Prop{qk}Pninety"] = ms(v["p90_ms"])
        N[f"Prop{qk}Reached"] = pct(v["reached"])
        for p in v["points"]:
            key = {200: "TwoHundredMs", 300: "ThreeHundredMs", 500: "HalfS", 1000: "OneS", 2000: "TwoS", 5000: "FiveS",
                   30000: "ThirtyS"}.get(p["t_ms"])
            if key:
                N[f"Prop{qk}By{key}"] = pct(p["share"])
    pc = r["propagation_ci"]
    N["PropSenders"] = fmt(pc["senders"])
    for q, qk in (("0.5", "Fifty"), ("0.9", "Ninety"), ("0.99", "NinetyNine")):
        N[f"Prop{qk}MedianLo"] = ms(pc[q]["median_lo"])
        if pc[q]["median_hi"] < 1000:
            N[f"Prop{qk}MedianCI"] = ci(pc[q]["median_ms"], pc[q]["median_lo"], pc[q]["median_hi"], 0, 1, "\\,ms")
        N[f"Prop{qk}MedianHi"] = ms(pc[q]["median_hi"])
        N[f"Prop{qk}ReachedLo"] = pct(pc[q]["reached_lo"])
        N[f"Prop{qk}ReachedHi"] = pct(pc[q]["reached_hi"])
    sp = r.get("m2_spread_E", {})
    N["SpreadN"] = fmt(sp.get("n_tx"))
    for q, qk in (("0.5", "Fifty"), ("0.9", "Ninety")):
        for g, v in zip(sp.get("grid_s", []), sp.get(q, [])):
            gk = {0.25: "QuarterS", 0.5: "HalfS", 1: "OneS", 2: "TwoS", 5: "FiveS", 10: "TenS", 30: "ThirtyS"}[g]
            N[f"Spread{qk}{gk}"] = pct(v)
    for age, d in ra["pertx_E"].items():
        w = AGE_WORD[int(float(age))]
        N[f"FullE{w}"] = pct(d["share_full"])
        N[f"GeNinetyE{w}"] = pct(d["share_ge90"])
        N[f"LtHalfE{w}"] = pct(d["share_lt50"])
    for c, pts in r["coverage_client_E"].items():
        for pnt in pts:
            w = AGE_WORD[int(pnt["age_s"])]
            N[f"CovE{c.capitalize()}{w}"] = fmt(pnt["mean"])
            N[f"CovE{c.capitalize()}{w}N"] = fmt(pnt["n"])
    for c, pts in r["m2_E"].items():
        for pnt in pts:
            t = pnt["t_s"]
            key = {0.25: "QuarterS", 0.5: "HalfS", 1: "OneS", 2: "TwoS", 5: "FiveS", 10: "TenS", 30: "ThirtyS"}[t]
            N[f"MTwoE{c.capitalize() if c != 'all' else 'All'}{key}"] = fmt(pnt["mean"])
            N[f"MTwoE{c.capitalize() if c != 'all' else 'All'}{key}N"] = fmt(pnt["n"])
    for q, d in r["ttc_E"].items():
        key = {"0.5": "Fifty", "0.9": "Ninety", "0.99": "NinetyNine"}[q]
        N[f"Ttc{key}N"] = fmt(d["n_tx"])
        for pnt in d["points"]:
            N[f"Ttc{key}{AGE_WORD[int(pnt['age_s'])]}"] = pct(pnt["reached"])
    pe = r["peers"]
    N["PeerRateN"] = fmt(pe["n_peers"])
    N["LowPeers"] = fmt(pe["n_low_peers"])
    N["CovEHeadAllPeers"] = fmt(pe["cov_all"])
    N["CovEHeadWithoutLow"] = fmt(pe["cov_without_low"])
    dec = {bool(x["deep"]): x for x in pe.get("decomposition", [])}
    tot = sum(x["n_tx"] for x in dec.values()) or 1
    if False in dec:
        N["CovEHeadShallowShare"] = pct(dec[False]["n_tx"] / tot)
        N["CovEHeadShallow"] = fmt(dec[False]["cov_all"])
        N["CovEHeadShallowWithoutLow"] = fmt(dec[False]["cov_without_low"])
    if True in dec:
        N["DeepShare"] = pct(dec[True]["n_tx"] / tot)
        N["DeepN"] = fmt(dec[True]["n_tx"])
        N["CovEHeadDeep"] = fmt(dec[True]["cov_all"])
        N["CovEHeadDeepWithoutLow"] = fmt(dec[True]["cov_without_low"])
    for b in r["rounds"]["by_depth_Eh"]:
        key = {"a: 0": "Zero", "b: 1-3": "OneThree", "c: 4-15": "FourFifteen", "d: 16-63": "SixteenSixtythree",
               "e: >= 64": "SixtyfourPlus"}[b["bin"]]
        N[f"Depth{key}N"] = fmt(b["n"])
        N[f"Depth{key}All"] = fmt(b["mean"])
        N[f"Depth{key}Lo"] = fmt(b["lo"])
        N[f"Depth{key}Hi"] = fmt(b["hi"])
        N[f"Depth{key}Senders"] = fmt(b["senders"])
        for c in CLIENTS:
            N[f"Depth{key}{c.capitalize()}"] = fmt(b.get(c))
    for b in r["rounds"]["cohort_E"]:
        N[f"CohortE{AGE_WORD[int(b['age_s'])]}"] = fmt(b["mean"])
        N["CohortEN"] = fmt(b["n"])
    N["PeerRateGeNinetyNine"] = pct(pe["share_ge_0_99"])
    N["PeerRateLtNinety"] = pct(pe["share_lt_0_9"])
    for c, d in pe["per_client"].items():
        N[f"PeerRate{c.capitalize()}Median"] = fmt(d["median"])
        N[f"PeerRate{c.capitalize()}Pten"] = fmt(d["p10"])
        N[f"PeerRate{c.capitalize()}N"] = fmt(d["n_peers"])
    pv = r["private"]
    N["PrivBlocks"] = fmt(pv.get("n_blocks"))
    N["PrivTxs"] = fmt(pv.get("n_txs"))
    N["PrivPooled"] = pct(pv.get("pooled_share"))
    N["PrivBlockMean"] = pct(pv.get("mean_block_share"))
    it = r["inclusion_timing"]
    bk = {"0-2": "ZeroTwo", "2-6": "TwoSix", "6-12": "SixTwelve", "12-60": "TwelveSixty", "60+": "SixtyPlus", "never": "Never",
          "after": "After"}
    N["IncQuestions"] = fmt(it["questions"])
    for b in it["bins"]:
        N[f"Inc{bk[b['bin']]}Cov"] = fmt(b["cov"])
        N[f"Inc{bk[b['bin']]}N"] = fmt(b["n"])
        N[f"Inc{bk[b['bin']]}MissShare"] = pct(b["misses"] / it["misses"])
        N[f"Inc{bk[b['bin']]}QShare"] = pct(b["n"] / it["questions"])
    N["IncAfterN"] = N.get("IncAfterN", "0")
    # in a block whose slot began within 6 s after the question at HEAD_AGE (so mostly gone before the question at 10 s)
    N["IncWithinSixShare"] = pct(sum(b["n"] for b in it["bins"] if b["bin"] in ("0-2", "2-6")) / it["questions"])
    for x in it["lost"]:
        k = {"before": "Before", "after": "After", "never": "Never"}[x["winner"]]
        N[f"IncLostWinner{k}N"] = fmt(x["n"])
        N[f"IncLostWinner{k}Cov"] = fmt(x["cov"], 2)
    N["IncLostN"] = fmt(sum(x["n"] for x in it["lost"]))
    for x in r["first_sight"]["forwarding"]:
        k = x["category"]
        N[f"Fwd{k}N"] = fmt(x["n_tx"])
        N[f"Fwd{k}All"] = fmt(x["all"], 2)
        for c in CLIENTS:
            N[f"Fwd{k}{c.capitalize()}"] = fmt(x[c], 2)
            N[f"Fwd{k}{c.capitalize()}Pct"] = pct(x[c], 0)  # reading example below the caption of the table
        # lowest forwarding share of Geth, Nethermind and Besu (the text says "at least")
        N[f"Fwd{k}GethNethermindBesuMin"] = fmt(min(x["geth"], x["nethermind"], x["besu"]), 2)
    # largest gap between the forwarding share of M2 and the consistency of M1 at clients that forward the class
    # (Table II), without Erigon, which notifies only nine nodes; rounded up, as the text says "at most"
    fwd_cls = {"C": ("geth", "reth", "nethermind", "besu"), "EPending": ("geth", "reth", "nethermind", "besu"),
               "EDeep": ("geth", "reth", "nethermind", "besu"), "R": ("geth", "reth", "nethermind", "besu"),
               "U": ("geth", "nethermind", "besu"), "N": ("nethermind", "besu")}
    fw2 = {x["category"]: x for x in r["first_sight"]["forwarding"]}
    gaps = [abs(fw2[k][c] - float(N[f"ClassAct{k}Client{c.capitalize()}"])) for k, cs in fwd_cls.items() for c in cs]
    N["FwdHoldMaxDiff"] = f"{math.ceil(max(gaps) * 100) / 100:.2f}"
    uf = r.get("answers", {}).get("unexpected_fwd")
    if uf:  # forwarding of transactions that stayed in their class (M2)
        N["FwdNOpenMax"] = fmt(max(uf["N"]["open"]["geth"], uf["N"]["open"]["reth"]), 2)
        N["FwdUOpenReth"] = fmt(uf["U"]["open"]["reth"], 2)
        N["FwdUPendingReth"] = fmt(uf["U"]["pending"]["reth"], 2)
        # rounded up, as the text says "at most"
        N["FwdStayedMax"] = f"{math.ceil(max(uf['N']['open']['geth'], uf['N']['open']['reth'], uf['U']['open']['reth']) * 100) / 100:.2f}"
    mc = r["missing_Ch"]
    if mc.get("n_all"):
        N["MissHours"] = fmt(mc["hours"])
        N["MissN"] = fmt(mc["n_all"])
        N["MissBadPeersMean"] = f"{mc['bad_peers_mean']:.1f}"
        N["MissBadPeersMax"] = fmt(mc["bad_peers_max"])
        for v, vk in (("all", "All"), ("without_bad", "Good")):
            tot = mc[f"n_{v}"]
            for b, bk in (("0", "Zero"), ("1", "One"), ("2-3", "TwoThree"), ("4-10", "FourTen"), ("more than 10", "MoreTen")):
                N[f"Miss{vk}{bk}"] = pct(mc[v].get(b, 0) / tot)
            N[f"Miss{vk}FourPlus"] = pct((mc[v].get("4-10", 0) + mc[v].get("more than 10", 0)) / tot)
    ck = A["agg_clean_check"]
    N["AggCleanAgree"] = pct((ck["both"] + (ck["rounds"] - ck["both"] - ck["only_here"] - ck["only_agg"])) / ck["rounds"], 2)
    pci = r["private_ci"]
    N["PrivPooledLo"] = pct(pci["pooled_lo"])
    N["PrivPooledHi"] = pct(pci["pooled_hi"])
    N["PrivPooledCI"] = ci(r["private"].get("pooled_share"), pci["pooled_lo"], pci["pooled_hi"], 1, 100, "\\,\\%")
    N["PrivBlockMeanLo"] = pct(pci["block_mean_lo"])
    N["PrivBlockMeanHi"] = pct(pci["block_mean_hi"])
    sc = r["serve_check"]
    for age, ak in ((0, "Zero"), (HEAD_AGE, "Head")):
        for known, kk in ((True, "Known"), (False, "Unknown")):
            rows = [x for x in sc["rows"] if x["age_s"] == age and x["known"] == known]
            n, m = sum(x["n"] for x in rows), sum(x["not_held"] for x in rows)
            N[f"Serve{kk}{ak}N"] = fmt(n)
            N[f"Serve{kk}{ak}Miss"] = fmt(m)
            N[f"Serve{kk}{ak}MissShare"] = pct(m / n if n else None, 3 if known else 1)
        tot = sum(x["n"] for x in sc["rows"] if x["age_s"] == age)
        N[f"ServeKnown{ak}AnswerShare"] = pct(sum(x["n"] for x in sc["rows"] if x["age_s"] == age and x["known"]) / tot)
    for c in CLIENTS:
        rows = [x for x in sc["rows"] if x["age_s"] == HEAD_AGE and x["known"] and x["client"] == c]
        n, m = sum(x["n"] for x in rows), sum(x["not_held"] for x in rows)
        N[f"ServeKnown{c.capitalize()}MissShare"] = pct(m / n if n else None, 2)
    N["ServeKnownMissNodes"] = fmt(sc["miss_nodes_head"])
    N["RttMedian"] = f"{sc['rtt']['median_ms']:.0f}\\,ms"
    N["RttPninetynine"] = f"{sc['rtt']['p99_ms']:.0f}\\,ms"
    N["RequestHashesMean"] = fmt(sc["request_hashes"]["mean"], 1)
    N["RequestHashesPninetynine"] = fmt(sc["request_hashes"]["p99"], 0)
    wr = r.get("warmup_rate")
    if wr:  # announcements per connection and second relative to seconds 30 to 119 of a connection
        rate = {int(k): wr["ann"].get(k, 0) / v for k, v in wr["alive"].items() if v}
        late = sum(wr["ann"].get(str(k), 0) for k in range(30, 120)) / sum(wr["alive"].get(str(k), 0) for k in range(30, 120))
        N["WarmFirstSecRatio"] = f"{rate[0] / late:.0f}"
        N["WarmAfterTenMax"] = f"{max(rate[k] for k in range(10, 30)) / late:.1f}"
    th = r.get("answers", {}).get("threshold")
    if th and "CE" in th and "3" in th["CE"]:  # FairFIL with a tolerance of three unknown transactions (analysis --threshold)
        ce = th["CE"]
        N["ThreshBlocks"] = fmt(ce["blocks"])
        N["ThreshCEThreeBlocks"] = fmt(ce["3"]["rejected_blocks"])
        N["ThreshCEThreeLower"] = fmt(ce["3"]["lower_bound_blocks"])
        N["ThreshCEThreeShare"] = pct(ce["3"]["share_blocks"], 2)
    rq = sc["request_hashes"]
    if rq.get("node_seconds"):  # results.json written before 2026-11-15 lacks these two values
        N["RequestSingleShare"] = pct(rq["node_seconds_single"] / rq["node_seconds"], 1)
    tw = r["answers"]["tip_weighted"]
    N["TipWeightedCleanCov"] = fmt(tw["clean"]["cov_weighted"])
    N["TipWeightedCleanUnweighted"] = fmt(tw["clean"]["cov"])
    # share of class C transactions and of their tips that an average active node lacks; the ratio is the mean tip of
    # a missing transaction relative to the mean tip of all class C transactions
    miss_tx, miss_tip = 1 - tw["clean"]["cov"], 1 - tw["clean"]["cov_weighted"]
    N["TipMissTxShare"] = pct(miss_tx, 1)
    N["TipMissTipShare"] = pct(miss_tip, 1)
    N["TipMissRatio"] = fmt(miss_tip / miss_tx, 2)
    # merged mempools of m random active nodes (merged_miss): measured share of class C (and class E with 1 to 15
    # predecessors) transactions that none of them held at HEAD_AGE, and what independent misses would give,
    # (1 - coverage)^m; percentages with two significant digits
    def pct2(v):
        if v is None:
            return "n/a"
        x = 100 * v
        d = max(0, 1 - math.floor(math.log10(x))) if x > 0 else 1
        return f"{x:.{d}f}\\,\\%"
    words = {1: "One", 2: "Two", 3: "Three", 16: "Sixteen"}
    for key, name in (("C", "C"), ("EPending", "EPending")):
        mg = r["answers"]["classes"].get(key, {}).get("merged", {})
        cov = r["answers"]["classes"].get(key, {}).get("level", {}).get("cov")
        for m, w in words.items():
            v = mg.get(str(m))
            if not v:
                continue
            N[f"Merge{name}{w}Miss"] = pct2(v["miss"])
            N[f"Merge{name}{w}MissLo"] = pct2(v["lo"])
            N[f"Merge{name}{w}MissHi"] = pct2(v["hi"])
            if cov is not None:
                N[f"Indep{name}{w}Miss"] = pct2((1 - cov) ** m)
    N["TipWeightedAllECov"] = fmt(tw["all_e"]["cov_weighted"])
    N["TipWeightedAllEUnweighted"] = fmt(tw["all_e"]["cov"])
    N["HeadAge"] = str(HEAD_AGE)
    # cross-check with Mempool Dumpster: summed daily results for whole UTC days, else the period file
    dc = r.get("dumpster") or {}
    if dc:
        d, dl, bl = dc["dumpster"], dc["delay_ms"], dc["blocks"]
        N["DumpHours"] = f"{(dc['to_ns'] - dc['from_ns']) / NS / 3600:.0f}"
        N["DumpN"] = fmt(d["n"])
        N["DumpIncludedShare"] = pct(d["included"] / d["n"])
        N["DumpSeenShare"] = pct(d["seen"] / d["n"], 2)
        N["DumpMissed"] = fmt(d["n"] - d["seen"])
        N["DumpMissedShare"] = pct((d["n"] - d["seen"]) / d["n"], 4)
        neg = lambda x: f"{x:.0f}\\,ms".replace("-", "\\ensuremath{-}")
        if "daily_median" in dl:
            N["DumpDelayMedianMin"] = neg(min(dl["daily_median"]))
            N["DumpDelayMedianMax"] = neg(max(dl["daily_median"]))
        else:
            N["DumpDelayMedian"] = neg(dl["median"])
            N["DumpDelayPten"] = neg(dl["p10"])
            N["DumpDelayPninety"] = neg(dl["p90"])
            N["DumpDelayPninetynine"] = neg(dl["p99"])
            N["DumpWeFirst"] = pct(dl["share_we_first"])
        N["DumpBlockTxs"] = fmt(bl["txs"])
        N["DumpBlockNotSeen"] = fmt(bl["not_seen_by_us"])
        N["DumpBlockNotSeenDumpBefore"] = fmt(bl["not_seen_by_us_dumpster_before"])
        N["DumpBlockNotSeenDumpBeforeShare"] = pct(bl["not_seen_by_us_dumpster_before"] / bl["not_seen_by_us"])
        N["DumpBlockDumpBeforeShare"] = pct(bl["dumpster_before"] / bl["txs"])
        N["DumpBlockUsBeforeShare"] = pct((bl["txs"] - bl["not_seen_by_us"]) / bl["txs"])
        # both directions by class (fresh first sightings of the observer)
        ck = {"C": "C", "in a block before first sight": "InBlock", "E, competing version": "Conflict",
              "E, 16 or more per sender": "Deep", "E, other": "Other", "U": "U", "N": "N", "F": "F", "R": "R", "B": "B",
              "unknown": "Unknown"}
        cl = dc.get("classes", [])
        if cl:
            tot = sum(c["n"] for c in cl)
            miss = sum(c["n"] - c["in_dumpster"] for c in cl)
            N["DumpFresh"] = fmt(tot)
            N["DumpOursNotIn"] = fmt(miss)
            N["DumpOursNotInShare"] = pct(miss / tot)
            N["DumpFreshInShare"] = pct(1 - miss / tot)
            for c in cl:
                k = ck[c["class"]]
                N[f"DumpCls{k}N"] = fmt(c["n"])
                N[f"DumpCls{k}In"] = pct(c["in_dumpster"] / c["n"])
                N[f"DumpCls{k}Missing"] = fmt(c["n"] - c["in_dumpster"])
                N[f"DumpCls{k}MissingShare"] = pct(1 - c["in_dumpster"] / c["n"], 2 if k == "C" else 1)
                N[f"DumpCls{k}Incl"] = pct(c["included"] / c["n"])
            ds = dc["dumpster_side"]
            N["DumpSideFresh"] = fmt(ds["fresh"])
            N["DumpSideOther"] = fmt(ds["other_path"])
            N["DumpSideResighted"] = fmt(ds["resighted"])
            N["DumpSideNever"] = fmt(ds["never"])
    rep = r["representativeness"]
    if rep:
        N["CrawlSnapshot"] = rep["snapshot_utc"]
        N["CrawlNodes"] = fmt(rep["crawler_nodes"])
        # rounded down to the hundred below, as the text says "over" (9909 -> 9900, 9900 -> 9800)
        N["CrawlMainnetNodes"] = fmt((rep["mainnet_nodes"] - 1) // 100 * 100)
        N["CrawlMainnetNodesExact"] = fmt(rep["mainnet_nodes"])  # Section III-B gives the exact count
        N["CrawlObsNodes"] = fmt(rep["observer_nodes"])
        N["CrawlObsInCrawl"] = fmt(rep["observer_in_crawler"])
        N["CrawlObsInCrawlShare"] = pct(rep["observer_in_crawler"] / rep["crawler_nodes"], 0)
        N["CovEHeadObserverMix"] = fmt(rep["cov_Eh_observer_mix"])
        N["CovEHeadCrawlerMix"] = fmt(rep["cov_Eh_crawler_mix"])
        for c, d in rep["clients"].items():
            k = c.capitalize()
            N[f"Crawl{k}Share"] = pct(d["crawler_share"], 0)
            N[f"Obs{k}Share"] = pct(d["observer_share"], 0)
            N[f"Reached{k}Share"] = pct(d["reached_share"], 0)
            N[f"CovEHeadClient{k}"] = fmt(d["cov_Eh"])
            N[f"Crawl{k}Count"] = fmt(d["crawler"])
            if d.get("with_version"):
                N[f"Crawl{k}Common"] = d["most_common"]
                N[f"Crawl{k}LineShare"] = pct(d["on_analysed_line"] / d["with_version"], 0)
            if d.get("continents"):  # Table I: Europe, North America, Asia, rest (Oceania, South America, Africa, unknown)
                ct = d["continents"]
                tot = sum(ct.values())
                for code, word in (("EU", "Eu"), ("NA", "Na"), ("AS", "As")):
                    N[f"Crawl{k}{word}Share"] = pct(ct[code] / tot, 0)
                N[f"Crawl{k}RestShare"] = pct((tot - ct["EU"] - ct["NA"] - ct["AS"]) / tot, 0)
        if rep.get("crawler_unknown"):
            ct = rep["crawler_unknown"]["continents"]
            tot = sum(ct.values())
            N["CrawlUnknownCount"] = fmt(rep["crawler_unknown"]["crawler"])
            N["CrawlUnknownShare"] = pct(rep["crawler_unknown"]["crawler"] / rep["mainnet_nodes"], 0)
            for code, word in (("EU", "Eu"), ("NA", "Na"), ("AS", "As")):
                N[f"CrawlUnknown{word}Share"] = pct(ct[code] / tot, 0)
            N["CrawlUnknownRestShare"] = pct((tot - ct["EU"] - ct["NA"] - ct["AS"]) / tot, 0)
        N["CrawlGethNethermindShare"] = pct((rep["clients"]["geth"]["crawler"] + rep["clients"]["nethermind"]["crawler"])
                                            / rep["crawler_nodes"], 0)
        N["CrawlOtherShare"] = pct(rep["crawler_other"] / (rep["crawler_nodes"] + rep["crawler_other"]), 1)
        # crawler share of the clients that forward classes N, U, and F (Table II)
        for cls, fwd in (("N", ("nethermind", "besu")), ("U", ("geth", "nethermind", "besu")), ("F", ("besu",))):
            N[f"CrawlFwd{cls}Share"] = pct(sum(rep["clients"][c]["crawler_share"] for c in fwd), 0)
        # forwarding model: a share phi of the nodes (crawler client shares, Table I) forwards the
        # class, every node has MODEL_DEGREE random neighbours (smallest default peer limit, Besu: 25); a forwarding node
        # reaches phi * (d - 1) further forwarding nodes on average, and a node that stores but does not forward the
        # class has no forwarding neighbour with probability (1 - phi)^d
        for cls, fwd in (("N", ("nethermind", "besu")), ("U", ("geth", "nethermind", "besu")), ("F", ("besu",))):
            phi = sum(rep["clients"][c]["crawler_share"] for c in fwd)
            N[f"Model{cls}Branch"] = f"{phi * (MODEL_DEGREE - 1):.1f}"
            q = (1 - phi) ** MODEL_DEGREE
            e = math.floor(math.log10(q))
            N[f"Model{cls}Miss"] = f"${q / 10 ** e:.1f}\\cdot 10^{{{e}}}$" if q < 1e-3 else pct(q, 1)
        N["ModelDegree"] = str(MODEL_DEGREE)
        # multi-type forwarding model with the default peer limits of every client (forwarding_model)
        sh = {c: rep["clients"][c]["crawler_share"] for c in CLIENT_DEGREE}
        mc = forwarding_model(sh, "C", FANOUT_ALL)
        N["ModelBesuNeighbourShare"] = pct(mc["pi"]["besu"], 1)
        N["ModelUNeighbourShare"] = pct(sum(mc["pi"][c] for c in FORWARDERS["U"]), 0)
        for c in CLIENT_DEGREE:  # share of each client among all connections (default peer limits)
            N[f"ModelNeighbourShare{c.capitalize()}"] = pct(mc["pi"][c], 0) if mc["pi"][c] >= 0.095 else pct(mc["pi"][c], 1)
        # expected number of neighbours that forwarded a transaction of the class to us (Table IV, per client), for a
        # node with the fewest default connections (Besu, 25): sum over clients of 25 * pi_c * forwarding share_c
        fw = {x["category"]: x for x in r["first_sight"]["forwarding"]}
        for cls in ("U", "N"):
            if cls in fw:
                e = CLIENT_DEGREE["besu"] * sum(mc["pi"][c] * fw[cls][c] for c in CLIENT_DEGREE)
                N[f"ModelFwdNeighbours{cls}"] = f"{e:.1f}"
        # if only pushes counted: share of class C transactions that spread, starting at a random node (by node share)
        mp = forwarding_model(sh, "C", FANOUT_PUSH)
        N["ModelCPushOnlyCov"] = fmt(sum(sh[c] * (1 - mp["q"][c]) for c in sh) / sum(sh.values()), 2)
        mu = forwarding_model(sh, "U", FANOUT_ALL)
        N["ModelUExtMax"] = f"{max(mu['q'].values()):.0e}"
        mf = forwarding_model(sh, "F", FANOUT_ALL)
        N["ModelFExt"] = pct(mf["q"]["besu"], 0)
        # class N: Nethermind admits transactions with a nonce gap from other nodes only while its pool is not full
        # (GapNonceFilter), with probability p
        def n_ext(p):
            return forwarding_model(sh, "N", FANOUT_ALL, {"nethermind": p})
        m0 = n_ext(0.0)
        N["ModelNGrowthFull"] = f"{m0['growth']:.2f}"
        N["ModelNExtFull"] = pct(m0["q"]["besu"], 0)
        N["ModelNExtFive"] = pct(n_ext(0.05)["q"]["besu"], 0)
        lo, hi = 0.0, 1.0  # p at which the spread from a Besu node stops with probability 50 %
        for _ in range(60):
            mid = (lo + hi) / 2
            lo, hi = (mid, hi) if n_ext(mid)["q"]["besu"] > 0.5 else (lo, mid)
        N["ModelNHalfP"] = pct(hi, 1)
    sp = ev.get("self_probe", [])
    held = sum(x["n"] for x in sp if x["reth_subpool"] == "pending" and x["self_result"] == "held")
    pend = sum(x["n"] for x in sp if x["reth_subpool"] == "pending" and x["self_result"] in ("held", "not_held"))
    N["SelfHeld"] = fmt(held)
    N["SelfPending"] = fmt(pend)
    N["SelfShare"] = pct(held / pend if pend else None, 2)
    cvr = [x for x in ev.get("classifier_vs_reth", []) if x["class_t"] == "E" and x["reth_subpool"] in ("pending", "queued", "none")]
    e_tot = sum(x["n"] for x in cvr)
    e_pend = sum(x["n"] for x in cvr if x["reth_subpool"] == "pending")
    N["ClsEPending"] = fmt(e_pend)
    N["ClsETotal"] = fmt(e_tot)
    N["ClsEPendingShare"] = pct(e_pend / e_tot if e_tot else None)
    rb = r["rounds"]["reth_by_depth_E1"]
    for deep, key in ((False, "Shallow"), (True, "Deep")):
        rows = [x for x in rb if bool(x["deep"]) == deep and x["reth_subpool"] in ("pending", "queued", "none")]
        tot = sum(x["n"] for x in rows)
        pend = sum(x["n"] for x in rows if x["reth_subpool"] == "pending")
        held = sum(x["n"] for x in rows if x["reth_subpool"] in ("pending", "queued"))
        N[f"RethE{key}N"] = fmt(tot)
        N[f"RethE{key}Pending"] = fmt(pend)
        N[f"RethE{key}PendingShare"] = pct(pend / tot if tot else None)
        N[f"RethE{key}Held"] = fmt(held)
    for b in r["rounds"]["by_tip_Eh"]:
        key = {"a: < 0.01": "A", "b: 0.01-0.1": "B", "c: 0.1-1": "C", "d: 1-10": "D", "e: >= 10": "E"}[b["bin"]]
        N[f"Tip{key}All"] = fmt(b["mean"])
        N[f"Tip{key}N"] = fmt(b["n"])
    for b in r["rounds"]["by_tip_Eh_shallow"]:
        key = {"a: < 0.01": "A", "b: 0.01-0.1": "B", "c: 0.1-1": "C", "d: 1-10": "D", "e: >= 10": "E"}[b["bin"]]
        N[f"Tip{key}Shallow"] = fmt(b["mean"])
    un = ev.get("m1_unclassifiable", {})
    N["UnclassShare"] = pct(un.get("share"), 2)
    sel = {x["cohort"]: x for x in ev.get("m1_selection_check", [])}
    for k in ("M1", "M2"):
        x = sel.get(k, {})
        kk = "One" if k == "M1" else "Two"
        N[f"Sel{kk}N"] = fmt(x.get("n"))
        N[f"Sel{kk}E"] = pct(x.get("share_E"))
        N[f"Sel{kk}U"] = pct(x.get("share_U"))
        N[f"Sel{kk}Ann"] = fmt(x.get("announcers_1s_mean"), 2)
    lo = ev.get("loss", {})
    N["DroppedRows"] = fmt(lo.get("dropped_rows_max"))
    N["EventDrops"] = fmt(lo.get("event_drops_max"))
    hb = ev.get("heartbeats", {})
    N["HbCompleteness"] = pct(hb.get("completeness"), 2)
    # heartbeat outages of the observer inside the period (agg/gaps); the 300 s after each are excluded by min_uptime_s
    og = ev.get("gaps", {}).get("outage", {})
    N["OutageN"] = fmt(og.get("n", 0))
    N["OutageSec"] = f"{og.get('seconds', 0):.0f}"
    # measured time without the hours that overlap an outage (excluded_hours)
    N["ExcludedHours"] = str(len(r.get("excluded_hours", [])))
    N["NetHours"] = f"{r['hours'] - len(r.get('excluded_hours', [])):.0f}"
    # transactions that an average active node lacks per day at HEAD_AGE: fresh transactions per day of
    # the class times one minus the mean coverage of the class at active nodes (Table of levels)
    net_h = r["hours"] - len(r.get("excluded_hours", []))
    fc, LV = r["first_sight"]["fresh"], r["answers"]["classes"]
    for cls in ("C", "E"):
        if fc.get(cls) and net_h > 0:
            per_day = fc[cls] * 24 / net_h
            N[f"FreshPerDay{cls}"] = fmt(round(per_day))
            N[f"NodeMissDay{cls}"] = fmt(round(per_day * (1 - LV[cls]["level"]["cov"])))
            # the same per 12-s slot (7200 slots per day)
            N[f"FreshPerSlot{cls}"] = f"{per_day / 7200:.0f}"
            N[f"NodeMissSlot{cls}"] = f"{per_day * (1 - LV[cls]['level']['cov']) / 7200:.1f}"
    if fc.get("C") and fc.get("E") and net_h > 0:  # includable transactions (classes C and E) per 12-s slot
        N["FreshPerSlotCE"] = f"{(fc['C'] + fc['E']) * 24 / net_h / 7200:.0f}"
    N["MinUptime"] = str(r["min_uptime_s"])
    # hourly values of the daily box figure: hours with >= 100 transactions that do not overlap an outage window
    outs = r.get("outages", [])
    hr = r["answers"].get("hourly", {})

    def used(key):
        return [p for p in hr.get(key, []) if p["n_tx"] >= 100
                and not any(a < p["t_ns"] + HOUR and b > p["t_ns"] for a, b in outs)]
    # forwarding of class C per client (M2), the share of our connections that are Nethermind nodes and the consistency
    # of class C at the end of the first second (M1)
    fg = r["first_sight"].get("forwarding_grid")
    if fg:
        for c in CLIENTS:
            for t, w in ((0.25, "Quarter"), (1.0, "One"), (10.0, "Ten")):
                N[f"FwdCurve{c.capitalize()}{w}"] = pct(fg["C"][c][fg["grid"].index(t)], 0)
    pe = r["evaluation"]["peers"]
    N["ConnNethermindShare"] = pct(pe["mean_by_client"]["nethermind"] / pe["mean"], 0)
    N["ConnBesuErigonShare"] = pct((pe["mean_by_client"]["besu"] + pe["mean_by_client"]["erigon"]) / pe["mean"], 0)
    if fg:
        # mean share of nodes that forwarded class C within 500 ms, weighted by connections, without Erigon nodes
        k = fg["grid"].index(0.5)
        for name, cl in (("With", ("geth", "reth", "besu", "nethermind")), ("No", ("geth", "reth", "besu"))):
            w = sum(pe["mean_by_client"][c] for c in cl)
            N[f"Fwd{name}NethermindHalf"] = pct(sum(pe["mean_by_client"][c] * fg["C"][c][k] for c in cl) / w, 0)
    # largest change of the consistency of a class between the queries at 1 and 5 s, without classes F and R
    N["ConsRangeMax"] = fmt(max(max(v) - min(v) for v in (
        [b["cov"] for b in LV[c]["by_age"] if 1 <= b["age_s"] <= 5] for c in ("C", "E", "U", "N"))))
    N["FirstSecCOne"] = fmt(next(b["cov"] for b in LV["C"]["first_seconds_fine"] if round(b["bin_s"], 1) == 0.9))
    # consistency over several classes: the mean coverage of their transactions at HEAD_AGE (Table of classes)
    def pooled(cs):
        lv = [LV[c]["level"] for c in cs]
        return sum(x["cov"] * x["n_tx"] for x in lv) / sum(x["n_tx"] for x in lv)
    N["ConsAll"] = fmt(pooled(("C", "E", "U", "N", "F", "R")))
    N["ConsAllPct"] = pct(pooled(("C", "E", "U", "N", "F", "R")))
    N["ConsNoR"] = fmt(pooled(("C", "E", "U", "N", "F")))
    N["ConsIncludable"] = fmt(pooled(("C", "E")))
    N["ConsNonIncludable"] = fmt(pooled(("U", "N", "F")))
    ln = r["answers"].get("low_nodes")
    if ln:
        N["LowNodesAll"] = fmt(ln["nodes"])
        N["LowNodesGeNinetyNine"] = pct(ln["ge99"] / ln["nodes"], 0)
        N["LowNodes"] = fmt(ln["low"])
        N["LowNodesShare"] = pct(ln["low"] / ln["nodes"])
        N["LowNodesMissShare"] = pct(ln["miss_share"], 0)
        if "by_threshold" in ln:  # nodes below other thresholds of the share of held class C transactions
            N["LowNodesHalf"] = fmt(ln["by_threshold"]["0.5"]["low"])
            tq = ln["by_threshold"]["0.75"]
            N["LowNodesTq"] = fmt(tq["low"])
            N["LowNodesTqMissShare"] = pct(tq["miss_share"], 0)
            N["LowNodesTqConsWithout"] = fmt(tq["cons_without"])
            N["LowNodesTqMissInPhases"] = pct(tq["misses_in_bad"], 0)
            N["LowNodesHalfMissShare"] = pct(ln["by_threshold"]["0.5"]["miss_share"], 0)
        N["LowNodesConsWithout"] = fmt(ln["cons_without"])
        N["LowNodesMissInPhases"] = pct(ln["misses_in_bad"], 0)
        N["LowNodesPhaseShare"] = pct(ln["bad_low"], 0)
        N["LowNodesPhaseShareRest"] = pct(ln["bad_rest"], 2)
        N["LowNodesRtt"] = f"{ln['rtt_low']:.0f}\\,ms"
        N["LowNodesRttRest"] = f"{ln['rtt_rest']:.0f}\\,ms"
        N["BesuErigonRespShare"] = pct(ln["resp_share_besu_erigon"], 0)
        N["BesuErigonMissShare"] = pct(ln["miss_share_besu_erigon"], 0)
        N["ErigonHeadKnown"] = fmt(ln["erigon_head_known"])
        N["ErigonHeadUnknown"] = fmt(ln["erigon_head_unknown"])
    sm = r["answers"].get("slot_miss")
    if sm:
        N["MissSlotMean"] = f"{sm['mean']:.1f}"
        N["MissSlotMedian"] = f"{sm['median']:.1f}"
        N["MissSlotPninetynine"] = f"{sm['p99']:.1f}"
        if "p975" in sm:
            N["MissSlotPlo"] = f"{sm['p025']:.1f}"
            N["MissSlotPhi"] = f"{sm['p975']:.1f}"
            N["MissSlotPninetyfive"] = f"{sm['p95']:.1f}"
            N["MissSlotMeanLo"] = f"{sm['mean_lo']:.1f}"
            N["MissSlotMeanHi"] = f"{sm['mean_hi']:.1f}"
        N["MissSlotBelowTwoShare"] = pct(sm["below_two"], 0)
        N["MissSlotDayMin"] = f"{sm['day_mean_min']:.1f}"
        N["MissSlotDayMax"] = f"{sm['day_mean_max']:.1f}"
    # transactions that fewer than half (BelowHalf) or fewer than 90% (BelowNinety) of the informative nodes held at
    # HEAD_AGE (below_shares), per set of BELOW_SETS
    for key, d in r["answers"].get("below", {}).items():
        for b, word in (("0.5", "Half"), ("0.9", "Ninety")):
            N[f"Below{word}{key}"] = pct2(d[b]["share"])
            N[f"Below{word}{key}N"] = fmt(d[b]["n"])
    # conclusion: "at least" and "at most", so rounded down and up (99.08 % -> 99.0 %, 0.0351 % -> 0.036 %)
    N["ClassActCCovPctFloor"] = f"{math.floor(1000 * LV['C']['level']['cov']) / 10:.1f}\\,\\%"
    bh = 100 * r["answers"]["below"]["CE"]["0.5"]["share"]
    bd = max(0, 1 - math.floor(math.log10(bh))) if bh > 0 else 1
    N["BelowHalfCECeil"] = f"{math.ceil(bh * 10 ** bd) / 10 ** bd:.{bd}f}\\,\\%"
    # lowest daily median of the hourly consistency of classes E and U (daily box figure)
    daily = {}
    for cls in ("E", "U"):
        for p in LV[cls]["hourly"]:
            daily.setdefault((cls, p["t_ns"] // (24 * HOUR)), []).append(p["cov"])
    N["DailyMedianMinEU"] = fmt(min(sorted(v)[len(v) // 2] for v in daily.values()), 2)
    dp = {}
    for p in LV["EPending"].get("hourly", []):
        dp.setdefault(p["t_ns"] // (24 * HOUR), []).append(p["cov"])
    if dp:
        N["DailyMedianMinEPending"] = f"{int(min(sorted(v)[len(v) // 2] for v in dp.values()) * 100) / 100:.2f}"  # rounded down
    for key, k in (("clean", "Clean"), ("all_e", "AllE")):
        u = used(key)
        if u:
            byday = defaultdict(list)
            for p in u:
                byday[dt.datetime.fromtimestamp(p["t_ns"] / NS, dt.timezone.utc).date()].append(p["cov"])
            med = [sorted(v)[len(v) // 2] if len(v) % 2 else sum(sorted(v)[len(v) // 2 - 1:len(v) // 2 + 1]) / 2
                   for v in byday.values()]
            N[f"Hourly{k}Min"] = fmt(min(p["cov"] for p in u))
            N[f"Hourly{k}Max"] = fmt(max(p["cov"] for p in u))
            N[f"Hourly{k}DayMedianMin"] = fmt(min(med))
            N[f"Hourly{k}DayMedianMax"] = fmt(max(med))
    N["HourlyExcluded"] = fmt(len(hr.get("clean", [])) - len(used("clean")))
    # the same for the classes of the daily figure (active nodes)
    for c in ("C", "E", "U"):
        u = [p for p in r["answers"].get("classes", {}).get(c, {}).get("hourly", []) if p["n_tx"] >= HOURLY_MIN_TX
             and not any(a < p["t_ns"] + HOUR and b > p["t_ns"] for a, b in outs)]
        if u:
            byday = defaultdict(list)
            for p in u:
                byday[dt.datetime.fromtimestamp(p["t_ns"] / NS, dt.timezone.utc).date()].append(p["cov"])
            med = [sorted(v)[len(v) // 2] if len(v) % 2 else sum(sorted(v)[len(v) // 2 - 1:len(v) // 2 + 1]) / 2
                   for v in byday.values()]
            N[f"HourlyAct{c}Min"] = fmt(min(p["cov"] for p in u))
            N[f"HourlyAct{c}Max"] = fmt(max(p["cov"] for p in u))
            N[f"HourlyAct{c}DayMedianMin"] = fmt(min(med))
            N[f"HourlyAct{c}DayMedianMax"] = fmt(max(med))
            N[f"HourlyAct{c}Hours"] = fmt(len(u))
            # central 95 % of the hourly values (2.5th to 97.5th percentile, linear interpolation)
            import numpy as np
            lo, hi = np.percentile([p["cov"] for p in u], [2.5, 97.5])
            N[f"HourlyAct{c}PLo"], N[f"HourlyAct{c}PHi"] = fmt(float(lo)), fmt(float(hi))
    # class R in the daily figure: range of the daily medians up to 1 November and from 4 November on, between which
    # the consistency of class R rose (same hours as the figure: DAILY_MIN_TX transactions, no outage, three hours a day)
    rday = defaultdict(list)
    for p in r["answers"].get("classes", {}).get("R", {}).get("hourly", []):
        if p["n_tx"] >= DAILY_MIN_TX and not any(a < p["t_ns"] + HOUR and b > p["t_ns"] for a, b in outs):
            rday[dt.datetime.fromtimestamp(p["t_ns"] / NS, dt.timezone.utc).date()].append(p["cov"])
    import numpy as np
    rmed = {d: float(np.median(v)) for d, v in rday.items() if len(v) >= 3}
    # reading example in the caption of the daily figure: class U on 26 October (same hours as the figure)
    exv = [p["cov"] for p in r["answers"].get("classes", {}).get("U", {}).get("hourly", [])
           if p["n_tx"] >= DAILY_MIN_TX and not any(a < p["t_ns"] + HOUR and b > p["t_ns"] for a, b in outs)
           and dt.datetime.fromtimestamp(p["t_ns"] / NS, dt.timezone.utc).date() == dt.date(2026, 10, 26)]
    if len(exv) >= 3:
        for key, q in zip(("Pten", "Qone", "Med", "Qthree", "Pninety"), np.percentile(exv, [10, 25, 50, 75, 90])):
            N[f"DailyExU{key}"] = fmt(float(q), 2)
    # range of the daily medians (the markers of the daily figure, same hours) per class
    for c in ("C", "EPending", "EDeep", "U", "R"):
        cday = defaultdict(list)
        for p in r["answers"].get("classes", {}).get(c, {}).get("hourly", []):
            if p["n_tx"] >= DAILY_MIN_TX and not any(a < p["t_ns"] + HOUR and b > p["t_ns"] for a, b in outs):
                cday[dt.datetime.fromtimestamp(p["t_ns"] / NS, dt.timezone.utc).date()].append(p["cov"])
        cmed = [float(np.median(v)) for v in cday.values() if len(v) >= 3]
        if cmed:
            N[f"Daily{c}Min"], N[f"Daily{c}Max"] = fmt(min(cmed)), fmt(max(cmed))
    for key, sel in (("Early", lambda d: d <= dt.date(2026, 11, 1)), ("Late", lambda d: d >= dt.date(2026, 11, 4))):
        v = [m for d, m in rmed.items() if sel(d)]
        if v:
            N[f"DailyR{key}Min"], N[f"DailyR{key}Max"] = fmt(min(v), 2), fmt(max(v), 2)
    cl = ev.get("clock", {})
    N["KernOffsetMaxUs"] = fmt(cl.get("kernel_offset_abs_max_us"), 0)
    N["SntpOffsetMaxUs"] = fmt(cl.get("sntp_offset_abs_max_us"), 0)
    vol = ev.get("volume", {})
    N["GbPerDay"] = fmt(vol.get("gb_per_day"), 2)
    N["GbHalfYear"] = fmt(vol.get("projection_gb_180d"), 0)
    hs = ev.get("header_serving", {})
    N["HeaderReqs"] = fmt(hs.get("requests"))
    N["HeadersServed"] = fmt(hs.get("headers_served"))
    return N


def write_numbers(N: dict, path: Path):
    """Writes the macros that the paper uses (paper_macros.txt), and no others."""
    used = set((HERE / "paper_macros.txt").read_text().split())
    if used - set(N):
        raise SystemExit(f"macros used in the text but not computed: {sorted(used - set(N))}")
    lines = ["% generated by analysis.py; do not edit"]
    for k, v in sorted(N.items()):
        if k not in used:
            continue
        assert k.isalpha(), k
        lines.append(f"\\newcommand{{\\n{k}}}{{{v}\\xspace}}")
    path.write_text("\n".join(lines) + "\n")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="frm")
    ap.add_argument("--to")
    ap.add_argument("--from-json", action="store_true",
                    help="only rewrite numbers.tex and the figures of the classes from data/results.json")
    ap.add_argument("--class-f", action="store_true",
                    help="recompute class F in data/results.json (after class_f_check.py), then as --from-json")
    ap.add_argument("--m2-curves", action="store_true",
                    help="recompute the forwarding curves in data/results.json, then as --from-json")
    ap.add_argument("--low-nodes", action="store_true",
                    help="recompute the aggregates of the nodes that miss most of class C, then as --from-json")
    ap.add_argument("--unexpected-fwd", action="store_true",
                    help="recompute the forwarding of transactions that stayed in their class, then as --from-json")
    ap.add_argument("--handshakes", action="store_true",
                    help="recompute the failed connection attempts by reason, then as --from-json")
    ap.add_argument("--slot-miss", action="store_true",
                    help="recompute the lacking transactions per slot, then as --from-json")
    ap.add_argument("--e-hourly", action="store_true",
                    help="recompute class E per hour by predecessors and the lacking transactions per slot, then as --from-json")
    ap.add_argument("--below", action="store_true",
                    help="recompute the shares of transactions held by fewer than half or 90%% of the nodes, then as --from-json")
    ap.add_argument("--connections", action="store_true",
                    help="recompute the connected and informative nodes and our own node of Section V-A, then as --from-json")
    ap.add_argument("--warmup", action="store_true",
                    help="recompute the announcements per connection and second since the connection opened, then as --from-json")
    ap.add_argument("--threshold", action="store_true",
                    help="recompute how many blocks a FairFIL threshold of k unknown transactions rejects falsely, then as --from-json")
    a = ap.parse_args()
    if a.threshold:
        r = json.loads((HERE / "data" / "results.json").read_text())
        con = duckdb.connect()
        con.sql(f"SET memory_limit='{DUCKDB_MEMORY}'")
        cfg = load(None)
        answer_level(con, cfg, r["from"], r["to"], r["min_uptime_s"], bad=r["excluded_hours"], only_e=True)
        r["answers"]["threshold"] = threshold_blocks(con, cfg, r["from"], r["to"], r["min_uptime_s"], bad=r["excluded_hours"])
        (HERE / "data" / "results.json").write_text(json.dumps(r, indent=1, default=str))
        print(json.dumps(r["answers"]["threshold"], indent=1, default=str))
    if a.below:
        r = json.loads((HERE / "data" / "results.json").read_text())
        con = duckdb.connect()
        con.sql(f"SET memory_limit='{DUCKDB_MEMORY}'")
        cfg = load(None)
        answer_level(con, cfg, r["from"], r["to"], r["min_uptime_s"], bad=r["excluded_hours"], only_e=True)
        kh = cfg.ages.index(HEAD_AGE)
        r["answers"]["below"] = below_shares(con, kh)
        # consistency check: the mean coverage of class C from the same answers must equal the table of the classes
        r["answers"]["below"]["C"]["cov_check"] = con.sql(f"""SELECT avg(c) FROM (SELECT hash, avg(h) c FROM ansc
            WHERE age_idx = {kh} AND pcls = 'C' GROUP BY 1)""").fetchone()[0]
        (HERE / "data" / "results.json").write_text(json.dumps(r, indent=1, default=str))
    if a.low_nodes:
        r = json.loads((HERE / "data" / "results.json").read_text())
        con = duckdb.connect()
        con.sql(f"SET memory_limit='{DUCKDB_MEMORY}'")
        r["answers"]["low_nodes"] = low_nodes(con, load(None), r)
        (HERE / "data" / "results.json").write_text(json.dumps(r, indent=1, default=str))
    if a.unexpected_fwd:
        r = json.loads((HERE / "data" / "results.json").read_text())
        con = duckdb.connect()
        con.sql(f"SET memory_limit='{DUCKDB_MEMORY}'")
        r["answers"]["unexpected_fwd"] = unexpected_forwarding(con, load(None), r["from"], r["to"], r["min_uptime_s"],
                                                               bad=r["excluded_hours"])
        (HERE / "data" / "results.json").write_text(json.dumps(r, indent=1, default=str))
    if a.handshakes:
        r = json.loads((HERE / "data" / "results.json").read_text())
        r["handshakes"] = handshakes(duckdb.connect(), load(None), r["from"], r["to"])
        r["sessions"] = session_lengths(load(None), r["from"], r["to"])
        (HERE / "data" / "results.json").write_text(json.dumps(r, indent=1, default=str))
    if a.slot_miss:
        r = json.loads((HERE / "data" / "results.json").read_text())
        r["answers"]["slot_miss"] = slot_miss(duckdb.connect(), load(None), r["from"], r["to"], r["min_uptime_s"],
                                              r["answers"]["classes"], bad=r["excluded_hours"])
        (HERE / "data" / "results.json").write_text(json.dumps(r, indent=1, default=str))
    if a.e_hourly:
        r = json.loads((HERE / "data" / "results.json").read_text())
        con = duckdb.connect()
        con.sql(f"SET memory_limit='{DUCKDB_MEMORY}'")
        cfg = load(None)
        e = answer_level(con, cfg, r["from"], r["to"], r["min_uptime_s"], bad=r["excluded_hours"], only_e=True)
        for k, v in e.items():
            r["answers"]["classes"][k]["hourly"] = v
        r["answers"]["slot_miss"] = slot_miss(con, cfg, r["from"], r["to"], r["min_uptime_s"], r["answers"]["classes"],
                                              bad=r["excluded_hours"])
        (HERE / "data" / "results.json").write_text(json.dumps(r, indent=1, default=str))
    if a.m2_curves:
        r = json.loads((HERE / "data" / "results.json").read_text())
        r["first_sight"]["forwarding_grid"] = forwarding_curves(duckdb.connect(), load(None), r["from"], r["to"],
                                                                r["min_uptime_s"], bad=r["excluded_hours"])
        (HERE / "data" / "results.json").write_text(json.dumps(r, indent=1, default=str))
    if a.class_f:
        r = json.loads((HERE / "data" / "results.json").read_text())
        r["answers"]["classes"]["F"] = answer_level(duckdb.connect(), load(None), r["from"], r["to"], r["min_uptime_s"],
                                                    bad=r["excluded_hours"], only_f=True)
        (HERE / "data" / "results.json").write_text(json.dumps(r, indent=1, default=str))
    if a.connections:
        r = json.loads((HERE / "data" / "results.json").read_text())
        con = duckdb.connect()
        con.sql(f"SET memory_limit='{DUCKDB_MEMORY}'")
        r["connections"] = connections_check(con, load(None), r["from"], r["to"], r["min_uptime_s"], bad=r["excluded_hours"])
        (HERE / "data" / "results.json").write_text(json.dumps(r, indent=1, default=str))
        print(json.dumps(r["connections"], indent=1, default=str))
    if a.warmup:
        r = json.loads((HERE / "data" / "results.json").read_text())
        r["warmup_rate"] = warmup_rate(duckdb.connect(), load(None), r["from"], r["to"])
        (HERE / "data" / "results.json").write_text(json.dumps(r, indent=1, default=str))
    if a.from_json or a.class_f or a.m2_curves or a.e_hourly or a.slot_miss or a.low_nodes or a.unexpected_fwd or a.handshakes or a.below or a.threshold or a.warmup or a.connections:
        r = json.loads((HERE / "data" / "results.json").read_text())
        r["representativeness"] = representativeness(r["client_Eh"], r["population"]["distinct_peers"])
        r["answers"]["sens_age"] = {int(k): v for k, v in r["answers"]["sens_age"].items()}  # JSON keys are strings
        (HERE / "figures").mkdir(exist_ok=True)
        plot_style()
        fig_classes(r["answers"]["classes"], HERE / "figures" / "coverage_classes.pdf")
        fig_daily(r["answers"]["classes"], r["outages"], HERE / "figures" / "daily.pdf")
        fig_first_seconds(r["answers"]["classes"], HERE / "figures" / "first_seconds.pdf")
        fig_forwarding(r["first_sight"]["forwarding_grid"], r["propagation_ci"]["0.9"]["median_ms"], HERE / "figures" / "forwarding.pdf")
        write_numbers(numbers(r), HERE / "numbers.tex")
        return
    if not (a.frm and a.to):
        ap.error("--from and --to are required")
    cfg = load(None)
    start, end = _ts(a.frm), _ts(a.to)
    q = query.Q(cfg)
    con = duckdb.connect()
    # MC_PAPER_CHECKPOINT: r is saved before and after the answer tables (the long part) and after every step, and a rerun with the
    # same period resumes from the last saved step (the steps after below_shares need no DuckDB state of earlier ones)
    ck = os.environ.get("MC_PAPER_CHECKPOINT")
    r = None
    if ck and Path(ck).exists():
        import pickle
        saved = pickle.loads(Path(ck).read_bytes())
        if saved.get("from") == start and saved.get("to") == end:
            r, bad = saved, saved["excluded_hours"]
            print("resuming from", ck, flush=True)

    def save():
        if ck:
            import pickle
            Path(ck + ".tmp").write_bytes(pickle.dumps(r))
            os.replace(ck + ".tmp", ck)

    if r is None:
        r = {"from": start, "to": end, "hours": (end - start) / HOUR,
             "from_utc": dt.datetime.fromtimestamp(start / NS, dt.timezone.utc).strftime("%Y-%m-%d %H:%M"),
             "to_utc": dt.datetime.fromtimestamp(end / NS, dt.timezone.utc).strftime("%Y-%m-%d %H:%M")}
        r["outages"] = outage_windows(cfg, start, end)
        r["excluded_hours"] = bad = excluded_hours(r["outages"], start, end)
        r["evaluation"] = evaluate.evaluate(cfg, start, end, selection_check=False)  # not in the paper, see evaluate.py
        r["coverage"] = q.coverage_curves(start, end)
        r["coverage_client_E"] = {c: q.coverage_curves(start, end, client=c).get("E", []) for c in CLIENTS}
        r["m2_E"] = q.m2_curves(start, end, "E")
        r["ttc_E"] = q.ttc(start, end, "E")
        r["strata_Eh"] = q.by_dimension(start, end, "stratum", cfg.ages.index(HEAD_AGE), "E")
        r["series_E1"] = q.coverage_series(start, end, "E", 0, HOUR)
        r["series_Eh"] = q.coverage_series(start, end, "E", cfg.ages.index(HEAD_AGE), HOUR)
        r["private"] = {k: v for k, v in q.private(start, end, HOUR).items() if k != "series"}
        r["jaccard_E"] = q.jaccard(start, end, "E")["series"]
        r["rounds"] = rounds_analysis(con, cfg, start, end, q.min_up)
        r["peers"] = peer_analysis(con, cfg, start, end, q.min_up)
        r["population"] = population(con, cfg, start, end)
        r["m2_spread_E"] = m2_spread(con, cfg, start, end, q.min_up)
        r["sender_boot_E"] = sender_bootstrap(con, cfg, start, end, q.min_up)
        r["body_path_mix"] = body_path_mix(con, cfg, start, end)
        save()
    if "answers" not in r:
        answers = answer_level(con, cfg, start, end, q.min_up, bad=bad)
        answers["below"] = below_shares(con, cfg.ages.index(HEAD_AGE))  # ansc of class_outputs, before low_nodes rebuilds it
        r["answers"] = answers
        save()
    if "fan_out" not in r:
        r["fan_out"] = fan_out(con, cfg, start, end)
        save()
    if "propagation_E" not in r:
        r["propagation_E"] = propagation(con, cfg, q, start, end)
        save()
    if "propagation_ci" not in r:
        r["propagation_ci"] = propagation_ci(con, cfg, start, end, q.min_up, bad=bad)
        save()
    if "inclusion_timing" not in r:
        r["inclusion_timing"] = inclusion_timing(con, cfg, start, end, q.min_up)
        save()
    if "serve_check" not in r:
        r["serve_check"] = serve_check(con, cfg, start, end, q.min_up, bad=bad)
        save()
    if "warmup_rate" not in r:
        r["warmup_rate"] = warmup_rate(con, cfg, start, end)
        save()
    if "first_sight" not in r:
        r["first_sight"] = first_sight_classes(con, cfg, start, end, q.min_up, bad=bad)
        save()
    if "forwarding_grid" not in r["first_sight"]:
        r["first_sight"]["forwarding_grid"] = forwarding_curves(con, cfg, start, end, q.min_up, bad=bad)
        save()
    if "slot_miss" not in r["answers"]:
        r["answers"]["slot_miss"] = slot_miss(con, cfg, start, end, q.min_up, r["answers"]["classes"], bad=bad)
        save()
    if "missing_Ch" not in r:
        r["missing_Ch"] = q.missing(start, end, "C", cfg.ages.index(HEAD_AGE))
        save()
    if "private_ci" not in r:
        r["private_ci"] = private_ci(con, cfg, start, end, q.m3_min_up)
        save()
    r["client_Eh"] = q.by_dimension(start, end, "client", cfg.ages.index(HEAD_AGE), "E")
    r["representativeness"] = representativeness(r["client_Eh"], r["population"]["distinct_peers"])
    r["dumpster"] = dumpster_period(cfg, start, end)
    r["min_uptime_s"] = int(cfg.agg["min_uptime_s"])
    r["sessions"] = session_lengths(cfg, start, end)
    r["handshakes"] = handshakes(con, cfg, start, end)
    if "low_nodes" not in r["answers"]:
        r["answers"]["low_nodes"] = low_nodes(con, cfg, r)
        save()
    if "connections" not in r:
        r["connections"] = connections_check(con, cfg, start, end, q.min_up, bad=bad)
        save()
    r["tx_distinct"] = dict(zip(("seen", "sampled"), con.sql(f"""SELECT count(DISTINCT hash), count(DISTINCT hash) FILTER (WHERE m1_sampled)
        FROM {_raw(cfg, "tx", start, end)} WHERE first_seen_ns >= {start} AND first_seen_ns < {end}""").fetchone()))
    if r["representativeness"] and abs(r["representativeness"]["overlap_hours"] - r["hours"]) > 1e-6:
        raise SystemExit("data/crawler_mix.json covers another period; run crawler_mix.py with the same --from/--to")

    (HERE / "data").mkdir(exist_ok=True)
    (HERE / "figures").mkdir(exist_ok=True)
    slim = {k: v for k, v in r.items() if k != "rounds"} | {"rounds": {k: v for k, v in r["rounds"].items() if k != "ecdf_E"}}
    slim["peers"] = {k: v for k, v in r["peers"].items() if k != "rates"}
    slim["answers"] = {k: v for k, v in r["answers"].items() if k != "peer_rates"}
    (HERE / "data" / "results.json").write_text(json.dumps(slim, indent=1, default=str))
    plot_style()
    act = {k: v["mean"] for k, v in r["rounds"]["send_age"].items()}
    fig_classes(r["answers"]["classes"], HERE / "figures" / "coverage_classes.pdf")
    fig_daily(r["answers"]["classes"], r["outages"], HERE / "figures" / "daily.pdf")
    fig_clients(r["coverage_client_E"], r["m2_E"], act, HERE / "figures" / "coverage_clients.pdf")
    fig_first_seconds(r["answers"]["classes"], HERE / "figures" / "first_seconds.pdf")
    fig_forwarding(r["first_sight"]["forwarding_grid"], r["propagation_ci"]["0.9"]["median_ms"], HERE / "figures" / "forwarding.pdf")
    fig_timing(r["answers"]["clean_first_seconds_client_fine"], HERE / "figures" / "timing.pdf")
    fig_missing(r["missing_Ch"], HERE / "figures" / "missing_peers.pdf")
    fig_propagation(r["propagation_E"], HERE / "figures" / "propagation.pdf")
    fig_ecdf(r["rounds"]["ecdf_E"], HERE / "figures" / "pertx_ecdf.pdf")
    fig_peers(r["answers"]["peer_rates"], HERE / "figures" / "peer_rates.pdf")
    fig_hourly(r["series_E1"], r["series_Eh"], HERE / "figures" / "hourly.pdf")
    rj = json.loads(json.dumps(slim, default=str))  # as --from-json (str keys), with the integer ages of sens_age
    rj["answers"]["sens_age"] = {int(k): v for k, v in rj["answers"]["sens_age"].items()}
    write_numbers(numbers(rj), HERE / "numbers.tex")
    print(json.dumps({k: slim[k] for k in ("coverage", "peers", "private")}, indent=1, default=str)[:4000])


if __name__ == "__main__":
    main()
