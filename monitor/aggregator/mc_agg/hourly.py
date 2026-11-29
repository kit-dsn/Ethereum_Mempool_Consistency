"""Hourly aggregate tables.

All tables hold additive quantities (moment sums, at-risk/event counts, histogram bins), so any range of
hours is combined exactly by summation. Rows are restricted to the observer's steady state: the reference
time (first sight, slot time) must lie at least `min_uptime_s` after the last run start or gap.

  agg/hourly/cov      hour, class, age_idx, client, stratum, tx_type: n, s1, s2, ans, held   (M1 coverage)
  agg/hourly/ttc      hour, class, q, age_idx: at_risk, events, n_tx                           (M1 time to coverage)
  agg/hourly/jaccard  hour, class, age_idx, pair_kind: n_pairs, mean, p25, p50, p75, n_tx, n_peers
  agg/hourly/m2       hour, class, client, t_s: n, s1, s2                                      (M2 coverage)
  agg/hourly/private  hour: n_blocks, n_txs, n_seen, share n/s1/s2, lead bins                  (M3)
  agg/hourly/peers    hour, peer: class-E answers and misses at >= 5 s, split by how many other peers held the
                      transaction, the same for class C (suffix _c); probe RTT; announcements and announcement delay
                     

  agg/hourly/missing  hour, class (E, C), age_idx, variant, bucket: number of transactions by how many answering peers
                      did not hold them, over all peers and without the peers that missed more than 10% of the clean
                      (class C) questions of that hour

The peers table holds node identifiers like the raw data; the dashboard API reports it only aggregated or
anonymised.
"""
from __future__ import annotations

import datetime as dt
from collections import defaultdict
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa

from . import metrics
from .config import Config
from .rawio import NS, read
from .windows import Sessions, _in_list, write

HOUR = 3600 * NS
EXCLUDED_CLASSES = ("included", "unknown")


def hour_path(root: Path, table: str, hour_ns: int) -> Path:
    t = dt.datetime.fromtimestamp(hour_ns / NS, dt.timezone.utc)
    d = root / "agg" / "hourly" / table / f"date={t:%Y-%m-%d}"
    d.mkdir(parents=True, exist_ok=True)
    return d / f"{table}-{t:%H}.parquet"


def _agg_files(root: Path, table: str, start_ns: int, end_ns: int) -> list[str]:
    out = []
    d0 = dt.datetime.fromtimestamp(start_ns / NS, dt.timezone.utc).date()
    d1 = dt.datetime.fromtimestamp(end_ns / NS, dt.timezone.utc).date()
    while d0 <= d1:
        part = root / "agg" / table / f"date={d0.isoformat()}"
        if part.is_dir():
            out += sorted(str(p) for p in part.glob("*.parquet"))
        d0 += dt.timedelta(days=1)
    return out


def _read_agg(con, root: Path, table: str, col: str, start_ns: int, end_ns: int, where: str = "TRUE"):
    fs = _agg_files(root, table, start_ns, end_ns)
    if not fs:
        return None
    flist = "[" + ",".join(f"'{f}'" for f in fs) + "]"
    return con.sql(f"SELECT * FROM read_parquet({flist}, union_by_name=true) "
                   f"WHERE {col} >= {start_ns} AND {col} < {end_ns} AND ({where})").fetch_arrow_table()


def coverage(con, cfg: Config, h: int) -> pa.Table | None:
    min_up = int(cfg.agg.get("min_uptime_s", 300))
    r = _read_agg(con, cfg.root, "rounds", "sent_ns", h, h + HOUR,
                  where=f"class_t NOT IN {EXCLUDED_CLASSES} AND up_s >= {min_up}")
    if r is None or r.num_rows == 0:
        return None
    acc = defaultdict(lambda: [0, 0.0, 0.0, 0, 0])
    rows = r.to_pylist()
    for x in rows:
        # class C (clean executable) is a subset of E and gets rows of its own
        for cls in (x["class_t"], "C") if x.get("clean") else (x["class_t"],):
            dims = (cls, x["age_idx"], x["stratum"] or "", -1 if x["tx_type"] is None else x["tx_type"])
            per = [("all", x["n_ans"], x["n_held"])] + [(c, x[f"n_ans_{c}"], x[f"n_held_{c}"]) for c in cfg.clients]
            for client, ans, held in per:
                if ans == 0:
                    continue
                a = acc[dims + (client,)]
                cov = held / ans
                a[0] += 1
                a[1] += cov
                a[2] += cov * cov
                a[3] += ans
                a[4] += held
    out = defaultdict(list)
    for (cls, age, stratum, ty, client), (n, s1, s2, ans, held) in sorted(acc.items()):
        out["hour_ns"].append(h)
        out["class"].append(cls)
        out["age_idx"].append(age)
        out["age_s"].append(cfg.ages[age])
        out["stratum"].append(stratum)
        out["tx_type"].append(ty)
        out["client"].append(client)
        out["n"].append(n)
        out["s1"].append(s1)
        out["s2"].append(s2)
        out["ans"].append(ans)
        out["held"].append(held)
    return pa.table(out)


def time_to_coverage(con, cfg: Config, h: int) -> pa.Table | None:
    """For transactions first seen in hour h. Needs rounds up to h + 1 h + max age."""
    min_up = int(cfg.agg.get("min_uptime_s", 300))
    max_age = int(cfg.ages[-1]) + 60
    r = _read_agg(con, cfg.root, "rounds", "sent_ns", h, h + HOUR + max_age * NS,
                  where=f"first_seen_ns >= {h} AND first_seen_ns < {h + HOUR} AND up_s >= {min_up}")
    if r is None or r.num_rows == 0:
        return None
    per_tx = defaultdict(list)
    first_class = {}
    first_clean = {}
    for x in sorted(r.to_pylist(), key=lambda x: (x["hash"], x["age_idx"])):
        hsh = x["hash"]
        if hsh not in first_class:
            first_class[hsh] = x["class_t"]
            first_clean[hsh] = bool(x.get("clean"))
        # a round is usable while the tx keeps the class it had at its first round
        usable = x["class_t"] == first_class[hsh] and x["n_ans"] > 0
        per_tx[hsh].append((x["age_idx"], x["cov"], usable))
    n_ages = len(cfg.ages)
    out = defaultdict(list)
    by_class = defaultdict(list)
    for hsh, rounds in per_tx.items():
        if first_class[hsh] not in EXCLUDED_CLASSES:
            by_class[first_class[hsh]].append(rounds)
            if first_clean[hsh]:  # class C: clean executable at its first round
                by_class["C"].append(rounds)
    for cls, txs in sorted(by_class.items()):
        for q in (0.5, 0.9, 0.99):
            at_risk, events = metrics.time_to_coverage_rows(txs, q, n_ages)
            for k in range(n_ages):
                out["hour_ns"].append(h)
                out["class"].append(cls)
                out["q"].append(q)
                out["age_idx"].append(k)
                out["age_s"].append(cfg.ages[k])
                out["at_risk"].append(at_risk[k])
                out["events"].append(events[k])
                out["n_tx"].append(len(txs))
    return pa.table(out) if out else None


def jaccard(con, cfg: Config, h: int, sessions: Sessions) -> pa.Table | None:
    min_up = int(cfg.agg.get("min_uptime_s", 300))
    age = float(cfg.agg["jaccard_age_s"])
    if age not in cfg.ages:
        return None
    age_idx = cfg.ages.index(age)
    r = _read_agg(con, cfg.root, "rounds", "sent_ns", h, h + HOUR,
                  where=f"age_idx = {age_idx} AND class_t NOT IN {EXCLUDED_CLASSES} AND up_s >= {min_up}")
    if r is None or r.num_rows == 0:
        return None
    cls_of = dict(zip(r["hash"].to_pylist(), r["class_t"].to_pylist()))
    hl = "(" + ",".join(f"'{x}'" for x in cls_of) + ")"
    p = read(con, cfg.root, "probe", h - 10 * NS, h + HOUR + 20 * NS,
             where=f"age_target_s = {age} AND hash IN {hl}", columns="hash, peer, result, peer_head")
    if p is None or p.num_rows == 0:
        return None
    max_lag = int(cfg.agg["max_peer_lag_blocks"])
    head_of = dict(zip(r["hash"].to_pylist(), r["head_block"].to_pylist()))
    min_shared = int(cfg.agg["jaccard_min_shared"])
    rows = [x for x in p.to_pylist() if x["result"] in ("held", "not_held")
            and not sessions.is_self.get(x["peer"]) and sessions.client.get(x["peer"]) in cfg.clients
            and not (x["peer_head"] and head_of[x["hash"]] > x["peer_head"] + max_lag)]
    out = defaultdict(list)
    for cls in sorted(set(cls_of.values())):
        sel = [x for x in rows if cls_of.get(x["hash"]) == cls]
        if not sel:
            continue
        peers = sorted({x["peer"] for x in sel})
        txs = sorted({x["hash"] for x in sel})
        pi = {p_: i for i, p_ in enumerate(peers)}
        ti = {t: i for i, t in enumerate(txs)}
        held = np.zeros((len(peers), len(txs)), dtype=bool)
        ans = np.zeros((len(peers), len(txs)), dtype=bool)
        for x in sel:
            ans[pi[x["peer"]], ti[x["hash"]]] = True
            held[pi[x["peer"]], ti[x["hash"]]] = x["result"] == "held"
        J, i, j = metrics.jaccard_pairs(held, ans, min_shared)
        client = np.array([sessions.client[p_] for p_ in peers], dtype=object)
        same = client[i] == client[j]
        for kind, mask in (("all", np.ones_like(same, dtype=bool)), ("same_client", same), ("cross_client", ~same)):
            v = J[mask]
            if v.size == 0:
                continue
            out["hour_ns"].append(h)
            out["class"].append(cls)
            out["age_idx"].append(age_idx)
            out["pair_kind"].append(kind)
            out["n_pairs"].append(int(v.size))
            out["mean"].append(float(v.mean()))
            out["p25"].append(float(np.percentile(v, 25)))
            out["p50"].append(float(np.percentile(v, 50)))
            out["p75"].append(float(np.percentile(v, 75)))
            out["n_tx"].append(len(txs))
            out["n_peers"].append(len(peers))
    return pa.table(out) if out else None


def m2(con, cfg: Config, h: int) -> pa.Table | None:
    min_up = int(cfg.agg.get("min_uptime_s", 300))
    t = _read_agg(con, cfg.root, "m2tx", "first_seen_ns", h, h + HOUR, where=f"up_s >= {min_up}")
    if t is None or t.num_rows == 0:
        return None
    grid = [float(g) for g in cfg.agg["m2_grid_s"]]
    acc = defaultdict(lambda: [0, 0.0, 0.0])
    for x in t.to_pylist():
        for cls in ((x["class_sel"] or "unclassified"), "C") if x.get("clean_sel") else ((x["class_sel"] or "unclassified"),):
            for g in grid:
                key = f"{g:g}".replace(".", "p")
                for client in ["all"] + cfg.clients:
                    el = x["n_elig"] if client == "all" else x[f"n_elig_{client}"]
                    if not el:
                        continue
                    rc = x[f"n_rcv_{key}"] if client == "all" else x[f"n_rcv_{key}_{client}"]
                    v = rc / el
                    a = acc[(cls, client, g)]
                    a[0] += 1
                    a[1] += v
                    a[2] += v * v
    out = defaultdict(list)
    for (cls, client, g), (n, s1, s2) in sorted(acc.items()):
        for k, v in (("hour_ns", h), ("class", cls), ("client", client), ("t_s", g), ("n", n), ("s1", s1), ("s2", s2)):
            out[k].append(v)
    return pa.table(out)


def private(con, cfg: Config, h: int) -> pa.Table | None:
    min_up = int(cfg.agg.get("m3_min_uptime_s", 1800))
    b = _read_agg(con, cfg.root, "blocks", "slot_ns", h, h + HOUR, where=f"up_s >= {min_up}")
    if b is None or b.num_rows == 0:
        return None
    rows = b.to_pylist()
    shares = [x["private_share"] for x in rows if x["private_share"] is not None]
    n, s1, s2 = metrics.moments(shares)
    out = {"hour_ns": [h], "n_blocks": [len(rows)], "n_txs": [sum(x["n_txs"] for x in rows)],
           "n_seen": [sum(x["n_seen_before"] for x in rows)], "n": [n], "s1": [s1], "s2": [s2]}
    nbins = len([k for k in rows[0] if k.startswith("lead_bin_")])
    for i in range(nbins):
        out[f"lead_bin_{i}"] = [sum(x[f"lead_bin_{i}"] for x in rows)]
    return pa.table(out)


TX_DRIVEN_BELOW = 0.5     # a miss on a transaction that fewer than half of the answering peers held
ISOLATED_FROM = 0.9       # a miss on a transaction that at least 90% of the answering peers held


def peers(con, cfg: Config, h: int, sessions: Sessions) -> pa.Table | None:
    """Per peer and hour. Answers: class-E probe rounds at ages of 5 s or more, with the M1 rules for
    counting an answer (five clients, not our node, head lag, held / not held). A miss is split by the round's
    coverage over all answering peers: below 50% the transaction itself was poorly spread (transaction-driven), from
    90% on nearly every other peer held it (isolated). RTT: median probe round trip. Announcements: any sampled
    transaction announced or sent outside a session's warm-up; delay: median time from our first sight to the
    peer's first delivery, M2 cohort, within 30 s."""
    min_up = int(cfg.agg.get("min_uptime_s", 300))
    k5 = cfg.ages.index(5)
    lag = int(cfg.agg["max_peer_lag_blocks"])
    warm_ms = int(cfg.raw["m2"]["session_warmup_s"]) * 1000
    r = _read_agg(con, cfg.root, "rounds", "sent_ns", h, h + HOUR,
                  where=f"class_t = 'E' AND age_idx >= {k5} AND up_s >= {min_up} AND n_ans > 0")
    meta = pa.table({"peer": list(sessions.client), "client": [sessions.client[p] for p in sessions.client],
                     "self": [bool(sessions.is_self.get(p)) for p in sessions.client]})
    con.register("pmeta", meta)
    parts = []
    if r is not None and r.num_rows:
        con.register("prounds", r.select(["hash", "age_target_s", "sent_ns", "head_block", "cov", "clean"]))
        pr = read(con, cfg.root, "probe", h - 5 * NS, h + HOUR + 15 * NS,
                  where=f"hash IN {_in_list(set(r['hash'].to_pylist()))}",
                  columns="hash, age_target_s, sent_ns, peer, result, rtt_ms, peer_head")
        if pr is not None:
            con.register("pprobe", pr)
            clients = ",".join(f"'{c}'" for c in cfg.clients)
            parts.append(con.sql(f"""
                SELECT p.peer, count(*) n_ans, sum((p.result = 'not_held')::INT) n_miss,
                       sum((p.result = 'not_held' AND r.cov < {TX_DRIVEN_BELOW})::INT) n_miss_tx,
                       sum((p.result = 'not_held' AND r.cov >= {ISOLATED_FROM})::INT) n_miss_iso,
                       sum(r.clean::INT) n_ans_c, sum((p.result = 'not_held' AND r.clean)::INT) n_miss_c,
                       sum((p.result = 'not_held' AND r.clean AND r.cov < {TX_DRIVEN_BELOW})::INT) n_miss_tx_c,
                       sum((p.result = 'not_held' AND r.clean AND r.cov >= {ISOLATED_FROM})::INT) n_miss_iso_c,
                       median(p.rtt_ms) rtt_ms
                FROM pprobe p JOIN prounds r ON r.hash = p.hash AND r.age_target_s = p.age_target_s::DOUBLE
                JOIN pmeta m ON m.peer = p.peer
                WHERE abs(p.sent_ns - r.sent_ns) < {10 * NS} AND p.result IN ('held', 'not_held') AND NOT m.self
                  AND m.client IN ({clients}) AND (p.peer_head = 0 OR r.head_block <= p.peer_head + {lag})
                GROUP BY 1""").fetch_arrow_table())
            con.unregister("pprobe")
        con.unregister("prounds")
    ann = read(con, cfg.root, "ann", h, h + HOUR, where=f"ms_since_session >= {warm_ms}", columns="hash, peer, t_ns")
    if ann is not None and ann.num_rows:
        con.register("pann", ann)
        tx = read(con, cfg.root, "tx", h - 60 * NS, h + HOUR, where="m2_sampled AND NOT m1_sampled AND fresh",
                  columns="hash, first_seen_ns")
        cnt = con.sql("SELECT peer, count(*) n_ann FROM pann GROUP BY 1").fetch_arrow_table()
        if tx is not None and tx.num_rows:
            con.register("ptx", tx)
            dly = con.sql(f"""
                SELECT peer, count(*) n_delay, median(d) delay_ms FROM (
                  SELECT a.peer, (min(a.t_ns) - any_value(t.first_seen_ns)) / 1e6 d FROM pann a JOIN ptx t USING (hash)
                  WHERE t.first_seen_ns >= {h} AND t.first_seen_ns < {h + HOUR} GROUP BY a.peer, a.hash)
                WHERE d >= 0 AND d <= 30000 GROUP BY 1""").fetch_arrow_table()
            con.unregister("ptx")
        else:
            dly = None
        con.unregister("pann")
        con.register("pcnt", cnt)
        if dly is not None:
            con.register("pdly", dly)
            parts.append(con.sql("SELECT c.peer, c.n_ann, d.n_delay, d.delay_ms FROM pcnt c LEFT JOIN pdly d USING (peer)").fetch_arrow_table())
            con.unregister("pdly")
        else:
            parts.append(con.sql("SELECT peer, n_ann, NULL::BIGINT n_delay, NULL::DOUBLE delay_ms FROM pcnt").fetch_arrow_table())
        con.unregister("pcnt")
    if not parts:
        con.unregister("pmeta")
        return None
    for i, t in enumerate(parts):
        con.register(f"part{i}", t)
    if len(parts) == 2:
        joined = "part0 FULL JOIN part1 USING (peer)"
        cols = "n_ans, n_miss, n_miss_tx, n_miss_iso, n_ans_c, n_miss_c, n_miss_tx_c, n_miss_iso_c, rtt_ms, n_ann, n_delay, delay_ms"
    elif "n_ans" in parts[0].column_names:
        joined, cols = "part0", ("n_ans, n_miss, n_miss_tx, n_miss_iso, n_ans_c, n_miss_c, n_miss_tx_c, n_miss_iso_c, rtt_ms, "
                                 "0 n_ann, NULL n_delay, NULL delay_ms")
    else:
        joined, cols = "part0", ("0 n_ans, 0 n_miss, 0 n_miss_tx, 0 n_miss_iso, 0 n_ans_c, 0 n_miss_c, 0 n_miss_tx_c, "
                                 "0 n_miss_iso_c, NULL rtt_ms, n_ann, n_delay, delay_ms")
    out = con.sql(f"""SELECT {h}::BIGINT hour_ns, peer, m.client, {cols} FROM {joined} JOIN pmeta m USING (peer)
                      WHERE NOT m.self AND m.client IN ({",".join(f"'{c}'" for c in cfg.clients)})""").fetch_arrow_table()
    for i in range(len(parts)):
        con.unregister(f"part{i}")
    con.unregister("pmeta")
    # fill missing counts with 0 so that sums over hours are exact
    return con.sql("""SELECT hour_ns, peer, client, coalesce(n_ans, 0)::BIGINT n_ans, coalesce(n_miss, 0)::BIGINT n_miss,
                             coalesce(n_miss_tx, 0)::BIGINT n_miss_tx, coalesce(n_miss_iso, 0)::BIGINT n_miss_iso,
                             coalesce(n_ans_c, 0)::BIGINT n_ans_c, coalesce(n_miss_c, 0)::BIGINT n_miss_c,
                             coalesce(n_miss_tx_c, 0)::BIGINT n_miss_tx_c, coalesce(n_miss_iso_c, 0)::BIGINT n_miss_iso_c,
                             rtt_ms::DOUBLE rtt_ms, coalesce(n_ann, 0)::BIGINT n_ann, coalesce(n_delay, 0)::BIGINT n_delay,
                             delay_ms::DOUBLE delay_ms FROM out""").fetch_arrow_table()


MISSING_BUCKETS = [(0, 0, "0"), (1, 1, "1"), (2, 3, "2-3"), (4, 10, "4-10"), (11, 10**9, "more than 10")]
BAD_IN_HOUR = 0.10       # a peer that missed more than 10% of the clean questions of an hour holds almost nothing
BAD_MIN_ANSWERS = 30     # clean answers needed in the hour to judge a peer


def missing(con, cfg: Config, h: int, sessions: Sessions) -> pa.Table | None:
    """How many answering peers did not hold a transaction. Per class-E question of the hour (and its
    clean part, class C): the number of eligible answering peers whose answer did not contain the transaction, over all
    peers and without the peers that missed more than BAD_IN_HOUR of the clean questions they answered in the same hour
    (at least BAD_MIN_ANSWERS of them). Counting rules as M1."""
    min_up = int(cfg.agg.get("min_uptime_s", 300))
    lag = int(cfg.agg["max_peer_lag_blocks"])
    r = _read_agg(con, cfg.root, "rounds", "sent_ns", h, h + HOUR, where=f"class_t = 'E' AND up_s >= {min_up} AND n_ans > 0")
    if r is None or r.num_rows == 0:
        return None
    con.register("mrounds", r.select(["hash", "age_idx", "age_target_s", "sent_ns", "head_block", "clean"]))
    pr = read(con, cfg.root, "probe", h - 5 * NS, h + HOUR + 15 * NS, where=f"hash IN {_in_list(set(r['hash'].to_pylist()))}",
              columns="hash, age_target_s, sent_ns, peer, result, peer_head")
    if pr is None:
        con.unregister("mrounds")
        return None
    meta = pa.table({"peer": list(sessions.client), "client": [sessions.client[p] for p in sessions.client],
                     "self": [bool(sessions.is_self.get(p)) for p in sessions.client]})
    con.register("mmeta", meta)
    con.register("mprobe", pr)
    clients = ",".join(f"'{c}'" for c in cfg.clients)
    con.sql(f"""CREATE OR REPLACE TEMP TABLE m_ans AS
        SELECT r.hash, r.age_idx, r.sent_ns, r.clean, p.peer, (p.result = 'not_held')::INT miss
        FROM mprobe p JOIN mrounds r ON r.hash = p.hash AND r.age_target_s = p.age_target_s::DOUBLE JOIN mmeta m ON m.peer = p.peer
        WHERE abs(p.sent_ns - r.sent_ns) < {10 * NS} AND p.result IN ('held', 'not_held') AND NOT m.self
          AND m.client IN ({clients}) AND (p.peer_head = 0 OR r.head_block <= p.peer_head + {lag})""")
    bad = {p for (p,) in con.sql(f"""SELECT peer FROM m_ans WHERE clean GROUP BY 1
                                     HAVING count(*) >= {BAD_MIN_ANSWERS} AND avg(miss) > {BAD_IN_HOUR}""").fetchall()}
    con.register("mbad", pa.table({"peer": sorted(bad) or [""]}))
    rows = con.sql("""SELECT hash, age_idx, any_value(clean), sum(miss), sum(miss) FILTER (WHERE peer NOT IN (SELECT peer FROM mbad)),
                             count(*) FILTER (WHERE peer NOT IN (SELECT peer FROM mbad))
                      FROM m_ans GROUP BY hash, age_idx, sent_ns""").fetchall()
    for t in ("mrounds", "mmeta", "mprobe", "mbad"):
        con.unregister(t)
    acc = defaultdict(int)
    for _, age, clean, m_all, m_good, n_good in rows:
        for cls in ("E", "C") if clean else ("E",):
            for variant, m, ok in (("all", m_all, True), ("without_bad", m_good or 0, n_good > 0)):
                if not ok:
                    continue
                b = next(lbl for lo, hi, lbl in MISSING_BUCKETS if lo <= m <= hi)
                acc[(cls, age, variant, b)] += 1
    out = defaultdict(list)
    for (cls, age, variant, b), n in sorted(acc.items()):
        for k, v in (("hour_ns", h), ("class", cls), ("age_idx", age), ("variant", variant), ("bucket", b), ("n_tx", n),
                     ("n_bad_peers", len(bad))):
            out[k].append(v)
    return pa.table(out) if out else None


def process_hour(con, cfg: Config, h: int, sessions: Sessions, with_ttc: bool) -> dict:
    stats = {}
    jobs = [("cov", lambda: coverage(con, cfg, h)), ("jaccard", lambda: jaccard(con, cfg, h, sessions)),
            ("m2", lambda: m2(con, cfg, h)), ("private", lambda: private(con, cfg, h)),
            ("peers", lambda: peers(con, cfg, h, sessions)), ("missing", lambda: missing(con, cfg, h, sessions))]
    if with_ttc:
        jobs.append(("ttc", lambda: time_to_coverage(con, cfg, h)))
    for name, fn in jobs:
        t = fn()
        write(t, hour_path(cfg.root, name, h))
        stats[name] = 0 if t is None else t.num_rows
    return stats
