"""Read-side queries for the dashboard.

A requested range [start, end) is split into hours that have an hourly table (summed from it) and the
remainder (computed from the per-window tables with the same filters). Both paths produce the same
additive quantities, so the result does not depend on how much of the range is already aggregated.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import re
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

import duckdb

from . import metrics
from .config import Config
from .rawio import NS
from .windows import FAST_INCLUSION_S

HOUR = 3600 * NS
EXCL = "('included', 'unknown')"


def _files(root: Path, table: str, start_ns: int, end_ns: int) -> list[str]:
    d0 = dt.datetime.fromtimestamp(start_ns / NS, dt.timezone.utc).date()
    d1 = dt.datetime.fromtimestamp(max(start_ns, end_ns - 1) / NS, dt.timezone.utc).date()
    out = []
    while d0 <= d1:
        part = root / "agg" / table / f"date={d0.isoformat()}"
        if part.is_dir():
            out += sorted(str(p) for p in part.glob("*.parquet"))
        d0 += dt.timedelta(days=1)
    return out


def _src(files: list[str]) -> str:
    return "read_parquet([" + ",".join(f"'{f}'" for f in files) + "], union_by_name=true)"


def _hours_with(root: Path, table: str, start_ns: int, end_ns: int) -> list[int]:
    """Hours fully inside [start, end) that have an hourly file."""
    hours = []
    for f in _files(root, f"hourly/{table}", start_ns, end_ns):
        p = Path(f)
        day = p.parent.name[5:]
        hh = int(p.stem.split("-")[-1])
        h = int(dt.datetime.fromisoformat(day).replace(hour=hh, tzinfo=dt.timezone.utc).timestamp()) * NS
        if start_ns <= h and h + HOUR <= end_ns:
            hours.append(h)
    return sorted(hours)


def _plain(v):
    if isinstance(v, Decimal):
        return int(v) if v == v.to_integral_value() else float(v)
    return v


def _round_cls(cls: str) -> str:
    """Filter on the per-round class; C (clean executable) is the subset of E with the clean flag."""
    return "class_t = 'E' AND clean" if cls == "C" else f"class_t = '{cls}'"


def _sel_cls(cls: str) -> str:
    """Filter on the class at selection (M2, reach); C as in _round_cls."""
    return "class_sel = 'E' AND clean_sel" if cls == "C" else f"class_sel = '{cls}'"


def _hour_list(hours: list[int]) -> str:
    return "(" + ",".join(str(h) for h in hours) + ")" if hours else "(-1)"


class Q:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.root = cfg.root
        self.con = duckdb.connect()
        self.min_up = int(cfg.agg.get("min_uptime_s", 300))
        self.m3_min_up = int(cfg.agg.get("m3_min_uptime_s", 1800))

    def sql(self, q: str):
        # DuckDB returns sums of large integers as DECIMAL; convert so results are JSON-serializable
        return [tuple(_plain(v) for v in row) for row in self.con.sql(q).fetchall()]

    # -- M1 coverage -------------------------------------------------------------------------------

    def _cov_moments(self, start: int, end: int, group: str, where: str = "TRUE") -> dict:
        """Moment sums of per-round coverage grouped by `group` (expression list over class, age_idx,
        client, stratum, tx_type). Returns {group tuple: [n, s1, s2, ans, held]}."""
        acc = defaultdict(lambda: [0, 0.0, 0.0, 0, 0])
        hours = _hours_with(self.root, "cov", start, end)
        if hours:
            fs = _files(self.root, "hourly/cov", start, end)
            for row in self.sql(f"""SELECT {group}, sum(n), sum(s1), sum(s2), sum(ans), sum(held)
                                     FROM {_src(fs)} WHERE hour_ns IN {_hour_list(hours)} AND ({where})
                                     GROUP BY ALL"""):
                *g, n, s1, s2, ans, held = row
                a = acc[tuple(g)]
                a[0] += n; a[1] += s1; a[2] += s2; a[3] += ans; a[4] += held
        fs = _files(self.root, "rounds", start, end)
        if fs:
            clients = ["all"] + self.cfg.clients
            parts = []
            for c in clients:
                ans = "n_ans" if c == "all" else f"n_ans_{c}"
                held = "n_held" if c == "all" else f"n_held_{c}"
                for clsx, cond in (("class_t", "TRUE"), ("'C'", "class_t = 'E' AND clean")):
                    parts.append(f"""SELECT {clsx} AS class, age_idx, coalesce(stratum, '') AS stratum,
                                     coalesce(tx_type, -1) AS tx_type, '{c}' AS client,
                                     {held}::DOUBLE / {ans} AS cov, {ans} AS ans, {held} AS held
                                     FROM {_src(fs)}
                                     WHERE sent_ns >= {start} AND sent_ns < {end} AND {ans} > 0
                                       AND class_t NOT IN {EXCL} AND up_s >= {self.min_up} AND {cond}
                                       AND (sent_ns // {HOUR}) * {HOUR} NOT IN {_hour_list(hours)}""")
            # MC_SPLIT_UNIONS (paper run): one query per part, as DuckDB scans the parts of a union at the same time and
            # holds about 13 GB over 30 days
            for u in (parts if os.environ.get("MC_SPLIT_UNIONS") else [" UNION ALL ".join(parts)]):
                for row in self.sql(f"""SELECT {group}, count(*), sum(cov), sum(cov*cov), sum(ans), sum(held)
                                         FROM ({u}) WHERE ({where}) GROUP BY ALL"""):
                    *g, n, s1, s2, ans, held = row
                    a = acc[tuple(g)]
                    a[0] += n; a[1] += s1; a[2] += s2; a[3] += ans; a[4] += held
        return acc

    def coverage_curves(self, start: int, end: int, client: str = "all", stratum: str | None = None,
                        tx_type: int | None = None) -> dict:
        w = f"client = '{client}'"
        if stratum:
            w += f" AND stratum = '{stratum}'"
        if tx_type is not None:
            w += f" AND tx_type = {int(tx_type)}"
        acc = self._cov_moments(start, end, "class, age_idx", w)
        out = defaultdict(list)
        for (cls, age), (n, s1, s2, ans, held) in sorted(acc.items()):
            s = metrics.summarize(n, s1, s2)
            out[cls].append({"age_s": self.cfg.ages[age], "age_idx": age, **s,
                             "pooled": held / ans if ans else None, "answers": ans})
        return dict(out)

    def by_dimension(self, start: int, end: int, dim: str, age_idx: int, cls: str = "E") -> list:
        """Coverage at one probe age, broken down by client, stratum or tx_type (class fixed)."""
        assert dim in ("client", "stratum", "tx_type")
        w = f"class = '{cls}' AND age_idx = {int(age_idx)}" + ("" if dim == "client" else " AND client = 'all'")
        acc = self._cov_moments(start, end, dim, w)
        rows = []
        for (k,), (n, s1, s2, ans, held) in sorted(acc.items(), key=lambda kv: str(kv[0])):
            rows.append({dim: k, **metrics.summarize(n, s1, s2), "pooled": held / ans if ans else None, "answers": ans})
        return rows

    def coverage_series(self, start: int, end: int, cls: str, age_idx: int, bucket_ns: int,
                        client: str = "all") -> list:
        """Mean coverage per time bucket (bucket >= 1 h uses hourly tables where available)."""
        out = []
        acc = defaultdict(lambda: [0, 0.0, 0.0])
        hours = _hours_with(self.root, "cov", start, end) if bucket_ns >= HOUR else []
        if hours:
            fs = _files(self.root, "hourly/cov", start, end)
            for b, n, s1, s2 in self.sql(f"""SELECT (hour_ns // {bucket_ns}) * {bucket_ns}, sum(n), sum(s1), sum(s2)
                    FROM {_src(fs)} WHERE hour_ns IN {_hour_list(hours)} AND class = '{cls}'
                      AND age_idx = {int(age_idx)} AND client = '{client}' GROUP BY 1"""):
                a = acc[b]; a[0] += n; a[1] += s1; a[2] += s2
        fs = _files(self.root, "rounds", start, end)
        if fs:
            ans = "n_ans" if client == "all" else f"n_ans_{client}"
            held = "n_held" if client == "all" else f"n_held_{client}"
            for b, n, s1, s2 in self.sql(f"""SELECT (sent_ns // {bucket_ns}) * {bucket_ns}, count(*),
                       sum({held}::DOUBLE/{ans}), sum(({held}::DOUBLE/{ans})^2)
                    FROM {_src(fs)} WHERE sent_ns >= {start} AND sent_ns < {end} AND {ans} > 0
                      AND {_round_cls(cls)} AND age_idx = {int(age_idx)} AND up_s >= {self.min_up}
                      AND (sent_ns // {HOUR}) * {HOUR} NOT IN {_hour_list(hours)} GROUP BY 1"""):
                a = acc[b]; a[0] += n; a[1] += s1; a[2] += s2
        for b in sorted(acc):
            out.append({"t_ns": b, **metrics.summarize(*acc[b])})
        return out

    # -- time to coverage ----------------------------------------------------------------------------

    def ttc(self, start: int, end: int, cls: str = "E") -> dict:
        n_ages = len(self.cfg.ages)
        acc = defaultdict(lambda: [[0] * n_ages, [0] * n_ages, 0])
        hours = _hours_with(self.root, "ttc", start, end)
        if hours:
            fs = _files(self.root, "hourly/ttc", start, end)
            for q, k, ar, ev in self.sql(f"""SELECT q, age_idx, sum(at_risk), sum(events) FROM {_src(fs)}
                    WHERE hour_ns IN {_hour_list(hours)} AND class = '{cls}' GROUP BY 1, 2"""):
                acc[q][0][k] += ar
                acc[q][1][k] += ev
            for q, n in self.sql(f"""SELECT q, sum(n) FROM (SELECT DISTINCT hour_ns, q, n_tx AS n FROM {_src(fs)}
                    WHERE hour_ns IN {_hour_list(hours)} AND class = '{cls}') GROUP BY 1"""):
                acc[q][2] += n
        # remainder from rounds: only txs whose rounds are complete (first seen > max age ago)
        fs = _files(self.root, "rounds", start, end + int(self.cfg.ages[-1] + 60) * NS)
        if fs:
            rows = self.sql(f"""SELECT hash, age_idx, cov, class_t, n_ans FROM {_src(fs)}
                    WHERE first_seen_ns >= {start} AND first_seen_ns < {end} AND up_s >= {self.min_up}
                      AND (first_seen_ns // {HOUR}) * {HOUR} NOT IN {_hour_list(hours)}
                    ORDER BY hash, age_idx""")
            per, first = defaultdict(list), {}
            for h, k, cov, c, n in rows:
                first.setdefault(h, c)
                per[h].append((k, cov, c == first[h] and n > 0))
            txs = [r for h, r in per.items() if first[h] == cls]
            for q in (0.5, 0.9, 0.99):
                ar, ev = metrics.time_to_coverage_rows(txs, q, n_ages)
                for k in range(n_ages):
                    acc[q][0][k] += ar[k]
                    acc[q][1][k] += ev[k]
                acc[q][2] += len(txs)
        out = {}
        for q, (ar, ev, n) in sorted(acc.items()):
            surv = metrics.km_survival(ar, ev)
            out[str(q)] = {"n_tx": n, "points": [{"age_s": self.cfg.ages[k], "reached": 1 - surv[k],
                                                  "at_risk": ar[k], "events": ev[k]} for k in range(n_ages)]}
        return out

    # -- convergence speed -----------------------------------------------------------------------------

    PROPAGATION_GRID_MS = [10, 20, 30, 50, 75, 100, 150, 200, 300, 500, 750, 1000, 1500, 2000, 3000, 5000, 10000, 30000]

    FIRST_BIN_S = 0.1     # steps of the first seconds (questions grouped by actual send time)
    FIRST_UNTIL_S = 4.0   # up to here; the questions at 0 to 3 s are sent within [a, a + 1) s

    def first_seconds_by_class(self, start: int, end: int) -> dict:
        """Coverage per class (C included) by the actual send time of the question, in FIRST_BIN_S steps up to
        FIRST_UNTIL_S after first sight. The dispatcher tick is independent of a transaction's arrival, so the send
        times of one nominal age spread evenly over its second."""
        fs = _files(self.root, "rounds", start, end)
        out = defaultdict(list)
        if not fs:
            return {}
        b = int(self.FIRST_BIN_S * 1e9)
        for cls, x, n, s1, s2 in self.sql(f"""
                SELECT cls, floor((sent_ns - first_seen_ns) / {b}) * {self.FIRST_BIN_S}, count(*), sum(cov), sum(cov * cov) FROM (
                  SELECT class_t cls, sent_ns, first_seen_ns, cov FROM {_src(fs)} WHERE {{w}}
                  UNION ALL SELECT 'C', sent_ns, first_seen_ns, cov FROM {_src(fs)} WHERE {{w}} AND class_t = 'E' AND clean)
                GROUP BY 1, 2 ORDER BY 1, 2""".replace("{w}", f"""sent_ns >= {start} AND sent_ns < {end} AND n_ans > 0
                  AND class_t NOT IN {EXCL} AND up_s >= {self.min_up} AND sent_ns - first_seen_ns < {int(self.FIRST_UNTIL_S * 1e9)}""")):
            out[cls].append({"t_s": round(float(x), 3), **metrics.summarize(n, s1, s2)})
        return dict(out)

    def timing(self, start: int, end: int, cls: str = "E") -> dict:
        """How fast pools converge. (a) M1 coverage in the first FIRST_UNTIL_S seconds: rounds binned by their
        actual send age in FIRST_BIN_S steps, overall and per client. (b) Propagation time from announcements: per
        transaction, the time after first sight by which 50% / 90% / 99% of its eligible, gossip-active, non-Erigon
        peers had announced or sent it (exact, ms); distribution over transactions."""
        out = {"bin_s": self.FIRST_BIN_S, "until_s": self.FIRST_UNTIL_S, "first_seconds": {}, "spread": {}, "propagation": {}}
        fs = _files(self.root, "rounds", start, end)
        if fs:
            for c in ["all"] + self.cfg.clients:
                ans = "n_ans" if c == "all" else f"n_ans_{c}"
                held = "n_held" if c == "all" else f"n_held_{c}"
                rows = self.sql(f"""SELECT floor((sent_ns - first_seen_ns) / {int(self.FIRST_BIN_S * 1e9)}) * {self.FIRST_BIN_S}, count(*),
                        sum({held}::DOUBLE / {ans}), sum(({held}::DOUBLE / {ans})^2)
                        FROM {_src(fs)} WHERE sent_ns >= {start} AND sent_ns < {end} AND {ans} > 0
                          AND {_round_cls(cls)} AND up_s >= {self.min_up} AND sent_ns - first_seen_ns < {int(self.FIRST_UNTIL_S * 1e9)}
                        GROUP BY 1 ORDER BY 1""")
                out["first_seconds"][c] = [{"t_s": round(float(b), 3), **metrics.summarize(n, s1, s2)} for b, n, s1, s2 in rows]
        mf = _files(self.root, "m2tx", start, end)
        if mf and "t50_ms" in self.con.sql(f"SELECT * FROM {_src(mf[-1:])} LIMIT 0").columns:
            w = f"""first_seen_ns >= {start} AND first_seen_ns < {end} AND up_s >= {self.min_up} AND {_sel_cls(cls)}
                    AND n_spread >= 10"""
            for q, col in (("0.5", "t50_ms"), ("0.9", "t90_ms"), ("0.99", "t99_ms")):
                cnt = ", ".join(f"count({col}) FILTER (WHERE {col} <= {g})" for g in self.PROPAGATION_GRID_MS)
                row = self.sql(f"""SELECT count(*), count({col}), median({col}), quantile_cont({col}, 0.1),
                        quantile_cont({col}, 0.9), {cnt} FROM {_src(mf)} WHERE {w}""")[0]
                n, nr, med, p10, p90, *c = row
                out["propagation"][q] = {"n_tx": n, "reached": nr / n if n else None, "median_ms": med, "p10_ms": p10,
                                         "p90_ms": p90, "points": [{"t_ms": g, "share": (x / n if n else None)}
                                                                   for g, x in zip(self.PROPAGATION_GRID_MS, c)]}
        if mf:
            grid = [float(g) for g in self.cfg.agg["m2_grid_s"]]
            keys = [f"{g:g}".replace(".", "p") for g in grid]
            for q in (0.5, 0.9):
                case = " ".join(f"WHEN n_rcv_{k} >= {q} * n_elig THEN {i}" for i, k in enumerate(keys))
                first = dict(self.sql(f"""SELECT CASE {case} ELSE -1 END, count(*) FROM {_src(mf)}
                        WHERE first_seen_ns >= {start} AND first_seen_ns < {end} AND n_elig > 0
                          AND up_s >= {self.min_up} AND {_sel_cls(cls)} GROUP BY 1"""))
                n = sum(first.values())
                acc, pts = 0, []
                for i, g in enumerate(grid):
                    acc += first.get(i, 0)
                    pts.append({"t_s": g, "reached": acc / n if n else None})
                out["spread"][str(q)] = {"n_tx": n, "points": pts}
        return out

    # -- M2 ------------------------------------------------------------------------------------------

    def m2_curves(self, start: int, end: int, cls: str | None = None) -> dict:
        grid = [float(g) for g in self.cfg.agg["m2_grid_s"]]
        acc = defaultdict(lambda: [0, 0.0, 0.0])
        cw = f"class = '{cls}'" if cls else "TRUE"
        hours = _hours_with(self.root, "m2", start, end)
        if hours:
            fs = _files(self.root, "hourly/m2", start, end)
            for c, t, n, s1, s2 in self.sql(f"""SELECT client, t_s, sum(n), sum(s1), sum(s2) FROM {_src(fs)}
                    WHERE hour_ns IN {_hour_list(hours)} AND {cw} GROUP BY 1, 2"""):
                a = acc[(c, t)]; a[0] += n; a[1] += s1; a[2] += s2
        fs = _files(self.root, "m2tx", start, end)
        if fs:
            cwr = _sel_cls(cls) if cls else "TRUE"
            for g in grid:
                key = f"{g:g}".replace(".", "p")
                for c in ["all"] + self.cfg.clients:
                    el = "n_elig" if c == "all" else f"n_elig_{c}"
                    rc = f"n_rcv_{key}" if c == "all" else f"n_rcv_{key}_{c}"
                    n, s1, s2 = self.sql(f"""SELECT count(*), coalesce(sum({rc}::DOUBLE/{el}), 0),
                            coalesce(sum(({rc}::DOUBLE/{el})^2), 0) FROM {_src(fs)}
                            WHERE first_seen_ns >= {start} AND first_seen_ns < {end} AND {el} > 0
                              AND up_s >= {self.min_up} AND {cwr}
                              AND (first_seen_ns // {HOUR}) * {HOUR} NOT IN {_hour_list(hours)}""")[0]
                    a = acc[(c, g)]; a[0] += n; a[1] += s1; a[2] += s2
        out = defaultdict(list)
        for (c, t) in sorted(acc, key=lambda k: (k[0], k[1])):
            out[c].append({"t_s": t, **metrics.summarize(*acc[(c, t)])})
        return dict(out)

    # -- M3 ------------------------------------------------------------------------------------------

    def private(self, start: int, end: int, bucket_ns: int) -> dict:
        fs = _files(self.root, "blocks", start, end)
        if not fs:
            return {"n_blocks": 0}
        nb = len([k for k in self.con.sql(f"SELECT * FROM {_src(fs)} LIMIT 0").columns if k.startswith("lead_bin_")])
        bins = ", ".join(f"sum(lead_bin_{i})" for i in range(nb))
        w = f"slot_ns >= {start} AND slot_ns < {end} AND up_s >= {self.m3_min_up}"
        tot = self.sql(f"""SELECT count(*), sum(n_txs), sum(n_seen_before), avg(private_share),
                stddev_samp(private_share), {bins} FROM {_src(fs)} WHERE {w}""")[0]
        series = self.sql(f"""SELECT (slot_ns // {bucket_ns}) * {bucket_ns}, count(*), avg(private_share),
                sum(n_txs), sum(n_seen_before) FROM {_src(fs)} WHERE {w} GROUP BY 1 ORDER BY 1""")
        n, ntx, nseen, mean, sd = tot[:5]
        edges = [1, 2, 5, 10, 30, 60, 300, 3600]
        labels = [f"<{edges[0]} s"] + [f"{a}-{b} s" for a, b in zip(edges, edges[1:])] + [f">={edges[-1]} s"]
        return {"n_blocks": n, "n_txs": ntx, "n_seen": nseen,
                "mean_block_share": mean, "sd_block_share": sd,
                "pooled_share": None if not ntx else 1 - nseen / ntx,
                "lead_hist": [{"bin": labels[i], "n": tot[5 + i]} for i in range(nb)],
                "series": [{"t_ns": b, "n_blocks": c, "mean": m, "pooled": None if not t_ else 1 - s / t_}
                           for b, c, m, t_, s in series]}

    # -- pairwise similarity -------------------------------------------------------------------------

    def jaccard(self, start: int, end: int, cls: str = "E") -> dict:
        fs = _files(self.root, "hourly/jaccard", start, end)
        if not fs:
            return {"series": []}
        rows = self.sql(f"""SELECT hour_ns, pair_kind, n_pairs, mean, p25, p50, p75, n_tx, n_peers FROM {_src(fs)}
                WHERE hour_ns >= {start} AND hour_ns < {end} AND class = '{cls}' ORDER BY hour_ns""")
        keys = ["t_ns", "pair_kind", "n_pairs", "mean", "p25", "p50", "p75", "n_tx", "n_peers"]
        return {"series": [dict(zip(keys, r)) for r in rows]}

    # -- data quality ----------------------------------------------------------------------------------

    def quality(self, start: int, end: int, bucket_ns: int) -> dict:
        fs = _files(self.root, "quality", start, end)
        series = []
        if fs:
            rows = self.sql(f"""SELECT (minute_ns // {bucket_ns}) * {bucket_ns} b, avg(peers), avg(peers_geth),
                    avg(peers_reth), avg(peers_nethermind), avg(peers_besu), avg(peers_erigon), avg(peers_other),
                    sum(tx_new), sum(sampled), sum(probe_held + probe_not_held), sum(probe_no_reply),
                    sum(probe_truncated), sum(probe_disconnected), sum(tx_fresh), sum(tx_classified),
                    max(dropped_rows), max(event_drops), min(sample_scale_min), max(kern_offset_abs_ns),
                    min(disk_free_bytes), max(bytes_written), sum(n_heartbeats)
                    FROM {_src(fs)} WHERE minute_ns >= {start} AND minute_ns < {end} GROUP BY 1 ORDER BY 1""")
            keys = ["t_ns", "peers", "peers_geth", "peers_reth", "peers_nethermind", "peers_besu", "peers_erigon",
                    "peers_other", "tx_new", "sampled", "probe_answered", "probe_no_reply", "probe_truncated",
                    "probe_disconnected", "tx_fresh", "tx_classified", "dropped_rows", "event_drops",
                    "sample_scale_min", "kern_offset_abs_ns", "disk_free_bytes", "bytes_written", "n_heartbeats"]
            series = [dict(zip(keys, r)) for r in rows]
        gaps = []
        gp = self.root / "agg" / "gaps" / "gaps.parquet"
        if gp.exists():
            gaps = [dict(zip(["start_ns", "end_ns", "kind", "detail"], r)) for r in self.sql(
                f"""SELECT start_ns, end_ns, kind, detail FROM read_parquet('{gp}')
                    WHERE end_ns >= {start} AND start_ns < {end} ORDER BY start_ns""")]
        return {"series": series, "gaps": gaps}

    # -- nodes: who misses transactions, and is it always the same nodes ---------------

    BAD_MISS = 0.10        # a node-hour is bad if the node missed more than 10% of its class-E answers
    MIN_HOUR_ANS = 30      # answers needed for a node-hour to count
    MIN_HOURS = 4          # counted hours needed to judge persistence
    PERSISTENT_FRAC = 0.75 # persistently bad: bad in at least 75% of its counted hours
    MIN_NODE_ANS = 200     # answers needed for a node's miss rate to be shown

    def nodes(self, start: int, end: int, cls: str = "E") -> dict:
        """Per-node miss rates over the complete hours in [start, end), their persistence across hours, and the
        split of all misses into those of persistently bad nodes, transaction-driven misses (the transaction was
        held by fewer than half of the answering peers) and isolated misses (held by at least 90%) of the other
        nodes. cls: "E" (all class-E answers) or "C" (clean ones). Rows carry node identifiers for the API
        layer, which must not pass them on."""
        assert cls in ("E", "C")
        sfx = "_c" if cls == "C" else ""
        fs = _files(self.root, "hourly/peers", start, end)
        if not fs:
            return {"nodes": [], "summary": None, "series": []}
        if cls == "C" and "n_ans_c" not in self.con.sql(f"SELECT * FROM {_src(fs[-1:])} LIMIT 0").columns:
            return {"nodes": [], "summary": None, "series": []}
        rows = self.sql(f"""SELECT hour_ns, peer, client, n_ans{sfx}, n_miss{sfx}, n_miss_tx{sfx}, n_miss_iso{sfx}, rtt_ms, n_ann,
                                   n_delay, delay_ms
                            FROM {_src(fs)} WHERE hour_ns >= {start} AND hour_ns + {HOUR} <= {end} ORDER BY hour_ns, peer""")
        node = {}
        for h, peer, client, n, m, mt, mi, rtt, na, nd, dl in rows:
            x = node.setdefault(peer, {"peer": peer, "client": client, "n_ans": 0, "n_miss": 0, "n_miss_tx": 0,
                                       "n_miss_iso": 0, "n_ann": 0, "hours": 0, "bad_hours": 0, "_rtt": [], "_dl": [],
                                       "_even": [0, 0], "_odd": [0, 0]})
            x["n_ans"] += n; x["n_miss"] += m; x["n_miss_tx"] += mt; x["n_miss_iso"] += mi; x["n_ann"] += na
            if n >= self.MIN_HOUR_ANS:
                x["hours"] += 1
                x["bad_hours"] += int(m / n > self.BAD_MISS)
            if rtt is not None and n:
                x["_rtt"].append(rtt)
            if dl is not None and nd:
                x["_dl"].append(dl)
            half = x["_even"] if (h // HOUR) % 2 == 0 else x["_odd"]
            half[0] += n; half[1] += m
        med = lambda v: float(sorted(v)[len(v) // 2]) if v else None
        nodes = []
        for x in node.values():
            x["miss"] = x["n_miss"] / x["n_ans"] if x["n_ans"] else None
            x["rtt_ms"] = med(x.pop("_rtt"))
            x["delay_ms"] = med(x.pop("_dl"))
            x["silent"] = x["n_ann"] == 0
            if x["hours"] < self.MIN_HOURS:
                x["persistence"] = "short"
            elif x["bad_hours"] == x["hours"]:
                x["persistence"] = "always"
            elif x["bad_hours"] >= self.PERSISTENT_FRAC * x["hours"]:
                x["persistence"] = "mostly"
            elif x["bad_hours"] > 0:
                x["persistence"] = "sometimes"
            else:
                x["persistence"] = "never"
            nodes.append(x)
        persistent = {x["peer"] for x in nodes if x["persistence"] in ("always", "mostly")}
        # split-half stability: rank correlation of node miss rates between even and odd hours
        pairs = [(e[1] / e[0], o[1] / o[0]) for x in nodes for e, o in [(x.pop("_even"), x.pop("_odd"))]
                 if e[0] >= 100 and o[0] >= 100]
        for x in nodes:
            x.pop("_even", None); x.pop("_odd", None)
        split = metrics.spearman([a for a, _ in pairs], [b for _, b in pairs]) if len(pairs) >= 10 else None
        # concentration: share of misses from the worst nodes
        ranked = sorted((x for x in nodes if x["n_ans"] >= self.MIN_NODE_ANS), key=lambda x: -x["miss"])
        tot_m = sum(x["n_miss"] for x in ranked)
        conc = {}
        for q in (0.01, 0.05, 0.10):
            k = max(1, round(q * len(ranked))) if ranked else 0
            conc[str(q)] = sum(x["n_miss"] for x in ranked[:k]) / tot_m if tot_m else None
        n_ans = sum(x["n_ans"] for x in nodes)
        n_miss = sum(x["n_miss"] for x in nodes)
        comp = {"persistent_nodes": sum(x["n_miss"] for x in nodes if x["peer"] in persistent),
                "tx_driven": sum(x["n_miss_tx"] for x in nodes if x["peer"] not in persistent),
                "isolated": sum(x["n_miss_iso"] for x in nodes if x["peer"] not in persistent)}
        comp["other"] = n_miss - sum(comp.values())
        by_p = {}
        for k in ("always", "mostly", "sometimes", "never", "short"):
            g = [x for x in nodes if x["persistence"] == k]
            by_p[k] = {"nodes": len(g), "n_ans": sum(x["n_ans"] for x in g), "n_miss": sum(x["n_miss"] for x in g)}
        series = defaultdict(lambda: {"n_ans": 0, "persistent_nodes": 0, "tx_driven": 0, "isolated": 0, "n_miss": 0})
        for h, peer, client, n, m, mt, mi, *_ in rows:
            a = series[h]
            a["n_ans"] += n; a["n_miss"] += m
            if peer in persistent:
                a["persistent_nodes"] += m
            else:
                a["tx_driven"] += mt; a["isolated"] += mi
        ser = []
        for h in sorted(series):
            a = series[h]
            a["other"] = a["n_miss"] - a["persistent_nodes"] - a["tx_driven"] - a["isolated"]
            ser.append({"t_ns": h, **a})
        hours = sorted({r[0] for r in rows})
        summary = {"class": cls, "hours": len(hours), "nodes": len(nodes), "n_ans": n_ans, "n_miss": n_miss,
                   "miss": n_miss / n_ans if n_ans else None, "by_persistence": by_p, "components": comp,
                   "split_half_spearman": split, "split_half_nodes": len(pairs), "concentration": conc,
                   "nodes_ranked": len(ranked), "thresholds": {"bad_miss": self.BAD_MISS, "min_hour_ans": self.MIN_HOUR_ANS,
                   "min_hours": self.MIN_HOURS, "persistent_frac": self.PERSISTENT_FRAC, "min_node_ans": self.MIN_NODE_ANS}}
        return {"nodes": nodes, "summary": summary, "series": ser}

    # -- reach of transactions ----------------------------------------------------------

    def reach(self, start: int, end: int, bucket_ns: int, cls: str = "E") -> dict:
        """Share of connected peers that passed each fresh transaction on to us within 10 s. Transactions we
        probed (M1) are left out: probing stops Geth and reth from announcing them to us. Re-sightings of a hash seen in
        the 24 hours before are left out: they are pending transactions announced again, not new ones. cls ("E" or
        "C") selects the class for the reasons, histogram, series and the list of transactions without a known reason."""
        assert cls in ("E", "C")
        sel = "clean" if cls == "C" else "class_sel = 'E'"
        fs = _files(self.root, "reach", start - 600 * NS, end)
        if not fs:
            return {"n_tx": 0}
        w = f"""first_seen_ns >= {start} AND first_seen_ns < {end} AND up_s >= {self.min_up} AND NOT m1_sampled
                AND NOT resighted AND reach IS NOT NULL"""
        src = _src(fs)
        cls = "coalesce(class_sel, '?')"
        by_class = [dict(zip(["class", "n", "broad", "partial", "narrow"], r)) for r in self.sql(f"""
            SELECT {cls}, count(*), count(*) FILTER (WHERE reach_class = 'broad'), count(*) FILTER (WHERE reach_class = 'partial'),
                   count(*) FILTER (WHERE reach_class = 'narrow') FROM {src} WHERE {w} GROUP BY 1 ORDER BY 2 DESC""")]
        c_row = self.sql(f"""SELECT 'C', count(*), count(*) FILTER (WHERE reach_class = 'broad'),
                   count(*) FILTER (WHERE reach_class = 'partial'), count(*) FILTER (WHERE reach_class = 'narrow')
                   FROM {src} WHERE {w} AND clean""")
        if c_row and c_row[0][1]:
            by_class.append(dict(zip(["class", "n", "broad", "partial", "narrow"], c_row[0])))
        reasons = [dict(zip(["reason", "partial", "narrow"], r)) for r in self.sql(f"""
            SELECT reason, count(*) FILTER (WHERE reach_class = 'partial'), count(*) FILTER (WHERE reach_class = 'narrow')
            FROM {src} WHERE {w} AND {sel} AND reach_class <> 'broad' GROUP BY 1 ORDER BY count(*) DESC""")]
        hist = [dict(zip(["bin", "n"], r)) for r in self.sql(f"""
            SELECT least(floor(reach * 20), 19) / 20, count(*) FROM {src} WHERE {w} AND {sel} GROUP BY 1 ORDER BY 1""")]
        series = [dict(zip(["t_ns", "n", "partial", "narrow", "unexplained"], r)) for r in self.sql(f"""
            SELECT (first_seen_ns // {bucket_ns}) * {bucket_ns}, count(*), count(*) FILTER (WHERE reach_class = 'partial'),
                   count(*) FILTER (WHERE reach_class = 'narrow'),
                   count(*) FILTER (WHERE reach_class <> 'broad' AND reason = 'none')
            FROM {src} WHERE {w} AND {sel} GROUP BY 1 ORDER BY 1""")]
        unexplained = [dict(zip(["hash", "first_seen_ns", "sender", "nonce_depth", "reach", "n_peers_10s", "n_conn", "tx_type"], r))
                       for r in self.sql(f"""
            SELECT hash, first_seen_ns, sender, depth, reach, n_peers_10s, n_conn, tx_type FROM {src}
            WHERE {w} AND {sel} AND reach_class <> 'broad' AND reason = 'none' ORDER BY first_seen_ns DESC LIMIT 50""")]
        n_tx = sum(x["n"] for x in by_class if x["class"] != "C")
        n_sel = next((x["n"] for x in by_class if x["class"] == cls), 0)
        return {"n_tx": n_tx, "class": cls, "n_class": n_sel, "thresholds": {"broad": 0.5, "narrow": 0.1, "window_s": 10},
                "by_class": by_class, "reasons": reasons, "hist": hist, "series": series, "unexplained": unexplained}

    FORWARDING_ORDER = ["C", "E, competing version", "E, 1 to 15 pending predecessors", "E, 16 or more per sender",
                        "E, in a block within 3 s", "in a block before first sight", "N", "U", "F", "R", "B"]

    def client_forwarding(self, start: int, end: int) -> dict:
        """Which clients pass which transactions on: per category of transaction and client, the share
        of that client's eligible peers that announced or sent it to us within 10 s of our first sight (M2 cohort,
        exact receive times, pooled over transactions). Categories, first match: in a block whose slot started before
        our first sight; class N, U, F, R, B at selection; class E split into C (clean) and the reason it is not."""
        mf, rf = _files(self.root, "m2tx", start, end), _files(self.root, "reach", start - 600 * NS, end)
        if not mf or not rf or "clean_sel" not in self.con.sql(f"SELECT * FROM {_src(mf[-1:])} LIMIT 0").columns:
            return {"rows": []}
        cl = self.cfg.clients
        sums = ", ".join(f"sum(m.n_elig_{c}), sum(m.n_rcv_10_{c})" for c in cl)
        rows = self.sql(f"""
            SELECT CASE WHEN r.incl_lead_s IS NOT NULL AND r.incl_lead_s <= 0 THEN 'in a block before first sight'
                        WHEN r.class_sel IN ('N', 'U', 'F', 'R', 'B') THEN r.class_sel
                        WHEN r.class_sel = 'E' AND r.clean THEN 'C'
                        WHEN r.class_sel = 'E' AND r.has_conflict THEN 'E, competing version'
                        WHEN r.class_sel = 'E' AND r.depth >= {16} THEN 'E, 16 or more per sender'
                        WHEN r.class_sel = 'E' AND r.depth >= 1 THEN 'E, 1 to 15 pending predecessors'
                        WHEN r.class_sel = 'E' AND r.incl_lead_s <= {FAST_INCLUSION_S} THEN 'E, in a block within 3 s'
                        ELSE 'other' END cat,
                   count(*), sum(m.n_elig), sum(m.n_rcv_10), {sums}
            FROM {_src(mf)} m JOIN {_src(rf)} r ON r.hash = m.hash AND r.first_seen_ns = m.first_seen_ns
            WHERE m.first_seen_ns >= {start} AND m.first_seen_ns < {end} AND m.up_s >= {self.min_up} AND NOT r.resighted
            GROUP BY 1""")
        out = []
        for cat, n, el, rc, *per in rows:
            if cat not in self.FORWARDING_ORDER:
                continue
            d = {"category": cat, "n_tx": n, "all": rc / el if el else None, "pairs": el}
            for i, c in enumerate(cl):
                e_, r_ = per[2 * i], per[2 * i + 1]
                d[c] = r_ / e_ if e_ else None
                d[f"pairs_{c}"] = e_
            out.append(d)
        out.sort(key=lambda d: self.FORWARDING_ORDER.index(d["category"]))
        return {"rows": out, "window_s": 10}

    def fresh_counts(self, start: int, end: int) -> dict:
        """Fresh first sightings (not re-sightings, after the warm-up) per class at first sight, with class C as a
        subset of E (agg/reach)."""
        fs = _files(self.root, "reach", start, end)
        if not fs:
            return {}
        rows = self.sql(f"""SELECT coalesce(class_sel, 'unknown'), count(*), count(*) FILTER (WHERE class_sel = 'E' AND clean)
                            FROM {_src(fs)} WHERE first_seen_ns >= {start} AND first_seen_ns < {end}
                              AND up_s >= {self.min_up} AND NOT resighted GROUP BY 1""")
        out = {cls: n for cls, n, _ in rows}
        out["C"] = sum(c for _, _, c in rows)
        return out

    def node_misses(self, start: int, end: int, age_idx: int) -> dict:
        """Expected number of transactions per day that an average eligible peer lacks at one probe age:
        fresh transactions of a class per day times one minus the mean coverage of the class. Per day refers to the
        length of the range, outages included."""
        counts = self.fresh_counts(start, end)
        acc = self._cov_moments(start, end, "class", f"client = 'all' AND age_idx = {int(age_idx)}")
        days = (end - start) / (86400 * NS)
        out = {"age_s": self.cfg.ages[age_idx], "days": days, "classes": []}
        for (cls,), (n, s1, _s2, _ans, _held) in sorted(acc.items()):
            if not n or cls not in counts or not days:
                continue
            cov = s1 / n
            per_day = counts[cls] / days
            out["classes"].append({"class": cls, "cov": cov, "fresh": counts[cls], "fresh_per_day": per_day,
                                   "missing_per_day": per_day * (1 - cov)})
        return out

    def block_reach(self, start: int, end: int, bucket_ns: int, cls: str = "E") -> dict:
        """Block transactions that were executable (class E) when we first saw them, by how widely they had spread
        before their slot: passed on by at least half of our peers, by 10-50%, by fewer than 10%, or not rated; and
        the transactions never seen before the slot (private, all classes). Reasons for the poorly spread executable
        ones, and the latest blocks that contain such transactions (examples for the lookup)."""
        assert cls in ("E", "C")
        p = "n_clean" if cls == "C" else "n_exec"
        fs = _files(self.root, "blocks", start, end)
        if not fs or f"{p}_broad" not in self.con.sql(f"SELECT * FROM {_src(fs[-1:])} LIMIT 0").columns:
            return {"n_blocks": 0}
        src = _src(fs)
        w = f"slot_ns >= {start} AND slot_ns < {end} AND up_s >= {self.m3_min_up}"
        cols = (f"sum(n_txs), sum(n_txs - n_seen_before), sum({p}_broad), sum({p}_partial), sum({p}_narrow), "
                f"sum({p}_unrated)")
        keys = ["n_txs", "private", "broad", "partial", "narrow", "unrated"]
        tot = self.sql(f"""SELECT count(*), {cols}, count(*) FILTER (WHERE {p}_partial + {p}_narrow > 0),
                                  max({p}_partial + {p}_narrow) FROM {src} WHERE {w}""")[0]
        out = {"class": cls, "n_blocks": tot[0], **dict(zip(keys, tot[1:7])), "blocks_with_low": tot[7], "max_low_per_block": tot[8]}
        out["series"] = [dict(zip(["t_ns", "n_blocks"] + keys, r)) for r in self.sql(f"""
            SELECT (slot_ns // {bucket_ns}) * {bucket_ns}, count(*), {cols} FROM {src} WHERE {w} GROUP BY 1 ORDER BY 1""")]
        out["reasons"], out["examples"] = [], []
        gf = _files(self.root, "blockgap", start, end)
        if gf:
            gw = f"slot_ns >= {start} AND slot_ns < {end} AND up_s >= {self.m3_min_up} AND " + ("clean" if cls == "C" else "class_sel = 'E'")
            out["reasons"] = [dict(zip(["reason", "partial", "narrow"], r)) for r in self.sql(f"""
                SELECT reason, count(*) FILTER (WHERE reach_class = 'partial'), count(*) FILTER (WHERE reach_class = 'narrow')
                FROM {_src(gf)} WHERE {gw} GROUP BY 1 ORDER BY count(*) DESC""")]
            out["examples"] = [dict(zip(["number", "slot_ns", "n_low", "reasons"], r)) for r in self.sql(f"""
                SELECT number, any_value(slot_ns), count(*), string_agg(DISTINCT reason, ', ' ORDER BY reason)
                FROM {_src(gf)} WHERE {gw} GROUP BY 1 ORDER BY 1 DESC LIMIT 6""")]
        return out

    def missing(self, start: int, end: int, cls: str, age_idx: int) -> dict:
        """Number of transactions of class cls (E or C) at one question age by how many answering peers did not hold
        them, over all peers and without the peers that missed more than 10% of the clean questions of an hour
       . Complete hours only."""
        assert cls in ("E", "C")
        fs = _files(self.root, "hourly/missing", start, end)
        if not fs:
            return {"hours": 0}
        w = f"hour_ns >= {start} AND hour_ns + {HOUR} <= {end} AND class = '{cls}' AND age_idx = {int(age_idx)}"
        rows = self.sql(f"SELECT variant, bucket, sum(n_tx) FROM {_src(fs)} WHERE {w} GROUP BY 1, 2")
        hrs = self.sql(f"SELECT count(DISTINCT hour_ns), avg(n_bad_peers), max(n_bad_peers) FROM {_src(fs)} WHERE {w}")[0]
        order = ["0", "1", "2-3", "4-10", "more than 10"]
        out = {"hours": hrs[0], "bad_peers_mean": hrs[1], "bad_peers_max": hrs[2], "class": cls,
               "age_s": self.cfg.ages[int(age_idx)], "buckets": order, "all": {}, "without_bad": {}}
        for variant, b, n in rows:
            out[variant][b] = n
        for v in ("all", "without_bad"):
            out[f"n_{v}"] = sum(out[v].values())
        return out

    def ages_with_data(self, start: int, end: int, cls: str) -> list[float]:
        """Question ages that have class cls rounds in [start, end) (hourly coverage tables or rounds)."""
        fs = _files(self.root, "hourly/cov", start, end)
        got = set()
        if fs:
            got |= {self.cfg.ages[r[0]] for r in self.sql(f"""SELECT DISTINCT age_idx FROM {_src(fs)} WHERE hour_ns >= {start}
                                                              AND hour_ns < {end} AND class = '{cls}'""") if r[0] < len(self.cfg.ages)}
        return sorted(got)

    # -- lookup of a block or a transaction ------------------------------------------------------------

    def _all(self, table: str) -> list[str]:
        return sorted(str(p) for p in (self.root / "agg" / table).glob("date=*/*.parquet"))

    def _raw_all(self, stream: str) -> list[str]:
        return sorted(str(p) for p in (self.root / "raw" / stream).glob("date=*/*.parquet"))

    def lookup(self, q: str) -> dict:
        """A block (by number) or a transaction (by hash) as seen by the observer. q is validated here."""
        q = q.strip().lower()
        if re.fullmatch(r"\d{1,12}", q):
            return self._lookup_block(int(q))
        if re.fullmatch(r"0x[0-9a-f]{64}", q):
            return self._lookup_tx(q)
        raise ValueError("enter a block number or a 0x-prefixed transaction hash (66 characters)")

    def _lookup_block(self, n: int) -> dict:
        fs = self._all("blocks")
        rows = self.sql(f"""SELECT number, hash, slot_ns, up_s, n_txs, n_seen_before, n_exec_broad, n_exec_partial, n_exec_narrow,
                                   n_exec_unrated, n_pub_broad + n_pub_partial + n_pub_narrow + n_pub_unrated,
                                   n_clean_broad, n_clean_partial, n_clean_narrow, n_clean_unrated
                            FROM {_src(fs)} WHERE number = {n} ORDER BY recv_ns DESC LIMIT 1""") if fs else []
        if not rows:
            return {"kind": "block", "found": False, "number": n}
        r = rows[0]
        out = {"kind": "block", "found": True, "number": r[0], "hash": r[1], "slot_ns": r[2],
               "in_statistics": r[3] is not None and r[3] >= self.m3_min_up, "n_txs": r[4], "private": r[4] - r[5],
               "public": r[10], "exec": dict(zip(["broad", "partial", "narrow", "unrated"], r[6:10])),
               "clean": dict(zip(["broad", "partial", "narrow", "unrated"], r[11:15])), "txs": []}
        # reach of all executable public transactions of the block (not probed, first sighting before the slot)
        rf, bt = self._all("reach"), self._raw_all("block_tx")
        if rf and bt:
            st = self.sql(f"""SELECT count(*), median(r.reach), min(r.reach), count(*) FILTER (WHERE r.clean),
                                     median(r.reach) FILTER (WHERE r.clean), min(r.reach) FILTER (WHERE r.clean)
                              FROM {_src(rf)} r JOIN (SELECT hash FROM {_src(bt)} WHERE block_number = {n} AND block_hash = '{r[1]}') b
                                ON b.hash = r.hash
                              WHERE r.class_sel = 'E' AND NOT r.m1_sampled AND NOT r.resighted AND r.reach IS NOT NULL
                                AND r.first_seen_ns < {r[2]}""")[0]
            out["reach_exec"] = dict(zip(["n", "median", "min"], st[:3]))
            out["reach_clean"] = dict(zip(["n", "median", "min"], st[3:]))
        gf = self._all("blockgap")
        if gf:
            out["txs"] = [dict(zip(["hash", "idx", "sender", "nonce_depth", "probed", "reach", "lead_s", "reason", "clean"], x)) for x in self.sql(f"""
                SELECT hash, idx, sender, depth, probed, reach, lead_s, reason, clean FROM {_src(gf)}
                WHERE number = {n} AND class_sel = 'E' ORDER BY reach, idx""")]
        return out

    def _lookup_tx(self, h: str) -> dict:
        out = {"kind": "tx", "hash": h}
        rf = self._all("reach")
        out["sightings"] = [dict(zip(["first_seen_ns", "class", "reach", "reach_class", "n_peers_10s", "n_conn", "nonce_depth",
                                      "has_conflict", "probed", "resighted", "incl_lead_s", "reason", "sender", "clean"], x)) for x in self.sql(f"""
            SELECT first_seen_ns, class_sel, reach, reach_class, n_peers_10s, n_conn, depth, has_conflict, m1_sampled, resighted,
                   incl_lead_s, reason, sender, clean FROM {_src(rf)} WHERE hash = '{h}' ORDER BY first_seen_ns""")] if rf else []
        if not out["sightings"]:
            tf = self._raw_all("tx")
            out["raw_sightings"] = [dict(zip(["first_seen_ns", "fresh", "class"], x)) for x in self.sql(f"""
                SELECT first_seen_ns, fresh, class_at_select FROM {_src(tf)} WHERE hash = '{h}' ORDER BY first_seen_ns""")] if tf else []
        bt = self._raw_all("block_tx")
        bf = self._all("blocks")
        out["included"] = None
        if bt and bf:
            inc = self.sql(f"""SELECT b.number, b.slot_ns, t.idx FROM {_src(bt)} t JOIN {_src(bf)} b
                               ON b.number = t.block_number AND b.hash = t.block_hash WHERE t.hash = '{h}' ORDER BY b.slot_ns LIMIT 1""")
            if inc:
                out["included"] = dict(zip(["number", "slot_ns", "idx"], inc[0]))
        rr = self._all("rounds")
        out["rounds"] = [dict(zip(["age_s", "sent_ns", "class", "n_ans", "n_held", "cov"], x)) for x in self.sql(f"""
            SELECT age_target_s, sent_ns, class_t, n_ans, n_held, cov FROM {_src(rr)} WHERE hash = '{h}' ORDER BY sent_ns""")] if rr else []
        mf = self._all("m2tx")
        m2 = self.sql(f"""SELECT first_seen_ns, n_elig, n_spread, t50_ms, t90_ms, t99_ms FROM {_src(mf)} WHERE hash = '{h}'""") if mf else []
        out["m2"] = dict(zip(["first_seen_ns", "n_elig", "n_spread", "t50_ms", "t90_ms", "t99_ms"], m2[0])) if m2 else None
        out["found"] = bool(out["sightings"] or out.get("raw_sightings") or out["included"])
        return out

    def status(self) -> dict:
        out = {}
        for name, p in (("live", self.root / "live" / "snapshot.json"), ("aggregator", self.root / "agg" / "status.json")):
            try:
                out[name] = json.loads(p.read_text())
            except (OSError, ValueError):
                out[name] = None
        runs = sorted((self.root / "runs").glob("*.json"))
        starts = []
        for p in runs:
            try:
                starts.append(int(json.loads(p.read_text())["start_ns"]))
            except (OSError, ValueError, KeyError):
                pass
        out["first_ns"] = min(starts) if starts else None
        out["n_runs"] = len(runs)
        if runs:
            r = json.loads(runs[-1].read_text())
            out["run"] = {k: r.get(k) for k in ("run_id", "start_utc", "config_version", "config_sha256",
                                                "git_commit", "source_sha256", "node_id")}
        out["config"] = {"ages_s": self.cfg.ages, "clients": self.cfg.clients,
                         "m2_grid_s": [float(g) for g in self.cfg.agg["m2_grid_s"]],
                         "min_uptime_s": self.min_up, "m3_min_uptime_s": self.m3_min_up,
                         "max_peer_lag_blocks": int(self.cfg.agg["max_peer_lag_blocks"]),
                         "sample_rate": self.cfg.raw["m1"]["sample_rate"]}
        return out


# -- location of nodes ------------------------------------------------------------------

RTT_BINS_MS = [20, 50, 100, 200]  # upper edges; last bin is >= 200 ms


def _rtt_bin(v: float | None) -> str | None:
    if v is None:
        return None
    for i, edge in enumerate(RTT_BINS_MS):
        if v < edge:
            return f"{RTT_BINS_MS[i - 1] if i else 0}-{edge} ms"
    return f">= {RTT_BINS_MS[-1]} ms"


def node_location(nodes: list[dict], geo: dict, bad_miss: float = 0.10, min_ans: int = 200,
                  min_nodes: int = 5, top: int = 15, max_countries: int = 12) -> dict:
    """Group nodes (from Q.nodes) by country, hosting and probe RTT. geo: peer -> {country, isp, datacenter} from the
    crawler's geolocation. Only the max_countries countries with the most nodes get a row, and only if they have at
    least min_nodes nodes (so that no row describes a single operator); the others are combined. The result contains
    no node identifiers or addresses."""
    med = lambda v: float(sorted(v)[len(v) // 2]) if v else None
    rated = [x for x in nodes if x["n_ans"] >= min_ans]

    def country(x):
        c = (geo.get(x["peer"]) or {}).get("country")
        return c[4:] if c and c.startswith("The ") else (c or "unknown")

    def summary(g):
        return {"nodes": len(g), "median_miss": med([x["miss"] for x in g]),
                "bad_nodes": sum(1 for x in g if x["miss"] > bad_miss),
                "persistent_nodes": sum(1 for x in g if x["persistence"] in ("always", "mostly")),
                "median_rtt_ms": med([x["rtt_ms"] for x in g if x["rtt_ms"] is not None]),
                "median_delay_geth_ms": med([x["delay_ms"] for x in g if x["client"] == "geth" and x["delay_ms"] is not None])}

    by_c = defaultdict(list)
    for x in rated:
        by_c[country(x)].append(x)
    countries, rest = [], []
    for c, g in sorted(by_c.items(), key=lambda kv: (-len(kv[1]), kv[0])):
        if len(g) >= min_nodes and c != "unknown" and len(countries) < max_countries:
            countries.append({"country": c, **summary(g)})
        else:
            rest += g
    if rest:
        countries.append({"country": "other countries or unknown", **summary(rest)})
    hosting = []
    for k, f in (("datacenter", True), ("other networks", False), ("unknown", None)):
        g = [x for x in rated if (geo.get(x["peer"]) or {}).get("datacenter") is f]
        if g:
            hosting.append({"hosting": k, **summary(g)})
    bins = [f"{RTT_BINS_MS[i - 1] if i else 0}-{e} ms" for i, e in enumerate(RTT_BINS_MS)] + [f">= {RTT_BINS_MS[-1]} ms"]
    rtt = []
    for b in bins:
        g = [x for x in rated if _rtt_bin(x["rtt_ms"]) == b]
        row = {"rtt_bin": b, "nodes": len(g), "median_miss": med([x["miss"] for x in g if x["persistence"] not in ("always", "mostly")]),
               "bad_nodes": sum(1 for x in g if x["miss"] > bad_miss)}
        for c in ("geth", "reth", "nethermind", "besu"):
            d = [x["delay_ms"] for x in g if x["client"] == c and x["delay_ms"] is not None]
            row[f"delay_{c}_ms"] = med(d)
            row[f"n_{c}"] = len(d)
        rtt.append(row)
    worst = []
    for i, x in enumerate(sorted(rated, key=lambda x: -x["miss"])[:top]):
        g = geo.get(x["peer"]) or {}
        worst.append({"rank": i + 1, "client": x["client"], "country": country(x), "isp": g.get("isp"),
                      "datacenter": g.get("datacenter"), "hours": x["hours"], "bad_hours": x["bad_hours"],
                      "persistence": x["persistence"], "miss": x["miss"], "n_ans": x["n_ans"], "silent": x["silent"],
                      "rtt_ms": x["rtt_ms"]})
    located = sum(1 for x in rated if geo.get(x["peer"], {}).get("country"))
    return {"nodes": len(rated), "located": located, "countries": countries, "hosting": hosting, "rtt": rtt,
            "worst": worst, "min_nodes": min_nodes}
