"""Evaluation of a time range: instrument health, validation checks and the main results, computed from the
stored data. Writes agg/reports/<name>.json and prints a Markdown summary.

usage: python -m mc_agg.evaluate --from 2026-10-23T16:46:28 --to 2026-10-24T16:46:28 --name trial-24h
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
from collections import Counter
from pathlib import Path

import duckdb

from . import query
from .config import load
from .rawio import NS, files


def _ts(s: str) -> int:
    t = dt.datetime.fromisoformat(s)
    if t.tzinfo is None:
        t = t.replace(tzinfo=dt.timezone.utc)
    return int(t.timestamp() * 1e9)


def _src(fs):
    return "read_parquet([" + ",".join(f"'{f}'" for f in fs) + "], union_by_name=true)"


def evaluate(cfg, start: int, end: int, selection_check: bool = True) -> dict:
    root = cfg.root
    con = duckdb.connect()
    days = (end - start) / NS / 86400
    out: dict = {"from": start, "to": end, "days": days}

    # -- data volume per stream (files whose window lies in the range) --
    vol = {}
    for stream in ("tx", "ann", "probe", "probe_round", "block", "block_tx", "session", "heartbeat"):
        fs = files(root, stream, start, end)
        size = 0
        for f in fs:
            p = Path(f)
            name = p.name.split("-")
            try:
                d = dt.datetime.strptime(p.parent.name[5:] + name[1], "%Y-%m-%d%H%M%S").replace(tzinfo=dt.timezone.utc)
                w0 = int(d.timestamp()) * NS
            except (ValueError, IndexError):
                w0 = start  # compacted day file: count fully
            if start <= w0 < end:
                size += p.stat().st_size
        vol[stream] = size
    total = sum(vol.values())
    out["volume"] = {"bytes": vol, "total_bytes": total, "gb_per_day": total / 1e9 / days if days else None,
                     "projection_gb_180d": total / 1e9 / days * 180 if days else None,
                     "budget_gib": cfg.raw["storage"]["budget_gib"]}

    # -- heartbeats, gaps, drops --
    hb = con.sql(f"""SELECT ns, run_id, peers, peers_geth, peers_reth, peers_nethermind, peers_besu, peers_erigon,
                       peers_other, probe_held + probe_not_held ans, probe_no_reply nr, probe_truncated tr,
                       probe_disconnected dc, tx_new, tx_classified, tx_fresh, sampled, header_reqs, headers_served,
                       dropped_rows, event_drops, hs_fail_reasons, sample_scale, kern_offset_ns, ntp_offset_ns,
                       sessions_opened, sessions_closed, handshake_fail, forkid_reject, clock_drift_ns
                     FROM {_src(files(root, 'heartbeat', start, end))}
                     WHERE ns >= {start} AND ns < {end} ORDER BY ns""").fetchall()
    cols = ["ns", "run", "peers", "geth", "reth", "nethermind", "besu", "erigon", "other", "ans", "nr", "tr", "dc",
            "tx_new", "tx_cls", "tx_fresh", "sampled", "hdr_req", "hdr_served", "dropped", "evdrop", "hs", "scale", "koff", "ntp",
            "sopen", "sclose", "hsfail", "forkrej", "drift"]
    rows = [dict(zip(cols, r)) for r in hb]
    hb_s = int(cfg.raw["heartbeat_s"])
    expected = (end - start) / NS / hb_s
    hs = Counter()
    for r in rows:
        for k, v in json.loads(r["hs"] or "{}").items():
            hs[k] += v
    n = len(rows)
    out["heartbeats"] = {"n": n, "expected": expected, "completeness": n / expected if expected else None,
                         "runs": sorted({r["run"] for r in rows})}
    if rows:
        peers = [r["peers"] for r in rows]
        ans = sum(r["ans"] for r in rows)
        unk = sum(r["nr"] + r["tr"] + r["dc"] for r in rows)
        out["peers"] = {"mean": sum(peers) / n, "min": min(peers), "max": max(peers),
                        "mean_by_client": {c: sum(r[c] for r in rows) / n for c in
                                           ("geth", "reth", "nethermind", "besu", "erigon", "other")},
                        "sessions_opened": sum(r["sopen"] for r in rows), "sessions_closed": sum(r["sclose"] for r in rows),
                        "handshake_fail": sum(r["hsfail"] for r in rows), "forkid_reject": sum(r["forkrej"] for r in rows),
                        "handshake_fail_reasons": dict(hs.most_common(10))}
        out["probes"] = {"answered": ans, "unanswered": unk, "answer_rate": ans / (ans + unk) if ans + unk else None,
                         "no_reply": sum(r["nr"] for r in rows), "truncated": sum(r["tr"] for r in rows),
                         "session_closed": sum(r["dc"] for r in rows)}
        seen, fresh, smp = (sum(r[k] for r in rows) for k in ("tx_new", "tx_fresh", "sampled"))
        out["transactions"] = {"seen": seen, "fresh": fresh, "fresh_share": fresh / seen if seen else None,
                               "classified": sum(r["tx_cls"] for r in rows), "sampled": smp,
                               "sampled_share_of_fresh": smp / fresh if fresh else None,
                               "configured_rate": cfg.raw["m1"]["sample_rate"]}
        out["header_serving"] = {"requests": sum(r["hdr_req"] for r in rows),
                                 "headers_served": sum(r["hdr_served"] for r in rows)}
        out["loss"] = {"dropped_rows_max": max(r["dropped"] for r in rows), "event_drops_max": max(r["evdrop"] for r in rows),
                       "min_sample_scale": min(r["scale"] for r in rows)}
        out["clock"] = {"kernel_offset_abs_max_us": max(abs(r["koff"]) for r in rows) / 1e3,
                        "sntp_offset_abs_max_us": max((abs(r["ntp"]) for r in rows if r["ntp"] is not None), default=None),
                        "drift_abs_max_us": max(abs(r["drift"]) for r in rows) / 1e3}
        if out["clock"]["sntp_offset_abs_max_us"] is not None:
            out["clock"]["sntp_offset_abs_max_us"] /= 1e3
    gp = root / "agg" / "gaps" / "gaps.parquet"
    if gp.exists():
        g = con.sql(f"""SELECT kind, count(*), sum(least(end_ns, {end}) - greatest(start_ns, {start})) / 1e9
                        FROM read_parquet('{gp}') WHERE end_ns >= {start} AND start_ns < {end} GROUP BY 1""").fetchall()
        out["gaps"] = {k: {"n": c, "seconds": s} for k, c, s in g}

    # -- sessions: retention --
    ses = con.sql(f"""SELECT any_value(client_name), (max(CASE WHEN event='disconnect' THEN ns END) - min(connect_ns)) / 1e9 dur, any_value(reason) FILTER (WHERE event='disconnect') reason
                      FROM {_src(files(root, 'session', start, end))} WHERE connect_ns >= {start} AND connect_ns < {end}
                        AND NOT is_self GROUP BY peer, connect_ns""").fetchall()
    closed = sorted(d for _, d, _ in ses if d is not None)
    reasons = Counter(r for _, d, r in ses if d is not None)
    out["sessions"] = {"n": len(ses), "closed": len(closed),
                       "median_duration_s": closed[len(closed) // 2] if closed else None,
                       "disconnect_reasons": dict(reasons.most_common(8))}
    # remote protocol-level disconnects by client, split by whether the peer was synced at connect
    # (status head within 64 blocks of the highest status head in the range; eth/68 sends no head)
    sf = _src(files(root, "session", start, end))
    out["protocol_disconnects"] = [dict(zip(["client", "reason", "synced", "n", "peers", "median_s", "last_rx",
                                             "last_tx"], r)) for r in con.sql(f"""
        WITH d AS (SELECT * FROM {sf} WHERE event = 'disconnect' AND ns >= {start} AND ns < {end} AND NOT is_self
                     AND (reason ILIKE '%protocol%' OR reason ILIKE '%useless%' OR reason ILIKE '%breach%')),
             top AS (SELECT max(status_head) h FROM {sf} WHERE ns >= {start} AND ns < {end})
        SELECT client_name, reason, CASE WHEN eth_version < 69 THEN 'unknown (eth/68)'
                    WHEN status_head + 64 >= (SELECT h FROM top) THEN 'synced' ELSE 'behind' END,
               count(*), count(DISTINCT peer), median((ns - connect_ns) / 1e9), mode(last_rx), mode(last_tx)
        FROM d GROUP BY ALL ORDER BY 4 DESC""").fetchall()]

    # -- validation on probe rounds --
    rf = query._files(root, "rounds", start, end)
    if rf:
        src = _src(rf)
        w = f"sent_ns >= {start} AND sent_ns < {end}"
        out["self_probe"] = [dict(zip(["reth_subpool", "self_result", "n"], r)) for r in con.sql(
            f"SELECT reth_subpool, self_result, count(*) FROM {src} WHERE {w} GROUP BY 1, 2 ORDER BY 1, 3 DESC").fetchall()]
        # at the 1 s round: at age 0 (sent within 1 s) our own node often has not received the transaction yet
        k1 = cfg.ages.index(1) if 1 in cfg.ages else 0
        out["classifier_vs_reth"] = [dict(zip(["class_t", "reth_subpool", "n"], r)) for r in con.sql(
            f"SELECT class_t, reth_subpool, count(*) FROM {src} WHERE {w} AND age_idx = {k1} GROUP BY 1, 2 ORDER BY 1, 3 DESC").fetchall()]
        out["excluded_answers"] = dict(zip(["lag", "other_client", "unknown", "head_unknown", "counted"], con.sql(
            f"SELECT sum(n_excl_lag), sum(n_excl_other), sum(n_unknown), sum(n_head_unknown), sum(n_ans) FROM {src} WHERE {w}").fetchone()))
        out["m1_unclassifiable"] = dict(zip(["rounds", "unknown", "share"], con.sql(
            f"""SELECT count(*), sum((class_t = 'unknown')::int), avg((class_t = 'unknown')::int)
                FROM {src} WHERE {w} AND age_idx = 0""").fetchone()))

    # Selection check: the M1 cohort and the unprobed M2 cohort are both hash subsamples of the fresh transactions,
    # so properties fixed before the first probe (1 s) must agree between them. Class shares are over classified
    # txs, as the bodies of M1 txs are fetched at once and their unclassified share is therefore lower.
    # The join with all announcements of the range exceeds the DuckDB memory limit over weeks (about 13 GB
    # resident for 19 days); analysis/analysis.py does not use the check and skips it.
    tf = _src(files(root, "tx", start, end))
    af = _src(files(root, "ann", start, end + 60 * NS))
    warm_ms = int(cfg.raw["m2"]["session_warmup_s"]) * 1000
    out["m1_selection_check"] = [] if not selection_check else [dict(zip(["cohort", "n", "share_E", "share_U", "share_N", "share_R",
                                           "share_unclassified", "announcers_1s_mean", "full_first_share"], r))
                                 for r in con.sql(f"""
        WITH t AS (SELECT hash, first_seen_ns, first_src, class_at_select,
                          CASE WHEN m1_sampled THEN 'M1' ELSE 'M2' END cohort
                   FROM {tf} WHERE first_seen_ns >= {start} AND first_seen_ns < {end} AND fresh
                     AND (m1_sampled OR m2_sampled) AND coalesce(type, -1) <> 3),
             a AS (SELECT a.hash, count(DISTINCT a.peer) n FROM {af} a JOIN t USING (hash)
                   WHERE a.t_ns - t.first_seen_ns <= {NS} AND a.ms_since_session >= {warm_ms} GROUP BY 1)
        SELECT cohort, count(*), avg((class_at_select = 'E')::int) FILTER (WHERE class_at_select <> ''),
               avg((class_at_select = 'U')::int) FILTER (WHERE class_at_select <> ''),
               avg((class_at_select = 'N')::int) FILTER (WHERE class_at_select <> ''),
               avg((class_at_select = 'R')::int) FILTER (WHERE class_at_select <> ''),
               avg((coalesce(class_at_select, '') = '')::int), avg(coalesce(a.n, 0)), avg((first_src = 'full')::int)
        FROM t LEFT JOIN a USING (hash) GROUP BY 1 ORDER BY 1""").fetchall()]

    # -- headline results (same code path as the dashboard) --
    q = query.Q(cfg)
    cov = q.coverage_curves(start, end)
    out["coverage"] = cov
    out["ttc_E"] = q.ttc(start, end, "E")
    ages = cfg.ages
    m2 = q.m2_curves(start, end, "E")
    grid = [float(g) for g in cfg.agg["m2_grid_s"]]
    cross = []
    for i, a in enumerate(ages):
        t = max([g for g in grid if g <= a], default=None)
        if t is None:
            continue
        for row in q.by_dimension(start, end, "client", i, "E"):
            c = row["client"]
            m2p = next((p for p in m2.get(c, []) if p["t_s"] == t), None)
            cross.append({"client": c, "age_s": a, "m2_t_s": t, "m1": row["mean"], "m1_n": row["n"],
                          "m2": m2p["mean"] if m2p else None, "m2_n": m2p["n"] if m2p else 0})
    out["m1_vs_m2_E"] = cross
    out["jaccard_E"] = q.jaccard(start, end, "E")["series"]
    out["private"] = {k: v for k, v in q.private(start, end, 3600 * NS).items() if k != "series"}
    return out


def markdown(r: dict) -> str:
    f = lambda v, d=3: "–" if v is None else (f"{v:.{d}f}" if isinstance(v, float) else str(v))
    L = [f"# Evaluation {dt.datetime.fromtimestamp(r['from'] / NS, dt.timezone.utc):%Y-%m-%d %H:%M} to "
         f"{dt.datetime.fromtimestamp(r['to'] / NS, dt.timezone.utc):%Y-%m-%d %H:%M} UTC ({r['days']:.2f} days)", ""]
    v = r["volume"]
    L += ["## Data volume", "", "| stream | MB | MB/day |", "|---|---|---|"]
    for k, b in v["bytes"].items():
        L.append(f"| {k} | {b / 1e6:.1f} | {b / 1e6 / r['days']:.1f} |")
    L += [f"| total | {v['total_bytes'] / 1e6:.1f} | {v['gb_per_day'] * 1e3:.1f} |", "",
          f"Projection for 180 days: {f(v['projection_gb_180d'], 0)} GB (budget {v['budget_gib']} GiB).", ""]
    h = r.get("heartbeats", {})
    L += ["## Instrument", "", f"- heartbeats: {h.get('n')} of {f(h.get('expected'), 0)} expected "
          f"({f(h.get('completeness'))}), runs: {', '.join(h.get('runs', []))}"]
    for k in ("gaps", "loss", "peers", "probes", "transactions", "header_serving", "sessions",
              "protocol_disconnects", "clock"):
        if k in r:
            L.append(f"- {k}: `{json.dumps(r[k])}`")
    L += ["", "## Validation", ""]
    for k in ("self_probe", "classifier_vs_reth", "excluded_answers", "m1_unclassifiable", "m1_selection_check"):
        if k in r:
            L.append(f"- {k}: `{json.dumps(r[k])}`")
    L += ["", "## Coverage (class at probe time)", "", "| class | age | mean | 95% CI | n tx |", "|---|---|---|---|---|"]
    for c, pts in r["coverage"].items():
        for p in pts:
            L.append(f"| {c} | {p['age_s']:g} s | {f(p['mean'])} | {f(p['ci_lo'])} to {f(p['ci_hi'])} | {p['n']} |")
    L += ["", "## M1 vs M2, class E", "", "| client | age | M1 | n | M2 within | M2 | n |", "|---|---|---|---|---|---|---|"]
    for x in r["m1_vs_m2_E"]:
        L.append(f"| {x['client']} | {x['age_s']:g} s | {f(x['m1'])} | {x['m1_n']} | {x['m2_t_s']:g} s | {f(x['m2'])} | {x['m2_n']} |")
    L += ["", f"Private flow: `{json.dumps(r['private'])}`"]
    return "\n".join(L)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="frm", required=True)
    ap.add_argument("--to", required=True)
    ap.add_argument("--name", required=True)
    ap.add_argument("--config", default=None)
    a = ap.parse_args()
    cfg = load(a.config)
    r = evaluate(cfg, _ts(a.frm), _ts(a.to))
    d = cfg.root / "agg" / "reports"
    d.mkdir(parents=True, exist_ok=True)
    (d / f"{a.name}.json").write_text(json.dumps(r, indent=1, default=str))
    md = markdown(r)
    (d / f"{a.name}.md").write_text(md)
    print(md)


if __name__ == "__main__":
    main()
