"""Cross-check with Mempool Dumpster (Flashbots).

Mempool Dumpster publishes, per UTC day, every transaction its sources saw in the public pool with the time it first
saw it and whether and when it was included. Comparing this with our observer shows how many public transactions the
observer never saw, how much later it saw the others, and how many block transactions that the observer counts as not
public had been public elsewhere before the slot.

The daily files are large (about 250 MB). The job downloads one day into <root>/external/mempool-dumpster/tmp/,
writes only aggregate numbers to <root>/external/mempool-dumpster/results/<day>.json and deletes the download.
It is run once a day from cron for the previous day and catches up days it missed (at most the last 7).

    python -m mc_agg.dumpster                       # every missing day of the last 7, up to yesterday
    python -m mc_agg.dumpster --day 2026-10-25      # one day
    python -m mc_agg.dumpster --from 2026-10-24T21:25:20 --to 2026-10-25T21:25:20 --out result.json
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import urllib.error
import urllib.request
from pathlib import Path

import duckdb

from .config import Config, load
from .rawio import NS, files
from .windows import run_starts

URL = "https://mempool-dumpster.flashbots.net/ethereum/mainnet/{month}/{day}.parquet"
CATCH_UP_DAYS = 7
log = logging.getLogger("mc-dumpster")


def _flist(fs: list[str]) -> str:
    return "[" + ",".join(f"'{f}'" for f in fs) + "]"


def download(day: str, dest: Path) -> Path | None:
    """The day's parquet file in dest, or None if it is not published (yet)."""
    dest.mkdir(parents=True, exist_ok=True)
    out = dest / f"{day}.parquet"
    part = out.with_suffix(".part")
    try:
        req = urllib.request.Request(URL.format(month=day[:7], day=day), headers={"User-Agent": "mempool-consistency/1.0"})
        with urllib.request.urlopen(req, timeout=120) as r, open(part, "wb") as f:
            while chunk := r.read(1 << 20):
                f.write(chunk)
    except urllib.error.HTTPError as e:
        part.unlink(missing_ok=True)
        if e.code == 404:
            return None
        raise
    part.replace(out)
    return out


def crosscheck(con: duckdb.DuckDBPyConnection, cfg: Config, dumpster_files: list[str], start_ns: int, end_ns: int) -> dict:
    """Aggregates over the Dumpster transactions first seen in [start_ns, end_ns) while the observer had been up for
    at least min_uptime_s, and over the observer's block transactions of that range (blocks after m3_min_uptime_s)."""
    root = cfg.root
    min_up = int(cfg.agg["min_uptime_s"]) * NS
    m3_up = int(cfg.agg.get("m3_min_uptime_s", 1800)) * NS
    gap = 30 * NS
    # observer uptime: last heartbeat before t within 30 s, and the time since the run start or the last gap
    hb = files(root, "heartbeat", start_ns - 6 * 3600 * NS, end_ns)
    starts = run_starts(root)
    con.sql(f"""CREATE OR REPLACE TEMP TABLE hb AS
        WITH h AS (SELECT ns, run_id, lag(ns) OVER (ORDER BY ns) prev, lag(run_id) OVER (ORDER BY ns) prev_run
                   FROM read_parquet({_flist(hb)}, union_by_name=true) WHERE ns >= {start_ns - 6 * 3600 * NS} AND ns < {end_ns})
        SELECT ns, max(CASE WHEN prev IS NULL OR run_id <> prev_run OR ns - prev > {gap} THEN ns END)
                   OVER (ORDER BY ns ROWS UNBOUNDED PRECEDING) reset_ns, run_id FROM h""")
    for run, s in starts.items():  # a run's first heartbeat resets to its recorded start
        con.sql(f"UPDATE hb SET reset_ns = least(reset_ns, {int(s)}) WHERE run_id = '{run}' AND reset_ns <= {int(s) + 60 * NS}")
    con.sql(f"""CREATE OR REPLACE TEMP TABLE d AS
        SELECT x.hash, x.ts, x.blk, x.slot_ns FROM (
            SELECT lower(hash) hash, epoch_ns(timestamp) ts, includedAtBlockHeight blk,
                   epoch_ns(includedBlockTimestamp) slot_ns
            FROM read_parquet({_flist(dumpster_files)})) x
        ASOF JOIN hb ON x.ts >= hb.ns
        WHERE x.ts >= {start_ns} AND x.ts < {end_ns} AND x.ts - hb.ns <= {gap} AND x.ts - hb.reset_ns >= {min_up}""")
    txf = files(root, "tx", start_ns - 6 * 3600 * NS, end_ns + 3600 * NS)
    con.sql(f"""CREATE OR REPLACE TEMP TABLE o AS SELECT lower(hash) hash, min(first_seen_ns) fs
                FROM read_parquet({_flist(txf)}, union_by_name=true) WHERE first_seen_ns >= {start_ns - 6 * 3600 * NS}
                  AND first_seen_ns < {end_ns + 3600 * NS} GROUP BY 1""")
    out: dict = {"from_ns": start_ns, "to_ns": end_ns}
    out["dumpster"] = dict(zip(
        ["n", "included", "seen", "seen_included", "seen_not_included", "seen_by_us_before_slot", "dumpster_before_slot"],
        con.sql("""
        SELECT count(*), count(*) FILTER (WHERE blk > 0),
               count(o.hash), count(o.hash) FILTER (WHERE blk > 0), count(o.hash) FILTER (WHERE NOT coalesce(blk > 0, false)),
               count(*) FILTER (WHERE blk > 0 AND o.fs < d.slot_ns), count(*) FILTER (WHERE blk > 0 AND d.ts < d.slot_ns)
        FROM d LEFT JOIN o USING (hash)""").fetchone()))
    # timing of the transactions both saw: our first sight minus Dumpster's (positive: we saw it later)
    out["delay_ms"] = dict(zip(["n", "p10", "median", "p90", "p99", "share_we_first", "share_gt_1s", "share_gt_3s"], con.sql("""
        WITH x AS (SELECT (o.fs - d.ts) / 1e6 dl FROM d JOIN o USING (hash))
        SELECT count(*), quantile_cont(dl, 0.1), quantile_cont(dl, 0.5), quantile_cont(dl, 0.9), quantile_cont(dl, 0.99),
               avg((dl < 0)::int), avg((dl > 1000)::int), avg((dl > 3000)::int) FROM x""").fetchone()))
    # block side: our block transactions, as counted by M3
    bf = files(root, "block", start_ns - 3600 * NS, end_ns + 3600 * NS)
    btf = files(root, "block_tx", start_ns - 3600 * NS, end_ns + 3600 * NS)
    dall = f"(SELECT lower(hash) hash, min(epoch_ns(timestamp)) ts FROM read_parquet({_flist(dumpster_files)}) GROUP BY 1)"
    con.sql(f"""CREATE OR REPLACE TEMP TABLE b AS
        WITH bl AS (SELECT DISTINCT b.number, b.hash, b.timestamp * {NS} slot_ns FROM read_parquet({_flist(bf)}, union_by_name=true) b
                    ASOF JOIN hb ON b.timestamp * {NS} >= hb.ns
                    WHERE b.timestamp * {NS} >= {start_ns} AND b.timestamp * {NS} < {end_ns}
                      AND b.timestamp * {NS} - hb.ns <= {gap} AND b.timestamp * {NS} - hb.reset_ns >= {m3_up})
        SELECT DISTINCT lower(t.hash) hash, bl.slot_ns FROM read_parquet({_flist(btf)}, union_by_name=true) t
        JOIN bl ON bl.number = t.block_number AND bl.hash = t.block_hash""")
    out["blocks"] = dict(zip(["txs", "not_seen_by_us", "not_seen_by_us_dumpster_before", "dumpster_before", "both_before"],
                             con.sql(f"""
        SELECT count(*), count(*) FILTER (WHERE NOT coalesce(o.fs < b.slot_ns, false)),
               count(*) FILTER (WHERE NOT coalesce(o.fs < b.slot_ns, false) AND coalesce(dd.ts < b.slot_ns, false)),
               count(*) FILTER (WHERE coalesce(dd.ts < b.slot_ns, false)),
               count(*) FILTER (WHERE coalesce(o.fs < b.slot_ns, false) AND coalesce(dd.ts < b.slot_ns, false))
        FROM b LEFT JOIN o USING (hash) LEFT JOIN {dall} dd USING (hash)""").fetchone()))
    # both directions by class. Ours: the transactions the observer saw for the first time from an established session
    # (fresh, not a re-sighting; agg/reach) with their class at first sight. A transaction that was already in a
    # block when it reached us forms its own group, because the classifier then sees its nonce as used (class R).
    # A transaction counts as in Dumpster if any of the given Dumpster files lists it.
    rf = [str(p) for d in _dates(start_ns, end_ns) for p in sorted((root / "agg" / "reach" / f"date={d}").glob("*.parquet"))]
    out["classes"] = []
    if rf:
        con.sql(f"""CREATE OR REPLACE TEMP TABLE fr AS
            SELECT lower(hash) hash, first_seen_ns, resighted,
                   CASE WHEN reason = 'already in a block' THEN 'in a block before first sight'
                        WHEN class_sel = 'E' AND clean THEN 'C'
                        WHEN class_sel = 'E' AND has_conflict THEN 'E, competing version'
                        WHEN class_sel = 'E' AND depth >= 16 THEN 'E, 16 or more per sender'
                        WHEN class_sel = 'E' THEN 'E, other'
                        WHEN coalesce(class_sel, '') = '' THEN 'unknown' ELSE class_sel END cls
            FROM read_parquet({_flist(rf)}, union_by_name=true) WHERE first_seen_ns >= {start_ns} AND first_seen_ns < {end_ns}
              AND up_s >= {min_up // NS}""")
        con.sql(f"CREATE OR REPLACE TEMP TABLE inc AS SELECT DISTINCT lower(hash) hash FROM read_parquet({_flist(btf)}, union_by_name=true)")
        out["classes"] = [dict(zip(["class", "n", "in_dumpster", "included", "included_not_in_dumpster"], r)) for r in con.sql(f"""
            SELECT cls, count(*), count(dd.hash), count(inc.hash), count(inc.hash) FILTER (WHERE dd.hash IS NULL)
            FROM fr LEFT JOIN {dall} dd USING (hash) LEFT JOIN inc USING (hash) WHERE NOT resighted
            GROUP BY 1 ORDER BY 2 DESC""").fetchall()]
        # Dumpster's transactions by how the observer saw them: as a fresh first sighting, as a re-sighting, only
        # through the pool announcement of a new session (not in reach), or not at all
        out["dumpster_side"] = dict(zip(["fresh", "resighted", "other_path", "never"], con.sql("""
            SELECT count(*) FILTER (WHERE f.hash IS NOT NULL AND NOT f.resighted), count(*) FILTER (WHERE f.resighted),
                   count(*) FILTER (WHERE f.hash IS NULL AND o.hash IS NOT NULL), count(*) FILTER (WHERE o.hash IS NULL)
            FROM d LEFT JOIN (SELECT hash, bool_and(resighted) resighted FROM fr GROUP BY 1) f USING (hash)
            LEFT JOIN o USING (hash)""").fetchone()))
    return out


def _dates(start_ns: int, end_ns: int) -> list[str]:
    d0 = dt.datetime.fromtimestamp(start_ns / NS, dt.timezone.utc).date()
    d1 = dt.datetime.fromtimestamp(end_ns / NS, dt.timezone.utc).date()
    return [(d0 + dt.timedelta(days=k)).isoformat() for k in range((d1 - d0).days + 1)]


def run_day(cfg: Config, day: str) -> bool:
    """Download, cross-check and delete one UTC day. False if Dumpster has not published it yet."""
    base = cfg.root / "external" / "mempool-dumpster"
    f = download(day, base / "tmp")
    if f is None:
        log.info("%s not published yet", day)
        return False
    try:
        d0 = int(dt.datetime.fromisoformat(day).replace(tzinfo=dt.timezone.utc).timestamp()) * NS
        res = crosscheck(duckdb.connect(), cfg, [str(f)], d0, d0 + 86400 * NS)
        res["day"] = day
        (base / "results").mkdir(parents=True, exist_ok=True)
        tmp = base / "results" / f"{day}.json.tmp"
        tmp.write_text(json.dumps(res, indent=1))
        tmp.replace(base / "results" / f"{day}.json")
        log.info("%s: %s", day, json.dumps(res["dumpster"]))
    finally:
        f.unlink(missing_ok=True)  # the transactions themselves are not kept
    return True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config")
    ap.add_argument("--day")
    ap.add_argument("--from", dest="frm")
    ap.add_argument("--to")
    ap.add_argument("--out")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    cfg = load(a.config)
    if a.frm:
        t0 = dt.datetime.fromisoformat(a.frm).replace(tzinfo=dt.timezone.utc)
        t1 = dt.datetime.fromisoformat(a.to).replace(tzinfo=dt.timezone.utc)
        tmpdir = cfg.root / "external" / "mempool-dumpster" / "tmp"
        days = []
        d = t0.date()
        while d <= t1.date():
            days.append(d.isoformat())
            d += dt.timedelta(days=1)
        fs = []
        try:
            for day in days:
                f = download(day, tmpdir)
                if f is None:
                    raise SystemExit(f"{day} not published yet")
                fs.append(str(f))
            res = crosscheck(duckdb.connect(), cfg, fs, int(t0.timestamp()) * NS, int(t1.timestamp()) * NS)
        finally:
            for f in fs:
                Path(f).unlink(missing_ok=True)
        res["from_utc"], res["to_utc"] = a.frm, a.to
        Path(a.out).write_text(json.dumps(res, indent=1))
        print(json.dumps(res, indent=1))
        return
    if a.day:
        run_day(cfg, a.day)
        return
    done = cfg.root / "external" / "mempool-dumpster" / "results"
    today = dt.datetime.now(dt.timezone.utc).date()
    for k in range(CATCH_UP_DAYS, 0, -1):
        day = (today - dt.timedelta(days=k)).isoformat()
        if not (done / f"{day}.json").exists() and (cfg.root / "raw" / "heartbeat" / f"date={day}").is_dir():
            run_day(cfg, day)


if __name__ == "__main__":
    main()
