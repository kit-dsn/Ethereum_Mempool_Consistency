"""Aggregator main loop.

Every `aggregator.interval_s`:
  1. process each raw window that ended at least `process_delay_s` ago and was not processed yet
  2. compute hourly tables for hours whose windows are all processed (time to coverage one hour later,
     when all probe rounds of the hour's transactions exist)
  3. recompute the gap table from heartbeats
  4. maintenance: candidate export (hourly), compaction of closed days, retention
  5. write agg/status.json

All outputs are derived from raw data and overwritten on reprocessing. Changing AGG_VERSION deletes all
derived tables and reprocesses everything from raw.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import shutil
import time
import traceback
from pathlib import Path

import duckdb
import pyarrow as pa

from . import hourly, windows
from .config import Config, load
from .rawio import NS, read, window_starts

AGG_VERSION = "18"  # raise when the derived tables change; all of them are then rebuilt from the raw data
HOUR = 3600 * NS
DERIVED = ["rounds", "m2tx", "reach", "blocks", "blockgap", "quality", "hourly", "gaps"]
STREAMS = ["tx", "ann", "probe", "probe_round", "block", "block_tx", "session", "heartbeat"]

log = logging.getLogger("mc-agg")


class State:
    def __init__(self, path: Path):
        self.path = path
        self.d = {"agg_version": AGG_VERSION, "windows": [], "hours": [], "ttc": [],
                  "last_candidates_ns": 0, "last_maintenance_day": ""}
        if path.exists():
            self.d.update(json.loads(path.read_text()))
        self.windows = set(self.d["windows"])
        self.hours = set(self.d["hours"])
        self.ttc = set(self.d["ttc"])

    def save(self):
        self.d["windows"] = sorted(self.windows)
        self.d["hours"] = sorted(self.hours)
        self.d["ttc"] = sorted(self.ttc)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.d))
        tmp.replace(self.path)


def reset_derived(root: Path):
    for name in DERIVED:
        p = root / "agg" / name
        if p.exists():
            shutil.rmtree(p)


def gaps(con, cfg: Config, now_ns: int, gap_s: int = 30) -> pa.Table:
    """Outages, restarts and drop events from heartbeats; plus an ongoing gap if heartbeats stopped."""
    hb = read(con, cfg.root, "heartbeat", 0, now_ns + NS, columns="ns, run_id, dropped_rows, event_drops")
    out = {"start_ns": [], "end_ns": [], "kind": [], "detail": []}
    if hb is None or hb.num_rows == 0:
        return pa.table(out)
    rows = sorted(zip(*(hb[c].to_pylist() for c in ("ns", "run_id", "dropped_rows", "event_drops"))))
    starts = windows.run_starts(cfg.root)

    def add(a, b, kind, detail):
        out["start_ns"].append(a)
        out["end_ns"].append(b)
        out["kind"].append(kind)
        out["detail"].append(detail)

    for prev, cur in zip(rows, rows[1:]):
        dt_ns = cur[0] - prev[0]
        if cur[1] != prev[1]:
            add(prev[0], starts.get(cur[1], cur[0]), "restart", f"{prev[1]} -> {cur[1]}")
        elif dt_ns > gap_s * NS:
            add(prev[0], cur[0], "outage", f"no heartbeat for {dt_ns / NS:.0f} s")
        elif (cur[2] or 0) > (prev[2] or 0) or (cur[3] or 0) > (prev[3] or 0):
            add(prev[0], cur[0], "drops", f"rows +{(cur[2] or 0) - (prev[2] or 0)}, events +{(cur[3] or 0) - (prev[3] or 0)}")
    # Heartbeats become visible only when their 5-minute file closes, so liveness comes from the live
    # snapshot (rewritten every 5 s). Without a snapshot, allow one window plus a minute.
    last_alive = rows[-1][0]
    try:
        last_alive = max(last_alive, int(json.loads((cfg.root / "live" / "snapshot.json").read_text())["ns"]))
        tolerance = gap_s * NS
    except (OSError, ValueError, KeyError):
        tolerance = cfg.window_ns + 60 * NS
    if now_ns - last_alive > tolerance:
        add(last_alive, now_ns, "ongoing", "observer not writing")
    return pa.table(out)


def export_candidates(cfg: Config) -> int:
    """Known mainnet execution nodes from the crawler database, written to state/candidates.txt."""
    import psycopg
    env = {}
    env_file = Path(__file__).resolve().parents[3] / ".env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            if "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    dsn = (f"host=127.0.0.1 port=5432 dbname={env.get('POSTGRES_DB', 'topology')} "
           f"user={env.get('POSTGRES_USER', 'crawler')} password={env.get('POSTGRES_PASSWORD', '')} connect_timeout=10")
    with psycopg.connect(dsn) as c:
        rows = c.execute("""SELECT pubkey, host(ip), tcp_port, coalesce(udp_port, tcp_port) FROM nodes
                            WHERE protocol='discv4' AND tcp_port > 0 AND pubkey IS NOT NULL
                              AND coalesce(is_mainnet, true) AND coalesce(network_id, 1) = 1""").fetchall()
    path = cfg.root / "state" / "candidates.txt"
    tmp = path.with_suffix(".tmp")
    tmp.write_text("".join(f"{a} {b} {c_} {d}\n" for a, b, c_, d in rows))
    tmp.replace(path)
    return len(rows)


def connect(cfg: Config) -> duckdb.DuckDBPyConnection:
    """DuckDB with bounded memory. Without a limit, DuckDB claims 80 % of the RAM, and on 2026-11-14 the compaction of one
    day's probe files took about 50 GB until the kernel killed processes on the host. Larger intermediate results spill
    to disk instead; the limit does not change any result."""
    con = duckdb.connect()
    con.sql(f"SET memory_limit = '{os.environ.get('MC_AGG_DUCKDB_MEMORY', '6GB')}'")
    con.sql(f"SET threads = {int(os.environ.get('MC_AGG_DUCKDB_THREADS', '8'))}")
    tmp = cfg.root / "tmp-agg-duckdb"
    tmp.mkdir(exist_ok=True)
    con.sql(f"SET temp_directory = '{tmp}'")
    return con


def compact_day(con, cfg: Config, stream: str, day: str) -> int:
    """Merge a closed day's window files into one file; originals are deleted only if row counts match. One thread keeps
    the row order of the files without buffering them (with all threads, DuckDB held whole days in memory)."""
    part = cfg.root / "raw" / stream / f"date={day}"
    files = sorted(str(p) for p in part.glob("*.parquet") if not p.name.endswith("-day.parquet"))
    if len(files) < 2:
        return 0
    flist = "[" + ",".join(f"'{f}'" for f in files) + "]"
    n_in = con.sql(f"SELECT count(*) FROM read_parquet({flist}, union_by_name=true)").fetchone()[0]
    dst = part / f"{stream}-day.parquet"
    if dst.exists():
        return 0  # a previous compaction finished; leave remaining files for inspection
    tmp = part / f"{stream}-day.parquet.tmp"
    con.sql("SET threads = 1")
    try:
        con.sql(f"COPY (SELECT * FROM read_parquet({flist}, union_by_name=true)) TO '{tmp}' "
                f"(FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 200000)")
    finally:
        con.sql(f"SET threads = {int(os.environ.get('MC_AGG_DUCKDB_THREADS', '8'))}")
    n_out = con.sql(f"SELECT count(*) FROM read_parquet('{tmp}')").fetchone()[0]
    if n_out != n_in:
        tmp.unlink()
        raise RuntimeError(f"compaction {stream} {day}: {n_in} rows in, {n_out} out")
    tmp.replace(dst)
    for f in files:
        os.unlink(f)
    return len(files)


def maintenance(con, cfg: Config, st: State, now_ns: int) -> dict:
    res = {}
    if now_ns - st.d["last_candidates_ns"] >= int(cfg.agg["candidates_every_s"]) * NS:
        try:
            res["candidates"] = export_candidates(cfg)
            st.d["last_candidates_ns"] = now_ns
        except Exception as e:  # database down: keep the previous list
            res["candidates_error"] = str(e)[:200]
    today = dt.datetime.fromtimestamp(now_ns / NS, dt.timezone.utc).date()
    if st.d["last_maintenance_day"] != today.isoformat():
        cutoff_compact = today - dt.timedelta(days=int(cfg.agg["compact_after_days"]))
        cutoff_keep = today - dt.timedelta(days=int(cfg.raw["storage"]["retention_raw_days"]))
        n_comp = n_del = 0
        for stream in STREAMS:
            for part in sorted((cfg.root / "raw" / stream).glob("date=*")):
                day = dt.date.fromisoformat(part.name[5:])
                if day < cutoff_keep:
                    shutil.rmtree(part)
                    n_del += 1
                elif day < cutoff_compact:
                    n_comp += compact_day(con, cfg, stream, part.name[5:])
        res["compacted_files"], res["deleted_partitions"] = n_comp, n_del
        st.d["last_maintenance_day"] = today.isoformat()
    return res


def du(path: Path) -> int:
    total = 0
    for p in path.rglob("*"):
        if p.is_file():
            total += p.stat().st_size
    return total


def cycle(cfg: Config, st: State) -> dict:
    t0 = time.time()
    now = time.time_ns()
    con = connect(cfg)
    W = cfg.window_ns
    delay = int(cfg.agg["process_delay_s"]) * NS
    sessions = windows.Sessions(con, cfg.root)
    wsec = W // NS
    all_starts = sorted(set().union(*(window_starts(cfg.root, s, wsec) for s in ("probe_round", "tx", "block", "heartbeat"))))
    ready = [s for s in all_starts if s + W + delay <= now and s not in st.windows]
    n_win = 0
    for s in ready:
        windows.process_window(con, cfg, s, sessions)
        st.windows.add(s)
        n_win += 1
        if n_win % 12 == 0:
            st.save()

    # hours: all existing windows of the hour processed
    done_w = st.windows
    hours = sorted({s - s % HOUR for s in done_w})
    max_age = int(cfg.ages[-1]) * NS
    n_h = n_ttc = 0
    for h in hours:
        in_hour = [s for s in all_starts if h <= s < h + HOUR]
        if h + HOUR + delay > now or not all(s in done_w for s in in_hour):
            continue
        if h not in st.hours:
            hourly.process_hour(con, cfg, h, sessions, with_ttc=False)
            st.hours.add(h)
            n_h += 1
        later = [s for s in all_starts if h + HOUR <= s < h + HOUR + max_age + W]
        if h not in st.ttc and h + HOUR + max_age + W + delay <= now and all(s in done_w for s in later):
            t = hourly.time_to_coverage(con, cfg, h)
            windows.write(t, hourly.hour_path(cfg.root, "ttc", h))
            st.ttc.add(h)
            n_ttc += 1

    g = gaps(con, cfg, now)
    (cfg.root / "agg" / "gaps").mkdir(parents=True, exist_ok=True)
    windows.write(g, cfg.root / "agg" / "gaps" / "gaps.parquet")
    maint = maintenance(con, cfg, st, now)
    st.save()
    last = max(st.windows) if st.windows else None
    status = {
        "cycle_ns": now, "agg_version": AGG_VERSION, "config_sha256": cfg.sha256,
        "windows_processed_now": n_win, "hours_processed_now": n_h, "ttc_processed_now": n_ttc,
        "windows_total": len(st.windows), "last_window_ns": last,
        "lag_s": None if last is None else (now - last - W) / NS,
        "gaps": g.num_rows, "maintenance": maint, "duration_s": round(time.time() - t0, 2),
        "raw_bytes": du(cfg.root / "raw"), "agg_bytes": du(cfg.root / "agg"),
    }
    tmp = cfg.root / "agg" / "status.json.tmp"
    tmp.write_text(json.dumps(status, indent=1))
    tmp.replace(cfg.root / "agg" / "status.json")
    con.close()
    return status


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=None)
    ap.add_argument("--once", action="store_true", help="run one cycle and exit")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    cfg = load(args.config)
    (cfg.root / "agg").mkdir(parents=True, exist_ok=True)
    st = State(cfg.root / "agg" / "state.json")
    if st.d.get("agg_version") != AGG_VERSION:
        log.warning("aggregator version changed (%s -> %s): reprocessing everything from raw",
                    st.d.get("agg_version"), AGG_VERSION)
        reset_derived(cfg.root)
        (cfg.root / "agg" / "state.json").unlink(missing_ok=True)
        st = State(cfg.root / "agg" / "state.json")
    while True:
        try:
            s = cycle(cfg, st)
            log.info("cycle: %s", json.dumps({k: s[k] for k in ("windows_processed_now", "hours_processed_now",
                                                               "ttc_processed_now", "lag_s", "gaps", "duration_s")}))
            if s["maintenance"]:
                log.info("maintenance: %s", s["maintenance"])
        except Exception:
            log.error("cycle failed:\n%s", traceback.format_exc())
        if args.once:
            return
        time.sleep(int(cfg.agg["interval_s"]))


if __name__ == "__main__":
    main()
