"""Gaps, dial-candidate export, compaction, retention and disk projection."""
from __future__ import annotations

import datetime as dt
import logging
import os
import shutil
from pathlib import Path

import duckdb
import pyarrow as pa

from .config import Config
from .rawio import NS
from .windows import write

log = logging.getLogger("mc-agg")
GAP_S = 30  # heartbeat every 10 s; a longer pause is a gap


def detect_gaps(con: duckdb.DuckDBPyConnection, cfg: Config) -> list[tuple[int, int]]:
    """Rebuild agg/gaps/gaps.parquet from all heartbeats. Returns [(start_ns, end_ns)].

    A gap is (a) a pause of more than GAP_S between consecutive heartbeats, which includes every
    restart, or (b) a heartbeat interval in which the cumulative drop counters increased (data was
    lost inside a running observer). Drops are marked as gaps of the heartbeat interval.
    """
    files = sorted(str(p) for p in (cfg.root / "raw" / "heartbeat").glob("date=*/*.parquet"))
    if not files:
        return []
    flist = "[" + ",".join(f"'{f}'" for f in files) + "]"
    hb = con.sql(f"""SELECT ns, run_id, dropped_rows + event_drops AS drops
                     FROM read_parquet({flist}, union_by_name=true) ORDER BY ns""").fetchall()
    out = {"start_ns": [], "end_ns": [], "duration_s": [], "kind": [], "run_before": [], "run_after": []}
    gaps = []

    def add(a, b, kind, r0, r1):
        out["start_ns"].append(a)
        out["end_ns"].append(b)
        out["duration_s"].append((b - a) / NS)
        out["kind"].append(kind)
        out["run_before"].append(r0)
        out["run_after"].append(r1)
        gaps.append((a, b))

    for (t0, r0, d0), (t1, r1, d1) in zip(hb, hb[1:]):
        if t1 - t0 > GAP_S * NS:
            add(t0, t1, "restart" if r0 != r1 else "pause", r0, r1)
        elif r0 == r1 and d1 > d0:
            add(t0, t1, "dropped_events", r0, r1)
    if hb:  # measurement start: nothing before the first heartbeat
        gaps.insert(0, (0, hb[0][0]))
    write(pa.table(out), cfg.root / "agg" / "gaps" / "gaps.parquet")
    return gaps


def export_candidates(cfg: Config, env_file: Path) -> int:
    """Write known mainnet execution nodes from the crawler database to state/candidates.txt."""
    import psycopg

    env = {}
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    dsn = (f"host=127.0.0.1 port=5432 dbname={env.get('POSTGRES_DB', 'topology')} "
           f"user={env.get('POSTGRES_USER', 'crawler')} password={env.get('POSTGRES_PASSWORD', '')}")
    with psycopg.connect(dsn, connect_timeout=5) as c:
        rows = c.execute("""SELECT pubkey, host(ip), tcp_port, coalesce(udp_port, tcp_port) FROM nodes
                            WHERE protocol = 'discv4' AND tcp_port > 0 AND pubkey IS NOT NULL
                              AND coalesce(is_mainnet, true) AND coalesce(network_id, 1) = 1""").fetchall()
    path = cfg.root / "state" / "candidates.txt"
    tmp = path.with_suffix(".tmp")
    tmp.write_text("".join(f"{a} {b} {c} {d}\n" for a, b, c, d in rows))
    tmp.replace(path)
    return len(rows)


def compact(con: duckdb.DuckDBPyConnection, cfg: Config, processed_through_ns: int) -> int:
    """Merge a closed day's 5-minute raw files into one file per stream and day.

    Only days that ended at least compact_after_days ago and are fully processed are compacted.
    Reads are time-filtered, so compaction does not affect reprocessing.
    """
    days = int(cfg.agg["compact_after_days"])
    today = dt.datetime.now(dt.timezone.utc).date()
    n = 0
    for stream_dir in (cfg.root / "raw").glob("*"):
        for part in sorted(stream_dir.glob("date=*")):
            d = dt.date.fromisoformat(part.name[5:])
            day_end_ns = int(dt.datetime(d.year, d.month, d.day, tzinfo=dt.timezone.utc).timestamp() + 86400) * NS
            if (today - d).days < days + 1 or processed_through_ns < day_end_ns:
                continue
            fs = sorted(part.glob("*.parquet"))
            if len(fs) <= 1 or any(f.name.endswith("-day.parquet") for f in fs):
                continue
            dst = part / f"{stream_dir.name}-day.parquet"
            tmp = part / f".{stream_dir.name}-day.parquet.tmp"
            flist = "[" + ",".join(f"'{f}'" for f in fs) + "]"
            con.sql(f"""COPY (SELECT * FROM read_parquet({flist}, union_by_name=true))
                        TO '{tmp}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 200000)""")
            rows_in = con.sql(f"SELECT count(*) FROM read_parquet({flist}, union_by_name=true)").fetchone()[0]
            rows_out = con.sql(f"SELECT count(*) FROM read_parquet('{tmp}')").fetchone()[0]
            if rows_in != rows_out:
                tmp.unlink()
                log.error("compaction row mismatch %s: %d != %d", part, rows_in, rows_out)
                continue
            os.replace(tmp, dst)
            for f in fs:
                f.unlink()
            n += 1
    return n


def apply_retention(cfg: Config) -> int:
    """Delete raw date partitions older than retention_raw_days. Aggregates are kept."""
    keep = int(cfg.raw["storage"]["retention_raw_days"])
    cut = dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=keep)
    n = 0
    for part in (cfg.root / "raw").glob("*/date=*"):
        if dt.date.fromisoformat(part.name[5:]) < cut:
            shutil.rmtree(part)
            n += 1
    return n


def disk_report(cfg: Config) -> dict:
    """Bytes per raw stream and day for complete days, total usage and free space."""
    per_day: dict[str, dict[str, int]] = {}
    total = 0
    for part in (cfg.root / "raw").glob("*/date=*"):
        size = sum(f.stat().st_size for f in part.glob("*.parquet"))
        total += size
        per_day.setdefault(part.name[5:], {})[part.parent.name] = size
    agg = sum(f.stat().st_size for f in (cfg.root / "agg").rglob("*.parquet"))
    st = os.statvfs(cfg.root)
    free = st.f_bavail * st.f_frsize
    today = dt.datetime.now(dt.timezone.utc).date().isoformat()
    full_days = {d: v for d, v in per_day.items() if d < today}
    avg_day = sum(sum(v.values()) for v in full_days.values()) / len(full_days) if full_days else None
    keep = int(cfg.raw["storage"]["retention_raw_days"])
    return {"raw_bytes": total, "agg_bytes": agg, "free_bytes": free, "per_day": per_day,
            "avg_raw_bytes_per_full_day": avg_day,
            "projected_raw_bytes_at_retention": avg_day * keep if avg_day else None,
            "budget_bytes": int(cfg.raw["storage"]["budget_gib"]) << 30,
            "warn": free < (int(cfg.raw["storage"]["warn_free_gib"]) << 30)
                    or total + agg > 0.8 * (int(cfg.raw["storage"]["budget_gib"]) << 30)}
