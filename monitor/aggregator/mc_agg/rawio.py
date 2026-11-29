"""Access to raw streams on the data root.

Raw files: <root>/raw/<stream>/date=YYYY-MM-DD/<stream>-<HHMMSS>-<run_id>-<seq>.parquet (5-minute
windows) or, after daily compaction, <stream>-day.parquet. Reads select date partitions by range and
filter on the time column, so they work before and after compaction.
"""
from __future__ import annotations

import datetime as dt
import re
from pathlib import Path

import duckdb

NS = 1_000_000_000
TIME_COL = {
    "tx": "first_seen_ns", "ann": "t_ns", "probe": "sent_ns", "probe_round": "sent_ns",
    "block": "recv_ns", "block_tx": None, "session": "ns", "heartbeat": "ns",
}
_FNAME = re.compile(r"^(?P<stream>[a-z_]+)-(?P<hms>\d{6})-")


def date_of(ns: int) -> str:
    return dt.datetime.fromtimestamp(ns / NS, dt.timezone.utc).strftime("%Y-%m-%d")


def dates_between(start_ns: int, end_ns: int) -> list[str]:
    d0 = dt.datetime.fromtimestamp(start_ns / NS, dt.timezone.utc).date()
    d1 = dt.datetime.fromtimestamp(end_ns / NS, dt.timezone.utc).date()
    out = []
    while d0 <= d1:
        out.append(d0.isoformat())
        d0 += dt.timedelta(days=1)
    return out


# Rows are written up to the observer's tx state TTL (600 s) after their time column (tx rows of
# M1-sampled txs wait for body and state), so a row can sit in the next day's partition.
WRITE_LAG_NS = 900 * NS


def files(root: Path, stream: str, start_ns: int, end_ns: int) -> list[str]:
    """All finished raw files of a stream in the date partitions that can hold rows of [start, end]."""
    out = []
    for d in dates_between(start_ns, end_ns + WRITE_LAG_NS):
        part = root / "raw" / stream / f"date={d}"
        if part.is_dir():
            out += sorted(str(p) for p in part.glob("*.parquet"))
    return out


def window_starts(root: Path, stream: str, window_s: int = 300) -> list[int]:
    """Window start times (ns) for which a 5-minute raw file of the stream exists."""
    starts = set()
    base = root / "raw" / stream
    if not base.is_dir():
        return []
    for part in base.glob("date=*"):
        d = part.name[5:]
        if any(part.glob("*-day.parquet")):  # compacted day: every window of the date is a candidate
            day0 = int(dt.datetime.strptime(d, "%Y-%m-%d").replace(tzinfo=dt.timezone.utc).timestamp()) * NS
            starts.update(day0 + i * 300 * NS for i in range(288))
            continue
        for p in part.glob("*.parquet"):
            if p.name.endswith("-day.parquet"):  # compacted day: every window of the date may hold data
                day0 = dt.datetime.strptime(d, "%Y-%m-%d").replace(tzinfo=dt.timezone.utc)
                starts.update((int(day0.timestamp()) + i * window_s) * NS for i in range(86400 // window_s))
                continue
            m = _FNAME.match(p.name)
            if not m:
                continue
            t = dt.datetime.strptime(d + m["hms"], "%Y-%m-%d%H%M%S").replace(tzinfo=dt.timezone.utc)
            starts.add(int(t.timestamp()) * NS)
    return sorted(starts)


def read(con: duckdb.DuckDBPyConnection, root: Path, stream: str, start_ns: int, end_ns: int,
         where: str = "", columns: str = "*"):
    """Rows of a stream with time column in [start_ns, end_ns), as an Arrow table (None if no files).

    Streams without a time column (block_tx) are filtered only through `where`; the range then only
    selects the date partitions to read.
    """
    fs = files(root, stream, start_ns, end_ns)
    if not fs:
        return None
    tc = TIME_COL[stream]
    cond = f"{tc} >= {start_ns} AND {tc} < {end_ns}" if tc else "TRUE"
    if where:
        cond += f" AND ({where})"
    flist = "[" + ",".join(f"'{f}'" for f in fs) + "]"
    return con.sql(f"SELECT {columns} FROM read_parquet({flist}, union_by_name=true) WHERE {cond}").fetch_arrow_table()
