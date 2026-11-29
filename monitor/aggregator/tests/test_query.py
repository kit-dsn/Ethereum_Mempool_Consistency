"""The dashboard's two paths (hourly tables, per-window tables) must give identical results."""
import shutil

import duckdb
import pytest

from mc_agg import hourly, query, windows
from mc_agg.rawio import NS
from tests.test_windows import S, WIN, cfg, root  # noqa: F401  (fixtures)

HOUR = 3600 * NS


@pytest.fixture
def aggregated(cfg):  # noqa: F811
    con = duckdb.connect()
    ses = windows.Sessions(con, cfg.root)
    cfg.raw["aggregator"]["min_uptime_s"] = 0
    up = windows.Uptime(con, cfg, S - 3 * HOUR, S + WIN)
    windows.write(windows.process_rounds(con, cfg, S, ses, up), windows.out_path(cfg.root, "rounds", S))
    h = S - S % HOUR
    windows.write(hourly.coverage(con, cfg, h), hourly.hour_path(cfg.root, "cov", h))
    windows.write(hourly.time_to_coverage(con, cfg, h), hourly.hour_path(cfg.root, "ttc", h))
    return cfg, h


def _strip(curves):
    return {c: [(p["age_idx"], p["n"], round(p["mean"], 12), p["answers"]) for p in pts] for c, pts in curves.items()}


def test_coverage_hourly_equals_rounds(aggregated):
    cfg, h = aggregated
    q = query.Q(cfg)
    from_hourly = q.coverage_curves(h, h + HOUR)
    assert from_hourly  # data present
    shutil.rmtree(cfg.root / "agg" / "hourly" / "cov")
    from_rounds = query.Q(cfg).coverage_curves(h, h + HOUR)
    assert _strip(from_hourly) == _strip(from_rounds)


def test_client_breakdown_hourly_equals_rounds(aggregated):
    cfg, h = aggregated
    a = query.Q(cfg).by_dimension(h, h + HOUR, "client", 0, "E")
    shutil.rmtree(cfg.root / "agg" / "hourly" / "cov")
    b = query.Q(cfg).by_dimension(h, h + HOUR, "client", 0, "E")
    assert [(x["client"], x["n"], x["mean"]) for x in a] == [(x["client"], x["n"], x["mean"]) for x in b]


def test_ttc_hourly_equals_rounds(aggregated):
    cfg, h = aggregated
    a = query.Q(cfg).ttc(h, h + HOUR, "E")
    shutil.rmtree(cfg.root / "agg" / "hourly" / "ttc")
    b = query.Q(cfg).ttc(h, h + HOUR, "E")
    assert a == b


def _peer_hours(cfg, rows):  # noqa: F811
    import pyarrow as pa
    import pyarrow.compute as pc
    t = pa.Table.from_pylist(rows, schema=pa.schema([
        ("hour_ns", pa.int64()), ("peer", pa.string()), ("client", pa.string()), ("n_ans", pa.int64()),
        ("n_miss", pa.int64()), ("n_miss_tx", pa.int64()), ("n_miss_iso", pa.int64()), ("rtt_ms", pa.float64()),
        ("n_ann", pa.int64()), ("n_delay", pa.int64()), ("delay_ms", pa.float64())]))
    for h in sorted({r["hour_ns"] for r in rows}):
        windows.write(t.filter(pc.equal(t["hour_ns"], h)), hourly.hour_path(cfg.root, "peers", h))


def test_nodes_persistence_and_split(cfg):  # noqa: F811
    h0 = S - S % HOUR
    rows = []
    for i in range(5):
        h = h0 + i * HOUR
        # P1 misses half in every hour (always bad); P2 misses 2 of 100 (never bad); P3 is bad in one hour
        rows.append(dict(hour_ns=h, peer="P1", client="geth", n_ans=100, n_miss=50, n_miss_tx=0, n_miss_iso=50,
                         rtt_ms=10.0, n_ann=0, n_delay=0, delay_ms=None))
        rows.append(dict(hour_ns=h, peer="P2", client="reth", n_ans=100, n_miss=2, n_miss_tx=2, n_miss_iso=0,
                         rtt_ms=100.0, n_ann=5, n_delay=5, delay_ms=20.0))
        rows.append(dict(hour_ns=h, peer="P3", client="besu", n_ans=100, n_miss=30 if i == 0 else 1,
                         n_miss_tx=1, n_miss_iso=29 if i == 0 else 0, rtt_ms=250.0, n_ann=5, n_delay=5, delay_ms=300.0))
    _peer_hours(cfg, rows)
    d = query.Q(cfg).nodes(h0, h0 + 5 * HOUR)
    n = {x["peer"]: x for x in d["nodes"]}
    assert (n["P1"]["persistence"], n["P2"]["persistence"], n["P3"]["persistence"]) == ("always", "never", "sometimes")
    assert n["P1"]["silent"] and not n["P2"]["silent"]
    c = d["summary"]["components"]
    # P1's misses count as persistent; P2 and P3 are split by the round's coverage
    assert c == {"persistent_nodes": 250, "tx_driven": 10 + 5, "isolated": 29, "other": 0}
    assert d["summary"]["n_miss"] == 250 + 10 + 34
    assert [s["persistent_nodes"] for s in d["series"]] == [50] * 5
    loc = query.node_location(d["nodes"], {"P1": {"country": "The Netherlands", "isp": "X", "datacenter": True}},
                              min_ans=200, min_nodes=1)
    assert loc["countries"][0]["country"] == "Netherlands" and loc["worst"][0]["client"] == "geth"
    assert "peer" not in str(loc)  # no node identifiers leave the query layer


def test_spearman():
    from mc_agg import metrics
    assert metrics.spearman([1, 2, 3, 4], [10, 20, 30, 40]) == pytest.approx(1.0)
    assert metrics.spearman([1, 2, 3, 4], [4, 3, 2, 1]) == pytest.approx(-1.0)
    assert metrics.spearman([1, 1, 1], [1, 2, 3]) is None


def test_lookup(cfg):  # noqa: F811
    con = duckdb.connect()
    cfg.raw["aggregator"]["m3_min_uptime_s"] = 0
    ses = windows.Sessions(con, cfg.root)
    up = windows.Uptime(con, cfg, S - 3 * HOUR, S + WIN)
    windows.write(windows.process_rounds(con, cfg, S, ses, up), windows.out_path(cfg.root, "rounds", S))
    windows.write(windows.process_reach(con, cfg, S, ses, up), windows.out_path(cfg.root, "reach", S))
    blk, gap = windows.process_blocks(con, cfg, S, up, ses)
    windows.write(blk, windows.out_path(cfg.root, "blocks", S))
    windows.write(gap, windows.out_path(cfg.root, "blockgap", S))
    q = query.Q(cfg)
    b = q.lookup(" 1000 ")
    assert (b["kind"], b["found"], b["n_txs"], b["private"]) == ("block", True, 2, 1)
    assert b["exec"] == {"broad": 0, "partial": 1, "narrow": 0, "unrated": 0}
    assert [(t["hash"], t["reason"]) for t in b["txs"]] == [("v", "none")]
    assert q.lookup("999")["found"] is False
    t = q._lookup_tx("v")  # test hashes are not 32 bytes, so call the inner function
    assert t["found"] and t["included"]["number"] == 1000 and t["included"]["idx"] == 0
    assert [x["resighted"] for x in t["sightings"]] == [True]   # the window holds v's second sighting only
    assert [r["age_s"] for r in t["rounds"]] == [1.0, 2.0]
    for bad in ("abc", "0x12", "1; DROP TABLE x", "0x" + "g" * 64):
        with pytest.raises(ValueError):
            q.lookup(bad)
