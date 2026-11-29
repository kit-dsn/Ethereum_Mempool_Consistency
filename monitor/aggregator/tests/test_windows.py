"""End-to-end test of window processing on a synthetic data root in the observer's raw format.

Covers: class changes at probe time (replacement, filled gap, base-fee jump), inclusion before a probe
(censoring), peer eligibility (crawler client, lagging peer, own node), peer churn in M2, uptime after a
run start, block private share, and a hash with two tx rows (re-sighting).
"""
import datetime as dt
from collections import defaultdict
import json
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from mc_agg import config as cfgmod
from mc_agg import windows
from mc_agg.rawio import NS

G = 10**9
WIN = 300 * NS
S = 1_800_000_000 * NS - (1_800_000_000 * NS) % WIN  # a window start
T0 = S + 60 * NS                                     # first sight of the test transactions
RUN = "r1"
PEERS = {"A": "geth", "B": "nethermind", "C": "other", "SELF": "reth", "D": "geth", "E": "reth", "F": "besu"}


def write(root: Path, stream: str, rows: list[dict], schema: pa.Schema):
    day = dt.datetime.fromtimestamp(S / NS, dt.timezone.utc).strftime("%Y-%m-%d")
    hms = dt.datetime.fromtimestamp(S / NS, dt.timezone.utc).strftime("%H%M%S")
    d = root / "raw" / stream / f"date={day}"
    d.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), d / f"{stream}-{hms}-{RUN}-1.parquet")


def txrow(h, sender, nonce, fee, tip, seen, acct, pool, m2=False, m1=False, fresh=True, npeers=6):
    return {"run_id": RUN, "hash": h, "first_seen_ns": seen, "from": sender, "nonce": nonce, "type": 2,
            "gas_limit": 21000, "fee_cap": int(fee * G), "tip_cap": int(tip * G), "value": "0",
            "acct_nonce": acct, "pool_nonce": pool, "acct_balance": str(10**18), "fresh": fresh, "m2_sampled": m2, "m1_sampled": m1,
            "class_at_select": "E", "stratum": "E_mid", "n_peers_10s": npeers, "n_peers_30s": npeers, "n_full_30s": 0}


TX_SCHEMA = pa.schema([("run_id", pa.string()), ("hash", pa.string()), ("first_seen_ns", pa.int64()),
                       ("from", pa.string()), ("nonce", pa.uint64()), ("type", pa.int32()),
                       ("gas_limit", pa.uint64()), ("fee_cap", pa.uint64()), ("tip_cap", pa.uint64()),
                       ("value", pa.string()), ("acct_nonce", pa.uint64()), ("pool_nonce", pa.uint64()),
                       ("acct_balance", pa.string()), ("fresh", pa.bool_()), ("m2_sampled", pa.bool_()), ("m1_sampled", pa.bool_()),
                       ("class_at_select", pa.string()), ("stratum", pa.string()),
                       ("n_peers_10s", pa.int32()), ("n_peers_30s", pa.int32()), ("n_full_30s", pa.int32())])


@pytest.fixture
def root(tmp_path: Path) -> Path:
    r = tmp_path
    (r / "runs").mkdir()
    (r / "runs" / f"{RUN}.json").write_text(json.dumps({"run_id": RUN, "start_ns": T0 - 3600 * NS}))
    # heartbeats every 10 s for the hour before and the window
    write(r, "heartbeat", [{"run_id": RUN, "ns": t, "peers": 5} for t in range(T0 - 3600 * NS, S + WIN, 10 * NS)],
          pa.schema([("run_id", pa.string()), ("ns", pa.int64()), ("peers", pa.int32())]))
    sess = []
    for p, client in PEERS.items():
        con_ns = {"E": T0 + 5 * NS}.get(p, T0 - 1000 * NS)
        sess.append({"run_id": RUN, "event": "connect", "peer": p, "ns": con_ns, "connect_ns": con_ns,
                     "client_name": client, "is_self": p == "SELF"})
    sess.append({"run_id": RUN, "event": "disconnect", "peer": "F", "ns": T0 + 10 * NS,
                 "connect_ns": T0 - 1000 * NS, "client_name": "besu", "is_self": False})
    write(r, "session", sess, pa.schema([("run_id", pa.string()), ("event", pa.string()), ("peer", pa.string()),
                                         ("ns", pa.int64()), ("connect_ns", pa.int64()),
                                         ("client_name", pa.string()), ("is_self", pa.bool_())]))
    txs = [
        txrow("x", "s1", 5, 2.0, 0.1, T0, 5, 5, m2=True, npeers=1),  # replaced at T0+20; passed on by 1 of 6 peers
        txrow("y", "s1", 5, 2.2, 0.11, T0 + 20 * NS, 5, 5),           # the replacement
        txrow("z", "s2", 7, 2.0, 0.1, T0, 5, 5, npeers=0),            # gap, filled at T0+25; passed on by no peer
        txrow("z5", "s2", 5, 2.0, 0.1, T0 + 15 * NS, 5, 5),
        txrow("z6", "s2", 6, 2.0, 0.1, T0 + 25 * NS, 5, 5),
        txrow("w", "s3", 0, 1.0, 0.1, T0, 0, 0, m2=True, m1=True),    # base-fee jump; probed, so not in M2
        txrow("v", "s4", 0, 2.0, 0.1, T0, 0, 0),                      # included at its second round
        txrow("d", "s5", 0, 2.0, 0.1, T0, 0, 0, m2=True, fresh=False), # first seen in a new session's pool dump
        txrow("v", "s4", 0, 2.0, 0.1, T0 - 200 * NS, 0, 0, npeers=1),  # an earlier sighting of v
    ]
    write(r, "tx", txs, TX_SCHEMA)
    rounds, probes = [], []

    def rnd(h, idx, age, t, nbf):
        rounds.append({"run_id": RUN, "hash": h, "age_idx": idx, "age_target_s": age, "sent_ns": t,
                       "n_asked": 5, "head_block": 1000, "next_base_fee": int(nbf * G), "reth_subpool": "pending"})
        for peer, res, head in (("A", "held", 999), ("B", "not_held", 1000), ("C", "held", 1000),
                                ("SELF", "held", 1000), ("D", "held", 900)):
            probes.append({"run_id": RUN, "hash": h, "age_idx": idx, "age_target_s": age, "sent_ns": t,
                           "peer": peer, "result": res, "peer_head": head, "rtt_ms": 50})

    rnd("x", 0, 1.0, T0 + 1 * NS, 0.5)
    rnd("x", 4, 30.0, T0 + 30 * NS, 0.5)
    rnd("z", 0, 1.0, T0 + 1 * NS, 0.5)
    rnd("z", 4, 30.0, T0 + 30 * NS, 0.5)
    rnd("w", 0, 1.0, T0 + 1 * NS, 0.9)
    rnd("w", 1, 2.0, T0 + 2 * NS, 1.1)
    rnd("v", 0, 1.0, T0 + 1 * NS, 0.5)
    rnd("v", 1, 2.0, T0 + 2 * NS, 0.5)
    write(r, "probe_round", rounds, pa.schema([("run_id", pa.string()), ("hash", pa.string()), ("age_idx", pa.int32()),
                                               ("age_target_s", pa.float32()), ("sent_ns", pa.int64()),
                                               ("n_asked", pa.int32()), ("head_block", pa.uint64()),
                                               ("next_base_fee", pa.uint64()), ("reth_subpool", pa.string())]))
    write(r, "probe", probes, pa.schema([("run_id", pa.string()), ("hash", pa.string()), ("age_idx", pa.int32()),
                                         ("age_target_s", pa.float32()), ("sent_ns", pa.int64()),
                                         ("peer", pa.string()), ("result", pa.string()), ("peer_head", pa.uint64()),
                                         ("rtt_ms", pa.int32())]))
    slot = T0 + 2 * NS  # slot times are whole seconds
    write(r, "block", [{"run_id": RUN, "number": 1000, "hash": "0xb", "timestamp": slot // NS, "recv_ns": slot + 2 * NS}],
          pa.schema([("run_id", pa.string()), ("number", pa.uint64()), ("hash", pa.string()),
                     ("timestamp", pa.int64()), ("recv_ns", pa.int64())]))
    write(r, "block_tx", [{"run_id": RUN, "block_number": 1000, "block_hash": "0xb", "idx": 0, "hash": "v", "from": "s4",
                           "nonce": 0, "type": 2},
                          {"run_id": RUN, "block_number": 1000, "block_hash": "0xb", "idx": 1, "hash": "p", "from": "s9",
                           "nonce": 3, "type": 2}],
          pa.schema([("run_id", pa.string()), ("block_number", pa.uint64()), ("block_hash", pa.string()), ("idx", pa.int32()),
                     ("hash", pa.string()), ("from", pa.string()), ("nonce", pa.uint64()), ("type", pa.int32())]))
    # M2 receipts for x
    anns = [("A", T0), ("B", T0 + int(0.4 * NS)), ("D", T0 + 3 * NS), ("E", T0 + 6 * NS), ("F", T0 + 1 * NS)]
    write(r, "ann", [{"run_id": RUN, "hash": "x", "peer": p, "t_ns": t, "before_probe": True, "ms_since_session": 60_000}
                     for p, t in anns],
          pa.schema([("run_id", pa.string()), ("hash", pa.string()), ("peer", pa.string()),
                     ("t_ns", pa.int64()), ("before_probe", pa.bool_()), ("ms_since_session", pa.int64())]))
    return r


@pytest.fixture
def cfg(root: Path):
    c = cfgmod.load()
    c.raw["data_root"] = str(root)
    return c


def test_rounds(cfg):
    con = duckdb.connect()
    ses = windows.Sessions(con, cfg.root)
    up = windows.Uptime(con, cfg, S - 3 * 3600 * NS, S + WIN)
    t = windows.process_rounds(con, cfg, S, ses, up)
    got = {(r["hash"], r["age_target_s"]): r for r in t.to_pylist()}
    # age_idx is the position of the nominal age in the current list, whatever the raw row said
    assert all(r["age_idx"] == cfg.ages.index(r["age_target_s"]) for r in got.values())
    assert got[("x", 1.0)]["class_t"] == "E"
    assert got[("x", 30.0)]["class_t"] == "R"       # replacement seen at T0+20
    assert got[("z", 1.0)]["class_t"] == "N"
    assert got[("z", 30.0)]["class_t"] == "E"       # gap filled at T0+25
    assert got[("w", 1.0)]["class_t"] == "E"
    assert got[("w", 2.0)]["class_t"] == "U"        # base fee rose above the fee cap
    assert got[("v", 1.0)]["class_t"] == "E"
    assert got[("v", 2.0)]["class_t"] == "included" # round sent exactly at the slot time: censored
    assert got[("v", 1.0)]["first_seen_ns"] == T0    # the latest sighting before the round, not the earlier one
    r = got[("x", 1.0)]
    # A (geth, held) and B (nethermind, not held) count; C other, D lagging 100 blocks, SELF excluded
    assert (r["n_ans"], r["n_held"]) == (2, 1)
    assert (r["n_excl_other"], r["n_excl_lag"], r["self_result"]) == (1, 1, "held")
    assert (r["n_ans_geth"], r["n_held_geth"], r["n_ans_nethermind"]) == (1, 1, 1)
    assert r["cov"] == 0.5
    assert abs(r["up_s"] - 3600) < 1e-6


def test_m2_peer_churn(cfg):
    con = duckdb.connect()
    ses = windows.Sessions(con, cfg.root)
    up = windows.Uptime(con, cfg, S - 3 * 3600 * NS, S + WIN)
    t = windows.process_m2(con, cfg, S, ses, up)
    # w is M2-hash-sampled but was probed (M1); d was first seen in a session's warm-up (not fresh)
    assert [r["hash"] for r in t.to_pylist()] == ["x"]
    x = t.to_pylist()[0]
    # eligible: A, B (connected long before, still connected 30 s later)
    # not: C (crawler), SELF, D (lags 100 blocks in its probe answers), E (connected after first sight),
    # F (disconnected 10 s after first sight)
    assert x["n_elig"] == 2
    assert (x["n_elig_geth"], x["n_elig_nethermind"], x["n_elig_besu"], x["n_elig_reth"]) == (1, 1, 0, 0)
    assert x["n_rcv_0p5"] == 2   # A at 0 s, B at 0.4 s
    assert x["n_rcv_5"] == 2     # D (at 3 s) lags and E is not eligible
    # propagation time over the eligible, active, non-Erigon peers A (0 ms) and B (400 ms)
    assert x["n_spread"] == 2
    assert (x["t50_ms"], x["t90_ms"], x["t99_ms"]) == (0.0, 400.0, 400.0)


def test_blocks_private_share(cfg):
    con = duckdb.connect()
    up = windows.Uptime(con, cfg, S - 3 * 3600 * NS, S + WIN)
    blk, gap = windows.process_blocks(con, cfg, S, up, windows.Sessions(con, cfg.root))
    b = blk.to_pylist()[0]
    assert (b["n_txs"], b["n_seen_before"]) == (2, 1)   # v seen before the slot, p never seen
    assert b["private_share"] == 0.5
    assert abs(b["lead_p50_s"] - 202.0) < 1e-9       # M3 uses the earliest sighting of v (T0 - 200 s)
    # at its earliest sighting v was passed on by 1 of the 6 open sessions (A, B, C, SELF, D, F)
    assert (b["n_pub_broad"], b["n_pub_partial"], b["n_pub_narrow"], b["n_pub_unrated"]) == (0, 1, 0, 0)
    assert (b["n_exec_broad"], b["n_exec_partial"], b["n_exec_narrow"], b["n_exec_unrated"]) == (0, 1, 0, 0)  # v is class E
    g = gap.to_pylist()
    assert [(x["hash"], x["idx"], x["reach_class"], x["reason"]) for x in g] == [("v", 0, "partial", "none")]
    assert abs(g[0]["reach"] - 1 / 6) < 1e-9 and abs(g[0]["lead_s"] - 202.0) < 1e-9


def test_reach(cfg):
    con = duckdb.connect()
    up = windows.Uptime(con, cfg, S - 3 * 3600 * NS, S + WIN)
    t = {r["hash"]: r for r in windows.process_reach(con, cfg, S, windows.Sessions(con, cfg.root), up).to_pylist()}
    assert sorted(t) == ["v", "w", "x", "y", "z", "z5", "z6"]   # fresh first sights in the window; d is not fresh
    # sessions open from 10 s before to 10 s after first sight: A, B, C, SELF, D, F at T0; E replaces F at T0 + 20 s
    assert t["x"]["n_conn"] == 6 and t["y"]["n_conn"] == 6
    assert (t["x"]["reach_class"], t["x"]["has_conflict"], t["x"]["reason"]) == ("partial", True, "competing version")
    assert t["y"]["has_conflict"] and t["y"]["reach_class"] == "broad"
    assert (t["z"]["reach"], t["z"]["reach_class"], t["z"]["depth"], t["z"]["reason"]) == (0.0, "narrow", 2, "none")
    assert t["v"]["incl_lead_s"] == 2.0 and t["v"]["reach"] == 1.0
    # v was first seen in the previous window (T0 - 200 s), so this row is a re-sighting
    assert t["v"]["resighted"] and not any(t[h]["resighted"] for h in t if h != "v")


def test_low_reach_reason():
    r = windows.low_reach_reason
    assert r("E", True, 20, lead_s=-3) == "already in a block"
    assert r("E", True, 20, lead_s=0.5) == "included within 1 s"
    assert r("N", True, 20) == "nonce gap"
    assert r("E", True, 20) == "competing version"
    assert r("E", False, 16) == "over 16 per sender"
    assert r("E", False, 15) == "none"
    assert r(None, False, None) == "unclassified"


def test_peers_hour(cfg):
    from mc_agg import hourly
    con = duckdb.connect()
    ses = windows.Sessions(con, cfg.root)
    up = windows.Uptime(con, cfg, S - 3 * 3600 * NS, S + WIN)
    windows.write(windows.process_rounds(con, cfg, S, ses, up), windows.out_path(cfg.root, "rounds", S))
    h = S - S % (3600 * NS)
    p = {r["peer"]: r for r in hourly.peers(con, cfg, h, ses).to_pylist()}
    assert sorted(p) == ["A", "B", "D", "E", "F"]   # five clients only, our own node excluded
    # the only class-E round at >= 5 s is z at 30 s (gap filled at T0 + 25 s): A held, B not; D lags 100 blocks;
    # the round's coverage is 1/2, so B's miss is neither transaction-driven (< 50%) nor isolated (>= 90%)
    assert (p["A"]["n_ans"], p["A"]["n_miss"], p["A"]["rtt_ms"]) == (1, 0, 50.0)
    assert (p["B"]["n_ans"], p["B"]["n_miss"], p["B"]["n_miss_tx"], p["B"]["n_miss_iso"]) == (1, 1, 0, 0)
    assert p["D"]["n_ans"] == 0
    # announcements of x (M2 cohort): one per peer; delay from our first sight
    assert {k: (v["n_ann"], v["delay_ms"]) for k, v in p.items()} == {
        "A": (1, 0.0), "B": (1, 400.0), "D": (1, 3000.0), "E": (1, 6000.0), "F": (1, 1000.0)}


def test_uptime_resets_on_gap(cfg, root):
    con = duckdb.connect()
    up = windows.Uptime(con, cfg, S - 3 * 3600 * NS, S + WIN)
    assert up.up_s(T0) > 3500
    assert up.up_s(S + WIN + 3600 * NS) is None          # no heartbeat near this time


def test_class_c(cfg):
    """Class C is E without a competing version (seen at any time in the horizon, or included), with nonce depth
    below 16 and the predecessors in our node's pool, and not in a block within 3 s of our first sight."""
    con = duckdb.connect()
    ses = windows.Sessions(con, cfg.root)
    up = windows.Uptime(con, cfg, S - 3 * 3600 * NS, S + WIN)
    rr = {(r["hash"], r["age_target_s"]): (r["class_t"], r["clean"]) for r in windows.process_rounds(con, cfg, S, ses, up).to_pylist()}
    assert rr[("x", 1.0)] == ("E", False)   # E at 1 s, but y (same sender and nonce) appears at T0 + 20 s
    assert rr[("w", 1.0)] == ("E", True)
    assert rr[("w", 2.0)] == ("U", False)
    assert rr[("z", 30.0)] == ("E", False)  # gap filled, but our node did not hold the predecessors at first sight
    assert rr[("v", 1.0)] == ("E", False)  # in a block 2 s after our first sight
    t = {r["hash"]: r["clean"] for r in windows.process_reach(con, cfg, S, ses, up).to_pylist()}
    assert t == {"x": False, "y": False, "z": False, "z5": True, "z6": False, "w": True, "v": False}
    m = windows.process_m2(con, cfg, S, ses, up).to_pylist()
    assert [(r["hash"], r["clean_sel"]) for r in m] == [("x", False)]
    assert not windows.is_clean("E", False, 0, lead_s=-1.0)  # already in a block when we first saw it
    assert not windows.is_clean("E", False, 0, lead_s=2.0)  # in a block within 3 s of our first sight
    assert not windows.is_clean("E", False, 0, lead_s=3.0)
    assert windows.is_clean("E", False, 0, lead_s=3.5)
    assert not windows.is_clean("E", False, 1)  # a pending predecessor


def test_missing_hour(cfg, monkeypatch):
    """Per class-E question the number of answering peers without the transaction, over all peers and without
    the peers that missed more than 10% of the clean questions of the hour."""
    from mc_agg import hourly
    con = duckdb.connect()
    ses = windows.Sessions(con, cfg.root)
    up = windows.Uptime(con, cfg, S - 3 * 3600 * NS, S + WIN)
    windows.write(windows.process_rounds(con, cfg, S, ses, up), windows.out_path(cfg.root, "rounds", S))
    h = S - S % (3600 * NS)
    # class-E questions: x at 1 s, z at 30 s, w at 1 s (clean), v at 1 s (not clean); in each, A held and B did not
    # (C is another client, D lags, SELF is our node)
    def tally():
        t = defaultdict(int)  # summed over the question ages
        for r in hourly.missing(con, cfg, h, ses).to_pylist():
            t[(r["class"], r["variant"], r["bucket"])] += r["n_tx"]
        return dict(t)
    assert tally() == {("E", "all", "1"): 4, ("E", "without_bad", "1"): 4, ("C", "all", "1"): 1, ("C", "without_bad", "1"): 1}
    # with a lower answer minimum, B (1 of 1 clean question missed) counts as holding almost nothing
    monkeypatch.setattr(hourly, "BAD_MIN_ANSWERS", 1)
    t = tally()
    assert t[("E", "without_bad", "0")] == 4 and t[("C", "all", "1")] == 1
    assert {r["n_bad_peers"] for r in hourly.missing(con, cfg, h, ses).to_pylist()} == {1}


def test_sessions_closed_at_run_end(cfg):
    """A session still open when its run ended has no disconnect row; it must not count as open in a later run."""
    root = cfg.root
    day = dt.datetime.fromtimestamp(S / NS, dt.timezone.utc).strftime("%Y-%m-%d")
    old = [{"run_id": "r0", "event": "connect", "peer": "OLD", "ns": T0 - 7200 * NS, "connect_ns": T0 - 7200 * NS,
            "client_name": "geth", "is_self": False}]
    pq.write_table(pa.Table.from_pylist(old), root / "raw" / "session" / f"date={day}" / "session-old-r0-1.parquet")
    pq.write_table(pa.Table.from_pylist([{"run_id": "r0", "ns": T0 - 7000 * NS, "peers": 1}]),
                   root / "raw" / "heartbeat" / f"date={day}" / "heartbeat-old-r0-1.parquet")
    ses = windows.Sessions(duckdb.connect(), root)
    iv = {p: (c, e) for p, c, e in ses.intervals}
    assert iv["OLD"] == (T0 - 7200 * NS, T0 - 7000 * NS)  # closed at the last heartbeat of run r0
    assert ses.open_over([T0], 10 * NS, 10 * NS)[0] == sum(
        1 for p, c, e in ses.intervals if c <= T0 - 10 * NS and (e is None or e >= T0 + 10 * NS))
    # sessions of the newest run without a disconnect row stay open
    assert any(e is None for p, c, e in ses.intervals if p != "OLD")


def test_dumpster_crosscheck(cfg):
    """Mempool Dumpster cross-check: a transaction both saw (Dumpster 2 s earlier), one only Dumpster saw."""
    from mc_agg import dumpster
    f = cfg.root / "dumpster.parquet"
    ts = lambda ns: dt.datetime.fromtimestamp(ns / NS, dt.timezone.utc).replace(tzinfo=None)
    pq.write_table(pa.Table.from_pylist([
        {"timestamp": ts(T0 - 2 * NS), "hash": "x", "includedAtBlockHeight": None, "includedBlockTimestamp": None},
        {"timestamp": ts(T0 + 5 * NS), "hash": "only", "includedAtBlockHeight": 1000,
         "includedBlockTimestamp": ts(T0 + 20 * NS)}]), f)
    # the observer's fresh first sightings by class (agg/reach): x is conflict-free and in Dumpster, g has a nonce gap
    day = dt.datetime.fromtimestamp(S / NS, dt.timezone.utc).strftime("%Y-%m-%d")
    rd = cfg.root / "agg" / "reach" / f"date={day}"
    rd.mkdir(parents=True)
    row = {"first_seen_ns": T0, "up_s": 3600.0, "resighted": False, "has_conflict": False, "depth": 0, "reason": "none"}
    pq.write_table(pa.Table.from_pylist([dict(row, hash="x", class_sel="E", clean=True),
                                         dict(row, hash="g", class_sel="N", clean=False, reason="class N")]),
                   rd / "reach-test.parquet")
    # a window without classes (our node unreachable): class_sel has type null in this file, which sorts first
    pq.write_table(pa.Table.from_pylist([dict(row, hash="u", class_sel=None, clean=False)]), rd / "reach-a.parquet")
    res = dumpster.crosscheck(duckdb.connect(), cfg, [str(f)], S, S + WIN)
    cls = {c["class"]: c for c in res["classes"]}
    assert (cls["C"]["n"], cls["C"]["in_dumpster"]) == (1, 1) and (cls["N"]["n"], cls["N"]["in_dumpster"]) == (1, 0)
    assert cls["unknown"]["n"] == 1
    assert res["dumpster_side"]["fresh"] == 1 and res["dumpster_side"]["never"] == 1
    assert res["dumpster"]["n"] == 2 and res["dumpster"]["included"] == 1
    assert res["dumpster"]["seen"] == 1 and res["dumpster"]["seen_included"] == 0
    assert res["dumpster"]["dumpster_before_slot"] == 1
    assert res["delay_ms"]["n"] == 1 and abs(res["delay_ms"]["median"] - 2000) < 1e-6
