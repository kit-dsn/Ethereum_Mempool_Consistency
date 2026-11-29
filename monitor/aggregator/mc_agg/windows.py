"""Per-window processing: raw streams of one 5-minute window -> derived tables.

Outputs (one file per window and table, overwritten on reprocessing, so processing is idempotent):
  agg/rounds/date=D/rounds-HHMMSS.parquet    M1: one row per probe round (tx, age), class at probe time
  agg/m2tx/date=D/m2tx-HHMMSS.parquet        M2: one row per M2-sampled tx, receipts on the time grid
  agg/blocks/date=D/blocks-HHMMSS.parquet    M3: one row per canonical block received in the window
  agg/blockgap/date=D/blockgap-HHMMSS.parquet  M3: public block transactions that reached fewer than half of our peers
  agg/reach/date=D/reach-HHMMSS.parquet      every fresh tx: share of connected peers that passed it on
  agg/quality/date=D/quality-HHMMSS.parquet  data quality per minute
"""
from __future__ import annotations

import datetime as dt
import math
from collections import defaultdict
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from . import classify as C
from .config import Config
from .rawio import NS, date_of, read

LEAD_BINS_S = [1, 2, 5, 10, 30, 60, 300, 3600]  # upper edges; last bin is >= 3600 s

# reach: share of the connected peers that announced or sent a transaction to us within 10 s of our
# first sight. The observer never forwards, so every peer that admits and gossips a transaction passes it to us.
REACH_WINDOW_S = 10
REACH_BROAD = 0.5   # at least half of the peers passed it on
REACH_NARROW = 0.1  # fewer than a tenth did
DEPTH_LIMIT = 16    # transactions per sender kept by Geth, reth and Erigon
FAST_INCLUSION_S = 3  # a transaction in a block whose slot began within this time after our first sight is not class C
CLASS_REASON = {"N": "nonce gap", "U": "underpriced", "F": "insufficient funds", "R": "replaced"}


def reach_class(r: float | None) -> str:
    if r is None:
        return "unrated"
    return "broad" if r >= REACH_BROAD else "partial" if r >= REACH_NARROW else "narrow"


def low_reach_reason(class_sel: str | None, conflict: bool, depth: int | None, lead_s: float | None = None) -> str:
    """The reason why a transaction was not passed on (first match), or "none".

    lead_s is the time from our first sight to the slot of the including block. A transaction whose block slot had
    already started when we first saw it reached the public network only with its block (nodes that have the block
    drop it); one included within 1 s had no time to spread. Classes N, U, F, R are not forwarded by some or all
    clients (propagation matrix); a competing version with the same sender and nonce splits the network; Geth, reth
    and Erigon keep 16 transactions per sender.
    """
    if lead_s is not None and lead_s <= 0:
        return "already in a block"
    if lead_s is not None and lead_s < 1:
        return "included within 1 s"
    if class_sel in CLASS_REASON:
        return CLASS_REASON[class_sel]
    if conflict:
        return "competing version"
    if depth is not None and depth >= DEPTH_LIMIT:
        return "over 16 per sender"
    return "none" if class_sel else "unclassified"


def out_path(root: Path, table: str, start_ns: int) -> Path:
    t = dt.datetime.fromtimestamp(start_ns / NS, dt.timezone.utc)
    d = root / "agg" / table / f"date={t:%Y-%m-%d}"
    d.mkdir(parents=True, exist_ok=True)
    return d / f"{table}-{t:%H%M%S}.parquet"


def write(table: pa.Table | None, path: Path) -> None:
    if table is None or table.num_rows == 0:
        if path.exists():
            path.unlink()
        return
    tmp = path.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp, compression="zstd")
    tmp.replace(path)


def _in_list(values) -> str:
    vals = sorted(set(v for v in values if v))
    return "(" + ",".join("'" + v.replace("'", "") + "'" for v in vals) + ")" if vals else "('')"


def run_starts(root: Path) -> dict[str, int]:
    """run_id -> start time (ns) from runs/<run_id>.json."""
    import json
    out = {}
    for p in (root / "runs").glob("*.json"):
        try:
            d = json.loads(p.read_text())
            out[d["run_id"]] = int(d["start_ns"])
        except (ValueError, KeyError, OSError):
            continue
    return out


class Uptime:
    """Continuous observer uptime from heartbeats.

    A run start, a heartbeat gap longer than `gap_s`, or a run-ID change resets the clock. up_s(t) is the
    time since the last reset before t, or None if no heartbeat lies within `gap_s` before t.
    """

    def __init__(self, con, cfg: Config, start_ns: int, end_ns: int, gap_s: int = 30):
        hb = read(con, cfg.root, "heartbeat", start_ns, end_ns, columns="ns, run_id")
        rows = sorted(zip(hb["ns"].to_pylist(), hb["run_id"].to_pylist())) if hb is not None else []
        run_start = run_starts(cfg.root)
        self.ns = np.array([r[0] for r in rows], dtype=np.int64)
        self.reset = np.empty(len(rows), dtype=np.int64)  # reset time in force at each heartbeat
        self.gap = gap_s * NS
        last_reset = None
        for i, (t, run) in enumerate(rows):
            new_run = i == 0 or run != rows[i - 1][1]
            if new_run:
                # exact start from the run record; unknown runs count from the lookback start
                last_reset = run_start.get(run, start_ns)
            elif t - rows[i - 1][0] > self.gap:
                last_reset = t  # heartbeat gap inside a run (writer stall, suspend)
            self.reset[i] = last_reset

    def up_s(self, t: int) -> float | None:
        i = int(np.searchsorted(self.ns, t, side="right")) - 1
        if i < 0 or t - self.ns[i] > self.gap:
            return None
        return (t - int(self.reset[i])) / NS


class Sessions:
    """Session intervals and peer metadata from the whole session stream."""

    def __init__(self, con: duckdb.DuckDBPyConnection, root: Path):
        files = sorted(str(p) for p in (root / "raw" / "session").glob("date=*/*.parquet"))
        self.client: dict[str, str] = {}
        self.is_self: dict[str, bool] = {}
        self.intervals: list[tuple[str, int, int | None]] = []
        self._con = np.zeros(0, dtype=np.int64)
        self._disc = np.zeros(0, dtype=np.int64)
        if not files:
            return
        flist = "[" + ",".join(f"'{f}'" for f in files) + "]"
        rows = con.sql(f"""
            SELECT peer, connect_ns, any_value(client_name) client, bool_or(is_self) self,
                   max(CASE WHEN event='disconnect' THEN ns END) disc_ns, any_value(run_id) run_id
            FROM read_parquet({flist}, union_by_name=true) GROUP BY peer, connect_ns""").fetchall()
        # A session that was open when its run ended (observer stopped or restarted) has no disconnect row. It ended
        # with the run, at the run's last heartbeat; only sessions of the newest run can still be open.
        hb = sorted(str(p) for p in (root / "raw" / "heartbeat").glob("date=*/*.parquet"))
        run_end = dict(con.sql(f"""SELECT run_id, max(ns) FROM read_parquet([{",".join(f"'{f}'" for f in hb)}])
                                   GROUP BY 1""").fetchall()) if hb else {}
        newest = max(run_end) if run_end else None  # run ids start with the start time
        for peer, con_ns, client, is_self, disc, run in rows:
            if disc is None and run in run_end and run != newest:
                disc = run_end[run]
            self.client[peer] = client
            self.is_self[peer] = bool(is_self)
            self.intervals.append((peer, int(con_ns), int(disc) if disc is not None else None))
        self._con = np.array([c for _, c, _ in self.intervals], dtype=np.int64)
        self._disc = np.array([d if d is not None else np.iinfo(np.int64).max for _, _, d in self.intervals],
                              dtype=np.int64)

    def open_over(self, t, before_ns: int, after_ns: int) -> np.ndarray:
        """For each time in t: number of sessions (any client, our own node included) open from t - before_ns to
        t + after_ns. This is the denominator of reach: the peers that could have passed a transaction to us."""
        t = np.asarray(t, dtype=np.int64)
        out = np.zeros(len(t), dtype=np.int64)
        for i in range(0, len(t), 2000):
            c = t[i:i + 2000, None]
            out[i:i + 2000] = ((self._con[None, :] <= c - before_ns) & (self._disc[None, :] >= c + after_ns)).sum(axis=1)
        return out


# ------------------------------------------------------------------------------------------------
# M1

def _canonical_blocks(blocks: pa.Table | None) -> dict[int, tuple[str, int, int]]:
    """number -> (hash, timestamp_ns, recv_ns), keeping the last received block per number."""
    out: dict[int, tuple[str, int, int]] = {}
    if blocks is None:
        return out
    for num, h, ts, recv in zip(blocks["number"].to_pylist(), blocks["hash"].to_pylist(),
                                blocks["timestamp"].to_pylist(), blocks["recv_ns"].to_pylist()):
        if num not in out or recv >= out[num][2]:
            out[num] = (h, int(ts) * NS, int(recv))
    return out


def _tx_from_row(r: dict) -> C.Tx | None:
    if r.get("from") is None or r.get("nonce") is None:
        return None
    blob_cost = 0
    return C.Tx(hash=r["hash"], sender=r["from"], nonce=int(r["nonce"]), type=int(r["type"]),
                fee_cap=int(r["fee_cap"]), tip_cap=int(r["tip_cap"]), gas=int(r["gas_limit"]),
                value=int(r["value"] or 0), first_seen_ns=int(r["first_seen_ns"]), blob_cost=blob_cost,
                acct_nonce=None if r.get("acct_nonce") is None else int(r["acct_nonce"]),
                pool_nonce=None if r.get("pool_nonce") is None else int(r["pool_nonce"]),
                balance=None if r.get("acct_balance") is None else int(r["acct_balance"]))


PROBE_HASHES_PER_PART = 400


def _round_counts(con, cfg: Config, s: int, rounds: list[dict], sessions: Sessions) -> list[dict]:
    """Per round (same order) the answers of the peers, counted. The answers are read for PROBE_HASHES_PER_PART hashes at
    a time: in the window of 2026-11-24 03:20 UTC a burst of 6244 sampled transactions gave 19.9 million answers, and
    all of them in memory at once exceeded the address space limit of run_capped.sh."""
    root, W = cfg.root, cfg.window_ns
    clients = cfg.clients
    max_lag = int(cfg.agg["max_peer_lag_blocks"])
    by_hash = defaultdict(list)
    for i, r in enumerate(rounds):
        by_hash[r["hash"]].append(i)
    res_of = [None] * len(rounds)
    hashes = sorted(by_hash)
    for j in range(0, len(hashes), PROBE_HASHES_PER_PART):
        part = hashes[j:j + PROBE_HASHES_PER_PART]
        probes = read(con, root, "probe", s - 5 * NS, s + W + 15 * NS, where=f"hash IN {_in_list(set(part))}",
                      columns="hash, age_idx, peer, result, peer_head, sent_ns")
        ans = defaultdict(list)
        if probes is not None:
            for b in probes.to_batches(max_chunksize=200_000):
                for h, a, peer, res, head, ps in zip(*(b.column(c).to_pylist() for c in
                                                       ("hash", "age_idx", "peer", "result", "peer_head", "sent_ns"))):
                    ans[(h, a)].append((peer, res, head, ps))
        del probes
        for h in part:
            for i in by_hash[h]:
                r = rounds[i]
                t = r["sent_ns"]
                counts = {f"n_ans_{c}": 0 for c in clients} | {f"n_held_{c}": 0 for c in clients}
                n_ans = n_held = n_unknown = n_lag = n_other = n_head_unknown = 0
                self_res = "none"
                for peer, res, head, ps in ans.get((h, r["age_idx"]), []):
                    if abs(ps - t) > 10 * NS:  # requests of this round are sent within milliseconds of it
                        continue
                    if sessions.is_self.get(peer):
                        self_res = res
                        continue
                    client = sessions.client.get(peer, "other")
                    if client not in clients:
                        n_other += 1
                        continue
                    if head and r["head_block"] > head + max_lag:
                        n_lag += 1
                        continue
                    if res not in ("held", "not_held"):
                        n_unknown += 1
                        continue
                    if not head:
                        n_head_unknown += 1
                    n_ans += 1
                    counts[f"n_ans_{client}"] += 1
                    if res == "held":
                        n_held += 1
                        counts[f"n_held_{client}"] += 1
                res_of[i] = (counts, n_ans, n_held, n_unknown, n_lag, n_other, n_head_unknown, self_res)
    return res_of


def process_rounds(con, cfg: Config, s: int, sessions: Sessions, up: "Uptime") -> pa.Table | None:
    root, W = cfg.root, cfg.window_ns
    rounds = read(con, root, "probe_round", s, s + W)
    if rounds is None or rounds.num_rows == 0:
        return None
    hashes = set(rounds["hash"].to_pylist())
    hl = _in_list(hashes)
    txrows = read(con, root, "tx", s - 400 * NS, s + W, where=f"hash IN {hl}")
    # a hash can have more than one tx row if it was seen again after the observer forgot it;
    # each round belongs to the latest first sight at or before it
    txrows_by_hash = defaultdict(list)
    for r in (txrows.to_pylist() if txrows is not None else []):
        txrows_by_hash[r["hash"]].append(r)
    for v in txrows_by_hash.values():
        v.sort(key=lambda r: r["first_seen_ns"])

    def tx_row_for(h: str, t: int) -> dict | None:
        best = None
        for r in txrows_by_hash.get(h, []):
            if r["first_seen_ns"] <= t:
                best = r
        return best

    txmap = {h: v[-1] for h, v in txrows_by_hash.items()}
    senders = {r["from"] for r in txmap.values() if r.get("from")}
    sl = _in_list(senders)
    stx = read(con, root, "tx", s - 1200 * NS, s + W + 60 * NS, where=f'"from" IN {sl}')
    blocks = read(con, root, "block", s - 1200 * NS, s + W + 60 * NS)
    canon = _canonical_blocks(blocks)
    incl_rows = []
    if canon:
        lo, hi = min(canon), max(canon)
        bt = read(con, root, "block_tx", s - 1200 * NS, s + W + 60 * NS,
                  where=f'block_number BETWEEN {lo} AND {hi} AND ("from" IN {sl} OR hash IN {hl})',
                  columns='block_number, block_hash, hash, "from", nonce')
        if bt is not None:
            for r in bt.to_pylist():
                c = canon.get(r["block_number"])
                if c and c[0] == r["block_hash"]:
                    incl_rows.append((r["from"], c[1], int(r["nonce"]), r["hash"]))

    versions, vslot = _versions(con, root, senders, s - 3600 * NS, s + W + 600 * NS)
    by_sender: dict[str, C.Sender] = defaultdict(C.Sender)
    for r in (stx.to_pylist() if stx is not None else []):
        t = _tx_from_row(r)
        if t:
            by_sender[t.sender].txs.append(t)
    for frm, ts, nonce, h in incl_rows:
        by_sender[frm].inclusions.append((ts, nonce, h))

    round_rows = rounds.to_pylist()
    counted = _round_counts(con, cfg, s, round_rows, sessions)

    # age_idx in the raw rows is the position in the age list of the observer run that wrote them; derived tables use
    # the position of the nominal age in the current list (ages 3 and 4 s were added between runs)
    age_pos = {round(float(x), 3): i for i, x in enumerate(cfg.ages)}
    out = defaultdict(list)
    for r, (counts, n_ans, n_held, n_unknown, n_lag, n_other, n_head_unknown, self_res) in zip(round_rows, counted):
        h, t = r["hash"], r["sent_ns"]
        k = age_pos.get(round(float(r["age_target_s"]), 3))
        if k is None:
            continue  # an age that is no longer configured
        row = tx_row_for(h, t)
        x = _tx_from_row(row) if row else None
        if x is None:
            cls = C.UNKNOWN
        else:
            cls = C.classify_at(x, by_sender[x.sender], t, int(r["next_base_fee"]))
        out["hash"].append(h)
        out["age_idx"].append(k)
        out["age_target_s"].append(float(r["age_target_s"]))
        out["sent_ns"].append(t)
        out["first_seen_ns"].append(x.first_seen_ns if x else None)
        out["up_s"].append(up.up_s(x.first_seen_ns) if x else None)
        out["class_t"].append(cls)
        if x is not None and cls == C.E:
            competing = bool(versions.get((x.sender, x.nonce), set()) - {x.hash})
            depth = None if x.acct_nonce is None else x.nonce - x.acct_nonce
            lead = (vslot[x.hash] - x.first_seen_ns) / NS if x.hash in vslot else None
            out["clean"].append(is_clean(C.E, competing, depth, lead))
        else:
            out["clean"].append(False)
        out["class_sel"].append(row.get("class_at_select") if row else None)
        out["stratum"].append(row.get("stratum") if row else None)
        out["tx_type"].append(x.type if x else None)
        out["tip_cap"].append(float(x.tip_cap) if x else None)  # float: saturated uint64 exceeds int64
        out["fee_cap"].append(float(x.fee_cap) if x else None)
        out["next_base_fee"].append(int(r["next_base_fee"]))
        out["head_block"].append(int(r["head_block"]))
        out["reth_subpool"].append(r["reth_subpool"])
        out["n_ans"].append(n_ans)
        out["n_held"].append(n_held)
        out["cov"].append(n_held / n_ans if n_ans else None)
        out["n_unknown"].append(n_unknown)
        out["n_excl_lag"].append(n_lag)
        out["n_excl_other"].append(n_other)
        out["n_head_unknown"].append(n_head_unknown)
        out["self_result"].append(self_res)
        for k, v in counts.items():
            out[k].append(v)
    return pa.table(out)


# ------------------------------------------------------------------------------------------------
# M2

def process_m2(con, cfg: Config, s: int, sessions: Sessions, up: "Uptime") -> pa.Table | None:
    root, W = cfg.root, cfg.window_ns
    # M2 cohort: the hash subsample minus M1-sampled txs, so no transaction in it was ever probed
    # (Geth and reth stop announcing a probed hash to us), restricted like M1 to fresh first
    # sights: a session's first messages repeat the remote pool and do not date a transaction
    txs = read(con, root, "tx", s, s + W, where="m2_sampled AND NOT m1_sampled AND fresh",
               columns='hash, first_seen_ns, class_at_select, type, "from", nonce, acct_nonce, pool_nonce')
    if txs is None or txs.num_rows == 0:
        return None
    grid = [float(g) for g in cfg.agg["m2_grid_s"]]
    warm = int(cfg.raw["m2"]["session_warmup_s"]) * NS
    clients = cfg.clients
    hl = _in_list(txs["hash"].to_pylist())
    ann = read(con, root, "ann", s, s + W + int((grid[-1] + 1) * NS), where=f"hash IN {hl} AND before_probe",
               columns="hash, peer, t_ns")
    rec = defaultdict(list)
    if ann is not None:
        for h, p, t in zip(ann["hash"].to_pylist(), ann["peer"].to_pylist(), ann["t_ns"].to_pylist()):
            rec[h].append((p, t))

    # peers lagging our head by more than max_peer_lag_blocks are not eligible, as in M1: a syncing node
    # announces nothing. Lag is known from probe answers (peer head) and probe rounds (our head) of the window;
    # a peer without probe answers in the window has an unknown head and stays eligible, as in M1.
    lagging = set()
    pr = read(con, root, "probe", s, s + W, columns="hash, age_idx, peer, peer_head, sent_ns")
    rr = read(con, root, "probe_round", s - 10 * NS, s + W, columns="hash, age_idx, sent_ns AS round_ns, head_block")
    if pr is not None and rr is not None:
        con.register("m2_probe", pr)
        con.register("m2_round", rr)
        lagging = {p for (p,) in con.sql(f"""SELECT DISTINCT peer FROM m2_probe JOIN m2_round USING (hash, age_idx)
                   WHERE abs(sent_ns - round_ns) < {10 * NS} AND peer_head > 0
                     AND head_block > peer_head + {int(cfg.agg["max_peer_lag_blocks"])}""").fetchall()}
        con.unregister("m2_probe")
        con.unregister("m2_round")

    # gossip-active peers of the window: announced or sent any sampled transaction outside a session's warm-up.
    # A silent node (never announces: Geth before initial sync, reth with gossip disabled) cannot show propagation.
    act = read(con, root, "ann", s, s + W, where=f"ms_since_session >= {warm // 1_000_000}", columns="DISTINCT peer")
    active = set(act["peer"].to_pylist()) if act is not None else set()

    iv = [(p, c0, c1) for p, c0, c1 in sessions.intervals
          if not sessions.is_self.get(p) and sessions.client.get(p) in clients and p not in lagging]
    peers = np.array([p for p, _, _ in iv], dtype=object)
    con_ns = np.array([c0 for _, c0, _ in iv], dtype=np.int64)
    disc_ns = np.array([c1 if c1 is not None else np.iinfo(np.int64).max for _, _, c1 in iv], dtype=np.int64)
    pclient = np.array([sessions.client[p] for p, _, _ in iv], dtype=object)

    versions, vslot = _versions(con, root, {f for f in txs["from"].to_pylist() if f}, s - 3600 * NS, s + W + 600 * NS)
    out = defaultdict(list)
    for h, fs, cls, ty, frm, nonce, acct in zip(
            txs["hash"].to_pylist(), txs["first_seen_ns"].to_pylist(), txs["class_at_select"].to_pylist(),
            txs["type"].to_pylist(), txs["from"].to_pylist(), txs["nonce"].to_pylist(), txs["acct_nonce"].to_pylist()):
        # eligible: connected since >= warm-up before first sight and until >= 30 s after it
        elig = (con_ns <= fs - warm) & (disc_ns >= fs + int(grid[-1] * NS))
        ep = dict(zip(peers[elig], pclient[elig]))
        out["hash"].append(h)
        out["first_seen_ns"].append(fs)
        out["up_s"].append(up.up_s(fs))
        out["class_sel"].append(cls)
        competing = frm is not None and nonce is not None and bool(versions.get((frm, int(nonce)), set()) - {h})
        depth = None if acct is None or nonce is None else int(nonce) - int(acct)
        lead = (vslot[h] - fs) / NS if h in vslot else None
        out["clean_sel"].append(is_clean(cls, competing, depth, lead))
        out["tx_type"].append(ty)
        out["n_elig"].append(len(ep))
        for c in clients:
            out[f"n_elig_{c}"].append(sum(1 for v in ep.values() if v == c))
        delays = {}
        for p, t in rec.get(h, []):
            if p in ep and (p not in delays or t - fs < delays[p]):
                delays[p] = t - fs
        for g in grid:
            key = f"{g:g}".replace(".", "p")
            cnt = defaultdict(int)
            for p, d in delays.items():
                if d <= g * NS:
                    cnt[ep[p]] += 1
            out[f"n_rcv_{key}"].append(sum(cnt.values()))
            for c in clients:
                out[f"n_rcv_{key}_{c}"].append(cnt[c])
        # propagation time: first time by which a share q of the eligible, gossip-active peers had announced or sent
        # x to us (ms after first sight, None if not within the last grid time). Erigon peers are left out: Erigon
        # announces a transaction to only 6 random peers, so its silence says nothing about speed.
        sp = [p for p, cl in ep.items() if cl != "erigon" and p in active]
        dl = sorted(delays[p] for p in sp if p in delays and delays[p] <= grid[-1] * NS)
        out["n_spread"].append(len(sp))
        for q, col in ((0.5, "t50_ms"), (0.9, "t90_ms"), (0.99, "t99_ms")):
            k = math.ceil(q * len(sp))
            out[col].append(dl[k - 1] / 1e6 if sp and k <= len(dl) else None)
    return pa.table(out)


# ------------------------------------------------------------------------------------------------
# reach of every fresh transaction

def _versions(con, root: Path, senders, start_ns: int, end_ns: int) -> tuple[dict, dict]:
    """All transactions of the given senders that we saw or that a canonical block included between start_ns and
    end_ns: (sender, nonce) -> set of hashes, and hash -> slot time of the including block. Two hashes for one
    (sender, nonce) are competing versions, also if one of them never reached us and was only included."""
    versions: dict[tuple[str, int], set[str]] = defaultdict(set)
    slot: dict[str, int] = {}
    if not senders:
        return versions, slot
    sl = _in_list(senders)
    t = read(con, root, "tx", start_ns, end_ns, where=f'"from" IN {sl}', columns='hash, "from", nonce')
    for h, f, n in (zip(t["hash"].to_pylist(), t["from"].to_pylist(), t["nonce"].to_pylist()) if t is not None else []):
        if f is not None and n is not None:
            versions[(f, int(n))].add(h)
    canon = _canonical_blocks(read(con, root, "block", start_ns, end_ns))
    if canon:
        bt = read(con, root, "block_tx", start_ns, end_ns,
                  where=f'block_number BETWEEN {min(canon)} AND {max(canon)} AND "from" IN {sl}',
                  columns='block_number, block_hash, hash, "from", nonce')
        for num, bh, h, f, n in (zip(bt["block_number"].to_pylist(), bt["block_hash"].to_pylist(), bt["hash"].to_pylist(),
                                     bt["from"].to_pylist(), bt["nonce"].to_pylist()) if bt is not None else []):
            c = canon.get(num)
            if c and c[0] == bh and f is not None and n is not None:
                versions[(f, int(n))].add(h)
                slot[h] = min(c[1], slot.get(h, c[1]))
    return versions, slot


def is_clean(class_sel: str | None, competing: bool, depth: int | None, lead_s: float | None = None) -> bool:
    """Class C: executable (class E) with no competing version (seen or included), includable without
    any earlier transaction (the sender's next nonce, depth 0), and not in a block whose slot began before or within
    FAST_INCLUSION_S after our first sight (lead_s: time from our first sight to that slot; None if not included)."""
    if class_sel != "E" or competing or depth != 0:
        return False
    return lead_s is None or lead_s > FAST_INCLUSION_S


def process_reach(con, cfg: Config, s: int, sessions: Sessions, up: "Uptime") -> pa.Table | None:
    """One row per fresh transaction first seen in the window: how many connected peers passed it on to us within
    10 s, and the client rule that explains a low value. Competing versions are looked for from one hour before the
    window until 10 minutes after it (the window is processed at least 15 minutes after its end)."""
    root, W = cfg.root, cfg.window_ns
    txs = read(con, root, "tx", s, s + W, where="fresh",
               columns='hash, first_seen_ns, type, "from", nonce, acct_nonce, pool_nonce, class_at_select, m1_sampled, '
                       'n_peers_10s, n_peers_30s, n_full_30s')
    if txs is None or txs.num_rows == 0:
        return None
    rows = txs.to_pylist()
    # a hash seen in the 24 hours before is a re-sighting (the observer forgets hashes after 3 hours), mostly a
    # long-pending transaction announced again by a few peers; its count says nothing about how it spread
    prev = read(con, root, "tx", s - 86400 * NS, s, where=f"hash IN {_in_list(r['hash'] for r in rows)}", columns="DISTINCT hash")
    earlier = set(prev["hash"].to_pylist()) if prev is not None else set()
    warm = int(cfg.raw["m2"]["session_warmup_s"]) * NS
    n_conn = sessions.open_over([r["first_seen_ns"] for r in rows], warm, REACH_WINDOW_S * NS)
    # competing versions and inclusions from one hour before the window until 10 minutes after it
    versions, incl = _versions(con, root, {r["from"] for r in rows if r["from"]}, s - 3600 * NS, s + W + 600 * NS)
    out = defaultdict(list)
    for r, nc in zip(rows, n_conn.tolist()):
        depth = None if r["acct_nonce"] is None or r["nonce"] is None else int(r["nonce"]) - int(r["acct_nonce"])
        conflict = r["from"] is not None and r["nonce"] is not None and bool(versions.get((r["from"], int(r["nonce"])), set()) - {r["hash"]})
        backed = r["pool_nonce"] is not None and r["nonce"] is not None and int(r["pool_nonce"]) >= int(r["nonce"])
        reach = min(1.0, r["n_peers_10s"] / nc) if nc and r["n_peers_10s"] is not None else None
        slot = incl.get(r["hash"])
        lead = None if slot is None else (slot - r["first_seen_ns"]) / NS
        out["hash"].append(r["hash"])
        out["first_seen_ns"].append(r["first_seen_ns"])
        out["up_s"].append(up.up_s(r["first_seen_ns"]))
        out["tx_type"].append(r["type"])
        out["class_sel"].append(r["class_at_select"] or None)
        out["sender"].append(r["from"])
        out["depth"].append(depth)
        out["has_conflict"].append(conflict)
        out["m1_sampled"].append(bool(r["m1_sampled"]))
        out["resighted"].append(r["hash"] in earlier)
        out["n_peers_10s"].append(r["n_peers_10s"])
        out["n_peers_30s"].append(r["n_peers_30s"])
        out["n_conn"].append(nc)
        out["reach"].append(reach)
        out["reach_class"].append(reach_class(reach))
        out["incl_lead_s"].append(lead)
        out["backed"].append(backed)
        out["clean"].append(is_clean(r["class_at_select"] or None, conflict, depth, lead))
        out["reason"].append(low_reach_reason(r["class_at_select"] or None, conflict, depth, lead))
    return pa.table(out)


def _agg_rows(con, root: Path, table: str, start_ns: int, end_ns: int, where: str, columns: str = "*"):
    """Rows of a derived per-window table from the date partitions overlapping [start_ns, end_ns)."""
    fs = []
    d0 = dt.datetime.fromtimestamp(start_ns / NS, dt.timezone.utc).date()
    d1 = dt.datetime.fromtimestamp(end_ns / NS, dt.timezone.utc).date()
    while d0 <= d1:
        part = root / "agg" / table / f"date={d0.isoformat()}"
        if part.is_dir():
            fs += sorted(str(p) for p in part.glob("*.parquet"))
        d0 += dt.timedelta(days=1)
    if not fs:
        return None
    flist = "[" + ",".join(f"'{f}'" for f in fs) + "]"
    return con.sql(f"SELECT {columns} FROM read_parquet({flist}, union_by_name=true) WHERE {where}").fetch_arrow_table()


# ------------------------------------------------------------------------------------------------
# M3

def process_blocks(con, cfg: Config, s: int, up: "Uptime", sessions: Sessions,
                   lookback_s: int = 86400) -> tuple[pa.Table | None, pa.Table | None]:
    """Per block: private share and lead times (M3), and how widely its public transactions had spread, for
    all public transactions (n_pub_*) and for those executable at selection (n_exec_*). Second table: the public
    transactions of these blocks that fewer than half of our peers had passed on."""
    root, W = cfg.root, cfg.window_ns
    blocks = read(con, root, "block", s, s + W)
    canon = _canonical_blocks(blocks)
    if not canon:
        return None, None
    lo, hi = min(canon), max(canon)
    bt = read(con, root, "block_tx", s, s + W, where=f"block_number BETWEEN {lo} AND {hi}",
              columns="block_number, block_hash, idx, hash, type")
    if bt is None:
        return None, None
    btx = [r for r in bt.to_pylist() if canon.get(r["block_number"], ("",))[0] == r["block_hash"]]
    hl = _in_list(r["hash"] for r in btx)
    first = read(con, root, "tx", s - lookback_s * NS, s + W, where=f"hash IN {hl}",
                 columns='hash, first_seen_ns, fresh, m1_sampled, n_peers_10s, class_at_select, "from", nonce, acct_nonce, pool_nonce')
    fmap, frow = {}, {}
    if first is not None:
        for r in first.to_pylist():
            h, f = r["hash"], r["first_seen_ns"]
            if h not in fmap or f < fmap[h]:
                fmap[h], frow[h] = f, r  # earliest sighting: lead time and spread after it
    # reach of each public block transaction at its earliest sighting; transactions we probed (M1) are rated by the
    # coverage of their last probe round within the reach window (the 10 s round is sent 10 to 11 s after first sight)
    # and before the slot instead, because probing stops Geth and reth from announcing them
    warm = int(cfg.raw["m2"]["session_warmup_s"]) * NS
    pub = [h for h, r in frow.items() if r["fresh"]]
    nconn = dict(zip(pub, sessions.open_over([fmap[h] for h in pub], warm, REACH_WINDOW_S * NS).tolist()))
    probed = [h for h in pub if frow[h]["m1_sampled"]]
    m1cov = defaultdict(list)
    if probed:
        rr = _agg_rows(con, root, "rounds", min(fmap[h] for h in probed), s + W,
                       f"hash IN {_in_list(probed)} AND n_ans > 0", columns="hash, sent_ns, cov")
        if rr is not None:
            for h, t, c in zip(rr["hash"].to_pylist(), rr["sent_ns"].to_pylist(), rr["cov"].to_pylist()):
                m1cov[h].append((t, c))

    def reach_of(h: str, slot_ns: int) -> float | None:
        r = frow.get(h)
        if r is None or not r["fresh"]:
            return None
        if r["m1_sampled"]:
            limit = min(slot_ns, fmap[h] + (REACH_WINDOW_S + 1) * NS)
            before = sorted(x for x in m1cov.get(h, []) if x[0] < limit)
            return before[-1][1] if before else None
        nc = nconn.get(h)
        return min(1.0, r["n_peers_10s"] / nc) if nc and r["n_peers_10s"] is not None else None

    senders = {frow[h]["from"] for h in pub if frow[h]["from"]}
    # competing versions of all public block transactions, for class C
    bversions, _ = _versions(con, root, senders, min((fmap[h] for h in pub), default=s) - 3600 * NS, s + W + 60 * NS)

    def clean_of(h: str, lead_s: float) -> bool:
        x = frow[h]
        if x["from"] is None or x["nonce"] is None:
            return False
        depth = None if x["acct_nonce"] is None else int(x["nonce"]) - int(x["acct_nonce"])
        competing = bool(bversions.get((x["from"], int(x["nonce"])), set()) - {h})
        return is_clean(x["class_at_select"] or None, competing, depth, lead_s)

    gap_rows = defaultdict(list)
    per = defaultdict(list)
    for r in btx:
        per[r["block_number"]].append(r)
    out = defaultdict(list)
    for num in sorted(per):
        h, ts_ns, recv = canon[num]
        leads = []
        n_blob = 0
        rc = defaultdict(int)
        rce = defaultdict(int)  # the same for transactions that were executable (class E) at selection
        rcc = defaultdict(int)  # and for the clean ones among them (class C)
        low = []
        for r in per[num]:
            n_blob += int(r["type"] == 3)
            f = fmap.get(r["hash"])
            if f is not None and f < ts_ns:
                leads.append((ts_ns - f) / NS)
                reach = reach_of(r["hash"], ts_ns)
                rc[reach_class(reach)] += 1
                if frow.get(r["hash"], {}).get("class_at_select") == "E":
                    rce[reach_class(reach)] += 1
                    if r["hash"] in frow and frow[r["hash"]]["fresh"] and clean_of(r["hash"], (ts_ns - f) / NS):
                        rcc[reach_class(reach)] += 1
                if reach is not None and reach < REACH_BROAD:
                    low.append((r, reach, (ts_ns - f) / NS))
        if low:
            versions, _ = _versions(con, root, senders & {frow[r["hash"]]["from"] for r, _, _ in low},
                                    min(fmap[r["hash"]] for r, _, _ in low) - 3600 * NS, ts_ns + 60 * NS)
            for r, reach, lead in low:
                x = frow[r["hash"]]
                depth = None if x["acct_nonce"] is None or x["nonce"] is None else int(x["nonce"]) - int(x["acct_nonce"])
                conflict = x["from"] is not None and x["nonce"] is not None and bool(versions.get((x["from"], int(x["nonce"])), set()) - {r["hash"]})
                gap_rows["number"].append(num)
                gap_rows["slot_ns"].append(ts_ns)
                gap_rows["up_s"].append(up.up_s(ts_ns))
                gap_rows["hash"].append(r["hash"])
                gap_rows["idx"].append(r.get("idx"))
                gap_rows["tx_type"].append(r["type"])
                gap_rows["sender"].append(x["from"])
                gap_rows["nonce"].append(None if x["nonce"] is None else int(x["nonce"]))
                gap_rows["depth"].append(depth)
                gap_rows["class_sel"].append(x["class_at_select"] or None)
                gap_rows["has_conflict"].append(conflict)
                gap_rows["probed"].append(bool(x["m1_sampled"]))
                gap_rows["clean"].append(clean_of(r["hash"], lead))
                gap_rows["reach"].append(reach)
                gap_rows["reach_class"].append(reach_class(reach))
                gap_rows["lead_s"].append(lead)
                gap_rows["reason"].append(low_reach_reason(x["class_at_select"] or None, conflict, depth, lead))
        n = len(per[num])
        out["number"].append(num)
        out["hash"].append(h)
        out["slot_ns"].append(ts_ns)
        out["up_s"].append(up.up_s(ts_ns))
        out["recv_ns"].append(recv)
        out["n_txs"].append(n)
        out["n_blob"].append(n_blob)
        out["n_seen_before"].append(len(leads))
        out["private_share"].append(1 - len(leads) / n if n else None)
        out["lead_p50_s"].append(float(np.median(leads)) if leads else None)
        for k in ("broad", "partial", "narrow", "unrated"):
            out[f"n_pub_{k}"].append(rc[k])
            out[f"n_exec_{k}"].append(rce[k])
            out[f"n_clean_{k}"].append(rcc[k])
        hist = np.histogram(leads, bins=[0] + LEAD_BINS_S + [float("inf")])[0] if leads else np.zeros(len(LEAD_BINS_S) + 1)
        for i, v in enumerate(hist):
            out[f"lead_bin_{i}"].append(int(v))
    out["lookback_s"] = [lookback_s] * len(out["number"])
    return pa.table(out), (pa.table(gap_rows) if gap_rows else None)


# ------------------------------------------------------------------------------------------------
# data quality

def process_quality(con, cfg: Config, s: int) -> pa.Table | None:
    hb = read(con, cfg.root, "heartbeat", s, s + cfg.window_ns)
    if hb is None or hb.num_rows == 0:
        return None
    con.register("hb", hb)
    t = con.sql("""
        SELECT (ns // 60000000000) * 60000000000 AS minute_ns,
               avg(peers) peers, avg(peers_geth) peers_geth, avg(peers_reth) peers_reth,
               avg(peers_nethermind) peers_nethermind, avg(peers_besu) peers_besu,
               avg(peers_erigon) peers_erigon, avg(peers_other) peers_other,
               bool_and(self_connected) self_connected, max(head_age_ms) head_age_ms_max,
               sum(tx_new) tx_new, sum(tx_body) tx_body, sum(tx_classified) tx_classified,
               sum(tx_fresh) tx_fresh, sum(sampled) sampled, sum(header_reqs) header_reqs, sum(headers_served) headers_served,
               sum(probe_rounds) probe_rounds, sum(probe_reqs) probe_reqs, sum(probe_held) probe_held,
               sum(probe_not_held) probe_not_held, sum(probe_truncated) probe_truncated,
               sum(probe_no_reply) probe_no_reply, sum(probe_disconnected) probe_disconnected,
               sum(fetch_reqs) fetch_reqs, sum(sessions_opened) sessions_opened,
               sum(sessions_closed) sessions_closed, sum(handshake_fail) handshake_fail,
               sum(forkid_reject) forkid_reject, max(dropped_rows) dropped_rows, max(event_drops) event_drops,
               min(sample_scale) sample_scale_min, max(max_queue_fill) queue_fill_max,
               max(bytes_written) bytes_written, max(abs(clock_drift_ns)) clock_drift_abs_ns,
               max(abs(kern_offset_ns)) kern_offset_abs_ns, max(kern_esterr_us) kern_esterr_us,
               bool_or(kern_unsynced) kern_unsynced, any_value(ntp_offset_ns) ntp_offset_ns,
               min(disk_free_bytes) disk_free_bytes, bool_or(disk_warn) disk_warn, count(*) n_heartbeats,
               any_value(run_id) run_id
        FROM hb GROUP BY 1 ORDER BY 1""").fetch_arrow_table()
    con.unregister("hb")
    return t


def process_window(con, cfg: Config, s: int, sessions: Sessions) -> dict:
    root = cfg.root
    stats = {}
    # uptime must reach back over the longest lookback of first sight (rounds: 300 s age + window)
    up = Uptime(con, cfg, s - 6 * 3600 * NS, s + cfg.window_ns + 60 * NS)
    for name, fn in (("rounds", lambda: process_rounds(con, cfg, s, sessions, up)),
                     ("m2tx", lambda: process_m2(con, cfg, s, sessions, up)),
                     ("reach", lambda: process_reach(con, cfg, s, sessions, up)),
                     ("quality", lambda: process_quality(con, cfg, s))):
        t = fn()
        write(t, out_path(root, name, s))
        stats[name] = 0 if t is None else t.num_rows
    # blocks after rounds: probed block transactions are rated by their probe rounds
    blk, gap = process_blocks(con, cfg, s, up, sessions)
    for name, t in (("blocks", blk), ("blockgap", gap)):
        write(t, out_path(root, name, s))
        stats[name] = 0 if t is None else t.num_rows
    return stats
