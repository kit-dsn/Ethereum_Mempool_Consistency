#!/usr/bin/env python3
"""Classes with the whole history of each sender (transaction classes, Section III-A of the paper).

A predecessor that our monitor knows counts as known however long ago it arrived. The aggregator looks back only 20
minutes for a sender's transactions and the observer keeps them for 10 minutes, so a predecessor seen earlier counted as
unknown there: the transaction became class N although every predecessor was known (or class E although a predecessor
is underpriced). Until 2026-11-25 the observer and the aggregator also counted transactions with a tip cap of zero as
class U, so these are classified here as well (column zt: tip cap of zero, pred: with a predecessor). The script writes

  - the class at every query (M1) to <root>/paper/class_rounds.parquet (or $MC_PAPER_DATA),
  - the class at every fresh first sight (M2) to <root>/paper/class_first.parquet,

which analysis.py uses in place of class_t and, where the observer saw class N, of class_sel. Both files hold
transaction hashes and are not part of the repository. Run before class_f_check.py and analysis.py.

    python analysis/class_check.py --from 2026-10-25T00:00:00 --to 2026-11-24T00:00:00
"""
from __future__ import annotations

import argparse
import bisect
import os
from collections import defaultdict

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from analysis import NS, _raw, _ts, load, paper_dir

BUMP_PCT = 10  # replacement rule of the clients, as in mc_agg/classify.py
HISTORY_DAYS = 14


def bumped(new, old):
    return new * 100 >= old * (100 + BUMP_PCT)


def next_base_fee(base, used, limit):
    """Base fee of the following block (EIP-1559)."""
    target = limit // 2
    if used == target or target == 0:
        return base
    if used > target:
        return base + max(base * (used - target) // target // 8, 1)
    return base - base * (target - used) // target // 8


class Sender:
    """All transactions and inclusions of one sender."""

    def __init__(self):
        self.by_nonce = defaultdict(list)  # nonce -> (first seen, hash, fee cap, tip cap, maximum cost)
        self.slot = {}  # hash -> slot time of the including block
        self.times, self.next_nonce = [], []  # inclusions by time, highest included nonce + 1 up to then

    def finish(self, inclusions):
        top = -1
        for ts, nonce, h in sorted(inclusions):
            self.slot[h] = ts
            top = max(top, nonce + 1)
            self.times.append(ts)
            self.next_nonce.append(top)

    def account_nonce(self, nonce_at_first_sight, t):
        i = bisect.bisect_right(self.times, t)
        return max(nonce_at_first_sight, self.next_nonce[i - 1]) if i else nonce_at_first_sight

    def known(self, nonce, t):
        return [y for y in self.by_nonce.get(nonce, ()) if y[0] <= t and not self.slot.get(y[1], t + 1) <= t]


def classify(h, nonce, typ, fee_cap, tip_cap, own_cost, acct0, pool, balance, s, t, base_fee):
    """The order of mc_agg/classify.py; None for an included transaction."""
    if s.slot.get(h, t + 1) <= t:
        return None
    if typ == 3:
        return "B"
    acct = s.account_nonce(acct0, t)
    if nonce < acct:
        return "R"
    for y in s.known(nonce, t):
        if y[1] != h and bumped(y[2], fee_cap) and bumped(y[3], tip_cap):
            return "R"
    pool = acct if pool is None else pool
    need, low = own_cost, False
    for k in range(acct, nonce):
        ys = s.known(k, t)
        if not ys:
            if k >= pool:
                return "N"
            continue
        need += min(y[4] for y in ys)
        low = low or max(y[2] for y in ys) < base_fee
    if balance is not None and balance < need:
        return "F"
    if fee_cap < base_fee or low:
        return "U"
    return "E"


def stream(con, sql, n=200_000):
    """Rows of a query in batches, so that a long result never exists twice in memory."""
    cur = con.execute(sql)
    while True:
        batch = cur.fetchmany(n)
        if not batch:
            return
        yield from batch


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="frm", required=True)
    ap.add_argument("--to", required=True)
    a = ap.parse_args()
    cfg = load(None)
    start, end = _ts(a.frm), _ts(a.to)
    con = duckdb.connect()
    con.sql(f"SET memory_limit='{os.environ.get('MC_DUCKDB_MEMORY', '40GB')}'")
    con.sql("SET preserve_insertion_order=false")
    con.sql(f"SET temp_directory='{os.environ.get('MC_DUCKDB_TEMP', str(cfg.root / 'tmp-paper-duckdb'))}'")
    hist = start - HISTORY_DAYS * 86400 * NS
    tx = _raw(cfg, "tx", hist, end + 3600 * NS)
    con.sql(f"""CREATE TEMP TABLE t AS SELECT hash, first_seen_ns fs, "from" f, nonce::BIGINT nonce, type,
        fee_cap::HUGEINT fc, tip_cap::HUGEINT tc, gas_limit::HUGEINT g, value::VARCHAR v, acct_nonce::BIGINT an,
        pool_nonce::BIGINT pn, acct_balance::VARCHAR bal, fresh, state_ns FROM {tx} WHERE first_seen_ns < {end + 3600 * NS}""")
    con.sql(f"""CREATE TEMP TABLE q AS SELECT hash, age_target_s::DOUBLE age, sent_ns, next_base_fee::HUGEINT nbf
        FROM {_raw(cfg, "probe_round", start, end)} WHERE sent_ns >= {start} AND sent_ns < {end}""")
    # transactions with a predecessor at their row: the first sight or latest sighting before the query
    con.sql("""CREATE TEMP TABLE rq0 AS SELECT q.hash, q.age, q.sent_ns, any_value(q.nbf) nbf, max(x.fs) fs
        FROM q JOIN (SELECT hash, fs FROM t) x ON x.hash = q.hash AND x.fs <= q.sent_ns GROUP BY 1, 2, 3""")
    con.sql("""CREATE TEMP TABLE rq AS SELECT r.*, x.f, x.nonce, x.type, x.fc, x.tc, x.g, x.v, x.an, x.pn, x.bal
        FROM rq0 r JOIN t x ON x.hash = r.hash AND x.fs = r.fs
        WHERE x.an IS NOT NULL AND (x.nonce > x.an OR (x.nonce = x.an AND x.tc < 1))""")
    con.sql(f"""CREATE TEMP TABLE rf AS SELECT * FROM t WHERE fresh AND fs >= {start} AND fs < {end}
        AND an IS NOT NULL AND (nonce > an OR (nonce = an AND tc < 1))""")
    con.sql("CREATE TEMP TABLE sn AS SELECT DISTINCT f FROM rq UNION SELECT DISTINCT f FROM rf")
    print("queries", con.sql("SELECT count(*) FROM rq").fetchone()[0], "first sights", con.sql("SELECT count(*) FROM rf").fetchone()[0],
          "senders", con.sql("SELECT count(*) FROM sn").fetchone()[0], flush=True)

    blocks = con.sql(f"""SELECT number::BIGINT, hash, parent_hash, timestamp, recv_ns, base_fee::HUGEINT, gas_used::HUGEINT, gas_limit::HUGEINT
        FROM {_raw(cfg, "block", hist, end + 3600 * NS)}""").fetchall()
    by_number = defaultdict(list)
    for b in blocks:
        by_number[b[0]].append(b)
    canon, want = {}, None
    for n in sorted(by_number, reverse=True):  # parent links, the last received block where the links break
        hit = [b for b in by_number[n] if b[1] == want]
        b = hit[0] if hit else max(by_number[n], key=lambda x: x[4])
        canon[b[1]] = b
        want = b[2]
    con.sql("CREATE TEMP TABLE cb (hash VARCHAR, slot BIGINT)")
    con.executemany("INSERT INTO cb VALUES (?, ?)", [(h, b[3] * NS) for h, b in canon.items()])
    chain = sorted(canon.values(), key=lambda b: b[4])
    recv = [b[4] for b in chain]
    fee = [next_base_fee(int(b[5]), int(b[6]), int(b[7])) for b in chain]

    # senders in parts, so that the history of only one part is in memory at a time (bounded RAM over long periods);
    # the classes are written part by part and do not depend on the split
    out_dir = paper_dir(cfg)
    out_dir.mkdir(parents=True, exist_ok=True)
    parts = int(os.environ.get("CLASS_CHECK_PARTS", "8"))
    con.sql(f"CREATE TEMP TABLE snp AS SELECT f, hash(f) % {parts} part FROM sn")
    sch_r = pa.schema([("hash", pa.string()), ("first_seen_ns", pa.int64()), ("age_target_s", pa.float64()), ("cls", pa.string()),
                       ("zt", pa.bool_()), ("pred", pa.bool_())])
    sch_f = pa.schema([("hash", pa.string()), ("first_seen_ns", pa.int64()), ("cls", pa.string()), ("zt", pa.bool_()),
                       ("pred", pa.bool_())])
    tmp_r, tmp_f = out_dir / "class_rounds.parquet.tmp", out_dir / "class_first.parquet.tmp"
    w_r, w_f = pq.ParquetWriter(tmp_r, sch_r), pq.ParquetWriter(tmp_f, sch_f)
    n_r = n_f = 0
    for part in range(parts):
        mine = f"(SELECT f FROM snp WHERE part = {part})"
        senders = defaultdict(Sender)
        for h, fs, f, n, fc, tc, g, v in stream(con, f"SELECT hash, fs, f, nonce, fc, tc, g, v FROM t WHERE f IN {mine}"):
            senders[f].by_nonce[n].append((fs, h, int(fc), int(tc), int(g) * int(fc) + int(v or 0)))
        incl = defaultdict(list)
        for h, f, n, slot in stream(con, f"""SELECT b.hash, b."from", b.nonce::BIGINT, c.slot FROM {_raw(cfg, "block_tx", hist, end + 3600 * NS)} b
                                         JOIN cb c ON c.hash = b.block_hash WHERE b."from" IN {mine}"""):
            incl[f].append((slot, n, h))
        for f, s in senders.items():
            s.finish(incl[f])
        del incl

        out = {"hash": [], "first_seen_ns": [], "age_target_s": [], "cls": [], "zt": [], "pred": []}
        for h, age, sent, nbf, fs, f, n, ty, fc, tc, g, v, an, pn, bal in stream(
                con, f"SELECT hash, age, sent_ns, nbf, fs, f, nonce, type, fc, tc, g, v, an, pn, bal FROM rq WHERE f IN {mine}"):
            c = classify(h, n, ty, int(fc), int(tc), int(g) * int(fc) + int(v or 0), an, pn, None if bal is None else int(bal),
                         senders[f], sent, int(nbf))
            if c:
                out["hash"].append(h)
                out["first_seen_ns"].append(fs)
                out["age_target_s"].append(age)
                out["cls"].append(c)
                out["zt"].append(int(tc) < 1)
                out["pred"].append(n > an)
        w_r.write_table(pa.table(out, schema=sch_r))
        n_r += len(out["hash"])

        out = {"hash": [], "first_seen_ns": [], "cls": [], "zt": [], "pred": []}
        for h, fs, f, n, ty, fc, tc, g, v, an, pn, bal, sn in stream(
                con, f"SELECT hash, fs, f, nonce, type, fc, tc, g, v, an, pn, bal, state_ns FROM rf WHERE f IN {mine}"):
            t = sn or fs
            i = bisect.bisect_right(recv, t) - 1
            c = classify(h, n, ty, int(fc), int(tc), int(g) * int(fc) + int(v or 0), an, pn, None if bal is None else int(bal),
                         senders[f], t, fee[i] if i >= 0 else 0)
            if c:
                out["hash"].append(h)
                out["first_seen_ns"].append(fs)
                out["cls"].append(c)
                out["zt"].append(int(tc) < 1)
                out["pred"].append(n > an)
        w_f.write_table(pa.table(out, schema=sch_f))
        n_f += len(out["hash"])
        del senders, out
        print(f"part {part + 1}/{parts}: queries classified {n_r}, first sights classified {n_f}", flush=True)
    w_r.close()
    w_f.close()
    tmp_r.replace(out_dir / "class_rounds.parquet")
    tmp_f.replace(out_dir / "class_first.parquet")
    print("queries classified", n_r, "first sights classified", n_f, flush=True)


if __name__ == "__main__":
    main()
