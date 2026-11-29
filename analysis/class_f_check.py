#!/usr/bin/env python3
"""Check class F against the chain.

The observer reads the balance of a sender once, around first sight, so a transaction funded by the latest block can
still count as class F at later questions. For every question that the aggregator classifies as F, this script reads
the nonce and balance of the sender from our node at the block of the question. A transaction without a remaining
predecessor whose maximum cost the balance covers is not class F.

Writes the (hash, age_idx) pairs to <root>/paper/class_f_funded.json, which analysis.py leaves out of class F, and only
aggregate counts to data/class_f_check.json. Transaction hashes stay out of the repository. Needs a node that still
holds the state of the period.

    python analysis/class_f_check.py --from 2026-10-25T00:00:00 --to 2026-11-24T00:00:00
"""
from __future__ import annotations

import argparse
import json
import time
import urllib.request

import duckdb

from analysis import DUCKDB_MEMORY, FAST_INCLUSION_S, HEAD_AGE, HERE, NS, _agg, _raw, _ts, excluded_hours, hour_ok, load, outage_windows, paper_dir, rounds_fixed


def rpc(url, method, params):
    req = urllib.request.Request(url, data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(),
                                 headers={"content-type": "application/json"})
    with urllib.request.urlopen(req, timeout=15) as r:
        return int(json.load(r)["result"], 16)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="frm", required=True)
    ap.add_argument("--to", required=True)
    a = ap.parse_args()
    cfg = load(None)
    start, end = _ts(a.frm), _ts(a.to)
    up = int(cfg.agg["min_uptime_s"])
    bad = excluded_hours(outage_windows(cfg, start, end), start, end)
    con = duckdb.connect()
    con.sql(f"SET memory_limit='{DUCKDB_MEMORY}'")
    rf = rounds_fixed(con, cfg, start, end)
    rsf = _agg(cfg, "reach", "first_seen_ns", start - 600 * NS, end)
    tf = _raw(cfg, "tx", start - 3600 * NS, end + 3600 * NS)
    # the class F questions first; the transaction fields come only for their hashes (sender, nonce, gas limit, fee cap
    # and value follow from the hash), so the raw transactions of the whole period are never sorted
    con.sql(f"""CREATE OR REPLACE TEMP TABLE fq AS
        WITH q AS (SELECT hash, age_idx, first_seen_ns, head_block, n_held, n_ans FROM {rf}
                   WHERE sent_ns >= {start} AND sent_ns < {end} AND up_s >= {up} AND class_t = 'F'
                     AND {hour_ok('first_seen_ns', bad)}),
             rs AS (SELECT hash, first_seen_ns FROM {rsf} WHERE NOT resighted
                    AND (incl_lead_s IS NULL OR incl_lead_s > {FAST_INCLUSION_S}))
        SELECT q.hash, q.age_idx, q.head_block, q.n_held, q.n_ans FROM q JOIN rs USING (hash, first_seen_ns)""")
    rows = con.sql(f"""
        WITH t AS (SELECT hash, any_value("from") sender, any_value(nonce) nonce, any_value(gas_limit) gas_limit,
                          any_value(fee_cap) fee_cap, any_value(value) "value" FROM {tf}
                   WHERE acct_nonce IS NOT NULL AND hash IN (SELECT DISTINCT hash FROM fq) GROUP BY hash)
        SELECT q.hash, q.age_idx, q.head_block, q.n_held, q.n_ans, t.sender, t.nonce, t.gas_limit, t.fee_cap, t."value"
        FROM fq q JOIN t USING (hash) ORDER BY q.hash, q.age_idx""").fetchall()
    url = cfg.raw["reth"]["rpc_url"]
    cache = {}

    def state(addr, block):
        k = (addr, block)
        if k not in cache:
            cache[k] = (rpc(url, "eth_getTransactionCount", [addr, hex(block)]), rpc(url, "eth_getBalance", [addr, hex(block)]))
            time.sleep(0.01)  # the observer shares this node
        return cache[k]

    funded, next_block = [], 0
    kh = cfg.ages.index(HEAD_AGE)
    n_head = n_head_funded = 0
    cov = {True: [0.0, 0], False: [0.0, 0]}
    for h, k, block, held, ans, sender, nonce, gas, fee, value in rows:
        addr = sender if sender.startswith("0x") else "0x" + sender
        cost = int(gas) * int(fee) + int(value)
        n, bal = state(addr, int(block))
        ok = n == int(nonce) and bal >= cost
        if ok:
            funded.append([h, k])
        else:
            n1, bal1 = state(addr, int(block) + 1)
            next_block += n1 == int(nonce) and bal1 >= cost
        if k == kh:
            n_head += 1
            n_head_funded += ok
            cov[ok][0] += int(held) / max(int(ans), 1)
            cov[ok][1] += 1
    out = paper_dir(cfg)
    out.mkdir(parents=True, exist_ok=True)
    (out / "class_f_funded.json").write_text(json.dumps(funded))
    res = {"from": a.frm, "to": a.to, "questions": len(rows), "questions_funded": len(funded), "funded_only_next_block": next_block,
           "head_questions": n_head, "head_funded": n_head_funded,
           "head_cov_funded": cov[True][0] / cov[True][1] if cov[True][1] else None,
           "head_cov_rest": cov[False][0] / cov[False][1] if cov[False][1] else None}
    (HERE / "data" / "class_f_check.json").write_text(json.dumps(res, indent=1))
    print(json.dumps(res, indent=1))


if __name__ == "__main__":
    main()
