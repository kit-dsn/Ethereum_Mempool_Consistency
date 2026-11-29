"""Transaction classes evaluated at a given time.

The observer classifies once, at selection time, with the same rules (observer/classify.go). Here the
class is re-evaluated at every probe time t from stored raw features, so it can change over time:
a nonce gap can be filled, the base fee can jump, a replacement can appear.

All times are UTC nanoseconds. Fees and values are integers in wei.
"""
from __future__ import annotations

from dataclasses import dataclass, field

REPLACEMENT_BUMP_PCT = 10  # required by all five client types (docs/client-source-references.md)

B, R, N, F, U, E = "B", "R", "N", "F", "U", "E"
INCLUDED = "included"  # included at or before t: right-censored, not a class
UNKNOWN = "unknown"    # sender state was not available


@dataclass
class Tx:
    hash: str
    sender: str
    nonce: int
    type: int
    fee_cap: int
    tip_cap: int
    gas: int
    value: int
    first_seen_ns: int
    blob_cost: int = 0
    acct_nonce: int | None = None   # at first sight
    pool_nonce: int | None = None   # our node's pending nonce at first sight
    balance: int | None = None      # at first sight

    def max_cost(self) -> int:
        return self.gas * self.fee_cap + self.value + self.blob_cost


@dataclass
class Sender:
    """What is known about one sender across the observation window."""
    txs: list[Tx] = field(default_factory=list)            # every tx of the sender we saw
    inclusions: list[tuple[int, int, str]] = field(default_factory=list)  # (block_ts_ns, nonce, hash)


def bumped(new: int, old: int) -> bool:
    return new * 100 >= old * (100 + REPLACEMENT_BUMP_PCT)


def acct_nonce_at(x: Tx, s: Sender, t: int) -> int | None:
    """Account nonce at t: the nonce at first sight, advanced by inclusions with slot time <= t."""
    if x.acct_nonce is None:
        return None
    n = x.acct_nonce
    for ts, nonce, _ in s.inclusions:
        if ts <= t and nonce + 1 > n:
            n = nonce + 1
    return n


def included_at(x: Tx, s: Sender, t: int) -> bool:
    return any(h == x.hash and ts <= t for ts, _, h in s.inclusions)


def classify_at(x: Tx, s: Sender, t: int, next_base_fee: int) -> str:
    """Class of x at time t. Order matters: classes are disjoint, first match wins."""
    if included_at(x, s, t):
        return INCLUDED
    if x.type == 3:
        return B
    acct = acct_nonce_at(x, s, t)
    if acct is None:
        return UNKNOWN
    if x.nonce < acct:
        return R  # nonce consumed by another included transaction
    seen = [y for y in s.txs if y.first_seen_ns <= t and not included_at(y, s, t)]
    for y in seen:
        if y.hash != x.hash and y.nonce == x.nonce and bumped(y.fee_cap, x.fee_cap) and bumped(y.tip_cap, x.tip_cap):
            return R
    by_nonce: dict[int, list[Tx]] = {}
    for y in seen:
        by_nonce.setdefault(y.nonce, []).append(y)
    pool = x.pool_nonce if x.pool_nonce is not None else acct
    for k in range(acct, x.nonce):
        if k not in by_nonce and k >= pool:
            return N
    if x.balance is not None:
        need = x.max_cost()
        for k in range(acct, x.nonce):
            if k in by_nonce:
                need += min(y.max_cost() for y in by_nonce[k])
        if x.balance < need:
            return F
    if x.fee_cap < next_base_fee:
        return U
    # parked ancestor: an earlier nonce we saw is priced below the next base fee
    for k in range(acct, x.nonce):
        if k in by_nonce and max(y.fee_cap for y in by_nonce[k]) < next_base_fee:
            return U
    return E
