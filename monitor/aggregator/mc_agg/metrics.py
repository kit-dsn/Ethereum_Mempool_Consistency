"""Metric primitives.

Coverage values are combined through moment sums (n, sum, sum of squares). Hourly tables store these
sums, so a curve over any time range is reconstructed exactly by adding hours. The unit of independence
is the transaction: at one probe age every transaction contributes one value.
"""
from __future__ import annotations

import math

import numpy as np

Z95 = 1.959963984540054


def moments(values) -> tuple[int, float, float]:
    v = np.asarray(values, dtype=float)
    return int(v.size), float(v.sum()), float((v * v).sum())


def summarize(n: int, s1: float, s2: float) -> dict:
    """Mean, sample SD and a normal-approximation 95% CI from moment sums.

    With n < 2 the SD and CI are undefined (None). Callers flag n < 30 as low.
    """
    if n == 0:
        return {"n": 0, "mean": None, "sd": None, "ci_lo": None, "ci_hi": None}
    mean = s1 / n
    if n < 2:
        return {"n": n, "mean": mean, "sd": None, "ci_lo": None, "ci_hi": None}
    var = max(0.0, (s2 - n * mean * mean) / (n - 1))
    sd = math.sqrt(var)
    half = Z95 * sd / math.sqrt(n)
    return {"n": n, "mean": mean, "sd": sd, "ci_lo": max(0.0, mean - half), "ci_hi": min(1.0, mean + half)}


def km_survival(at_risk, events) -> list[float]:
    """Discrete-time Kaplan-Meier: S(a_k) = prod_{j<=k} (1 - d_j / n_j).

    at_risk[j]: transactions observed at grid age j that had not reached the threshold before.
    events[j]: of those, the ones that reached it at age j. Returns S at each grid age; the share that
    reached the threshold by age a_k is 1 - S(a_k). Ages with nobody at risk keep S unchanged.
    """
    s, out = 1.0, []
    for n, d in zip(at_risk, events):
        if n > 0:
            s *= 1.0 - d / n
        out.append(s)
    return out


def time_to_coverage_rows(per_tx_rounds, q: float, n_ages: int):
    """Count at-risk and events per grid age for one coverage threshold q.

    per_tx_rounds: iterable of lists of (age_idx, coverage or None, usable) per transaction, where usable
    is False for rounds that are censored (included, stopped). A transaction is at risk at age j if it
    has a usable round at j and did not reach q at an earlier usable round. After its last usable round
    it leaves the risk set (right censoring).
    """
    at_risk = [0] * n_ages
    events = [0] * n_ages
    for rounds in per_tx_rounds:
        for age_idx, cov, usable in sorted(rounds):
            if not usable or cov is None:
                break  # censored from here on
            at_risk[age_idx] += 1
            if cov >= q:
                events[age_idx] += 1
                break
    return at_risk, events


def jaccard_pairs(held: np.ndarray, answered: np.ndarray, min_shared: int):
    """Jaccard index per peer pair over transactions both peers answered.

    held, answered: boolean matrices [peers x txs]. For peers p, q the index is
    |H_p & H_q| / |H_p | H_q| restricted to txs answered by both. Pairs with fewer than min_shared
    shared answered txs, or with an empty union, are skipped. Returns (J, i, j): the indices and the peer rows of each kept pair.
    """
    a = answered.astype(np.int32)
    h = (held & answered).astype(np.int32)
    shared = a @ a.T
    inter = h @ h.T
    # |H_p within shared| = sum over txs answered by q of h_p
    hp_on_q = h @ a.T
    union = hp_on_q + hp_on_q.T - inter
    iu = np.triu_indices(held.shape[0], k=1)
    ok = (shared[iu] >= min_shared) & (union[iu] > 0)
    return (inter[iu][ok] / union[iu][ok]).astype(float), iu[0][ok], iu[1][ok]


def _ranks(v) -> np.ndarray:
    """Ranks starting at 1, ties get their average rank."""
    a = np.asarray(v, dtype=float)
    order = np.argsort(a, kind="mergesort")
    r = np.empty(len(a))
    r[order] = np.arange(1, len(a) + 1)
    for val in np.unique(a):
        m = a == val
        if m.sum() > 1:
            r[m] = r[m].mean()
    return r


def spearman(x, y) -> float | None:
    """Spearman rank correlation (Pearson correlation of average ranks); None if either side is constant."""
    if len(x) < 2:
        return None
    rx, ry = _ranks(x), _ranks(y)
    if rx.std() == 0 or ry.std() == 0:
        return None
    return float(np.corrcoef(rx, ry)[0, 1])
