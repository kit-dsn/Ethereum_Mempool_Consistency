"""Metric primitives."""
import math

import numpy as np

from mc_agg import metrics


def test_summarize_matches_numpy():
    v = [0.2, 0.9, 1.0, 0.5, 0.75]
    s = metrics.summarize(*metrics.moments(v))
    assert s["n"] == 5
    assert math.isclose(s["mean"], np.mean(v))
    assert math.isclose(s["sd"], np.std(v, ddof=1))
    half = metrics.Z95 * np.std(v, ddof=1) / math.sqrt(5)
    assert math.isclose(s["ci_lo"], max(0, np.mean(v) - half))


def test_moments_are_additive():
    a, b = [0.1, 0.4, 0.9], [0.3, 1.0]
    ma, mb = metrics.moments(a), metrics.moments(b)
    combined = (ma[0] + mb[0], ma[1] + mb[1], ma[2] + mb[2])
    assert metrics.summarize(*combined)["mean"] == metrics.summarize(*metrics.moments(a + b))["mean"]


def test_summarize_small_n():
    assert metrics.summarize(0, 0, 0)["mean"] is None
    assert metrics.summarize(1, 0.5, 0.25)["ci_lo"] is None


def test_time_to_coverage_with_censoring():
    # three txs, grid of 3 ages, q = 0.9
    txs = [
        [(0, 0.5, True), (1, 0.95, True), (2, 1.0, True)],   # reaches q at age 1
        [(0, 0.95, True)],                                   # reaches q at age 0
        [(0, 0.4, True), (1, None, False), (2, 0.99, True)], # included before age 1: censored after age 0
    ]
    at_risk, events = metrics.time_to_coverage_rows(txs, 0.9, 3)
    assert at_risk == [3, 1, 0]
    assert events == [1, 1, 0]
    s = metrics.km_survival(at_risk, events)
    assert math.isclose(s[0], 2 / 3)
    assert math.isclose(s[1], 0.0)        # the only tx at risk at age 1 reached q
    assert math.isclose(s[2], 0.0)        # unchanged without anyone at risk


def test_inclusion_before_first_probe_never_at_risk():
    at_risk, events = metrics.time_to_coverage_rows([[(0, None, False)]], 0.5, 2)
    assert at_risk == [0, 0] and events == [0, 0]


def test_jaccard_pairs():
    #            t0     t1     t2     t3
    held = np.array([[1, 1, 0, 0],
                     [1, 0, 0, 1],
                     [1, 1, 0, 0]], dtype=bool)
    answered = np.array([[1, 1, 1, 0],   # peer 0 did not answer t3
                         [1, 1, 1, 1],
                         [1, 1, 1, 1]], dtype=bool)
    J, i, j = metrics.jaccard_pairs(held, answered, min_shared=3)
    got = {(int(a), int(b)): float(v) for v, a, b in zip(J, i, j)}
    # pair (0,1) over t0..t2: H0={t0,t1}, H1={t0} -> 1/2
    assert math.isclose(got[(0, 1)], 0.5)
    # pair (0,2) over t0..t2: identical -> 1
    assert math.isclose(got[(0, 2)], 1.0)
    # pair (1,2) over t0..t3: H1={t0,t3}, H2={t0,t1} -> 1/3
    assert math.isclose(got[(1, 2)], 1 / 3)
    J2, _, _ = metrics.jaccard_pairs(held, answered, min_shared=4)
    assert len(J2) == 1  # only (1,2) shares 4 answered txs
