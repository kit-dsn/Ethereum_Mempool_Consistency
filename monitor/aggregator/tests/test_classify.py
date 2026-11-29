"""Classification at the time of a query."""
from mc_agg.classify import B, E, F, INCLUDED, N, R, U, UNKNOWN, Sender, Tx, classify_at

G = 10**9  # 1 gwei
T0 = 1_000 * 10**9


def tx(h, nonce, fee=2.0, tip=0.1, seen=T0, acct=5, pool=None, bal=10**18, sender="s", type_=2):
    return Tx(hash=h, sender=sender, nonce=nonce, type=type_, fee_cap=int(fee * G), tip_cap=int(tip * G),
              gas=21000, value=0, first_seen_ns=seen, acct_nonce=acct, pool_nonce=pool, balance=bal)


def test_executable():
    x = tx("x", 5)
    assert classify_at(x, Sender(txs=[x]), T0 + 1, int(1 * G)) == E


def test_blob():
    x = tx("x", 5, type_=3)
    assert classify_at(x, Sender(txs=[x]), T0 + 1, int(1 * G)) == B


def test_unknown_state():
    x = tx("x", 5, acct=None)
    assert classify_at(x, Sender(txs=[x]), T0 + 1, int(1 * G)) == UNKNOWN


def test_replacement_appears_later():
    x = tx("x", 5, fee=2.0, tip=0.1)
    y = tx("y", 5, fee=2.2, tip=0.11, seen=T0 + 20 * G)
    s = Sender(txs=[x, y])
    assert classify_at(x, s, T0 + 10 * G, int(1 * G)) == E   # before the replacement was seen
    assert classify_at(x, s, T0 + 30 * G, int(1 * G)) == R   # after


def test_small_bump_is_not_a_replacement():
    x = tx("x", 5, fee=2.0, tip=0.1)
    y = tx("y", 5, fee=2.1, tip=0.105, seen=T0 + 1)
    assert classify_at(x, Sender(txs=[x, y]), T0 + 10 * G, int(1 * G)) == E


def test_replacement_included():
    x = tx("x", 5)
    s = Sender(txs=[x], inclusions=[(T0 + 5 * G, 5, "other")])
    assert classify_at(x, s, T0 + 10 * G, int(1 * G)) == R  # nonce consumed by another tx


def test_nonce_gap_filled_by_seen_txs():
    x = tx("x", 7)
    a = tx("a", 5, seen=T0 + 15 * G)
    b = tx("b", 6, seen=T0 + 25 * G)
    s = Sender(txs=[x, a, b])
    assert classify_at(x, s, T0 + 1 * G, int(1 * G)) == N
    assert classify_at(x, s, T0 + 20 * G, int(1 * G)) == N   # nonce 6 still missing
    assert classify_at(x, s, T0 + 30 * G, int(1 * G)) == E


def test_nonce_gap_filled_by_inclusion():
    x = tx("x", 7)
    s = Sender(txs=[x], inclusions=[(T0 + 12 * G, 6, "prev")])  # nonces 5 and 6 used by included txs
    assert classify_at(x, s, T0 + 1 * G, int(1 * G)) == N
    assert classify_at(x, s, T0 + 13 * G, int(1 * G)) == E


def test_gap_covered_by_our_nodes_pool():
    x = tx("x", 7, pool=7)  # our node holds nonces 5 and 6 contiguously
    assert classify_at(x, Sender(txs=[x]), T0 + 1, int(1 * G)) == E


def test_base_fee_jump():
    x = tx("x", 5, fee=1.0)
    s = Sender(txs=[x])
    assert classify_at(x, s, T0 + 1 * G, int(0.9 * G)) == E
    assert classify_at(x, s, T0 + 2 * G, int(1.1 * G)) == U


def test_parked_ancestor_is_underpriced():
    x = tx("x", 6, fee=2.0)
    cheap = tx("c", 5, fee=0.5, seen=T0 - 10)
    assert classify_at(x, Sender(txs=[x, cheap]), T0 + 1, int(1 * G)) == U
    better = tx("b", 5, fee=1.5, tip=0.2, seen=T0 + 5 * G)  # replacement makes the chain affordable
    assert classify_at(x, Sender(txs=[x, cheap, better]), T0 + 10 * G, int(1 * G)) == E


def test_zero_tip_is_executable():
    x = tx("x", 5, tip=0)
    assert classify_at(x, Sender(txs=[x]), T0 + 1, int(1 * G)) == E


def test_insufficient_funds():
    x = tx("x", 6, fee=100, bal=int(0.003 * 10**18))
    a = tx("a", 5, fee=100)
    assert classify_at(x, Sender(txs=[x, a]), T0 + 1, int(1 * G)) == F  # 2 x 0.0021 ETH > 0.003 ETH


def test_inclusion_before_probe_is_censored():
    x = tx("x", 5)
    s = Sender(txs=[x], inclusions=[(T0 + int(0.5 * G), 5, "x")])
    assert classify_at(x, s, T0 + 1 * G, int(1 * G)) == INCLUDED   # included before the first probe age
    assert classify_at(x, s, T0 + int(0.4 * G), int(1 * G)) == E
