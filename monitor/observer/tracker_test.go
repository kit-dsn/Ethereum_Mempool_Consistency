package main

import (
	"log/slog"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// hx is a test hash that differs from other test hashes in its first and last byte (the re-sighting memory
// keys on the last 8 bytes).
func hx(b byte) common.Hash {
	var h common.Hash
	h[0], h[31] = b, b
	return h
}

// TestSelectionAtFirstSight checks the sampling rule: sampled at first sight unless the delivering
// session is in its warm-up or the announced type is blob; later sightings change nothing.
func TestSelectionAtFirstSight(t *testing.T) {
	cfg := &Config{}
	cfg.M1.SampleRate = 1
	cfg.M1.AgesS = []float64{1}
	cfg.M2.SessionWarmupS = 10
	cfg.TxSeenMemoryS = 3600
	tr := NewTracker(cfg, NewClock(), "r", nil, nil, nil, nil, &Counters{}, slog.Default())
	old := &Peer{ID: "old", ConnectNs: 0}
	young := &Peer{ID: "young", ConnectNs: 95e9}

	a := tr.see(hx(1), 100e9, "ann", young, types.DynamicFeeTxType) // dump of a new session
	b := tr.see(hx(2), 100e9, "ann", old, types.DynamicFeeTxType)
	c := tr.see(hx(3), 100e9, "ann", old, types.BlobTxType)
	if a.fresh || !b.fresh || !c.fresh {
		t.Fatal("fresh flag")
	}
	if a.m1 || !b.m1 || c.m1 {
		t.Fatalf("m1: warm-up %v, fresh %v, blob %v; want false true false", a.m1, b.m1, c.m1)
	}
	if again := tr.see(hx(1), 120e9, "ann", old, types.DynamicFeeTxType); again != a || again.m1 {
		t.Fatal("a later sighting must not resample")
	}
	if n := tr.counters.TxFresh.Load(); n != 2 {
		t.Fatalf("fresh count %d, want 2", n)
	}
}

// TestResighting: a hash whose state expired is not a new first sight while it is remembered,
// and is one again after two memory generations.
func TestResighting(t *testing.T) {
	cfg := &Config{}
	cfg.M1.SampleRate = 1
	cfg.M1.AgesS = []float64{0, 1}
	cfg.M2.SessionWarmupS = 10
	cfg.TxSeenMemoryS = 3600
	tr := NewTracker(cfg, NewClock(), "r", nil, nil, nil, nil, &Counters{}, slog.Default())
	p := &Peer{ID: "p", ConnectNs: 0}
	h := hx(9)
	st := tr.see(h, 100e9, "ann", p, types.DynamicFeeTxType)
	delete(tr.txs, h) // state expired (forget without writing rows)
	if again := tr.see(h, 800e9, "ann", p, types.DynamicFeeTxType); again != nil {
		t.Fatal("re-sighting within the memory must not create a new transaction")
	}
	if n := tr.counters.TxResighted.Load(); n != 1 {
		t.Fatalf("resighted %d, want 1", n)
	}
	if n := tr.counters.TxNew.Load(); n != 1 || !st.m1 {
		t.Fatalf("new %d m1 %v", n, st.m1)
	}
	// two generations later the hash is forgotten
	tr.see(hx(10), 100e9+3601e9, "ann", p, types.DynamicFeeTxType)
	tr.see(hx(11), 100e9+7202e9, "ann", p, types.DynamicFeeTxType)
	if late := tr.see(h, 100e9+7300e9, "ann", p, types.DynamicFeeTxType); late == nil {
		t.Fatal("hash must be forgotten after two generations")
	}
}
