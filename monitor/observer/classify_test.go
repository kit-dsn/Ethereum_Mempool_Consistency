package main

import (
	"math/big"
	"testing"

	"github.com/ethereum/go-ethereum/common"
)

func gwei(x float64) *big.Int {
	v, _ := new(big.Float).Mul(big.NewFloat(x), big.NewFloat(1e9)).Int(nil)
	return v
}

func ftx(nonce uint64, feeGwei, tipGwei float64, seen int64) *TxFeatures {
	return &TxFeatures{Type: 2, Nonce: nonce, GasLimit: 21000, FeeCap: gwei(feeGwei), TipCap: gwei(tipGwei),
		Value: big.NewInt(0), BlobCost: big.NewInt(0), SeenNs: seen}
}

func view(acct uint64, balanceEth float64, txs ...*TxFeatures) *SenderView {
	bal, _ := new(big.Float).Mul(big.NewFloat(balanceEth), big.NewFloat(1e18)).Int(nil)
	v := &SenderView{AcctNonce: acct, Balance: bal, Seen: map[uint64][]*TxFeatures{}}
	for _, t := range txs {
		v.Seen[t.Nonce] = append(v.Seen[t.Nonce], t)
	}
	return v
}

func TestClassifyBasic(t *testing.T) {
	base := gwei(1)
	x := ftx(5, 2, 0.1, 100)
	if c := Classify(x, view(5, 1, x), base, 200); c != ClassE {
		t.Fatalf("executable tx: got %s want E", c)
	}
}

func TestClassifyBlob(t *testing.T) {
	x := ftx(5, 2, 0.1, 100)
	x.Type = 3
	if c := Classify(x, view(5, 1, x), gwei(1), 200); c != ClassB {
		t.Fatalf("blob: got %s want B", c)
	}
}

func TestClassifyNonceGapAndFilled(t *testing.T) {
	x := ftx(7, 2, 0.1, 100)
	// account nonce 5, nonce 6 missing -> gap
	if c := Classify(x, view(5, 1, x), gwei(1), 200); c != ClassN {
		t.Fatalf("gap: got %s want N", c)
	}
	// nonces 5 and 6 seen -> chain contiguous -> E
	if c := Classify(x, view(5, 1, x, ftx(5, 2, 0.1, 50), ftx(6, 2, 0.1, 60)), gwei(1), 200); c != ClassE {
		t.Fatalf("gap filled by seen txs: got %s want E", c)
	}
	// intermediate nonces missed by us but held by our node (pool nonce 7) -> E
	vv := view(5, 1, x)
	vv.PoolNonce = 7
	if c := Classify(x, vv, gwei(1), 200); c != ClassE {
		t.Fatalf("gap covered by our node's pool: got %s want E", c)
	}
	// gap filled by inclusion: account nonce advanced to 7
	if c := Classify(x, view(7, 1, x), gwei(1), 300); c != ClassE {
		t.Fatalf("gap filled by inclusion: got %s want E", c)
	}
}

func TestClassifyReplacement(t *testing.T) {
	x := ftx(5, 2, 0.1, 100)
	y := ftx(5, 2.2, 0.11, 150) // exactly +10% on both
	if c := Classify(x, view(5, 1, x, y), gwei(1), 200); c != ClassR {
		t.Fatalf("outbid by 10%%: got %s want R", c)
	}
	if c := Classify(x, view(5, 1, x, y), gwei(1), 120); c != ClassE {
		t.Fatalf("replacement not yet seen at t: got %s want E", c)
	}
	z := ftx(5, 2.1, 0.105, 150) // +5%: not a valid replacement
	if c := Classify(x, view(5, 1, x, z), gwei(1), 200); c != ClassE {
		t.Fatalf("5%% bump is no replacement: got %s want E", c)
	}
	// nonce already used (included by someone else)
	if c := Classify(x, view(6, 1, x), gwei(1), 200); c != ClassR {
		t.Fatalf("nonce below account nonce: got %s want R", c)
	}
}

func TestClassifyBaseFeeJump(t *testing.T) {
	x := ftx(5, 2, 0.1, 100)
	if c := Classify(x, view(5, 1, x), gwei(1.9), 200); c != ClassE {
		t.Fatalf("below fee cap: got %s want E", c)
	}
	if c := Classify(x, view(5, 1, x), gwei(2.1), 300); c != ClassU {
		t.Fatalf("after base-fee jump: got %s want U", c)
	}
}

func TestClassifyParkedAncestor(t *testing.T) {
	x := ftx(6, 2, 0.1, 100)
	cheap := ftx(5, 0.5, 0.1, 50) // predecessor below the 1 gwei base fee
	if c := Classify(x, view(5, 1, x, cheap), gwei(1), 200); c != ClassU {
		t.Fatalf("underpriced predecessor: got %s want U", c)
	}
	repl := ftx(5, 1.5, 0.2, 150) // the predecessor was replaced by an affordable one
	if c := Classify(x, view(5, 1, x, cheap, repl), gwei(1), 200); c != ClassE {
		t.Fatalf("predecessor replaced by an affordable tx: got %s want E", c)
	}
}

func TestClassifyZeroTip(t *testing.T) {
	x := ftx(5, 2, 0, 100)
	if c := Classify(x, view(5, 1, x), gwei(1), 200); c != ClassE {
		t.Fatalf("zero tip: got %s want E", c)
	}
}

func TestClassifyFunds(t *testing.T) {
	x := ftx(6, 100, 1, 100) // 21000 gas x 100 gwei = 0.0021 ETH
	prev := ftx(5, 100, 1, 50)
	if c := Classify(x, view(5, 0.003, x, prev), gwei(1), 200); c != ClassF {
		t.Fatalf("chain cost 0.0042 > balance 0.003: got %s want F", c)
	}
	if c := Classify(x, view(5, 0.005, x, prev), gwei(1), 200); c != ClassE {
		t.Fatalf("enough balance: got %s want E", c)
	}
}

func TestM1Selected(t *testing.T) {
	var h common.Hash
	n, n0 := 0, 0
	for i := 0; i < 1<<16; i++ {
		h[1], h[2] = byte(i>>8), byte(i)
		if M1Selected(h, 0.05) {
			n++
		}
		h[0] = 0xff // byte 0 (the M2 rule) must not matter
		if M1Selected(h, 0.05) {
			n0++
		}
		h[0] = 0
	}
	if n != 3277 || n0 != n {
		t.Fatalf("selected %d (byte0=ff: %d), want 3277", n, n0)
	}
	h[1], h[2] = 0xff, 0xff
	if !M1Selected(h, 1) {
		t.Fatal("rate 1 must select every hash")
	}
}

func TestTipTerciles(t *testing.T) {
	var tt TipTerciles
	for i := 0; i < 90; i++ {
		tt.Add(int64(i), uint64(i))
	}
	tt.Recompute(100)
	if tt.Stratum(5) != "E_low" || tt.Stratum(45) != "E_mid" || tt.Stratum(85) != "E_high" {
		t.Fatalf("tercile cut points lo=%d hi=%d", tt.lo, tt.hi)
	}
}
