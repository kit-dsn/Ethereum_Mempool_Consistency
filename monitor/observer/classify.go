package main

import (
	"math/big"
	"sort"

	"github.com/ethereum/go-ethereum/common"
)

// Transaction classes. The observer classifies once, when body and sender state are known; the
// result is stored as class_at_select and labels the live view, but does not affect sampling.
// The aggregator evaluates the class again at every probe time from the stored features with the
// same rules (mc_agg/classify.py); both must agree.
const (
	ClassB = "B" // blob (type 3)
	ClassR = "R" // replaced: outbid by a seen tx with the same sender+nonce, or nonce already used
	ClassN = "N" // nonce gap
	ClassF = "F" // insufficient funds for the nonce chain up to and including the tx
	ClassU = "U" // fee cap below next base fee, or an earlier nonce priced below it
	ClassE = "E" // executable and affordable
)

// ReplacementBumpPct is the price bump that all five client types require to replace a
// transaction with the same sender and nonce (docs/client-source-references.md).
const ReplacementBumpPct = 10

// TxFeatures are the raw features of one transaction needed for classification.
type TxFeatures struct {
	Type     uint8
	Nonce    uint64
	GasLimit uint64
	FeeCap   *big.Int // maxFeePerGas, or gasPrice
	TipCap   *big.Int // maxPriorityFeePerGas, or gasPrice
	Value    *big.Int
	BlobCost *big.Int // blob gas x blob fee cap, zero for non-blob
	SeenNs   int64    // first sight by the observer
}

// MaxCost is the maximum the sender can be charged: gas x fee cap + value + blob cost.
func (f *TxFeatures) MaxCost() *big.Int {
	c := new(big.Int).Mul(new(big.Int).SetUint64(f.GasLimit), f.FeeCap)
	c.Add(c, f.Value)
	if f.BlobCost != nil {
		c.Add(c, f.BlobCost)
	}
	return c
}

// SenderView is what the observer knows about one sender at classification time.
type SenderView struct {
	AcctNonce uint64
	// PoolNonce is our node's pending nonce for the sender: every nonce below it is held by our node
	// as part of a contiguous chain. It covers intermediate txs the observer itself missed.
	PoolNonce uint64
	Balance   *big.Int
	// Seen holds the sender's transactions we saw and that are not known to be included,
	// keyed by nonce. Several txs per nonce are possible (replacements).
	Seen map[uint64][]*TxFeatures
}

// Classify returns the class of x at time t (nanoseconds) given the sender view and the base
// fee of the next block. Classes are evaluated in a fixed order so that they are disjoint.
func Classify(x *TxFeatures, s *SenderView, nextBaseFee *big.Int, t int64) string {
	if x.Type == 3 {
		return ClassB
	}
	if x.Nonce < s.AcctNonce {
		return ClassR // the nonce was already used by an included transaction
	}
	if outbid(x, s.Seen[x.Nonce], t) {
		return ClassR
	}
	if x.Nonce > s.AcctNonce {
		for n := s.AcctNonce; n < x.Nonce; n++ {
			if len(s.Seen[n]) == 0 && n >= s.PoolNonce {
				return ClassN
			}
		}
	}
	// funds: cheapest seen tx per earlier nonce (the one most likely to remain) plus x itself;
	// earlier nonces held only by our node (not seen by us) have unknown cost and are not counted
	need := x.MaxCost()
	for n := s.AcctNonce; n < x.Nonce; n++ {
		if len(s.Seen[n]) == 0 {
			continue
		}
		var cheapest *big.Int
		for _, y := range s.Seen[n] {
			if c := y.MaxCost(); cheapest == nil || c.Cmp(cheapest) < 0 {
				cheapest = c
			}
		}
		need.Add(need, cheapest)
	}
	if s.Balance != nil && s.Balance.Cmp(need) < 0 {
		return ClassF
	}
	if x.FeeCap.Cmp(nextBaseFee) < 0 {
		return ClassU
	}
	// parked ancestor: an earlier nonce we saw is priced below the next base fee, so x
	// cannot be included before it; reth and Erigon do not promote such a tx to pending
	for n := s.AcctNonce; n < x.Nonce; n++ {
		if list := s.Seen[n]; len(list) > 0 {
			best := list[0].FeeCap
			for _, y := range list[1:] {
				if y.FeeCap.Cmp(best) > 0 {
					best = y.FeeCap
				}
			}
			if best.Cmp(nextBaseFee) < 0 {
				return ClassU
			}
		}
	}
	return ClassE
}

// outbid reports whether a different transaction with the same nonce, seen before t, bids at
// least ReplacementBumpPct more on both fee cap and tip.
func outbid(x *TxFeatures, same []*TxFeatures, t int64) bool {
	for _, y := range same {
		if y == x || y.SeenNs > t {
			continue
		}
		if bumped(y.FeeCap, x.FeeCap) && bumped(y.TipCap, x.TipCap) {
			return true
		}
	}
	return false
}

// bumped reports new >= old * (100 + bump) / 100.
func bumped(newV, oldV *big.Int) bool {
	lhs := new(big.Int).Mul(newV, big.NewInt(100))
	rhs := new(big.Int).Mul(oldV, big.NewInt(100+ReplacementBumpPct))
	return lhs.Cmp(rhs) >= 0
}

// Stratified sampler

// TipTerciles keeps the tip caps of class-E transactions of the last 5 minutes and returns the
// tercile of a tip relative to them.
type TipTerciles struct {
	ns   []int64
	tips []uint64
	lo   uint64
	hi   uint64
	ok   bool
}

func (t *TipTerciles) Add(ns int64, tip uint64) {
	t.ns = append(t.ns, ns)
	t.tips = append(t.tips, tip)
}

// Recompute drops entries older than 5 minutes and recomputes the cut points.
func (t *TipTerciles) Recompute(now int64) {
	cut := now - 5*60*1e9
	i := 0
	for i < len(t.ns) && t.ns[i] < cut {
		i++
	}
	t.ns, t.tips = t.ns[i:], t.tips[i:]
	if len(t.tips) < 30 {
		t.ok = false
		return
	}
	s := append([]uint64(nil), t.tips...)
	sort.Slice(s, func(a, b int) bool { return s[a] < s[b] })
	t.lo, t.hi, t.ok = s[len(s)/3], s[2*len(s)/3], true
}

// Stratum maps a class-E tip to E_low, E_mid or E_high (E_mid until enough history exists).
func (t *TipTerciles) Stratum(tip uint64) string {
	switch {
	case !t.ok:
		return "E_mid"
	case tip < t.lo:
		return "E_low"
	case tip < t.hi:
		return "E_mid"
	}
	return "E_high"
}

// M1Selected is the M1 sampling rule: a transaction is probed if the 16-bit integer
// formed by hash bytes 1 and 2 is below rate * 65536. The decision depends only on the hash, which is
// independent of how the transaction propagates, and it uses bytes the M2 rule (byte 0) does not.
func M1Selected(h common.Hash, rate float64) bool {
	return float64(uint16(h[1])<<8|uint16(h[2])) < rate*65536
}
