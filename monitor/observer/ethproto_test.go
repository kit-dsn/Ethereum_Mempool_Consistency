package main

import (
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/rlp"
)

// fakeChain serves debug_getRawHeader for blocks 0..head, by number or hash.
func fakeChain(t *testing.T, head uint64) (*httptest.Server, map[uint64][]byte, map[common.Hash]uint64) {
	raw := map[uint64][]byte{}
	byHash := map[common.Hash]uint64{}
	for n := uint64(0); n <= head; n++ {
		h := &types.Header{Number: new(big.Int).SetUint64(n), Difficulty: new(big.Int), Extra: []byte{byte(n)}}
		b, _ := rlp.EncodeToBytes(h)
		raw[n] = b
		byHash[h.Hash()] = n
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var reqs []struct {
			ID     int      `json:"id"`
			Params []string `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&reqs); err != nil {
			t.Error(err)
			return
		}
		var out []map[string]any
		for _, q := range reqs {
			res := any(nil)
			p := q.Params[0]
			if len(p) == 66 {
				if n, ok := byHash[common.HexToHash(p)]; ok {
					res = hexutil.Bytes(raw[n])
				}
			} else if n, err := hexutil.DecodeUint64(p); err == nil {
				if b, ok := raw[n]; ok {
					res = hexutil.Bytes(b)
				}
			}
			out = append(out, map[string]any{"jsonrpc": "2.0", "id": q.ID, "result": res})
		}
		json.NewEncoder(w).Encode(out)
	}))
	return srv, raw, byHash
}

func TestServeHeaders(t *testing.T) {
	srv, raw, byHash := fakeChain(t, 100)
	defer srv.Close()
	cfg := &Config{}
	cfg.P2P.ServeHeadersMax = 16
	hf := &HeadFollower{}
	hf.head.Store(&HeadInfo{Number: 100})
	h := &EthHandler{cfg: cfg, head: hf, reth: NewReth(srv.URL), hdrSem: make(chan struct{}, 4), counters: &Counters{}}

	num := func(v uint64) rlp.RawValue { b, _ := rlp.EncodeToBytes(v); return b }
	var headHash common.Hash
	for hh, n := range byHash {
		if n == 100 {
			headHash = hh
		}
	}
	hashOrigin, _ := rlp.EncodeToBytes(headHash)
	numbers := func(items []rlp.RawValue) string {
		var s []string
		for _, it := range items {
			var hd types.Header
			if err := rlp.DecodeBytes(it, &hd); err != nil {
				t.Fatal(err)
			}
			s = append(s, hd.Number.String())
		}
		return strings.Join(s, ",")
	}
	cases := []struct {
		name string
		q    headerQuery
		want string
	}{
		{"head by hash (Besu chain-head check)", headerQuery{Origin: hashOrigin, Amount: 1}, "100"},
		{"forward with skip", headerQuery{Origin: num(10), Amount: 3, Skip: 4}, "10,15,20"},
		{"reverse", headerQuery{Origin: num(3), Amount: 6, Reverse: true}, "3,2,1,0"},
		{"stops at our head", headerQuery{Origin: num(98), Amount: 5}, "98,99,100"},
		{"above head", headerQuery{Origin: num(101), Amount: 1}, ""},
		{"capped", headerQuery{Origin: num(0), Amount: 1000}, "0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15"},
		{"skip overflow", headerQuery{Origin: num(5), Amount: 3, Skip: ^uint64(0)}, "5"},
		{"unknown hash", headerQuery{Origin: func() rlp.RawValue { b, _ := rlp.EncodeToBytes(common.Hash{1}); return b }(), Amount: 1}, ""},
	}
	for _, c := range cases {
		got := h.serveHeaders(&c.q)
		if numbers(got) != c.want {
			t.Errorf("%s: got %q want %q", c.name, numbers(got), c.want)
		}
		for _, it := range got {
			var hd types.Header
			rlp.DecodeBytes(it, &hd)
			if string(it) != string(raw[hd.Number.Uint64()]) {
				t.Errorf("%s: header %d not byte-identical to the node's encoding", c.name, hd.Number)
			}
		}
	}
	// the reply message encodes as [reqID, [header, ...]]
	b, _ := rlp.EncodeToBytes(&emptyReply{ReqID: 7, Items: h.serveHeaders(&headerQuery{Origin: num(1), Amount: 2})})
	var dec struct {
		ReqID   uint64
		Headers []*types.Header
	}
	if err := rlp.DecodeBytes(b, &dec); err != nil || dec.ReqID != 7 || len(dec.Headers) != 2 {
		t.Fatalf("reply encoding: %v %+v", err, dec)
	}
}
