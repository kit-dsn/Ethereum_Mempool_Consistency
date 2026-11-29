package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/big"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/consensus/misc/eip1559"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/params"
)

// Reth is a minimal batched JSON-RPC client for our own node.
type Reth struct {
	url string
	hc  *http.Client
}

func NewReth(url string) *Reth {
	return &Reth{url: url, hc: &http.Client{Timeout: 10 * time.Second}}
}

type rpcReq struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int    `json:"id"`
	Method  string `json:"method"`
	Params  []any  `json:"params"`
}

type rpcResp struct {
	ID     int             `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// Call performs one request.
func (r *Reth) Call(ctx context.Context, method string, params ...any) (json.RawMessage, error) {
	out, err := r.Batch(ctx, []rpcReq{{Method: method, Params: params}})
	if err != nil {
		return nil, err
	}
	return out[0], nil
}

// Batch sends several requests in one HTTP round trip. Results are returned in input order;
// a request that failed yields a nil entry.
func (r *Reth) Batch(ctx context.Context, reqs []rpcReq) ([]json.RawMessage, error) {
	for i := range reqs {
		reqs[i].JSONRPC = "2.0"
		reqs[i].ID = i
		if reqs[i].Params == nil {
			reqs[i].Params = []any{}
		}
	}
	body, _ := json.Marshal(reqs)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("content-type", "application/json")
	resp, err := r.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var rs []rpcResp
	if err := json.NewDecoder(resp.Body).Decode(&rs); err != nil {
		return nil, fmt.Errorf("decode batch: %w", err)
	}
	out := make([]json.RawMessage, len(reqs))
	for _, x := range rs {
		if x.ID >= 0 && x.ID < len(out) && x.Error == nil && string(x.Result) != "null" {
			out[x.ID] = x.Result
		}
	}
	return out, nil
}

// Head and blocks

// HeadInfo describes the current head of our node.
type HeadInfo struct {
	Number      uint64
	Hash        common.Hash
	Time        uint64
	BaseFee     uint64
	NextBaseFee uint64
	RecvNs      int64
}

type rpcBlock struct {
	Number        hexutil.Uint64  `json:"number"`
	Hash          common.Hash     `json:"hash"`
	ParentHash    common.Hash     `json:"parentHash"`
	Timestamp     hexutil.Uint64  `json:"timestamp"`
	BaseFee       *hexutil.Big    `json:"baseFeePerGas"`
	GasUsed       hexutil.Uint64  `json:"gasUsed"`
	GasLimit      hexutil.Uint64  `json:"gasLimit"`
	BlobGasUsed   *hexutil.Uint64 `json:"blobGasUsed"`
	ExcessBlobGas *hexutil.Uint64 `json:"excessBlobGas"`
	Transactions  []rpcTx         `json:"transactions"`
}

type rpcTx struct {
	Hash                 common.Hash    `json:"hash"`
	From                 common.Address `json:"from"`
	Nonce                hexutil.Uint64 `json:"nonce"`
	Type                 hexutil.Uint64 `json:"type"`
	GasPrice             *hexutil.Big   `json:"gasPrice"`
	MaxFeePerGas         *hexutil.Big   `json:"maxFeePerGas"`
	MaxPriorityFeePerGas *hexutil.Big   `json:"maxPriorityFeePerGas"`
	MaxFeePerBlobGas     *hexutil.Big   `json:"maxFeePerBlobGas"`
}

// Inclusion is one transaction included in a canonical block.
type Inclusion struct {
	Hash        common.Hash
	From        common.Address
	Nonce       uint64
	BlockNumber uint64
	RecvNs      int64
}

// HeadFollower polls our node for new blocks, writes block and block_tx rows, keeps the head
// for Status messages and reports inclusions to the tracker. Reorgs are followed through parent
// hashes: on a mismatch the previous blocks are fetched again by number until the chain links.
type HeadFollower struct {
	reth   *Reth
	clock  *Clock
	runID  string
	out    *Streams
	head   atomic.Pointer[HeadInfo]
	onIncl func([]Inclusion)
	log    *slog.Logger
	recent map[uint64]common.Hash // number -> hash of blocks we emitted (last 128)
}

func NewHeadFollower(reth *Reth, clock *Clock, runID string, out *Streams, onIncl func([]Inclusion), log *slog.Logger) *HeadFollower {
	return &HeadFollower{reth: reth, clock: clock, runID: runID, out: out, onIncl: onIncl,
		log: log.With("comp", "head"), recent: map[uint64]common.Hash{}}
}

func (h *HeadFollower) Head() *HeadInfo { return h.head.Load() }

// Init fetches the current head once so that Status can be built before the first block event.
func (h *HeadFollower) Init(ctx context.Context) error {
	b, err := h.fetch(ctx, "latest")
	if err != nil {
		return err
	}
	h.setHead(b)
	h.recent[uint64(b.Number)] = b.Hash
	return nil
}

func (h *HeadFollower) Run(ctx context.Context, poll time.Duration) {
	t := time.NewTicker(poll)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := h.step(ctx); err != nil {
				h.log.Warn("head step", "err", err)
			}
		}
	}
}

func (h *HeadFollower) step(ctx context.Context) error {
	raw, err := h.reth.Call(ctx, "eth_blockNumber")
	if err != nil || raw == nil {
		return fmt.Errorf("eth_blockNumber: %v", err)
	}
	var n hexutil.Uint64
	if err := json.Unmarshal(raw, &n); err != nil {
		return err
	}
	cur := h.Head()
	if cur != nil && uint64(n) <= cur.Number {
		return nil
	}
	from := uint64(n)
	if cur != nil {
		from = cur.Number + 1
		if uint64(n)-cur.Number > 64 {
			from = uint64(n) - 64
		}
	}
	for num := from; num <= uint64(n); num++ {
		b, err := h.fetch(ctx, hexutil.EncodeUint64(num))
		if err != nil {
			return err
		}
		if prev, ok := h.recent[num-1]; ok && prev != b.ParentHash {
			h.log.Info("reorg detected", "number", num, "parent", b.ParentHash)
			if err := h.rewind(ctx, num-1); err != nil {
				return err
			}
		}
		h.emit(b)
	}
	return nil
}

// rewind re-fetches canonical blocks below num until one matches what we emitted.
func (h *HeadFollower) rewind(ctx context.Context, num uint64) error {
	var chain []*rpcBlock
	for i := 0; i < 64 && num > 0; i++ {
		b, err := h.fetch(ctx, hexutil.EncodeUint64(num))
		if err != nil {
			return err
		}
		chain = append(chain, b)
		if old, ok := h.recent[num]; ok && old == b.Hash {
			chain = chain[:len(chain)-1]
			break
		}
		num--
	}
	for i := len(chain) - 1; i >= 0; i-- {
		h.emit(chain[i])
	}
	return nil
}

func (h *HeadFollower) fetch(ctx context.Context, tag string) (*rpcBlock, error) {
	raw, err := h.reth.Call(ctx, "eth_getBlockByNumber", tag, true)
	if err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, fmt.Errorf("block %s not available", tag)
	}
	var b rpcBlock
	if err := json.Unmarshal(raw, &b); err != nil {
		return nil, fmt.Errorf("decode block %s: %w", tag, err)
	}
	return &b, nil
}

func (h *HeadFollower) setHead(b *rpcBlock) {
	hi := &HeadInfo{Number: uint64(b.Number), Hash: b.Hash, Time: uint64(b.Timestamp), RecvNs: h.clock.Now()}
	if b.BaseFee != nil {
		hi.BaseFee = b.BaseFee.ToInt().Uint64()
		hdr := &types.Header{
			Number: new(big.Int).SetUint64(uint64(b.Number)), GasLimit: uint64(b.GasLimit),
			GasUsed: uint64(b.GasUsed), BaseFee: b.BaseFee.ToInt(), Time: uint64(b.Timestamp),
		}
		hi.NextBaseFee = eip1559.CalcBaseFee(params.MainnetChainConfig, hdr).Uint64()
	}
	h.head.Store(hi)
}

func (h *HeadFollower) emit(b *rpcBlock) {
	now := h.clock.Now()
	h.setHead(b)
	num := uint64(b.Number)
	h.recent[num] = b.Hash
	delete(h.recent, num-128)

	row := BlockRow{RunID: h.runID, Number: num, Hash: b.Hash.Hex(), ParentHash: b.ParentHash.Hex(),
		Timestamp: int64(b.Timestamp), GasUsed: uint64(b.GasUsed), GasLimit: uint64(b.GasLimit),
		NTxs: int32(len(b.Transactions)), RecvNs: now}
	if b.BaseFee != nil {
		row.BaseFee = satU64(b.BaseFee.ToInt())
	}
	if b.BlobGasUsed != nil {
		v := uint64(*b.BlobGasUsed)
		row.BlobGasUsed = &v
	}
	if b.ExcessBlobGas != nil {
		v := uint64(*b.ExcessBlobGas)
		row.ExcessBlobGas = &v
	}
	h.out.Block.Emit(row)

	incl := make([]Inclusion, 0, len(b.Transactions))
	for i, tx := range b.Transactions {
		r := BlockTxRow{RunID: h.runID, BlockNumber: num, BlockHash: b.Hash.Hex(), Idx: int32(i),
			Hash: tx.Hash.Hex(), From: strings.ToLower(tx.From.Hex()), Nonce: uint64(tx.Nonce), Type: int32(tx.Type)}
		switch {
		case tx.MaxFeePerGas != nil:
			r.FeeCap = satU64(tx.MaxFeePerGas.ToInt())
			if tx.MaxPriorityFeePerGas != nil {
				r.TipCap = satU64(tx.MaxPriorityFeePerGas.ToInt())
			}
		case tx.GasPrice != nil:
			r.FeeCap = satU64(tx.GasPrice.ToInt())
			r.TipCap = r.FeeCap
		}
		if tx.MaxFeePerBlobGas != nil {
			v := satU64(tx.MaxFeePerBlobGas.ToInt())
			r.BlobFeeCap = &v
		}
		h.out.BlockTx.Emit(r)
		incl = append(incl, Inclusion{Hash: tx.Hash, From: tx.From, Nonce: uint64(tx.Nonce), BlockNumber: num, RecvNs: now})
	}
	if h.onIncl != nil {
		h.onIncl(incl)
	}
}

// Lookups used by the tracker

// AcctState is the account state of a sender at a head.
type AcctState struct {
	Nonce     uint64 // account nonce at "latest"
	PoolNonce uint64 // our node's "pending" nonce: Nonce + length of the contiguous chain in its pool
	Balance   *big.Int
	Block     uint64
	Ns        int64
}

// AccountStates fetches nonce and balance for several senders at "latest" in one batch.
func (r *Reth) AccountStates(ctx context.Context, addrs []common.Address) ([]*AcctState, error) {
	reqs := make([]rpcReq, 0, 3*len(addrs)+1)
	reqs = append(reqs, rpcReq{Method: "eth_blockNumber"})
	for _, a := range addrs {
		reqs = append(reqs,
			rpcReq{Method: "eth_getTransactionCount", Params: []any{a, "latest"}},
			rpcReq{Method: "eth_getBalance", Params: []any{a, "latest"}},
			rpcReq{Method: "eth_getTransactionCount", Params: []any{a, "pending"}})
	}
	res, err := r.Batch(ctx, reqs)
	if err != nil {
		return nil, err
	}
	var bn hexutil.Uint64
	_ = json.Unmarshal(res[0], &bn)
	out := make([]*AcctState, len(addrs))
	for i := range addrs {
		var n, pn hexutil.Uint64
		var bal hexutil.Big
		a, b, c := res[1+3*i], res[2+3*i], res[3+3*i]
		if a == nil || b == nil || c == nil {
			continue
		}
		if json.Unmarshal(a, &n) != nil || json.Unmarshal(b, &bal) != nil || json.Unmarshal(c, &pn) != nil {
			continue
		}
		out[i] = &AcctState{Nonce: uint64(n), PoolNonce: uint64(pn), Balance: bal.ToInt(), Block: uint64(bn)}
	}
	return out, nil
}

// RawTransactions asks our node for the raw encoding of transactions it knows (pool or chain).
func (r *Reth) RawTransactions(ctx context.Context, hashes []common.Hash) ([][]byte, error) {
	reqs := make([]rpcReq, len(hashes))
	for i, h := range hashes {
		reqs[i] = rpcReq{Method: "eth_getRawTransactionByHash", Params: []any{h}}
	}
	res, err := r.Batch(ctx, reqs)
	if err != nil {
		return nil, err
	}
	out := make([][]byte, len(hashes))
	for i, x := range res {
		if x == nil {
			continue
		}
		var b hexutil.Bytes
		if json.Unmarshal(x, &b) == nil && len(b) > 0 {
			out[i] = b
		}
	}
	return out, nil
}

// RawHeaders returns the RLP encoding of block headers, each identified by number (hexutil.Uint64)
// or hash; nil where our node has no such header.
func (r *Reth) RawHeaders(ctx context.Context, ids []any) ([][]byte, error) {
	reqs := make([]rpcReq, len(ids))
	for i, id := range ids {
		reqs[i] = rpcReq{Method: "debug_getRawHeader", Params: []any{id}}
	}
	res, err := r.Batch(ctx, reqs)
	if err != nil {
		return nil, err
	}
	out := make([][]byte, len(ids))
	for i, x := range res {
		var b hexutil.Bytes
		if x != nil && json.Unmarshal(x, &b) == nil && len(b) > 0 {
			out[i] = b
		}
	}
	return out, nil
}

// Subpools returns, per (sender, hash), whether our node holds the tx in its pending or queued
// set (reth reports BaseFee and Queued sub-pools together as "queued"), or "none".
func (r *Reth) Subpools(ctx context.Context, from []common.Address, hashes []common.Hash) ([]string, error) {
	reqs := make([]rpcReq, len(from))
	for i, a := range from {
		reqs[i] = rpcReq{Method: "txpool_contentFrom", Params: []any{a}}
	}
	res, err := r.Batch(ctx, reqs)
	if err != nil {
		return nil, err
	}
	out := make([]string, len(from))
	for i, x := range res {
		out[i] = "error"
		if x == nil {
			continue
		}
		var c struct {
			Pending map[string]struct {
				Hash common.Hash `json:"hash"`
			} `json:"pending"`
			Queued map[string]struct {
				Hash common.Hash `json:"hash"`
			} `json:"queued"`
		}
		if json.Unmarshal(x, &c) != nil {
			continue
		}
		out[i] = "none"
		for _, t := range c.Pending {
			if t.Hash == hashes[i] {
				out[i] = "pending"
			}
		}
		for _, t := range c.Queued {
			if t.Hash == hashes[i] {
				out[i] = "queued"
			}
		}
	}
	return out, nil
}

// SelfEnode returns our node's enode ID (for the static "self" peer).
func (r *Reth) SelfEnode(ctx context.Context) (string, error) {
	raw, err := r.Call(ctx, "admin_nodeInfo")
	if err != nil || raw == nil {
		return "", fmt.Errorf("admin_nodeInfo: %v", err)
	}
	var ni struct {
		Enode string `json:"enode"`
	}
	if err := json.Unmarshal(raw, &ni); err != nil {
		return "", err
	}
	return ni.Enode, nil
}

// satU64 converts to uint64, saturating at MaxUint64.
func satU64(x *big.Int) uint64 {
	if x == nil || x.Sign() < 0 {
		return 0
	}
	if !x.IsUint64() {
		return ^uint64(0)
	}
	return x.Uint64()
}
