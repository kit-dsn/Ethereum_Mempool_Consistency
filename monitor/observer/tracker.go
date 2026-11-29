package main

import (
	"context"
	"encoding/binary"
	"log/slog"
	"math/big"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/params"
)

// receipt is the first time one peer announced or sent a transaction to us.
type receipt struct {
	ns       int64
	kind     uint8 // 0 announce, 1 full
	annType  int16 // -1 if unknown
	annSize  int64 // -1 if unknown
	sinceSes int64 // ms since that peer's session started
	emitted  bool
}

// probeState is the M1 schedule of one sampled transaction.
type probeState struct {
	next        int // index into ages of the next probe
	emptyRounds int
	stopped     string // empty while active; else included | empty | done
}

// round is one probe round (tx, age) across peers.
type round struct {
	tx      *txState
	ageIdx  int
	sentNs  int64
	asked   int
	pending int
	held    int
	notHeld int
}

type txState struct {
	hash      common.Hash
	hex       string
	firstNs   int64
	firstSrc  string
	firstPeer string
	fresh     bool
	m2        bool

	tx      *types.Transaction
	feat    *TxFeatures
	bodySrc string
	bodyNs  int64
	from    common.Address
	annType int16
	annSize int64

	stateReq bool
	acct     *AcctState
	class    string
	stratum  string
	m1       bool
	probe    *probeState

	rpcTried   bool
	fetchTried map[string]bool
	announcers []string
	receipts   map[string]*receipt
	probedAt   map[string]int64 // first probe of this tx sent to each peer (M1 -> M2 interaction)
	rowEmitted bool
	included   bool
	inclNs     int64
}

// event types delivered to the tracker goroutine
type (
	evAnnounce struct {
		peer *Peer
		a    *announcement
		ns   int64
	}
	evFull struct {
		peer *Peer
		txs  []*types.Transaction
		ns   int64
	}
	evResp struct {
		peer *Peer
		req  *Request
		resp *Response
	}
	evFail struct {
		peer   *Peer
		req    *Request
		result string
	}
	evIncl struct{ incl []Inclusion }
	evAcct struct {
		addrs  []common.Address
		states []*AcctState
		ns     int64
	}
	evRaw struct {
		hashes []common.Hash
		raws   [][]byte
		ns     int64
	}
	evSubpool struct {
		rows []ProbeRoundRow
		res  []string
	}
)

// probeMeta links a probe request entry back to its round.
type probeMeta struct {
	rounds []*round
}

// Tracker owns all per-transaction state. Every mutation happens on its goroutine.
type Tracker struct {
	cfg      *Config
	clock    *Clock
	runID    string
	out      *Streams
	reth     *Reth
	reg      *Registry
	head     *HeadFollower
	eth      *EthHandler
	counters *Counters
	log      *slog.Logger

	ev        chan any
	txs       map[common.Hash]*txState
	seenCur   map[uint64]struct{} // hash prefixes first seen in the current generation
	seenPrev  map[uint64]struct{} // ... and in the previous one
	seenGenNs int64               // start of the current generation
	order     []*txState          // insertion order, for age-based passes
	senders   map[common.Address]map[uint64][]*txState
	acctCache map[common.Address]*AcctState
	acctBlock uint64

	terciles  TipTerciles
	tercileNs int64 // last recomputation of the tip terciles
	sampled   []*txState
	ages      []int64      // ns
	scale     atomic.Value // float64
	live      *LiveStats
}

func NewTracker(cfg *Config, clock *Clock, runID string, out *Streams, reth *Reth, reg *Registry,
	head *HeadFollower, counters *Counters, log *slog.Logger) *Tracker {
	t := &Tracker{cfg: cfg, clock: clock, runID: runID, out: out, reth: reth, reg: reg, head: head,
		counters: counters, log: log.With("comp", "tracker"), ev: make(chan any, 500_000),
		txs: map[common.Hash]*txState{}, senders: map[common.Address]map[uint64][]*txState{},
		seenCur: map[uint64]struct{}{}, seenPrev: map[uint64]struct{}{},
		acctCache: map[common.Address]*AcctState{}, live: NewLiveStats(cfg)}
	for _, a := range cfg.M1.AgesS {
		t.ages = append(t.ages, int64(a*1e9))
	}
	t.scale.Store(1.0)
	return t
}

func (t *Tracker) SetEth(e *EthHandler) { t.eth = e }
func (t *Tracker) Scale() float64       { return t.scale.Load().(float64) }

// Entry points called from other goroutines.

// OnAnnounce and OnFull are called from peer read loops. They never block: if the tracker is
// overloaded the event is dropped and counted (heartbeat event_drops).
func (t *Tracker) OnAnnounce(p *Peer, a *announcement, ns int64) { t.post(evAnnounce{p, a, ns}, false) }
func (t *Tracker) OnFull(p *Peer, txs []*types.Transaction, ns int64) {
	t.post(evFull{p, txs, ns}, false)
}
func (t *Tracker) OnInclusions(incl []Inclusion) { t.post(evIncl{incl}, true) }

func (t *Tracker) post(e any, block bool) {
	if block {
		t.ev <- e
		return
	}
	select {
	case t.ev <- e:
	default:
		t.counters.EventDrops.Add(1)
	}
}

// Main loop.

func (t *Tracker) Run(ctx context.Context) {
	fast := time.NewTicker(100 * time.Millisecond)
	probe := time.NewTicker(time.Duration(t.cfg.M1.TickMS) * time.Millisecond)
	slow := time.NewTicker(5 * time.Second)
	defer fast.Stop()
	defer probe.Stop()
	defer slow.Stop()
	for {
		select {
		case <-ctx.Done():
			t.flushAll()
			return
		case e := <-t.ev:
			t.handle(e)
		case <-fast.C:
			t.acquire()
		case <-probe.C:
			t.dispatch()
		case <-slow.C:
			t.housekeeping()
		}
	}
}

func (t *Tracker) handle(e any) {
	switch e := e.(type) {
	case evAnnounce:
		for i, h := range e.a.Hashes {
			if st := t.see(h, e.ns, "ann", e.peer, e.a.Types[i]); st != nil {
				t.receive(st, e.peer, e.ns, 0, int16(e.a.Types[i]), int64(e.a.Sizes[i]))
			}
		}
	case evFull:
		for _, tx := range e.txs {
			st := t.see(tx.Hash(), e.ns, "full", e.peer, tx.Type())
			if st == nil {
				continue
			}
			t.receive(st, e.peer, e.ns, 1, int16(tx.Type()), int64(tx.Size()))
			t.setBody(st, tx, "full", e.ns)
		}
	case evResp:
		t.onResponse(e.peer, e.req, e.resp)
	case evFail:
		t.onFail(e.peer, e.req, e.result)
	case evIncl:
		t.onInclusions(e.incl)
	case evAcct:
		t.onAcct(e.addrs, e.states, e.ns)
	case evRaw:
		for i, raw := range e.raws {
			st := t.txs[e.hashes[i]]
			if st == nil || st.tx != nil || raw == nil {
				continue
			}
			var tx types.Transaction
			if err := tx.UnmarshalBinary(raw); err == nil && tx.Hash() == st.hash {
				t.setBody(st, &tx, "rpc", e.ns)
			}
		}
	case evSubpool:
		for i := range e.rows {
			e.rows[i].RethSubpool = e.res[i]
			t.out.Round.Emit(e.rows[i])
		}
	}
}

// see returns the state of a hash, creating it on first sight. Whether M1 samples the transaction is
// decided here, from the hash, the announced type and the age of the delivering session only.
// It returns nil for a re-sighting: a hash whose state expired but that was first seen within
// tx_seen_memory_s. Its first sight lies in the past, so it is neither a new transaction nor a new sample.
func (t *Tracker) see(h common.Hash, ns int64, src string, p *Peer, typ uint8) *txState {
	if st := t.txs[h]; st != nil {
		return st
	}
	key := binary.BigEndian.Uint64(h[24:])
	if ns-t.seenGenNs >= int64(t.cfg.TxSeenMemoryS)*1e9 {
		t.seenPrev, t.seenCur, t.seenGenNs = t.seenCur, map[uint64]struct{}{}, ns
	}
	_, inCur := t.seenCur[key]
	_, inPrev := t.seenPrev[key]
	if inCur || inPrev {
		t.counters.TxResighted.Add(1)
		return nil
	}
	t.seenCur[key] = struct{}{}
	st := &txState{hash: h, hex: h.Hex(), firstNs: ns, firstSrc: src, firstPeer: p.ID,
		m2: int(h[0]) < t.cfg.M2.SubsampleFirstByteBelow, annType: -1, annSize: -1,
		receipts: map[string]*receipt{}}
	t.txs[h] = st
	t.order = append(t.order, st)
	t.counters.TxNew.Add(1)
	// Fresh: delivered by a session past its warm-up. A session's first messages repeat the
	// remote pool, so first sight there is not the time the transaction appeared.
	if ns-p.ConnectNs >= int64(t.cfg.M2.SessionWarmupS)*1e9 {
		st.fresh = true
		t.counters.TxFresh.Add(1)
		if typ != types.BlobTxType && M1Selected(h, t.cfg.M1.SampleRate*t.Scale()) {
			st.m1 = true
			st.probe = &probeState{}
			t.sampled = append(t.sampled, st)
			t.counters.Sampled.Add(1)
		}
	}
	return st
}

// receive records the first receipt of a tx from one peer (M2).
func (t *Tracker) receive(st *txState, p *Peer, ns int64, kind uint8, annType int16, annSize int64) {
	if st.receipts == nil {
		return // receipt map already released (old, unsampled tx)
	}
	if _, ok := st.receipts[p.ID]; ok {
		return
	}
	r := &receipt{ns: ns, kind: kind, annType: annType, annSize: annSize, sinceSes: (ns - p.ConnectNs) / 1e6}
	st.receipts[p.ID] = r
	if kind == 0 && len(st.announcers) < 8 {
		st.announcers = append(st.announcers, p.ID)
	}
	if st.annType < 0 && kind == 0 {
		st.annType, st.annSize = annType, annSize
	}
	// after the tx row was written, receipts of sampled txs are emitted immediately
	if st.rowEmitted && (st.m1 || st.m2) {
		t.emitAnn(st, p.ID, r)
	}
}

func (t *Tracker) emitAnn(st *txState, peer string, r *receipt) {
	if r.emitted {
		return
	}
	r.emitted = true
	row := AnnRow{RunID: t.runID, Hash: st.hex, Peer: peer, TNs: r.ns, MsSinceSession: r.sinceSes,
		BeforeProbe: true}
	if pa, ok := st.probedAt[peer]; ok && r.ns >= pa {
		row.BeforeProbe = false
	}
	row.Kind = "ann"
	if r.kind == 1 {
		row.Kind = "full"
	}
	if r.annType >= 0 {
		v := int32(r.annType)
		row.AnnType = &v
	}
	if r.annSize >= 0 {
		v := int32(r.annSize)
		row.AnnSize = &v
	}
	t.out.Ann.Emit(row)
}

// setBody stores the decoded transaction and derives features (sender recovery happens here).
func (t *Tracker) setBody(st *txState, tx *types.Transaction, src string, ns int64) {
	if st.tx != nil {
		return
	}
	from, err := types.Sender(types.LatestSignerForChainID(params.MainnetChainConfig.ChainID), tx)
	if err != nil {
		return
	}
	st.tx, st.bodySrc, st.bodyNs, st.from = tx, src, ns, from
	f := &TxFeatures{Type: tx.Type(), Nonce: tx.Nonce(), GasLimit: tx.Gas(), FeeCap: tx.GasFeeCap(),
		TipCap: tx.GasTipCap(), Value: tx.Value(), BlobCost: new(big.Int), SeenNs: st.firstNs}
	if tx.Type() == types.BlobTxType {
		f.BlobCost.Mul(new(big.Int).SetUint64(tx.BlobGas()), tx.BlobGasFeeCap())
	}
	st.feat = f
	byNonce := t.senders[from]
	if byNonce == nil {
		byNonce = map[uint64][]*txState{}
		t.senders[from] = byNonce
	}
	byNonce[f.Nonce] = append(byNonce[f.Nonce], st)
	t.counters.TxBody.Add(1)
}

// Body and state acquisition (100 ms).

func (t *Tracker) acquire() {
	now := t.clock.Now()
	rpcAfter := int64(t.cfg.Body.RPCAfterMS) * 1e6
	fetchAfter := int64(t.cfg.Body.PeerFetchAfterMS) * 1e6

	var rpcHashes []common.Hash
	fetchByPeer := map[string][]common.Hash{}
	var needState []common.Address
	seenAddr := map[common.Address]bool{}

	needsState := func(st *txState) {
		if st.stateReq {
			return
		}
		if c := t.acctCache[st.from]; c != nil && c.Block == t.headNumber() {
			t.applyState(st, c, now)
			return
		}
		st.stateReq = true
		if !seenAddr[st.from] {
			seenAddr[st.from] = true
			needState = append(needState, st.from)
		}
	}
	// only recent txs need work; walk from the end of the insertion order
	for i := len(t.order) - 1; i >= 0; i-- {
		st := t.order[i]
		age := now - st.firstNs
		if age > 30e9 {
			break
		}
		if st.tx == nil {
			// M1-sampled: ask the first announcer at once; it held the tx when it announced it
			if st.m1 && st.firstSrc == "ann" && !st.fetchTried[st.firstPeer] {
				if p := t.reg.Get(st.firstPeer); p != nil && len(fetchByPeer[p.ID]) < t.cfg.Body.PeerFetchMaxHashes {
					if st.fetchTried == nil {
						st.fetchTried = map[string]bool{}
					}
					fetchByPeer[p.ID] = append(fetchByPeer[p.ID], st.hash)
					st.fetchTried[p.ID] = true
				}
			}
			if !st.rpcTried && age >= rpcAfter {
				st.rpcTried = true
				rpcHashes = append(rpcHashes, st.hash)
			} else if st.rpcTried && age >= fetchAfter && age < 10e9 {
				if p := t.pickFetchPeer(st); p != nil && len(fetchByPeer[p.ID]) < t.cfg.Body.PeerFetchMaxHashes {
					fetchByPeer[p.ID] = append(fetchByPeer[p.ID], st.hash)
					st.fetchTried[p.ID] = true
				}
			}
			continue
		}
		needsState(st)
	}
	// M1-sampled txs whose body arrived later (from a probe answer) still need the sender state
	for _, st := range t.sampled {
		if st.tx != nil && now-st.firstNs > 30e9 {
			needsState(st)
		}
	}
	if len(rpcHashes) > 0 {
		go func(hs []common.Hash) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			raws, err := t.reth.RawTransactions(ctx, hs)
			if err == nil {
				t.post(evRaw{hashes: hs, raws: raws, ns: t.clock.Now()}, true)
			}
		}(rpcHashes)
	}
	for id, hs := range fetchByPeer {
		if p := t.reg.Get(id); p != nil {
			t.counters.FetchReqs.Add(1)
			req := &Request{Kind: "fetch", Hashes: hs, OnResponse: t.respCallback, OnFail: t.failCallback}
			go t.eth.SendGetPooled(p, req)
		}
	}
	for len(needState) > 0 {
		n := min(len(needState), 200)
		batch := needState[:n]
		needState = needState[n:]
		go func(addrs []common.Address) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			states, err := t.reth.AccountStates(ctx, addrs)
			if err != nil {
				states = make([]*AcctState, len(addrs))
			}
			t.post(evAcct{addrs: addrs, states: states, ns: t.clock.Now()}, true)
		}(batch)
	}
}

// pickFetchPeer chooses an announcer without a body fetch in flight, preferring non-Erigon
// peers (Erigon truncates responses at 100 KiB).
func (t *Tracker) pickFetchPeer(st *txState) *Peer {
	if st.fetchTried == nil {
		st.fetchTried = map[string]bool{}
	}
	var fallback *Peer
	for _, id := range st.announcers {
		if st.fetchTried[id] {
			continue
		}
		p := t.reg.Get(id)
		if p == nil || p.Fetching() > 0 {
			continue
		}
		if p.Client != "erigon" {
			return p
		}
		if fallback == nil {
			fallback = p
		}
	}
	return fallback
}

func (t *Tracker) headNumber() uint64 {
	if h := t.head.Head(); h != nil {
		return h.Number
	}
	return 0
}

func (t *Tracker) onAcct(addrs []common.Address, states []*AcctState, ns int64) {
	for i, a := range addrs {
		s := states[i]
		if s == nil {
			// state lookup failed: allow a retry on the next pass
			for _, list := range t.senders[a] {
				for _, st := range list {
					if st.acct == nil {
						st.stateReq = false
					}
				}
			}
			continue
		}
		s.Ns = ns
		t.acctCache[a] = s
		for _, list := range t.senders[a] {
			for _, st := range list {
				if st.acct == nil && st.stateReq {
					t.applyState(st, s, ns)
				}
			}
		}
	}
	if len(t.acctCache) > 50_000 {
		t.acctCache = map[common.Address]*AcctState{}
	}
}

// applyState classifies a tx once its sender state is known (class_at_select, stratum, live view).
func (t *Tracker) applyState(st *txState, s *AcctState, now int64) {
	st.acct = s
	st.stateReq = true
	hd := t.head.Head()
	if hd == nil {
		return
	}
	view := &SenderView{AcctNonce: s.Nonce, PoolNonce: s.PoolNonce, Balance: s.Balance, Seen: map[uint64][]*TxFeatures{}}
	for n, list := range t.senders[st.from] {
		for _, y := range list {
			if !y.included && y.feat != nil {
				view.Seen[n] = append(view.Seen[n], y.feat)
			}
		}
	}
	st.class = Classify(st.feat, view, new(big.Int).SetUint64(hd.NextBaseFee), now)
	t.counters.TxClassified.Add(1)
	st.stratum = st.class
	if st.class == ClassE {
		st.stratum = t.terciles.Stratum(st.feat.TipCap.Uint64())
		t.terciles.Add(st.firstNs, st.feat.TipCap.Uint64())
	}
}

// M1 dispatcher (once per tick).

func (t *Tracker) dispatch() {
	now := t.clock.Now()
	if now-t.tercileNs >= 12e9 {
		t.terciles.Recompute(now)
		t.tercileNs = now
	}
	t.adjustScale()
	hd := t.head.Head()
	peers := t.reg.Snapshot()

	type item struct {
		r    *round
		hash common.Hash
		size int
	}
	perPeer := map[*Peer][]item{}
	var rounds []*round
	keep := t.sampled[:0]
	for _, st := range t.sampled {
		ps := st.probe
		if ps.stopped != "" {
			continue
		}
		if st.included {
			ps.stopped = "included"
			continue
		}
		// latest probe age that is due; earlier ages missed by a late tick are skipped
		idx := -1
		for ps.next < len(t.ages) && now >= st.firstNs+t.ages[ps.next] {
			idx = ps.next
			ps.next++
		}
		if idx >= 0 {
			r := &round{tx: st, ageIdx: idx, sentNs: now}
			for _, p := range peers {
				if p.ConnectNs > st.firstNs {
					continue // not connected throughout [first sight, probe]
				}
				perPeer[p] = append(perPeer[p], item{r: r, hash: st.hash, size: st.expectedSize()})
				r.asked++
				if st.probedAt == nil {
					st.probedAt = map[string]int64{}
				}
				if _, ok := st.probedAt[p.ID]; !ok {
					st.probedAt[p.ID] = now
				}
			}
			r.pending = r.asked
			rounds = append(rounds, r)
			t.counters.ProbeRounds.Add(1)
		}
		if ps.next >= len(t.ages) && idx < 0 {
			ps.stopped = "done"
			continue
		}
		keep = append(keep, st)
	}
	t.sampled = keep

	maxH := t.cfg.M1.MaxHashesPerRequest
	maxB := t.cfg.M1.MaxExpectedBytesPerRequest
	for p, items := range perPeer {
		for len(items) > 0 {
			n, bytes := 0, 0
			for n < len(items) && n < maxH && (n == 0 || bytes+items[n].size <= maxB) {
				bytes += items[n].size
				n++
			}
			chunk := items[:n]
			items = items[n:]
			meta := &probeMeta{}
			hashes := make([]common.Hash, len(chunk))
			for i, it := range chunk {
				hashes[i] = it.hash
				meta.rounds = append(meta.rounds, it.r)
			}
			req := &Request{Kind: "probe", Hashes: hashes, OnResponse: t.respCallback, OnFail: t.failCallback, Meta: meta}
			t.counters.ProbeReqs.Add(1)
			go t.eth.SendGetPooled(p, req)
		}
	}
	if len(rounds) > 0 && hd != nil {
		var rows []ProbeRoundRow
		var from []common.Address
		var hs []common.Hash
		for _, r := range rounds {
			row := ProbeRoundRow{RunID: t.runID, Hash: r.tx.hex, AgeIdx: int32(r.ageIdx),
				AgeTargetS: float32(t.cfg.M1.AgesS[r.ageIdx]), SentNs: r.sentNs, NAsked: int32(r.asked),
				HeadBlock: hd.Number, NextBaseFee: hd.NextBaseFee}
			if r.tx.tx == nil { // sender unknown: no subpool lookup
				row.RethSubpool = "no_body"
				t.out.Round.Emit(row)
				continue
			}
			rows = append(rows, row)
			from, hs = append(from, r.tx.from), append(hs, r.tx.hash)
		}
		if len(rows) > 0 {
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				res, err := t.reth.Subpools(ctx, from, hs)
				if err != nil {
					res = make([]string, len(rows))
					for i := range res {
						res[i] = "error"
					}
				}
				t.post(evSubpool{rows: rows, res: res}, true)
			}()
		}
	}
}

// respCallback / failCallback run on peer goroutines and forward to the tracker loop.
func (t *Tracker) respCallback(p *Peer, r *Request, resp *Response) { t.post(evResp{p, r, resp}, true) }
func (t *Tracker) failCallback(p *Peer, r *Request, res string)     { t.post(evFail{p, r, res}, true) }

func (t *Tracker) onResponse(p *Peer, req *Request, resp *Response) {
	got := make(map[common.Hash]bool, len(resp.Txs))
	for _, tx := range resp.Txs {
		got[tx.Hash()] = true
		if st := t.txs[tx.Hash()]; st != nil {
			src := "pooled"
			if req.Kind == "fetch" {
				src = "fetch"
			}
			t.setBody(st, tx, src, resp.RecvNs)
		}
	}
	if req.Kind != "probe" {
		return
	}
	meta, _ := req.Meta.(*probeMeta)
	req.Meta = nil
	if meta == nil {
		return
	}
	last := -1
	for i, h := range req.Hashes {
		if got[h] {
			last = i
		}
	}
	nearLimit := float64(resp.Bytes) >= (1-t.cfg.Limits.TruncationMargin)*float64(p.RespLimit(t.cfg))
	rtt := int32((resp.RecvNs - req.SentNs) / 1e6)
	size := int32(resp.Bytes)
	for i, h := range req.Hashes {
		res := "not_held"
		switch {
		case got[h]:
			res = "held"
		case i > last && nearLimit:
			res = "truncated"
		}
		t.recordProbe(p, req, meta.rounds[i], h, res, &rtt, &size)
	}
}

func (t *Tracker) onFail(p *Peer, req *Request, result string) {
	if req.Kind != "probe" {
		return
	}
	meta, _ := req.Meta.(*probeMeta)
	req.Meta = nil
	if meta == nil {
		return
	}
	if result == "send_error" {
		result = "disconnected"
	}
	for i, h := range req.Hashes {
		t.recordProbe(p, req, meta.rounds[i], h, result, nil, nil)
	}
}

func (t *Tracker) recordProbe(p *Peer, req *Request, r *round, h common.Hash, res string, rtt, size *int32) {
	t.out.Probe.Emit(ProbeRow{RunID: t.runID, Hash: r.tx.hex, AgeIdx: int32(r.ageIdx),
		AgeTargetS: float32(t.cfg.M1.AgesS[r.ageIdx]), SentNs: req.SentNs, Peer: p.ID, Result: res,
		RttMs: rtt, ReqID: req.ID, RespBytes: size, PeerHead: p.Head()})
	switch res {
	case "held":
		t.counters.ProbeHeld.Add(1)
		if !p.IsSelf {
			r.held++
		}
	case "not_held":
		t.counters.ProbeNotHeld.Add(1)
		if !p.IsSelf {
			r.notHeld++
		}
	case "truncated":
		t.counters.ProbeTrunc.Add(1)
	case "no_reply":
		t.counters.ProbeNoReply.Add(1)
	default:
		t.counters.ProbeDisc.Add(1)
	}
	r.pending--
	if r.pending == 0 {
		t.roundDone(r)
	}
}

func (t *Tracker) roundDone(r *round) {
	t.live.Add(r.tx.class, r.ageIdx, r.held, r.held+r.notHeld, r.sentNs)
	ps := r.tx.probe
	if r.held == 0 && t.cfg.M1.AgesS[r.ageIdx] >= t.cfg.M1.StopEmptyMinAgeS {
		ps.emptyRounds++
		if ps.emptyRounds >= t.cfg.M1.StopEmptyRounds && ps.stopped == "" {
			ps.stopped = "empty"
		}
	} else if r.held > 0 {
		ps.emptyRounds = 0
	}
}

// adjustScale reduces sampling under writer back pressure and restores it when queues drain.
func (t *Tracker) adjustScale() {
	fill := t.out.MaxFill()
	s := t.Scale()
	switch {
	case fill > 0.5 && s > 0.1:
		s = max(0.1, s*0.5)
		t.log.Warn("writer back pressure: reducing M1 sample", "fill", fill, "scale", s)
	case fill < 0.2 && s < 1:
		s = min(1, s*1.25)
	}
	t.scale.Store(s)
}

// Inclusions.

func (t *Tracker) onInclusions(incl []Inclusion) {
	for _, in := range incl {
		if st := t.txs[in.Hash]; st != nil {
			st.included, st.inclNs = true, in.RecvNs
		}
		// the account nonce advanced past this nonce: forget the sender's txs up to it
		if byNonce := t.senders[in.From]; byNonce != nil {
			for n, list := range byNonce {
				// txs at this nonce other than the included one were outbid (class R); probing of
				// them continues and ends through the stop rules
				if n <= in.Nonce {
					_ = list
					delete(byNonce, n)
				}
			}
			if len(byNonce) == 0 {
				delete(t.senders, in.From)
			}
		}
		delete(t.acctCache, in.From)
	}
}

// Housekeeping (5 s): tx rows at 30 s, eviction after the TTL.

func (t *Tracker) housekeeping() {
	now := t.clock.Now()
	ttl := int64(t.cfg.TxStateTTLS) * 1e9
	warm := int64(t.cfg.M2.SessionWarmupS) * 1000
	// M1-sampled txs wait for body and sender state (the aggregator classifies from the row) until
	// 30 s after the last probe age
	m1Wait := t.ages[len(t.ages)-1] + 30e9
	cut := 0
	for i, st := range t.order {
		age := now - st.firstNs
		if !st.rowEmitted && age >= 30e9 && (!st.m1 || (st.tx != nil && st.acct != nil) || age >= m1Wait) {
			t.emitTx(st, warm)
		}
		if age >= ttl {
			cut = i + 1
			t.forget(st)
			continue
		}
		if age < 30e9 {
			break
		}
	}
	if cut > 0 {
		t.order = append([]*txState(nil), t.order[cut:]...)
	}
	t.live.Publish(now)
}

func (t *Tracker) emitTx(st *txState, warmMs int64) {
	st.rowEmitted = true
	row := TxRow{RunID: t.runID, Hash: st.hex, FirstSeenNs: st.firstNs, FirstSrc: st.firstSrc, FirstPeer: st.firstPeer,
		BodySrc: "none", Fresh: st.fresh, M2Sampled: st.m2, M1Sampled: st.m1, ClassAtSelect: st.class, Stratum: st.stratum}
	if st.tx != nil {
		tx := st.tx
		row.BodySrc = st.bodySrc
		row.BodyNs = &st.bodyNs
		ty := int32(tx.Type())
		from := strings.ToLower(st.from.Hex())
		nonce, gas := tx.Nonce(), tx.Gas()
		fee, tip := satU64(tx.GasFeeCap()), satU64(tx.GasTipCap())
		size := int32(tx.WithoutBlobTxSidecar().Size())
		val := tx.Value().String()
		row.Type, row.From, row.Nonce, row.GasLimit, row.FeeCap, row.TipCap, row.Size, row.Value =
			&ty, &from, &nonce, &gas, &fee, &tip, &size, &val
		if tx.Type() == types.BlobTxType {
			bf := satU64(tx.BlobGasFeeCap())
			nb := int32(len(tx.BlobHashes()))
			row.BlobFeeCap, row.NBlobs = &bf, &nb
		}
	}
	if st.acct != nil {
		n, pn, b, blk, ns := st.acct.Nonce, st.acct.PoolNonce, st.acct.Balance.String(), st.acct.Block, st.acct.Ns
		row.AcctNonce, row.PoolNonce, row.AcctBalance, row.StateBlock, row.StateNs = &n, &pn, &b, &blk, &ns
	}
	for id, r := range st.receipts {
		if r.sinceSes < warmMs {
			if st.m1 || st.m2 {
				t.emitAnn(st, id, r) // kept in ann (flagged by ms_since_session), not counted
			}
			continue
		}
		d := r.ns - st.firstNs
		if d <= 10e9 {
			row.NPeers10s++
		}
		if d <= 30e9 {
			row.NPeers30s++
			if r.kind == 1 {
				row.NFull30s++
			}
		}
		if st.m1 || st.m2 {
			t.emitAnn(st, id, r)
		}
	}
	t.out.Tx.Emit(row)
	if !st.m1 && !st.m2 {
		st.receipts = nil // per-peer receipts no longer needed for unsampled txs
	}
}

// expectedSize is the response size a holder adds for this tx: the decoded size, else the announced
// size, else a typical value.
func (st *txState) expectedSize() int {
	switch {
	case st.tx != nil:
		return int(st.tx.Size())
	case st.annSize > 0:
		return int(st.annSize)
	}
	return 512
}

func (t *Tracker) forget(st *txState) {
	if !st.rowEmitted {
		t.emitTx(st, int64(t.cfg.M2.SessionWarmupS)*1000)
	}
	delete(t.txs, st.hash)
	if st.tx != nil {
		if byNonce := t.senders[st.from]; byNonce != nil {
			list := byNonce[st.feat.Nonce]
			for i, y := range list {
				if y == st {
					list = append(list[:i], list[i+1:]...)
					break
				}
			}
			if len(list) == 0 {
				delete(byNonce, st.feat.Nonce)
			} else {
				byNonce[st.feat.Nonce] = list
			}
			if len(byNonce) == 0 {
				delete(t.senders, st.from)
			}
		}
	}
}

// flushAll writes tx rows for everything still in memory (orderly shutdown).
func (t *Tracker) flushAll() {
	warm := int64(t.cfg.M2.SessionWarmupS) * 1000
	for _, st := range t.order {
		if !st.rowEmitted {
			t.emitTx(st, warm)
		}
	}
}
