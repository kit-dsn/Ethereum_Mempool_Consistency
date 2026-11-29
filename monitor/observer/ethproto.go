package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/forkid"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/p2p/enode"
	"github.com/ethereum/go-ethereum/p2p/enr"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/rlp"
)

// eth wire message codes (identical for eth/68 and eth/69; eth/69 adds BlockRangeUpdate).
const (
	msgStatus            = 0x00
	msgNewBlockHashes    = 0x01
	msgTransactions      = 0x02
	msgGetBlockHeaders   = 0x03
	msgBlockHeaders      = 0x04
	msgGetBlockBodies    = 0x05
	msgBlockBodies       = 0x06
	msgNewBlock          = 0x07
	msgNewPooledTxHashes = 0x08
	msgGetPooledTxs      = 0x09
	msgPooledTxs         = 0x0a
	msgGetReceipts       = 0x0f
	msgReceipts          = 0x10
	msgBlockRangeUpdate  = 0x11
	maxMessageSize       = 10 * 1024 * 1024
)

// mainnetTTD is the terminal total difficulty; eth/68 Status carries a total difficulty, which is
// constant after the merge.
var mainnetTTD, _ = new(big.Int).SetString("58750003716598352816469", 10)

type status68 struct {
	ProtocolVersion uint32
	NetworkID       uint64
	TD              *big.Int
	Head            common.Hash
	Genesis         common.Hash
	ForkID          forkid.ID
}

type status69 struct {
	ProtocolVersion uint32
	NetworkID       uint64
	Genesis         common.Hash
	ForkID          forkid.ID
	EarliestBlock   uint64
	LatestBlock     uint64
	LatestBlockHash common.Hash
}

type blockRange struct {
	EarliestBlock   uint64
	LatestBlock     uint64
	LatestBlockHash common.Hash
}

type announcement struct {
	Types  []byte
	Sizes  []uint32
	Hashes []common.Hash
}

type reqHeader struct {
	ReqID uint64
	Rest  []rlp.RawValue `rlp:"tail"`
}

type pooledTxs struct {
	ReqID uint64
	Txs   []*types.Transaction
}

type getPooled struct {
	ReqID  uint64
	Hashes []common.Hash
}

type emptyReply struct {
	ReqID uint64
	Items []rlp.RawValue
}

// headerQuery is a GetBlockHeaders query; Origin is a hash (32-byte string) or a block number.
type headerQuery struct {
	Origin  rlp.RawValue
	Amount  uint64
	Skip    uint64
	Reverse bool
}

type getHeaders struct {
	ReqID uint64
	Query headerQuery
}

// chainView implements forkid.Blockchain using our node's head.
type chainView struct {
	genesis *types.Block
	head    func() *HeadInfo
}

func (c *chainView) Config() *params.ChainConfig { return params.MainnetChainConfig }
func (c *chainView) Genesis() *types.Block       { return c.genesis }
func (c *chainView) CurrentHeader() *types.Header {
	h := c.head()
	if h == nil {
		return c.genesis.Header()
	}
	return &types.Header{Number: new(big.Int).SetUint64(h.Number), Time: h.Time}
}

// EthHandler owns the eth sessions of the observer.
type EthHandler struct {
	cfg      *Config
	clock    *Clock
	runID    string
	head     *HeadFollower
	reth     *Reth
	hdrSem   chan struct{} // bounds concurrent header lookups
	chain    *chainView
	filter   forkid.Filter
	reg      *Registry
	out      *Streams
	tracker  *Tracker
	selfID   string
	log      *slog.Logger
	counters *Counters
	pseudo   *pseudonymizer

	closing sync.Map // peer id -> *Peer whose session ended and waits for the server's drop reason
	hsClose sync.Map // peer id -> fallback reason, for failed handshakes waiting for the drop reason
	hsMu    sync.Mutex
	hsFail  map[string]int64 // handshake failure reasons since the last heartbeat
}

// Counters are reported in the heartbeat. Values are deltas since the last heartbeat unless noted.
type Counters struct {
	SessionsOpened, SessionsClosed, HandshakeFail, ForkIDReject  atomic.Int64
	ProbeReqs, ProbeRounds, FetchReqs                            atomic.Int64
	ProbeHeld, ProbeNotHeld, ProbeTrunc, ProbeNoReply, ProbeDisc atomic.Int64
	TxNew, TxFresh, TxResighted, TxBody, TxClassified, Sampled   atomic.Int64
	HeaderReqs, HeadersServed                                    atomic.Int64
	EventDrops                                                   atomic.Int64 // cumulative
}

func NewEthHandler(cfg *Config, clock *Clock, runID string, head *HeadFollower, reth *Reth, reg *Registry,
	out *Streams, tracker *Tracker, selfID string, counters *Counters, pseudo *pseudonymizer, log *slog.Logger) *EthHandler {
	cv := &chainView{genesis: core.DefaultGenesisBlock().ToBlock(), head: head.Head}
	return &EthHandler{cfg: cfg, clock: clock, runID: runID, head: head, reth: reth, hdrSem: make(chan struct{}, 4), chain: cv,
		filter: forkid.NewFilter(cv), reg: reg, out: out, tracker: tracker, selfID: selfID,
		counters: counters, pseudo: pseudo, log: log.With("comp", "eth"), hsFail: map[string]int64{}}
}

// enrEntry is the "eth" ENR entry (EIP-2124 fork ID), as in go-ethereum eth/protocols/eth.
type enrEntry struct {
	ForkID forkid.ID
	Rest   []rlp.RawValue `rlp:"tail"`
}

func (e enrEntry) ENRKey() string { return "eth" }

func (h *EthHandler) forkID() forkid.ID {
	hd := h.head.Head()
	return forkid.NewID(params.MainnetChainConfig, h.chain.genesis, hd.Number, hd.Time)
}

// NodeFilter accepts discovered nodes that advertise a compatible mainnet eth fork ID.
func (h *EthHandler) NodeFilter(n *enode.Node) bool {
	var e enrEntry
	if n.Load(&e) != nil {
		return false
	}
	return h.filter(e.ForkID) == nil
}

// Protocols returns the eth protocol versions the observer offers.
func (h *EthHandler) Protocols(dial enode.Iterator) []p2p.Protocol {
	var ps []p2p.Protocol
	for _, v := range h.cfg.P2P.EthVersions {
		v := v
		length := uint64(17)
		if v >= 69 {
			length = 18
		}
		ps = append(ps, p2p.Protocol{
			Name: "eth", Version: v, Length: length,
			Run:            func(p *p2p.Peer, rw p2p.MsgReadWriter) error { return h.run(v, p, rw) },
			DialCandidates: dial,
			Attributes:     []enr.Entry{enrEntry{ForkID: h.forkID()}},
		})
	}
	return ps
}

func (h *EthHandler) handshake(v uint, p *p2p.Peer, rw p2p.MsgReadWriter) (uint64, forkid.ID, error) {
	hd := h.head.Head()
	genesis := h.chain.genesis.Hash()
	fid := h.forkID()
	errc := make(chan error, 2)
	go func() {
		if v >= 69 {
			errc <- p2p.Send(rw, msgStatus, &status69{ProtocolVersion: uint32(v), NetworkID: 1, Genesis: genesis,
				ForkID: fid, EarliestBlock: hd.Number, LatestBlock: hd.Number, LatestBlockHash: hd.Hash})
		} else {
			errc <- p2p.Send(rw, msgStatus, &status68{ProtocolVersion: uint32(v), NetworkID: 1, TD: mainnetTTD,
				Head: hd.Hash, Genesis: genesis, ForkID: fid})
		}
	}()
	var (
		remHead uint64
		remFork forkid.ID
	)
	go func() {
		msg, err := rw.ReadMsg()
		if err != nil {
			errc <- err
			return
		}
		defer msg.Discard()
		if msg.Code != msgStatus {
			errc <- fmt.Errorf("first message 0x%x, want status", msg.Code)
			return
		}
		var network uint64
		var gen common.Hash
		if v >= 69 {
			var s status69
			if err := msg.Decode(&s); err != nil {
				errc <- err
				return
			}
			network, gen, remFork, remHead = s.NetworkID, s.Genesis, s.ForkID, s.LatestBlock
		} else {
			var s status68
			if err := msg.Decode(&s); err != nil {
				errc <- err
				return
			}
			network, gen, remFork = s.NetworkID, s.Genesis, s.ForkID
		}
		switch {
		case network != 1:
			errc <- fmt.Errorf("network %d", network)
		case gen != genesis:
			errc <- errors.New("genesis mismatch")
		default:
			if err := h.filter(remFork); err != nil {
				h.counters.ForkIDReject.Add(1)
				errc <- fmt.Errorf("forkid: %w", err)
				return
			}
			errc <- nil
		}
	}()
	timeout := time.NewTimer(time.Duration(h.cfg.P2P.StatusTimeoutS) * time.Second)
	defer timeout.Stop()
	for i := 0; i < 2; i++ {
		select {
		case err := <-errc:
			if err != nil {
				return 0, remFork, err
			}
		case <-timeout.C:
			return 0, remFork, errors.New("status timeout")
		}
	}
	return remHead, remFork, nil
}

func (h *EthHandler) run(v uint, p *p2p.Peer, rw p2p.MsgReadWriter) error {
	remHead, fid, err := h.handshake(v, p, rw)
	if err != nil {
		h.counters.HandshakeFail.Add(1)
		// A remote that is full usually closes the connection while our Status is in flight, so
		// err is often just EOF. The server's drop event carries the devp2p reason; wait for it.
		id := p.ID().String()
		h.hsClose.Store(id, err)
		go func() {
			time.Sleep(3 * time.Second)
			if v, ok := h.hsClose.LoadAndDelete(id); ok {
				h.noteHsFail(v.(error))
			}
		}()
		return err
	}
	caps := make([]string, 0, len(p.Caps()))
	for _, c := range p.Caps() {
		caps = append(caps, c.String())
	}
	ip := ""
	if a := p.RemoteAddr(); a != nil {
		ip = a.String()
		if i := strings.LastIndex(ip, ":"); i > 0 {
			ip = ip[:i]
		}
	}
	id := p.ID().String()
	peer := &Peer{ID: id, p: p, rw: rw, Version: v, ClientRaw: p.Fullname(), Client: normalizeClient(p.Fullname()),
		IP: ip, Caps: strings.Join(caps, ","), ConnectNs: h.clock.Now(), IsSelf: id == h.selfID,
		StatusHead: remHead, ForkID: fmt.Sprintf("%x/%d", fid.Hash, fid.Next), inflight: map[uint64]*Request{}}
	peer.head.Store(remHead)
	peer.lastRx.Store(-1)
	peer.lastTx.Store(-1)
	if hd := h.head.Head(); hd != nil {
		peer.rangeSent.Store(hd.Number)
	}
	if !h.reg.Add(peer) {
		return errors.New("duplicate session")
	}
	h.counters.SessionsOpened.Add(1)
	h.out.Session.Emit(h.sessionRow(peer, "connect", peer.ConnectNs, ""))
	reason := "unknown"
	defer func() {
		h.reg.Remove(peer)
		for _, r := range peer.drain() {
			r.OnFail(peer, r, "disconnected")
		}
		h.counters.SessionsClosed.Add(1)
		// The devp2p disconnect reason arrives afterwards as a server drop event (WatchServer).
		// Fall back to the read error if no event arrives within 3 s.
		ns := h.clock.Now()
		h.closing.Store(peer.ID, peer)
		go func() {
			time.Sleep(3 * time.Second)
			if _, ok := h.closing.LoadAndDelete(peer.ID); ok {
				h.out.Session.Emit(h.sessionRow(peer, "disconnect", ns, reason))
			}
		}()
	}()
	err = h.loop(peer)
	if err != nil {
		reason = err.Error()
	}
	return err
}

func (h *EthHandler) sessionRow(p *Peer, event string, ns int64, reason string) SessionRow {
	row := SessionRow{RunID: h.runID, Event: event, Peer: p.ID, Ns: ns, ConnectNs: p.ConnectNs, IP: h.pseudo.IP(p.IP),
		ClientName: p.Client, ClientRaw: p.ClientRaw, Caps: p.Caps, EthVersion: int32(p.Version),
		StatusHead: p.StatusHead, StatusForkID: p.ForkID, IsSelf: p.IsSelf, Reason: h.pseudo.Text(reason), LastRx: -1, LastTx: -1}
	if event == "disconnect" {
		row.MsgsRx, row.MsgsTx = msgCounts(&p.msgRx), msgCounts(&p.msgTx)
		row.LastRx, row.LastTx = p.lastRx.Load(), p.lastTx.Load()
	}
	return row
}

// send writes one eth message and counts it for the session row.
func (h *EthHandler) send(p *Peer, code uint64, data any) error {
	err := p2p.Send(p.rw, code, data)
	if err == nil {
		p.noteTx(code)
	}
	return err
}

// serveHeaders answers a GetBlockHeaders query from our node's chain. Besu disconnects
// a peer that does not return the header of the head it announced in Status
// (ChainHeadTracker.getBestHeaderFromPeer). At most p2p.serve_headers_max headers, none above our
// head; fewer when headers are missing, as the protocol allows.
func (h *EthHandler) serveHeaders(q *headerQuery) []rlp.RawValue {
	h.counters.HeaderReqs.Add(1)
	limit := min(q.Amount, uint64(h.cfg.P2P.ServeHeadersMax))
	hd := h.head.Head()
	if limit == 0 || hd == nil {
		return nil
	}
	select {
	case h.hdrSem <- struct{}{}:
		defer func() { <-h.hdrSem }()
	default:
		return nil // lookups already in progress: answer empty rather than stall the session
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var out []rlp.RawValue
	var num uint64
	var hash common.Hash
	if rlp.DecodeBytes(q.Origin, &hash) == nil {
		raws, err := h.reth.RawHeaders(ctx, []any{hash})
		if err != nil || raws[0] == nil {
			return nil
		}
		var hdr types.Header
		if rlp.DecodeBytes(raws[0], &hdr) != nil {
			return nil
		}
		out, num = append(out, raws[0]), hdr.Number.Uint64()
	} else if rlp.DecodeBytes(q.Origin, &num) != nil {
		return nil
	}
	var ids []any
	if out == nil {
		if num > hd.Number {
			return nil
		}
		ids = append(ids, hexutil.Uint64(num))
	}
	step := q.Skip + 1 // 0 after overflow
	for k := num; uint64(len(out)+len(ids)) < limit && step != 0; {
		if q.Reverse {
			if k < step {
				break
			}
			k -= step
		} else {
			if k+step < k || k+step > hd.Number {
				break
			}
			k += step
		}
		ids = append(ids, hexutil.Uint64(k))
	}
	if len(ids) > 0 {
		raws, err := h.reth.RawHeaders(ctx, ids)
		if err == nil {
			for _, r := range raws {
				if r == nil {
					break // a gap ends the answer
				}
				out = append(out, r)
			}
		}
	}
	h.counters.HeadersServed.Add(int64(len(out)))
	return out
}

func (h *EthHandler) loop(peer *Peer) error {
	for {
		msg, err := peer.rw.ReadMsg()
		if err != nil {
			return err
		}
		now := h.clock.Now()
		peer.noteRx(msg.Code)
		if msg.Size > maxMessageSize {
			msg.Discard()
			return fmt.Errorf("message too large: %d", msg.Size)
		}
		switch msg.Code {
		case msgTransactions:
			var txs []*types.Transaction
			if err := msg.Decode(&txs); err != nil {
				return fmt.Errorf("transactions: %w", err)
			}
			h.tracker.OnFull(peer, txs, now)
		case msgNewPooledTxHashes:
			var a announcement
			if err := msg.Decode(&a); err != nil {
				return fmt.Errorf("announcement: %w", err)
			}
			if len(a.Hashes) != len(a.Types) || len(a.Hashes) != len(a.Sizes) {
				return errors.New("announcement: field length mismatch")
			}
			h.tracker.OnAnnounce(peer, &a, now)
		case msgPooledTxs:
			size := int(msg.Size)
			var r pooledTxs
			if err := msg.Decode(&r); err != nil {
				return fmt.Errorf("pooled transactions: %w", err)
			}
			if req := peer.takeRequest(r.ReqID); req != nil {
				req.OnResponse(peer, req, &Response{Txs: r.Txs, Bytes: size, RecvNs: now})
			}
		case msgGetBlockHeaders:
			var q getHeaders
			if err := msg.Decode(&q); err != nil {
				return fmt.Errorf("request 0x%x: %w", msg.Code, err)
			}
			items := h.serveHeaders(&q.Query)
			if items == nil {
				items = []rlp.RawValue{}
			}
			if err := h.send(peer, msgBlockHeaders, &emptyReply{ReqID: q.ReqID, Items: items}); err != nil {
				return err
			}
		case msgGetBlockBodies, msgGetReceipts, msgGetPooledTxs:
			// we hold no bodies, receipts or pool, so the answers are empty
			var hdr reqHeader
			err := msg.Decode(&hdr)
			if err != nil {
				return fmt.Errorf("request 0x%x: %w", msg.Code, err)
			}
			reply := map[uint64]uint64{msgGetBlockBodies: msgBlockBodies, msgGetReceipts: msgReceipts,
				msgGetPooledTxs: msgPooledTxs}[msg.Code]
			if err := h.send(peer, reply, &emptyReply{ReqID: hdr.ReqID, Items: []rlp.RawValue{}}); err != nil {
				return err
			}
		case msgBlockRangeUpdate:
			var br blockRange
			if err := msg.Decode(&br); err == nil {
				peer.head.Store(br.LatestBlock)
			}
		default: // NewBlockHashes, NewBlock, responses we did not ask for, unknown codes
			msg.Discard()
		}
	}
}

// WatchServer turns server drop events into session disconnect rows with the devp2p reason.
func (h *EthHandler) WatchServer(srv *p2p.Server, stop <-chan struct{}) {
	ch := make(chan *p2p.PeerEvent, 1024)
	sub := srv.SubscribeEvents(ch)
	defer sub.Unsubscribe()
	for {
		select {
		case <-stop:
			return
		case ev := <-ch:
			if ev.Type != p2p.PeerEventTypeDrop {
				continue
			}
			if v, ok := h.hsClose.LoadAndDelete(ev.Peer.String()); ok {
				err := v.(error)
				if ev.Error != "" && (err.Error() == "EOF" || strings.Contains(err.Error(), "closed")) {
					err = errors.New("remote: " + ev.Error)
				}
				h.noteHsFail(err)
				continue
			}
			if v, ok := h.closing.LoadAndDelete(ev.Peer.String()); ok {
				p := v.(*Peer)
				h.out.Session.Emit(h.sessionRow(p, "disconnect", h.clock.Now(), ev.Error))
			}
		}
	}
}

// noteHsFail counts a handshake failure under a normalised reason.
func (h *EthHandler) noteHsFail(err error) {
	r := h.pseudo.Text(err.Error())
	switch {
	case strings.HasPrefix(r, "forkid"):
		r = "forkid"
	case strings.HasPrefix(r, "network"):
		r = "network"
	case strings.HasPrefix(r, "first message"):
		r = "unexpected first message"
	case strings.Contains(r, "rlp"):
		r = "status decode"
	}
	if len(r) > 60 {
		r = r[:60]
	}
	h.hsMu.Lock()
	h.hsFail[r]++
	h.hsMu.Unlock()
}

// TakeHsFail returns the failure histogram as JSON and resets it.
func (h *EthHandler) TakeHsFail() string {
	h.hsMu.Lock()
	m := h.hsFail
	h.hsFail = map[string]int64{}
	h.hsMu.Unlock()
	b, _ := json.Marshal(m)
	return string(b)
}

// SendGetPooled sends one GetPooledTransactions and registers it as in flight.
func (h *EthHandler) SendGetPooled(p *Peer, r *Request) error {
	r.ID = p.reqID.Add(1)
	r.SentNs = h.clock.Now()
	r.DeadlineNs = r.SentNs + int64(time.Duration(h.cfg.M1.ReplyTimeoutS)*time.Second)
	p.addRequest(r)
	if err := h.send(p, msgGetPooledTxs, &getPooled{ReqID: r.ID, Hashes: r.Hashes}); err != nil {
		if p.takeRequest(r.ID) != nil {
			r.OnFail(p, r, "send_error")
		}
		return err
	}
	return nil
}

// Maintain expires timed-out requests and sends BlockRangeUpdate on eth/69 sessions every 32 blocks.
func (h *EthHandler) Maintain(stop <-chan struct{}) {
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
		}
		now := h.clock.Now()
		hd := h.head.Head()
		for _, p := range h.reg.Snapshot() {
			for _, r := range p.expired(now) {
				r.OnFail(p, r, "no_reply")
			}
			if hd != nil && p.Version >= 69 && hd.Number >= p.rangeSent.Load()+32 {
				p.rangeSent.Store(hd.Number)
				go h.send(p, msgBlockRangeUpdate, &blockRange{EarliestBlock: hd.Number, LatestBlock: hd.Number, LatestBlockHash: hd.Hash})
			}
		}
	}
}
