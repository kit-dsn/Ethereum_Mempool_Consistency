package main

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/p2p"
)

// Response is a decoded PooledTransactions answer to one of our requests.
type Response struct {
	Txs    []*types.Transaction
	Bytes  int // payload size of the message
	RecvNs int64
}

// Request is one GetPooledTransactions in flight. Exactly one of OnResponse / OnFail is called.
type Request struct {
	ID         uint64
	Kind       string // probe | fetch
	Hashes     []common.Hash
	SentNs     int64
	DeadlineNs int64
	OnResponse func(*Peer, *Request, *Response)
	OnFail     func(*Peer, *Request, string) // result: no_reply | disconnected | send_error
	Meta       any                           // owner data, used only on the tracker goroutine
}

// Peer is one established eth session.
type Peer struct {
	ID         string // node id, hex without 0x
	p          *p2p.Peer
	rw         p2p.MsgReadWriter
	Version    uint
	Client     string // geth reth nethermind besu erigon other
	ClientRaw  string
	IP         string // plain address, kept in memory only
	Caps       string
	ConnectNs  int64
	IsSelf     bool
	StatusHead uint64 // head reported in Status (fixed)
	ForkID     string
	head       atomic.Uint64 // last reported head: Status, then BlockRangeUpdate

	reqID     atomic.Uint64
	mu        sync.Mutex
	inflight  map[uint64]*Request
	fetching  int // body-fetch requests in flight
	rangeSent atomic.Uint64

	msgRx, msgTx   [32]atomic.Int64 // eth messages per code over the session
	lastRx, lastTx atomic.Int32     // code of the last message received / sent, -1 none
}

func (p *Peer) noteRx(code uint64) {
	if code < uint64(len(p.msgRx)) {
		p.msgRx[code].Add(1)
	}
	p.lastRx.Store(int32(code))
}

func (p *Peer) noteTx(code uint64) {
	if code < uint64(len(p.msgTx)) {
		p.msgTx[code].Add(1)
	}
	p.lastTx.Store(int32(code))
}

// msgCounts renders per-code message counts as JSON, e.g. {"0x08":1520,"0x0a":96}.
func msgCounts(a *[32]atomic.Int64) string {
	var b strings.Builder
	b.WriteByte('{')
	for code := range a {
		if n := a[code].Load(); n > 0 {
			if b.Len() > 1 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, `"0x%02x":%d`, code, n)
		}
	}
	b.WriteByte('}')
	return b.String()
}

// Head returns the peer's last reported head block number, 0 if unknown (eth/68).
func (p *Peer) Head() uint64 { return p.head.Load() }

// RespLimit is the response size at which the peer's client truncates (Erigon: 100 KiB).
func (p *Peer) RespLimit(cfg *Config) int {
	if p.Client == "erigon" {
		return cfg.Limits.ResponseBytesErigon
	}
	return cfg.Limits.ResponseBytesDefault
}

func (p *Peer) addRequest(r *Request) {
	p.mu.Lock()
	p.inflight[r.ID] = r
	if r.Kind == "fetch" {
		p.fetching++
	}
	p.mu.Unlock()
}

// takeRequest removes and returns the request with this ID, if still in flight.
func (p *Peer) takeRequest(id uint64) *Request {
	p.mu.Lock()
	defer p.mu.Unlock()
	r := p.inflight[id]
	if r != nil {
		delete(p.inflight, id)
		if r.Kind == "fetch" {
			p.fetching--
		}
	}
	return r
}

// expired removes and returns requests whose deadline passed.
func (p *Peer) expired(now int64) []*Request {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []*Request
	for id, r := range p.inflight {
		if now >= r.DeadlineNs {
			delete(p.inflight, id)
			if r.Kind == "fetch" {
				p.fetching--
			}
			out = append(out, r)
		}
	}
	return out
}

func (p *Peer) drain() []*Request {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]*Request, 0, len(p.inflight))
	for _, r := range p.inflight {
		out = append(out, r)
	}
	p.inflight = map[uint64]*Request{}
	p.fetching = 0
	return out
}

func (p *Peer) Fetching() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.fetching
}

// Registry holds all established sessions.
type Registry struct {
	mu    sync.RWMutex
	peers map[string]*Peer
}

func NewRegistry() *Registry { return &Registry{peers: map[string]*Peer{}} }

func (r *Registry) Add(p *Peer) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.peers[p.ID]; dup {
		return false
	}
	r.peers[p.ID] = p
	return true
}

func (r *Registry) Remove(p *Peer) {
	r.mu.Lock()
	if r.peers[p.ID] == p {
		delete(r.peers, p.ID)
	}
	r.mu.Unlock()
}

func (r *Registry) Get(id string) *Peer {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.peers[id]
}

// Snapshot returns all peers sorted by ID (stable iteration).
func (r *Registry) Snapshot() []*Peer {
	r.mu.RLock()
	out := make([]*Peer, 0, len(r.peers))
	for _, p := range r.peers {
		out = append(out, p)
	}
	r.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// normalizeClient maps a devp2p Hello client string to one of the five analysed clients.
func normalizeClient(name string) string {
	first := strings.ToLower(strings.SplitN(name, "/", 2)[0])
	switch {
	case first == "geth":
		return "geth"
	case first == "reth":
		return "reth"
	case first == "nethermind":
		return "nethermind"
	case first == "besu":
		return "besu"
	case strings.HasPrefix(first, "erigon"):
		return "erigon"
	}
	return "other"
}
