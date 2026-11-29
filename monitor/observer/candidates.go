package main

import (
	"bufio"
	"encoding/hex"
	"log/slog"
	"math/rand"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/p2p/enode"
)

// candidateIter is an endless dial source over the node list exported from the crawler database
// (<data_root>/state/candidates.txt, one "pubkey ip tcp udp" per line). The file is re-read every
// 10 minutes; each pass visits all candidates in random order. The go-ethereum dial scheduler
// rate-limits redials of the same node, so cycling does not hammer anyone.
type candidateIter struct {
	path   string
	log    *slog.Logger
	mu     sync.Mutex
	nodes  []*enode.Node
	loaded time.Time
	pos    int
	cur    *enode.Node
	closed chan struct{}
	once   sync.Once
}

func newCandidateIter(path string, log *slog.Logger) *candidateIter {
	return &candidateIter{path: path, log: log.With("comp", "candidates"), closed: make(chan struct{})}
}

func (c *candidateIter) Next() bool {
	for {
		select {
		case <-c.closed:
			return false
		default:
		}
		c.mu.Lock()
		if time.Since(c.loaded) > 10*time.Minute {
			c.reload()
		}
		if c.pos < len(c.nodes) {
			c.cur = c.nodes[c.pos]
			c.pos++
			c.mu.Unlock()
			return true
		}
		if len(c.nodes) > 0 {
			rand.Shuffle(len(c.nodes), func(i, j int) { c.nodes[i], c.nodes[j] = c.nodes[j], c.nodes[i] })
			c.pos = 0
			c.mu.Unlock()
			continue
		}
		c.mu.Unlock()
		select { // no candidates yet: wait for the file
		case <-c.closed:
			return false
		case <-time.After(30 * time.Second):
		}
	}
}

func (c *candidateIter) Node() *enode.Node { return c.cur }
func (c *candidateIter) Close()            { c.once.Do(func() { close(c.closed) }) }

func (c *candidateIter) reload() {
	c.loaded = time.Now()
	f, err := os.Open(c.path)
	if err != nil {
		return
	}
	defer f.Close()
	var nodes []*enode.Node
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if n := parseCandidate(sc.Text()); n != nil {
			nodes = append(nodes, n)
		}
	}
	rand.Shuffle(len(nodes), func(i, j int) { nodes[i], nodes[j] = nodes[j], nodes[i] })
	c.nodes, c.pos = nodes, 0
	c.log.Info("candidates loaded", "n", len(nodes))
}

// parseCandidate parses "pubkey ip tcp udp"; pubkey is 128 hex (uncompressed, no 04 prefix) or
// 66 hex (compressed).
func parseCandidate(line string) *enode.Node {
	f := strings.Fields(line)
	if len(f) != 4 {
		return nil
	}
	raw, err := hex.DecodeString(strings.TrimPrefix(f[0], "0x"))
	if err != nil {
		return nil
	}
	var pub []byte
	switch len(raw) {
	case 64:
		pub = append([]byte{4}, raw...)
	case 33:
		k, err := crypto.DecompressPubkey(raw)
		if err != nil {
			return nil
		}
		pub = crypto.FromECDSAPub(k)
	default:
		return nil
	}
	key, err := crypto.UnmarshalPubkey(pub)
	if err != nil {
		return nil
	}
	ip := net.ParseIP(f[1])
	tcp, e1 := strconv.Atoi(f[2])
	udp, e2 := strconv.Atoi(f[3])
	if ip == nil || e1 != nil || e2 != nil || tcp <= 0 {
		return nil
	}
	return enode.NewV4(key, ip, tcp, udp)
}
