// Command observer is the monitor of the measurement: an eth/68 and eth/69 peer that never relays
// transactions. It asks connected nodes whether they hold sampled transactions (M1), records which
// node forwarded which transaction (M2) and follows the blocks of a local reth node (M3).
package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"syscall"
	"time"

	"github.com/ethereum/go-ethereum/crypto"
	gethlog "github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/p2p/dnsdisc"
	"github.com/ethereum/go-ethereum/p2p/enode"
	"github.com/ethereum/go-ethereum/params"
)

const clientName = "MempoolObserver/v1.0.0"

var (
	gitCommit  = "unknown" // set with -ldflags "-X main.gitCommit=..."
	sourceHash = "unknown" // SHA-256 prefix over the observer sources, see build-observer.sh
)

type ecdsaKey = ecdsa.PrivateKey

func main() {
	cfgPath := flag.String("config", "/etc/mempool-consistency/config.yaml", "configuration file")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	gethlog.SetDefault(gethlog.NewLogger(gethlog.NewTerminalHandlerWithLevel(os.Stderr, gethlog.LevelWarn, false)))

	cfg, rawCfg, cfgHash, err := LoadConfig(*cfgPath)
	if err != nil {
		fatal(log, "config", err)
	}
	if err := checkDataRoot(cfg.DataRoot, log); err != nil {
		fatal(log, "data root", err)
	}

	clock := NewClock()
	runID := time.Unix(0, clock.Now()).UTC().Format("20060102T150405Z") + "-" + randHex(2)
	log = log.With("run", runID)

	key, err := loadOrCreateKey(filepath.Join(cfg.DataRoot, "state", "nodekey"))
	if err != nil {
		fatal(log, "node key", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reth := NewReth(cfg.Reth.RPCURL)

	out := OpenStreams(cfg, runID, clock, log)
	counters := &Counters{}
	reg := NewRegistry()

	var tracker *Tracker
	head := NewHeadFollower(reth, clock, runID, out, func(in []Inclusion) { tracker.OnInclusions(in) }, log)
	for {
		if err = head.Init(ctx); err == nil {
			break
		}
		log.Warn("waiting for our node", "rpc", cfg.Reth.RPCURL, "err", err)
		time.Sleep(5 * time.Second)
	}
	tracker = NewTracker(cfg, clock, runID, out, reth, reg, head, counters, log)

	selfNode, selfID := selfPeer(ctx, reth, cfg, log)
	pseudo, err := loadOrCreateIPKey(filepath.Join(cfg.DataRoot, "state", "ipkey"))
	if err != nil {
		fatal(log, "ip key", err)
	}
	eth := NewEthHandler(cfg, clock, runID, head, reth, reg, out, tracker, selfID, counters, pseudo, log)
	tracker.SetEth(eth)

	if err := writeRunInfo(cfg, runID, rawCfg, cfgHash, key, clock); err != nil {
		fatal(log, "run info", err)
	}

	dialMix := enode.NewFairMix(100 * time.Millisecond)
	srvCfg := p2p.Config{
		PrivateKey: key, MaxPeers: cfg.P2P.MaxPeers, MaxPendingPeers: cfg.P2P.MaxPendingPeers,
		DialRatio: 1, DiscoveryV4: true, DiscoveryV5: true, Name: clientName,
		BootstrapNodes: parseNodes(params.MainnetBootnodes), BootstrapNodesV5: parseNodes(params.V5Bootnodes),
		NodeDatabase: filepath.Join(cfg.DataRoot, "state", "nodedb"), ListenAddr: cfg.P2P.ListenAddr,
		Protocols: eth.Protocols(dialMix),
	}
	if selfNode != nil {
		srvCfg.StaticNodes = []*enode.Node{selfNode}
	}
	// addresses that are never contacted, see blocklist.go
	blocked, err := loadBlocklist(filepath.Join(filepath.Dir(*cfgPath), "..", "blocklist.txt"))
	if err != nil {
		fatal(log, "blocklist", err)
	}
	if len(blocked) > 0 {
		allowed := allowedNets(blocked)
		srvCfg.NetRestrict = &allowed
	}
	log.Info("blocklist", "networks", len(blocked))
	srv := &p2p.Server{Config: srvCfg}
	if err := srv.Start(); err != nil {
		fatal(log, "p2p start", err)
	}
	// Dial sources, wired as in go-ethereum's eth.setupDiscovery (eth/backend.go): discv4 records
	// carry no eth entry until their ENR is requested, so they are resolved before filtering.
	if d := srv.DiscoveryV4(); d != nil {
		resolve := func(_ context.Context, n *enode.Node) *enode.Node {
			nn, _ := d.RequestENR(n)
			return nn
		}
		it := enode.AsyncFilter(d.RandomNodes(), resolve, 16)
		dialMix.AddSource(enode.NewBufferIter(enode.Filter(it, eth.NodeFilter), 32))
	}
	if d := srv.DiscoveryV5(); d != nil {
		dialMix.AddSource(enode.NewBufferIter(enode.Filter(d.RandomNodes(), eth.NodeFilter), 32))
	}
	if cfg.P2P.DNSDiscovery {
		dns := dnsdisc.NewClient(dnsdisc.Config{})
		if it, err := dns.NewIterator(params.KnownDNSNetwork(params.MainnetGenesisHash, "all")); err == nil {
			dialMix.AddSource(it)
		} else {
			log.Warn("dns discovery", "err", err)
		}
	}
	// Known mainnet execution nodes from the crawler database (exported by the aggregator).
	dialMix.AddSource(newCandidateIter(filepath.Join(cfg.DataRoot, "state", "candidates.txt"), log))
	log.Info("observer started", "node", srv.Self().URLv4(), "config_version", cfg.ConfigVersion,
		"config_sha256", cfgHash, "git", gitCommit, "source", sourceHash, "data_root", cfg.DataRoot)

	stop := make(chan struct{})
	go head.Run(ctx, time.Duration(cfg.Reth.HeadPollMS)*time.Millisecond)
	trackerDone := make(chan struct{})
	go func() { tracker.Run(ctx); close(trackerDone) }()
	go eth.Maintain(stop)
	go eth.WatchServer(srv, stop)
	mon := NewMonitor(cfg, clock, runID, out, reg, head, tracker, counters, log)
	mon.hsFail = eth.TakeHsFail
	monDone := make(chan struct{})
	go func() { mon.Run(stop); close(monDone) }()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	s := <-sig
	log.Info("shutting down", "signal", s.String())
	close(stop)
	<-monDone
	srv.Stop() // closes all sessions; their disconnect rows are emitted
	cancel()
	<-trackerDone
	out.Close()
	log.Info("stopped", "bytes_written", out.Bytes.Load(), "dropped_rows", out.Dropped())
}

func fatal(log *slog.Logger, what string, err error) {
	log.Error("fatal: "+what, "err", err)
	os.Exit(1)
}

// checkDataRoot verifies that the root exists and is writable, and logs the free space.
func checkDataRoot(root string, log *slog.Logger) error {
	st, err := os.Stat(root)
	if err != nil {
		return err
	}
	if !st.IsDir() {
		return fmt.Errorf("%s is not a directory", root)
	}
	probe := filepath.Join(root, ".write-test")
	if err := os.WriteFile(probe, []byte("ok"), 0o644); err != nil {
		return fmt.Errorf("not writable: %w", err)
	}
	os.Remove(probe)
	for _, d := range []string{"runs", "state", "raw", "agg", "live"} {
		if err := os.MkdirAll(filepath.Join(root, d), 0o755); err != nil {
			return err
		}
	}
	var fs syscall.Statfs_t
	if syscall.Statfs(root, &fs) == nil {
		log.Info("data root", "path", root, "free_gib", (int64(fs.Bavail)*int64(fs.Bsize))>>30)
	}
	return nil
}

func loadOrCreateKey(path string) (*ecdsaKey, error) {
	if k, err := crypto.LoadECDSA(path); err == nil {
		return k, nil
	}
	k, err := crypto.GenerateKey()
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	return k, crypto.SaveECDSA(path, k)
}

// selfPeer builds the static peer for our own node at 127.0.0.1. Its answers serve only as a reference.
func selfPeer(ctx context.Context, reth *Reth, cfg *Config, log *slog.Logger) (*enode.Node, string) {
	url, err := reth.SelfEnode(ctx)
	if err != nil {
		log.Warn("self peer unavailable", "err", err)
		return nil, ""
	}
	n, err := enode.ParseV4(url)
	if err != nil {
		log.Warn("self enode", "err", err)
		return nil, ""
	}
	node := enode.NewV4(n.Pubkey(), net.ParseIP("127.0.0.1"), cfg.Reth.P2PPort, cfg.Reth.P2PPort)
	return node, node.ID().String()
}

func parseNodes(urls []string) []*enode.Node {
	var out []*enode.Node
	for _, u := range urls {
		if n, err := enode.Parse(enode.ValidSchemes, u); err == nil {
			out = append(out, n)
		}
	}
	return out
}

// writeRunInfo stores the configuration, its hash, the code version and the build info of a run.
func writeRunInfo(cfg *Config, runID string, rawCfg []byte, cfgHash string, key *ecdsaKey, clock *Clock) error {
	info := map[string]any{
		"run_id":         runID,
		"start_ns":       clock.Now(),
		"start_utc":      time.Unix(0, clock.Now()).UTC().Format(time.RFC3339Nano),
		"config_version": cfg.ConfigVersion,
		"config_sha256":  cfgHash,
		"config_yaml":    string(rawCfg),
		"git_commit":     gitCommit,
		"source_sha256":  sourceHash,
		"source_archive": "runs/src/observer-" + sourceHash + ".tar.gz",
		"node_id":        enode.PubkeyToIDV4(&key.PublicKey).String(),
		"client_name":    clientName,
	}
	if host, err := os.Hostname(); err == nil {
		info["host"] = host
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		deps := map[string]string{}
		for _, d := range bi.Deps {
			deps[d.Path] = d.Version
		}
		info["go_version"] = bi.GoVersion
		info["deps"] = deps
	}
	b, _ := json.MarshalIndent(info, "", "  ")
	path := filepath.Join(cfg.DataRoot, "runs", runID+".json")
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func randBytes(n int) []byte {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return b
}

func randHex(n int) string { return hex.EncodeToString(randBytes(n)) }
