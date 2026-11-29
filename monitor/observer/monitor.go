package main

import (
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

// Monitor writes heartbeat rows, measures the clock offset and publishes the live
// snapshot for the dashboard.
type Monitor struct {
	cfg      *Config
	clock    *Clock
	runID    string
	out      *Streams
	reg      *Registry
	head     *HeadFollower
	tracker  *Tracker
	counters *Counters
	log      *slog.Logger

	ntpOffset, ntpRtt atomic.Int64
	ntpAt             atomic.Int64 // ns of last successful measurement, 0 = never
	diskFree          atomic.Int64
	diskWarn          atomic.Bool
	lastHB            atomic.Value // HeartbeatRow
	hsFail            func() string
}

func NewMonitor(cfg *Config, clock *Clock, runID string, out *Streams, reg *Registry, head *HeadFollower,
	tracker *Tracker, counters *Counters, log *slog.Logger) *Monitor {
	return &Monitor{cfg: cfg, clock: clock, runID: runID, out: out, reg: reg, head: head, tracker: tracker,
		counters: counters, log: log.With("comp", "monitor")}
}

func (m *Monitor) Run(stop <-chan struct{}) {
	hb := time.NewTicker(time.Duration(m.cfg.HeartbeatS) * time.Second)
	live := time.NewTicker(time.Duration(m.cfg.LiveSnapshotS) * time.Second)
	ntp := time.NewTicker(time.Duration(m.cfg.NTP.IntervalS) * time.Second)
	defer hb.Stop()
	defer live.Stop()
	defer ntp.Stop()
	go m.measureNTP()
	m.checkDisk()
	for {
		select {
		case <-stop:
			m.heartbeat()
			return
		case <-hb.C:
			m.checkDisk()
			m.heartbeat()
		case <-live.C:
			m.writeLive()
		case <-ntp.C:
			go m.measureNTP()
		}
	}
}

func (m *Monitor) measureNTP() {
	off, rtt, err := SNTPOffset(m.cfg.NTP.Server, 5*time.Second)
	if err != nil {
		m.log.Warn("sntp", "server", m.cfg.NTP.Server, "err", err)
		return
	}
	m.ntpOffset.Store(int64(off))
	m.ntpRtt.Store(int64(rtt))
	m.ntpAt.Store(m.clock.Now())
}

func (m *Monitor) checkDisk() {
	var st unix.Statfs_t
	if err := unix.Statfs(m.cfg.DataRoot, &st); err != nil {
		return
	}
	free := int64(st.Bavail) * int64(st.Bsize)
	m.diskFree.Store(free)
	warn := free < int64(m.cfg.Storage.WarnFreeGiB)<<30 ||
		m.out.Bytes.Load() > int64(float64(int64(m.cfg.Storage.BudgetGiB)<<30)*0.8)
	if warn && !m.diskWarn.Load() {
		m.log.Warn("disk budget warning", "free_gib", free>>30, "written_gib", m.out.Bytes.Load()>>30)
	}
	m.diskWarn.Store(warn)
}

func (m *Monitor) heartbeat() {
	now := m.clock.Now()
	c := m.counters
	row := HeartbeatRow{RunID: m.runID, Ns: now,
		TxNew: c.TxNew.Swap(0), TxFresh: c.TxFresh.Swap(0), TxResighted: c.TxResighted.Swap(0), TxBody: c.TxBody.Swap(0),
		TxClassified: c.TxClassified.Swap(0), Sampled: c.Sampled.Swap(0),
		HeaderReqs: c.HeaderReqs.Swap(0), HeadersServed: c.HeadersServed.Swap(0),
		ProbeRounds: c.ProbeRounds.Swap(0), ProbeReqs: c.ProbeReqs.Swap(0), ProbeHeld: c.ProbeHeld.Swap(0),
		ProbeNotHeld: c.ProbeNotHeld.Swap(0), ProbeTrunc: c.ProbeTrunc.Swap(0), ProbeNoReply: c.ProbeNoReply.Swap(0),
		ProbeDisc: c.ProbeDisc.Swap(0), FetchReqs: c.FetchReqs.Swap(0), SessionsOpened: c.SessionsOpened.Swap(0),
		SessionsClosed: c.SessionsClosed.Swap(0), HandshakeFail: c.HandshakeFail.Swap(0),
		ForkIDReject: c.ForkIDReject.Swap(0), EventDrops: c.EventDrops.Load(),
		DroppedRows: m.out.Dropped(), SampleScale: m.tracker.Scale(), MaxQueueFill: m.out.MaxFill(),
		BytesWritten: m.out.Bytes.Load(), ClockDriftNs: m.clock.Drift(),
		DiskFreeBytes: m.diskFree.Load(), DiskWarn: m.diskWarn.Load()}
	if m.hsFail != nil {
		row.HsFailReasons = m.hsFail()
	}
	for _, p := range m.reg.Snapshot() {
		if p.IsSelf {
			row.SelfConnected = true
			continue
		}
		row.Peers++
		switch p.Client {
		case "geth":
			row.PeersGeth++
		case "reth":
			row.PeersReth++
		case "nethermind":
			row.PeersNethermind++
		case "besu":
			row.PeersBesu++
		case "erigon":
			row.PeersErigon++
		default:
			row.PeersOther++
		}
	}
	if hd := m.head.Head(); hd != nil {
		row.HeadBlock = hd.Number
		row.HeadAgeMs = (now - hd.RecvNs) / 1e6
	}
	if k, err := ReadKernelClock(); err == nil {
		row.KernOffsetNs, row.KernEstErrUs, row.KernMaxErrUs, row.KernUnsynced = k.OffsetNs, k.EstErrorUs, k.MaxErrorUs, k.Unsynced
	}
	if at := m.ntpAt.Load(); at != 0 {
		off, rtt, age := m.ntpOffset.Load(), m.ntpRtt.Load(), (now-at)/1e9
		row.NtpOffsetNs, row.NtpRttNs, row.NtpAgeS = &off, &rtt, &age
	}
	m.out.Heartbeat.Emit(row)
	m.lastHB.Store(row)
}

// writeLive publishes a small JSON file for the dashboard (atomic rename).
func (m *Monitor) writeLive() {
	hb, _ := m.lastHB.Load().(HeartbeatRow)
	doc := map[string]any{
		"run_id":    m.runID,
		"ns":        m.clock.Now(),
		"heartbeat": hb,
		"live":      m.tracker.live.Snapshot(),
	}
	b, err := json.Marshal(doc)
	if err != nil {
		return
	}
	dir := filepath.Join(m.cfg.DataRoot, "live")
	_ = os.MkdirAll(dir, 0o755)
	tmp := filepath.Join(dir, "snapshot.json.tmp")
	if err := os.WriteFile(tmp, b, 0o644); err == nil {
		_ = os.Rename(tmp, filepath.Join(dir, "snapshot.json"))
	}
}
