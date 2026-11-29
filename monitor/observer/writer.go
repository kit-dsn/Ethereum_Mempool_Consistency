package main

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/parquet-go/parquet-go"
)

// Stream writes the rows of one raw stream into Parquet files, one per time window:
// <root>/raw/<name>/date=YYYY-MM-DD/<name>-<HHMMSS>-<run_id>-<seq>.parquet
// A file covers at most one window. It is written as *.tmp, fsynced and renamed, so readers
// never see a partial file; a crash loses at most the open window.
type Stream[T any] struct {
	name    string
	root    string
	runID   string
	window  time.Duration
	clock   *Clock
	ch      chan T
	dropped atomic.Int64
	bytes   *atomic.Int64
	done    chan struct{}
	seq     int
	log     *slog.Logger
}

func NewStream[T any](name, root, runID string, window time.Duration, queue int, clock *Clock, bytes *atomic.Int64, log *slog.Logger) *Stream[T] {
	s := &Stream[T]{name: name, root: root, runID: runID, window: window, clock: clock,
		ch: make(chan T, queue), bytes: bytes, done: make(chan struct{}), log: log.With("stream", name)}
	go s.loop()
	return s
}

// Emit enqueues a row without blocking. A full queue drops the row and counts it.
func (s *Stream[T]) Emit(row T) {
	select {
	case s.ch <- row:
	default:
		s.dropped.Add(1)
	}
}

func (s *Stream[T]) Dropped() int64 { return s.dropped.Load() }
func (s *Stream[T]) Fill() float64  { return float64(len(s.ch)) / float64(cap(s.ch)) }

// Close flushes queued rows and closes the open file. Safe to call once.
func (s *Stream[T]) Close() {
	close(s.ch)
	<-s.done
}

type openFile[T any] struct {
	f        *os.File
	w        *parquet.GenericWriter[T]
	tmp, dst string
	end      int64 // window end, ns
	rows     int
}

func (s *Stream[T]) loop() {
	defer close(s.done)
	var cur *openFile[T]
	buf := make([]T, 0, 1024)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()

	flush := func() {
		if len(buf) == 0 {
			return
		}
		now := s.clock.Now()
		if cur == nil || now >= cur.end {
			s.closeFile(cur)
			cur = s.openFile(now)
		}
		if cur != nil {
			if _, err := cur.w.Write(buf); err != nil {
				s.log.Error("write rows", "err", err, "rows", len(buf))
				s.dropped.Add(int64(len(buf)))
			} else {
				cur.rows += len(buf)
			}
		} else {
			s.dropped.Add(int64(len(buf)))
		}
		buf = buf[:0]
	}

	for {
		select {
		case row, ok := <-s.ch:
			if !ok {
				flush()
				s.closeFile(cur)
				return
			}
			buf = append(buf, row)
			if len(buf) == cap(buf) {
				flush()
			}
		case <-tick.C:
			flush()
			if cur != nil && s.clock.Now() >= cur.end {
				s.closeFile(cur)
				cur = nil
			}
		}
	}
}

func (s *Stream[T]) openFile(now int64) *openFile[T] {
	w := int64(s.window)
	start := now - now%w
	t := time.Unix(0, start).UTC()
	dir := filepath.Join(s.root, "raw", s.name, "date="+t.Format("2006-01-02"))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		s.log.Error("mkdir", "err", err)
		return nil
	}
	s.seq++
	base := fmt.Sprintf("%s-%s-%s-%d.parquet", s.name, t.Format("150405"), s.runID, s.seq)
	dst := filepath.Join(dir, base)
	tmp := dst + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		s.log.Error("create", "err", err)
		return nil
	}
	pw := parquet.NewGenericWriter[T](f,
		parquet.Compression(&parquet.Zstd),
		parquet.MaxRowsPerRowGroup(200_000),
	)
	return &openFile[T]{f: f, w: pw, tmp: tmp, dst: dst, end: start + w}
}

func (s *Stream[T]) closeFile(o *openFile[T]) {
	if o == nil {
		return
	}
	err := o.w.Close()
	if err == nil {
		err = o.f.Sync()
	}
	if cerr := o.f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		s.log.Error("close file", "file", o.tmp, "err", err, "rows", o.rows)
		s.dropped.Add(int64(o.rows))
		return
	}
	if err := os.Rename(o.tmp, o.dst); err != nil {
		s.log.Error("rename", "err", err)
		return
	}
	if st, err := os.Stat(o.dst); err == nil {
		s.bytes.Add(st.Size())
	}
	syncDir(filepath.Dir(o.dst))
}

func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		d.Close()
	}
}

// Streams bundles all raw streams of a run.
type Streams struct {
	Tx        *Stream[TxRow]
	Ann       *Stream[AnnRow]
	Probe     *Stream[ProbeRow]
	Round     *Stream[ProbeRoundRow]
	Block     *Stream[BlockRow]
	BlockTx   *Stream[BlockTxRow]
	Session   *Stream[SessionRow]
	Heartbeat *Stream[HeartbeatRow]
	Bytes     atomic.Int64
}

func OpenStreams(cfg *Config, runID string, clock *Clock, log *slog.Logger) *Streams {
	s := &Streams{}
	w := time.Duration(cfg.Storage.FileWindowS) * time.Second
	q := cfg.Storage.QueueRows
	r := cfg.DataRoot
	s.Tx = NewStream[TxRow]("tx", r, runID, w, q, clock, &s.Bytes, log)
	s.Ann = NewStream[AnnRow]("ann", r, runID, w, q, clock, &s.Bytes, log)
	s.Probe = NewStream[ProbeRow]("probe", r, runID, w, q, clock, &s.Bytes, log)
	s.Round = NewStream[ProbeRoundRow]("probe_round", r, runID, w, q, clock, &s.Bytes, log)
	s.Block = NewStream[BlockRow]("block", r, runID, w, q, clock, &s.Bytes, log)
	s.BlockTx = NewStream[BlockTxRow]("block_tx", r, runID, w, q, clock, &s.Bytes, log)
	s.Session = NewStream[SessionRow]("session", r, runID, w, q, clock, &s.Bytes, log)
	s.Heartbeat = NewStream[HeartbeatRow]("heartbeat", r, runID, w, q, clock, &s.Bytes, log)
	return s
}

func (s *Streams) Close() {
	var wg sync.WaitGroup
	for _, c := range []func(){s.Tx.Close, s.Ann.Close, s.Probe.Close, s.Round.Close,
		s.Block.Close, s.BlockTx.Close, s.Session.Close, s.Heartbeat.Close} {
		wg.Add(1)
		go func(f func()) { defer wg.Done(); f() }(c)
	}
	wg.Wait()
}

func (s *Streams) Dropped() int64 {
	return s.Tx.Dropped() + s.Ann.Dropped() + s.Probe.Dropped() + s.Round.Dropped() +
		s.Block.Dropped() + s.BlockTx.Dropped() + s.Session.Dropped() + s.Heartbeat.Dropped()
}

func (s *Streams) MaxFill() float64 {
	m := 0.0
	for _, f := range []float64{s.Tx.Fill(), s.Ann.Fill(), s.Probe.Fill(), s.Round.Fill(),
		s.Block.Fill(), s.BlockTx.Fill(), s.Session.Fill(), s.Heartbeat.Fill()} {
		if f > m {
			m = f
		}
	}
	return m
}
