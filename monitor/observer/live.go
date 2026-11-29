package main

import "sync/atomic"

// LiveStats keeps the last 10 minutes of completed probe rounds for the live dashboard view.
// Add and Publish run on the tracker goroutine; Snapshot may be read from any goroutine.
// The class used here is the class at selection time; the aggregator re-evaluates classes at
// probe time for all published metrics. This view is only a live indication.
type LiveStats struct {
	ages   []float64
	rounds []liveRound
	snap   atomic.Value // LiveSnapshot
}

type liveRound struct {
	ns       int64
	class    string
	ageIdx   int
	held     int
	answered int
}

type LiveCoverage struct {
	Class    string    `json:"class"`
	AgesS    []float64 `json:"ages_s"`
	Mean     []float64 `json:"mean"` // mean per-tx coverage, -1 if no data
	NTx      []int     `json:"n_tx"` // probe rounds with at least one answer
	NAnswers []int     `json:"n_answers"`
}

type LiveSnapshot struct {
	WindowS  int            `json:"window_s"`
	Coverage []LiveCoverage `json:"coverage"`
}

func NewLiveStats(cfg *Config) *LiveStats {
	l := &LiveStats{ages: cfg.M1.AgesS}
	l.snap.Store(LiveSnapshot{WindowS: 600})
	return l
}

func (l *LiveStats) Add(class string, ageIdx, held, answered int, ns int64) {
	if answered == 0 {
		return
	}
	l.rounds = append(l.rounds, liveRound{ns: ns, class: class, ageIdx: ageIdx, held: held, answered: answered})
}

func (l *LiveStats) Publish(now int64) {
	cut := now - 600e9
	i := 0
	for i < len(l.rounds) && l.rounds[i].ns < cut {
		i++
	}
	l.rounds = l.rounds[i:]
	byClass := map[string]*LiveCoverage{}
	sums := map[string][]float64{}
	for _, r := range l.rounds {
		c := byClass[r.class]
		if c == nil {
			c = &LiveCoverage{Class: r.class, AgesS: l.ages, Mean: make([]float64, len(l.ages)),
				NTx: make([]int, len(l.ages)), NAnswers: make([]int, len(l.ages))}
			byClass[r.class] = c
			sums[r.class] = make([]float64, len(l.ages))
		}
		sums[r.class][r.ageIdx] += float64(r.held) / float64(r.answered)
		c.NTx[r.ageIdx]++
		c.NAnswers[r.ageIdx] += r.answered
	}
	snap := LiveSnapshot{WindowS: 600}
	for _, cls := range []string{ClassE, ClassN, ClassF, ClassU, ClassR} {
		c := byClass[cls]
		if c == nil {
			continue
		}
		for k := range c.Mean {
			if c.NTx[k] > 0 {
				c.Mean[k] = sums[cls][k] / float64(c.NTx[k])
			} else {
				c.Mean[k] = -1
			}
		}
		snap.Coverage = append(snap.Coverage, *c)
	}
	l.snap.Store(snap)
}

func (l *LiveStats) Snapshot() LiveSnapshot { return l.snap.Load().(LiveSnapshot) }
