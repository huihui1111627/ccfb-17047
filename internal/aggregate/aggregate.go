// Package aggregate maintains streaming, bounded-memory rollups of analyzed
// chains. State is keyed by (period, urgency, service): the footprint grows
// with the number of distinct services/steps, never with chain count.
// Detailed chains are kept only as a bounded reservoir sample per bucket.
package aggregate

import (
	"math/rand"
	"sort"

	"traceanalyzer/internal/analyzer"
)

// ServiceStat is one rolled-up service row in one (period, urgency) bucket.
type ServiceStat struct {
	Service         string `json:"service"`
	Step            string `json:"step,omitempty"`
	Chains          int64  `json:"chains"`          // chains that called the service
	CriticalChains  int64  `json:"critical_chains"` // chains where the service was on the critical path
	Calls           int64  `json:"calls"`
	CriticalCalls   int64  `json:"critical_calls"`
	CriticalMs      int64  `json:"critical_ms"` // useful work on the critical path
	ParallelMs      int64  `json:"parallel_ms"`
	QueueMs         int64  `json:"queue_ms"`
	QueueCriticalMs int64  `json:"queue_critical_ms"`
	RetryWasteMs    int64  `json:"retry_waste_ms"`
	WasteCriticalMs int64  `json:"retry_waste_critical_ms"`
	// Speedup2xMs answers requirement 6: if this service's own critical work
	// became twice as fast, how many ms of total chain duration would be
	// saved, summed over chains where it actually blocks the path.
	Speedup2xMs int64 `json:"speedup_2x_ms"`
	// SpeedupQueue2xMs / SpeedupWasteElimMs give the same counterfactual
	// for halving queue wait and eliminating retry waste.
	SpeedupQueue2xMs   int64 `json:"speedup_queue_2x_ms"`
	SpeedupWasteElimMs int64 `json:"speedup_waste_elim_ms"`
}

// OnCriticalMs is the service's total blocking time in a bucket.
func (s ServiceStat) OnCriticalMs() int64 {
	return s.CriticalMs + s.QueueCriticalMs + s.WasteCriticalMs
}

// BucketStats holds one period's rollup.
type BucketStats struct {
	Period          string                  `json:"period"`
	Urgency         string                  `json:"urgency"`
	ChainCount      int64                   `json:"chain_count"`
	CompleteChains  int64                   `json:"complete_chains"`
	DurationMs      int64                   `json:"duration_ms"`      // summed total wall time
	CriticalMs      int64                   `json:"critical_path_ms"` // summed critical path length
	QueueMs         int64                   `json:"queue_ms"`
	RetryWasteMs    int64                   `json:"retry_waste_ms"`
	ParallelMs      int64                   `json:"parallel_ms"`
	ConfidenceCount map[string]int64        `json:"confidence_count"`
	Services        map[string]*ServiceStat `json:"-"`
	Ranked          []ServiceStat           `json:"ranked"`
}

// ServiceChange compares one service across two periods.
type ServiceChange struct {
	Service     string `json:"service"`
	Step        string `json:"step,omitempty"`
	BeforeMs    int64  `json:"before_critical_ms"`
	AfterMs     int64  `json:"after_critical_ms"`
	DeltaMs     int64  `json:"delta_ms"`
	BeforeRank  int    `json:"before_rank"`
	AfterRank   int    `json:"after_rank"`
	RankDelta   int    `json:"rank_delta"` // positive = moved up (worse) in the ranking
	BeforeSpeed int64  `json:"before_speedup_2x_ms"`
	AfterSpeed  int64  `json:"after_speedup_2x_ms"`
}

// Comparison is the requirement-7/time-range diff view.
type Comparison struct {
	BeforePeriod string          `json:"before_period"`
	AfterPeriod  string          `json:"after_period"`
	Urgency      string          `json:"urgency"`
	Changes      []ServiceChange `json:"changes"` // sorted by |delta| desc
}

// Aggregator is the streaming rollup.
type Aggregator struct {
	buckets     map[string]*BucketStats // key period|urgency
	sampleLimit int
	sampleRand  *rand.Rand
	samples     map[string][]string // bucket key -> trace ids kept
	results     map[string]analyzer.TraceResult
	sampleSeen  map[string]int64
}

// New builds an Aggregator. reservoir is the max detailed chains retained
// per (period, urgency) bucket.
func New(reservoir int, seed int64) *Aggregator {
	if reservoir <= 0 {
		reservoir = 500
	}
	return &Aggregator{
		buckets:     map[string]*BucketStats{},
		sampleLimit: reservoir,
		sampleRand:  rand.New(rand.NewSource(seed)),
		samples:     map[string][]string{},
		results:     map[string]analyzer.TraceResult{},
		sampleSeen:  map[string]int64{},
	}
}

func bucketKey(period, urgency string) string { return period + "|" + urgency }

func (g *Aggregator) bucket(period, urgency string) *BucketStats {
	k := bucketKey(period, urgency)
	b := g.buckets[k]
	if b == nil {
		b = &BucketStats{
			Period:          period,
			Urgency:         urgency,
			ConfidenceCount: map[string]int64{},
			Services:        map[string]*ServiceStat{},
		}
		g.buckets[k] = b
	}
	return b
}

// Add ingests one analyzed chain. O(services on chain); no chain-scoped
// accumulation beyond the bounded reservoirs.
func (g *Aggregator) Add(r analyzer.TraceResult) {
	period := r.DayBucket
	if period == "" {
		period = "unknown"
	}
	urgency := r.Urgency
	if urgency == "" {
		urgency = "unknown"
	}
	b := g.bucket(period, urgency)
	b.ChainCount++
	if r.Complete {
		b.CompleteChains++
	}
	b.ConfidenceCount[r.Confidence]++
	b.DurationMs += r.DurationMs
	b.CriticalMs += r.CriticalMs

	seen := map[string]bool{}
	critSeen := map[string]bool{}
	for _, svc := range r.Services {
		st := b.Services[svc.Service]
		if st == nil {
			st = &ServiceStat{Service: svc.Service, Step: svc.Step}
			b.Services[svc.Service] = st
		}
		if st.Step == "" {
			st.Step = svc.Step
		}
		st.Chains++
		st.Calls += int64(svc.Calls)
		st.CriticalCalls += int64(svc.CriticalCalls)
		st.CriticalMs += svc.CriticalMs
		st.ParallelMs += svc.ParallelMs
		st.QueueMs += svc.QueueMs
		st.QueueCriticalMs += svc.QueueCritical
		st.RetryWasteMs += svc.RetryWasteMs
		st.WasteCriticalMs += svc.WasteCritical
		// Counterfactual: halve the service's own useful critical work;
		// queue and waste are reported as separate counterfactuals.
		st.Speedup2xMs += svc.CriticalMs / 2
		st.SpeedupQueue2xMs += svc.QueueCritical / 2
		st.SpeedupWasteElimMs += svc.WasteCritical
		b.QueueMs += svc.QueueMs
		b.RetryWasteMs += svc.RetryWasteMs
		b.ParallelMs += svc.ParallelMs
		seen[svc.Service] = true
		if svc.CriticalMs+svc.QueueCritical+svc.WasteCritical > 0 {
			critSeen[svc.Service] = true
			st.CriticalChains++
		}
	}

	// Reservoir sample of full results (bounded memory).
	k := bucketKey(period, urgency)
	g.sampleSeen[k]++
	n := g.sampleSeen[k]
	if len(g.samples[k]) < g.sampleLimit {
		g.samples[k] = append(g.samples[k], r.TraceID)
		g.results[r.TraceID] = r
	} else if j := g.sampleRand.Int63n(n); j < int64(g.sampleLimit) {
		old := g.samples[k][j]
		g.samples[k][j] = r.TraceID
		delete(g.results, old)
		g.results[r.TraceID] = r
	}
}

// Snapshot freezes and ranks a bucket.
func (g *Aggregator) Snapshot(period, urgency string) (*BucketStats, bool) {
	b, ok := g.buckets[bucketKey(period, urgency)]
	if !ok {
		return nil, false
	}
	out := *b
	out.Services = nil
	out.Ranked = make([]ServiceStat, 0, len(b.Services))
	for _, st := range b.Services {
		out.Ranked = append(out.Ranked, *st)
	}
	sort.Slice(out.Ranked, func(i, j int) bool {
		if out.Ranked[i].OnCriticalMs() != out.Ranked[j].OnCriticalMs() {
			return out.Ranked[i].OnCriticalMs() > out.Ranked[j].OnCriticalMs()
		}
		return out.Ranked[i].Service < out.Ranked[j].Service
	})
	return &out, true
}

// Buckets returns all known bucket keys.
func (g *Aggregator) Buckets() []BucketStats {
	var out []BucketStats
	for k, b := range g.buckets {
		_ = k
		snap, _ := g.Snapshot(b.Period, b.Urgency)
		out = append(out, *snap)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Period != out[j].Period {
			return out[i].Period < out[j].Period
		}
		return out[i].Urgency < out[j].Urgency
	})
	return out
}

// SampleResult returns a retained chain by id.
func (g *Aggregator) SampleResult(traceID string) (analyzer.TraceResult, bool) {
	r, ok := g.results[traceID]
	return r, ok
}

// SampleIDs returns retained chain ids for a bucket.
func (g *Aggregator) SampleIDs(period, urgency string) []string {
	ids := g.samples[bucketKey(period, urgency)]
	out := append([]string(nil), ids...)
	sort.Strings(out)
	return out
}

// Compare builds the time-range diff (requirement: changes between two
// periods), optionally filtered by urgency ("" = all urgencies merged).
func (g *Aggregator) Compare(beforePeriod, afterPeriod, urgency string) Comparison {
	cmp := Comparison{BeforePeriod: beforePeriod, AfterPeriod: afterPeriod, Urgency: urgency}
	bStats := g.mergePeriod(beforePeriod, urgency)
	aStats := g.mergePeriod(afterPeriod, urgency)

	rankOf := func(m map[string]int64) map[string]int {
		type kv struct {
			k string
			v int64
		}
		var rows []kv
		for k, v := range m {
			rows = append(rows, kv{k, v})
		}
		sort.Slice(rows, func(i, j int) bool {
			if rows[i].v != rows[j].v {
				return rows[i].v > rows[j].v
			}
			return rows[i].k < rows[j].k
		})
		r := map[string]int{}
		for i, row := range rows {
			r[row.k] = i + 1
		}
		return r
	}
	bRank := rankOf(critMap(bStats))
	aRank := rankOf(critMap(aStats))

	all := map[string]struct{}{}
	for k := range bStats {
		all[k] = struct{}{}
	}
	for k := range aStats {
		all[k] = struct{}{}
	}
	for svc := range all {
		b, a := bStats[svc], aStats[svc]
		ch := ServiceChange{
			Service:     svc,
			BeforeMs:    critOf(b),
			AfterMs:     critOf(a),
			BeforeSpeed: speedOf(b),
			AfterSpeed:  speedOf(a),
			BeforeRank:  bRank[svc],
			AfterRank:   aRank[svc],
		}
		ch.DeltaMs = ch.AfterMs - ch.BeforeMs
		if ch.BeforeRank == 0 {
			ch.BeforeRank = len(bRank) + 1
		}
		if ch.AfterRank == 0 {
			ch.AfterRank = len(aRank) + 1
		}
		ch.RankDelta = ch.BeforeRank - ch.AfterRank // positive: got closer to the top
		if b != nil {
			ch.Step = b.Step
		} else if a != nil {
			ch.Step = a.Step
		}
		cmp.Changes = append(cmp.Changes, ch)
	}
	sort.Slice(cmp.Changes, func(i, j int) bool {
		x, y := abs64(cmp.Changes[i].DeltaMs), abs64(cmp.Changes[j].DeltaMs)
		if x != y {
			return x > y
		}
		return cmp.Changes[i].Service < cmp.Changes[j].Service
	})
	return cmp
}

func (g *Aggregator) mergePeriod(period, urgency string) map[string]*ServiceStat {
	merged := map[string]*ServiceStat{}
	for k, b := range g.buckets {
		if b.Period != period {
			continue
		}
		if urgency != "" && b.Urgency != urgency {
			continue
		}
		_ = k
		for svc, st := range b.Services {
			m := merged[svc]
			if m == nil {
				cp := *st
				merged[svc] = &cp
				continue
			}
			m.Chains += st.Chains
			m.CriticalChains += st.CriticalChains
			m.Calls += st.Calls
			m.CriticalCalls += st.CriticalCalls
			m.CriticalMs += st.CriticalMs
			m.ParallelMs += st.ParallelMs
			m.QueueMs += st.QueueMs
			m.QueueCriticalMs += st.QueueCriticalMs
			m.RetryWasteMs += st.RetryWasteMs
			m.WasteCriticalMs += st.WasteCriticalMs
			m.Speedup2xMs += st.Speedup2xMs
			m.SpeedupQueue2xMs += st.SpeedupQueue2xMs
			m.SpeedupWasteElimMs += st.SpeedupWasteElimMs
		}
	}
	return merged
}

func critMap(m map[string]*ServiceStat) map[string]int64 {
	out := map[string]int64{}
	for k, st := range m {
		out[k] = st.CriticalMs + st.QueueCriticalMs + st.WasteCriticalMs
	}
	return out
}

func critOf(st *ServiceStat) int64 {
	if st == nil {
		return 0
	}
	return st.CriticalMs + st.QueueCriticalMs + st.WasteCriticalMs
}

func speedOf(st *ServiceStat) int64 {
	if st == nil {
		return 0
	}
	return st.Speedup2xMs
}

func abs64(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}
