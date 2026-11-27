package simulator

import (
	"sort"

	"traceanalyzer/internal/criticalpath"
	"traceanalyzer/internal/timeline"
)

// Truth is the ground-truth critical path for one chain, evaluated on the
// full (pre-loss) plan in true global time.
type Truth struct {
	StartMs         int64
	EndMs           int64
	DurationMs      int64
	CriticalMs      int64
	CriticalSpanIDs []string
	ServiceMs       map[string]int64 // useful work on the critical path (incl. critical idle)
	QueueMs         map[string]int64 // critical queue wait, charged to the consumer service
	WasteMs         map[string]int64 // failed-attempt wall time (always classified as waste)
	ParallelMs      map[string]int64 // useful work off the critical path
	CriticalService map[string]bool
}

// ComputeTruth computes ground truth using the SAME shared criticalpath
// engine and timeline cutter as the production analyzer. A self-test
// mismatch can therefore only come from data handling, never from diverging
// algorithms or block rules.
func ComputeTruth(spans []*genSpan, startMs, endMs int64) Truth {
	t := Truth{
		StartMs:         startMs,
		EndMs:           endMs,
		DurationMs:      endMs - startMs,
		ServiceMs:       map[string]int64{},
		QueueMs:         map[string]int64{},
		WasteMs:         map[string]int64{},
		ParallelMs:      map[string]int64{},
		CriticalService: map[string]bool{},
	}
	if len(spans) == 0 {
		return t
	}

	byID := map[string]*genSpan{}
	kids := buildKids(spans)
	prods := map[string]*genSpan{}
	for _, s := range spans {
		byID[s.id] = s
		if s.msgRole == "producer" {
			prods[s.msgID] = s
		}
	}

	cpSpans := make([]criticalpath.Span, 0, len(spans))
	for _, s := range spans {
		cpSpans = append(cpSpans, criticalpath.Span{
			ID: s.id, ParentID: s.parent,
			Start: s.startMs, End: s.endMs,
			IsLeaf: len(kids[s.id]) == 0, Failed: s.failed,
		})
	}
	var cpMsgs []criticalpath.Message
	seen := map[string]bool{}
	for _, s := range spans {
		if s.msgRole != "consumer" {
			continue
		}
		p := prods[s.msgID]
		if p == nil || seen[s.msgID] {
			continue
		}
		seen[s.msgID] = true
		cpMsgs = append(cpMsgs, criticalpath.Message{
			ID: s.msgID, ProducerID: p.id, ConsumerID: s.id,
		})
	}
	sol := criticalpath.Solve(cpSpans, cpMsgs)

	// ---- shared timeline cut ----
	tlSpans := make([]timeline.Span, 0, len(spans))
	for _, s := range spans {
		tlSpans = append(tlSpans, timeline.Span{
			ID: s.id, ParentID: s.parent, Service: s.service, Step: stepOf[s.service],
			Start: s.startMs, End: s.endMs, Failed: s.failed,
		})
	}
	var tlMsgs []timeline.Message
	for _, s := range spans {
		if s.msgRole != "consumer" {
			continue
		}
		p := prods[s.msgID]
		if p == nil {
			continue
		}
		tlMsgs = append(tlMsgs, timeline.Message{
			ID: s.msgID, ProducerID: p.id, ConsumerID: s.id,
			ProducerEnd: p.endMs, ConsumerStart: s.startMs,
		})
	}
	retryGroups := map[string][]string{}
	for _, s := range spans {
		if s.retry != "" {
			retryGroups[s.retry] = append(retryGroups[s.retry], s.id)
		}
	}
	for gid := range retryGroups {
		sort.Slice(retryGroups[gid], func(i, j int) bool {
			return byID[retryGroups[gid][i]].attempt < byID[retryGroups[gid][j]].attempt
		})
	}

	blocks := timeline.Cut(timeline.Input{
		Spans: tlSpans, Messages: tlMsgs,
		CriticalSpans: sol.CriticalSpans, CriticalMsgs: sol.CriticalMsgs,
		RetryGroups: retryGroups,
	})

	for _, b := range blocks {
		d := b.EndMs - b.StartMs
		switch b.Kind {
		case timeline.KindService:
			if b.Critical {
				t.ServiceMs[b.Service] += d
				t.CriticalMs += d
			}
		case timeline.KindIdle:
			if b.Critical && b.Service != "" {
				t.ServiceMs[b.Service] += d
				t.CriticalMs += d
			}
		case timeline.KindQueue:
			if b.Critical {
				t.QueueMs[b.Service] += d
				t.CriticalMs += d
			}
		case timeline.KindWaste:
			if b.Service != "" {
				t.WasteMs[b.Service] += d
			}
		}
	}

	// Parallel useful work: each non-critical, non-failed span's own time.
	for _, s := range spans {
		if s.failed || sol.CriticalSpans[s.id] {
			continue
		}
		t.ParallelMs[s.service] += s.endMs - s.startMs
	}

	for id := range sol.CriticalSpans {
		t.CriticalSpanIDs = append(t.CriticalSpanIDs, id)
		if s, ok := byID[id]; ok {
			t.CriticalService[s.service] = true
		}
	}
	sort.Strings(t.CriticalSpanIDs)
	return t
}

func buildKids(spans []*genSpan) map[string][]*genSpan {
	kids := map[string][]*genSpan{}
	for _, s := range spans {
		if s.parent != "" {
			kids[s.parent] = append(kids[s.parent], s)
		}
	}
	return kids
}
