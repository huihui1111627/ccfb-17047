package analyzer

import (
	"sort"
)

func (a *analysis) assemble(blocks []Block) TraceResult {
	res := TraceResult{
		TraceID:   a.t.ID,
		Urgency:   a.t.Urgency,
		DayBucket: a.t.DayBucket,
		Issues:    a.issues,
		Blocks:    blocks,
		RootID:    a.t.RootID,
	}
	if len(a.spans) == 0 {
		res.Complete = false
		res.Confidence = "low"
		return res
	}

	var minStart, maxEnd int64
	minStart = a.spans[0].cs
	for _, cs := range a.spans {
		if cs.cs < minStart {
			minStart = cs.cs
		}
		if cs.ce > maxEnd {
			maxEnd = cs.ce
		}
	}
	res.StartMs, res.EndMs = minStart, maxEnd
	res.DurationMs = maxEnd - minStart

	// Confidence grading.
	errs, warns := 0, 0
	for _, is := range a.issues {
		switch is.Severity {
		case "error":
			errs++
		case "warn":
			warns++
		}
	}
	res.Complete = a.complete
	switch {
	case errs > 0:
		res.Confidence = "low"
	case warns > 0:
		res.Confidence = "medium"
	default:
		res.Confidence = "high"
	}

	// Per-service attribution.
	type acc struct {
		ServiceTime
		step string
	}
	accs := map[string]*acc{}
	get := func(svc string) *acc {
		x := accs[svc]
		if x == nil {
			x = &acc{}
			x.Service = svc
			accs[svc] = x
		}
		return x
	}

	// Calls and per-span useful work: count one per non-failed attempt span.
	// Parallel work is the span's own wall time for non-critical spans,
	// measured directly so it survives block reattribution (a parallel span
	// still consumed time even when a critical sibling covers the window).
	critSet := map[string]bool{}
	for _, id := range a.criticalSpanIDs {
		critSet[id] = true
	}
	for _, cs := range a.spans {
		if cs.failed {
			continue
		}
		x := get(cs.Service)
		x.Calls++
		if x.step == "" {
			x.step = cs.Step
		}
		if critSet[cs.ID] {
			x.CriticalCalls++
		} else {
			// Useful work of a span that never made the critical path.
			x.ParallelMs += cs.ce - cs.cs
		}
	}

	for _, b := range blocks {
		if b.Service == "" {
			continue
		}
		x := get(b.Service)
		if x.step == "" {
			x.step = b.Step
		}
		dur := b.dur()
		switch b.Kind {
		case BlockService:
			if b.Critical {
				x.CriticalMs += dur
				res.CriticalMs += dur
			}
			// non-critical service work is already counted per-span above
		case BlockQueue:
			x.QueueMs += dur
			if b.Critical {
				x.QueueCritical += dur
				res.CriticalMs += dur
			}
		case BlockWaste:
			x.RetryWasteMs += dur
			if b.Critical {
				x.WasteCritical += dur
				res.CriticalMs += dur
			}
		case BlockIdle:
			// Idle inside a span is the owning service's wall time on the
			// critical path (it was blocked waiting); non-critical idle is
			// reported nowhere.
			if b.Critical {
				x.CriticalMs += dur
				res.CriticalMs += dur
			}
		}
	}

	for _, x := range accs {
		x.Step = x.step
		res.Services = append(res.Services, x.ServiceTime)
	}
	sort.Slice(res.Services, func(i, j int) bool {
		si, sj := res.Services[i], res.Services[j]
		ti := si.CriticalMs + si.QueueCritical + si.WasteCritical
		tj := sj.CriticalMs + sj.QueueCritical + sj.WasteCritical
		if ti != tj {
			return ti > tj
		}
		return si.Service < sj.Service
	})

	res.CriticalSpanIDs = a.criticalSpanIDs
	return res
}
