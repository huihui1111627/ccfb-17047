package selftest

import (
	"testing"

	"traceanalyzer/internal/analyzer"
	"traceanalyzer/internal/simulator"
)

func setDiff(a, b []string) (onlyA, onlyB []string) {
	m := map[string]int{}
	for _, x := range a {
		m[x]++
	}
	for _, x := range b {
		m[x]--
	}
	for k, v := range m {
		if v > 0 {
			onlyA = append(onlyA, k)
		} else if v < 0 {
			onlyB = append(onlyB, k)
		}
	}
	return onlyA, onlyB
}

func joinIDs(ids []string) string {
	out := ""
	for i, x := range ids {
		if i > 0 {
			out += ","
		}
		out += x
	}
	return out
}

func abs64(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}

// TestExactAttributionZeroSkew uses perfectly aligned clocks. With no skew
// ambiguity the analyzer's corrected timeline is identical to the generator's
// global-time ground truth, so every complete chain must match the known
// answer on critical spans AND exact per-service millisecond attribution
// (critical work, queue wait, retry waste).
func TestExactAttributionZeroSkew(t *testing.T) {
	const n = 3000
	gen := simulator.NewGenerator(simulator.Config{
		Seed: 11, Count: n, ZeroSkew: true,
		DropSpanRate: 0.04, OpenSpanRate: 0.02, DropMsgRate: 0.03,
	})

	var complete, incomplete, attrBad, setBad, confBad int
	var examples []string
	var totalErr int64

	for i := 0; i < n; i++ {
		g := gen.BuildOne(i)
		res := analyzer.Analyze(g.Trace)
		if !res.Complete {
			incomplete++
			if res.Confidence == "high" {
				confBad++
			}
			continue
		}
		complete++

		survived := map[string]bool{}
		for _, s := range g.Trace.Spans {
			survived[s.ID] = true
		}
		var wantIDs []string
		for _, id := range g.Truth.CriticalSpanIDs {
			if survived[id] {
				wantIDs = append(wantIDs, id)
			}
		}
		miss, extra := setDiff(wantIDs, res.CriticalSpanIDs)
		if len(miss) != 0 || len(extra) != 0 {
			setBad++
			if len(examples) < 5 {
				examples = append(examples, g.Trace.ID+" set missing="+joinIDs(miss)+" extra="+joinIDs(extra))
			}
		}

		got := map[string]analyzer.ServiceTime{}
		for _, st := range res.Services {
			got[st.Service] = st
		}
		svcs := map[string]struct{}{}
		for s := range g.Truth.ServiceMs {
			svcs[s] = struct{}{}
		}
		for s := range got {
			svcs[s] = struct{}{}
		}
		var chainErr int64
		for svc := range svcs {
			st := got[svc]
			chainErr += abs64(st.CriticalMs - g.Truth.ServiceMs[svc])
			chainErr += abs64(st.QueueCritical - g.Truth.QueueMs[svc])
			chainErr += abs64(st.RetryWasteMs - g.Truth.WasteMs[svc])
		}
		totalErr += chainErr
		if chainErr != 0 {
			attrBad++
			if len(examples) < 10 {
				examples = append(examples, g.Trace.ID+" attribution error "+itoa64(chainErr)+"ms")
			}
		}
	}

	t.Logf("zero-skew: complete=%d incomplete=%d setBad=%d attrBad=%d confBad=%d totalErr=%dms",
		complete, incomplete, setBad, attrBad, confBad, totalErr)
	for _, e := range examples {
		t.Log("  ", e)
	}
	if setBad != 0 || attrBad != 0 || confBad != 0 {
		t.Fatalf("zero-skew exact match failed: setBad=%d attrBad=%d confBad=%d", setBad, attrBad, confBad)
	}
	if complete < n/2 {
		t.Fatalf("expected most chains complete, got %d/%d", complete, n)
	}
}

// TestCriticalSetWithSkew applies realistic per-service clock skew. Exact
// milliseconds depend on which feasible offset the difference-constraint
// solver picks (the planted offset is one valid answer, not the only one), so
// here we assert the skew-robust properties: critical span set, incomplete
// detection and confidence grading.
func TestCriticalSetWithSkew(t *testing.T) {
	const n = 3000
	gen := simulator.NewGenerator(simulator.Config{
		Seed: 23, Count: n,
		DropSpanRate: 0.05, OpenSpanRate: 0.03, DropMsgRate: 0.04,
	})

	var complete, incomplete, setBad, confBad int
	var examples []string

	for i := 0; i < n; i++ {
		g := gen.BuildOne(i)
		res := analyzer.Analyze(g.Trace)
		if !res.Complete {
			incomplete++
			if res.Confidence == "high" {
				confBad++
			}
			continue
		}
		complete++

		survived := map[string]bool{}
		for _, s := range g.Trace.Spans {
			survived[s.ID] = true
		}
		var wantIDs []string
		for _, id := range g.Truth.CriticalSpanIDs {
			if survived[id] {
				wantIDs = append(wantIDs, id)
			}
		}
		miss, extra := setDiff(wantIDs, res.CriticalSpanIDs)
		if len(miss) != 0 || len(extra) != 0 {
			setBad++
			if len(examples) < 8 {
				examples = append(examples, g.Trace.ID+" missing="+joinIDs(miss)+" extra="+joinIDs(extra))
			}
		}
	}

	t.Logf("skewed: complete=%d incomplete=%d setBad=%d confBad=%d",
		complete, incomplete, setBad, confBad)
	for _, e := range examples {
		t.Log("  ", e)
	}
	if setBad != 0 || confBad != 0 {
		t.Fatalf("skew robustness failed: setBad=%d confBad=%d", setBad, confBad)
	}
	// Aggressive combined loss rates make roughly half the chains incomplete
	// by design; require a substantial complete sample rather than a majority.
	if complete < n/4 {
		t.Fatalf("too few complete chains for a meaningful sample, got %d/%d", complete, n)
	}
}

func itoa64(n int64) string {
	if n == 0 {
		return "0"
	}
	var b [24]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
