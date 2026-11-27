package aggregate

import (
	"testing"

	"traceanalyzer/internal/analyzer"
)

func result(traceID, urgency, day string, services map[string]analyzer.ServiceTime, critSpans []string) analyzer.TraceResult {
	var svc []analyzer.ServiceTime
	for _, st := range services {
		svc = append(svc, st)
	}
	return analyzer.TraceResult{
		TraceID: traceID, Urgency: urgency, DayBucket: day,
		Complete: true, Confidence: "high",
		Services: svc, CriticalSpanIDs: critSpans,
	}
}

func st(svc string, crit, par, q, qcrit, waste int64, calls int) analyzer.ServiceTime {
	return analyzer.ServiceTime{
		Service: svc, CriticalMs: crit, ParallelMs: par,
		QueueMs: q, QueueCritical: qcrit, RetryWasteMs: waste,
		Calls: calls, CriticalCalls: 1,
	}
}

// TestRankingAndSpeedup verifies service ranking and the "twice as fast"
// counterfactual (requirement 6): only critical work yields savings.
func TestRankingAndSpeedup(t *testing.T) {
	g := New(100, 1)
	g.Add(result("t1", "normal", "2026-11-27", map[string]analyzer.ServiceTime{
		"decoct": st("decoct", 1000, 0, 0, 0, 0, 1),
		"review": st("review", 100, 200, 0, 0, 0, 2),
	}, nil))
	g.Add(result("t2", "normal", "2026-11-27", map[string]analyzer.ServiceTime{
		"decoct": st("decoct", 500, 0, 0, 0, 0, 1),
		"review": st("review", 0, 300, 0, 0, 0, 1),
	}, nil))

	bucket, ok := g.Snapshot("2026-11-27", "normal")
	if !ok {
		t.Fatal("bucket missing")
	}
	if len(bucket.Ranked) != 2 {
		t.Fatalf("ranked rows=%d want 2", len(bucket.Ranked))
	}
	if bucket.Ranked[0].Service != "decoct" {
		t.Errorf("top service = %s want decoct", bucket.Ranked[0].Service)
	}
	// decoct critical total 1500 -> halving saves 750.
	if bucket.Ranked[0].Speedup2xMs != 750 {
		t.Errorf("decoct speedup2x = %d want 750", bucket.Ranked[0].Speedup2xMs)
	}
	// review has only 100 critical across two chains; its 500 parallel time
	// contributes nothing to the speedup counterfactual.
	for _, r := range bucket.Ranked {
		if r.Service == "review" && r.Speedup2xMs != 50 {
			t.Errorf("review speedup2x = %d want 50 (parallel work must not count)", r.Speedup2xMs)
		}
	}
	if bucket.ChainCount != 2 {
		t.Errorf("chain count = %d want 2", bucket.ChainCount)
	}
}

// TestUrgencyGrouping checks requirement 7: emergency and normal chains are
// ranked independently.
func TestUrgencyGrouping(t *testing.T) {
	g := New(100, 2)
	g.Add(result("e1", "emergency", "d1", map[string]analyzer.ServiceTime{
		"delivery": st("delivery", 900, 0, 0, 0, 0, 1),
	}, nil))
	g.Add(result("n1", "normal", "d1", map[string]analyzer.ServiceTime{
		"soak": st("soak", 900, 0, 0, 0, 0, 1),
	}, nil))

	emerg, _ := g.Snapshot("d1", "emergency")
	norm, _ := g.Snapshot("d1", "normal")
	if emerg.Ranked[0].Service != "delivery" {
		t.Errorf("emergency top = %s want delivery", emerg.Ranked[0].Service)
	}
	if norm.Ranked[0].Service != "soak" {
		t.Errorf("normal top = %s want soak", norm.Ranked[0].Service)
	}
}

// TestPeriodComparison verifies the two-time-range change view.
func TestPeriodComparison(t *testing.T) {
	g := New(100, 3)
	g.Add(result("a", "normal", "day1", map[string]analyzer.ServiceTime{
		"decoct": st("decoct", 1000, 0, 0, 0, 0, 1),
	}, nil))
	g.Add(result("b", "normal", "day2", map[string]analyzer.ServiceTime{
		"decoct": st("decoct", 400, 0, 0, 0, 0, 1),
		"review": st("review", 800, 0, 0, 0, 0, 1),
	}, nil))

	cmp := g.Compare("day1", "day2", "")
	if cmp.BeforePeriod != "day1" || cmp.AfterPeriod != "day2" {
		t.Fatalf("bad periods %+v", cmp)
	}
	bySvc := map[string]ServiceChange{}
	for _, c := range cmp.Changes {
		bySvc[c.Service] = c
	}
	d := bySvc["decoct"]
	if d.BeforeMs != 1000 || d.AfterMs != 400 || d.DeltaMs != -600 {
		t.Errorf("decoct change = %+v", d)
	}
	r := bySvc["review"]
	if r.BeforeMs != 0 || r.AfterMs != 800 {
		t.Errorf("review change = %+v", r)
	}
}

// TestBoundedMemory ensures retained detail does not grow with chain count:
// the reservoir caps stored full results regardless of input volume.
func TestBoundedMemory(t *testing.T) {
	const limit = 50
	g := New(limit, 4)
	for i := 0; i < 10000; i++ {
		g.Add(result(id(i), "normal", "d", map[string]analyzer.ServiceTime{
			"decoct": st("decoct", 10, 0, 0, 0, 0, 1),
		}, nil))
	}
	ids := g.SampleIDs("d", "normal")
	if len(ids) > limit {
		t.Fatalf("retained %d detailed chains, cap is %d", len(ids), limit)
	}
	// Aggregate state still saw every chain.
	bucket, _ := g.Snapshot("d", "normal")
	if bucket.ChainCount != 10000 {
		t.Fatalf("aggregated chains = %d want 10000", bucket.ChainCount)
	}
}

func id(n int) string {
	const digits = "0123456789"
	if n == 0 {
		return "t0"
	}
	var b [12]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = digits[n%10]
		n /= 10
	}
	return "t" + string(b[i:])
}
