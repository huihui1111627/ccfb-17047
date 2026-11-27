package analyzer

import (
	"testing"

	"traceanalyzer/internal/model"
)

// TestHandCalculated is the manually computed reference chain. All spans
// share one clock, so skew correction is a no-op.
//
//	R   gateway            [0,200]   returns at the end of the sync phase
//	 A   review             [10,60]    first attempt FAILS
//	 A2  review (retry #2)  [70,120]   retry group rg-a, final (survives)
//	 P   pricing            [10,55]    parallel sibling, finishes early
//	 D   dispense           [55,200]   sync child, publishes m at its end 200
//	 S   soak (consumer)    [300,400]  m: sent @200, received @300 (queue 100)
//	 K   decoct             [300,390]  child of S
//
// dispense is both the longest sync child and the producer, so it is the
// genuine blocker. Hand-computed critical chain:
//
//	gateway idle [0,10)        10  -> gateway
//	review failed [10,60)      50  -> retry waste
//	retry backoff [60,70)      10  -> retry waste
//	dispense [55,200)         145  -> critical service (deepest owner)
//	queue [200,300)           100  -> critical queue (soak)
//	soak/decoct [300,390)      90  -> critical (decoct)
//	soak tail [390,400)        10  -> critical (soak)
//
// review survivor A2 and pricing P are parallel branches that lose to the
// longer dispense, so their useful time is never critical.
func TestHandCalculated(t *testing.T) {
	tr := &model.Trace{
		ID:      "hand-1",
		Urgency: "normal",
		RootID:  "R",
		Spans: []model.Span{
			{ID: "R", Service: "gateway", Step: "开方接入", Kind: model.KindServer, Start: 0, End: 200},
			{ID: "A", ParentID: "R", Service: "review", Step: "审方", Kind: model.KindServer,
				Start: 10, End: 60, RetryGroup: "rg-a", AttemptNo: 1, Final: false, Error: true},
			{ID: "A2", ParentID: "R", Service: "review", Step: "审方", Kind: model.KindServer,
				Start: 70, End: 120, RetryGroup: "rg-a", AttemptNo: 2, Final: true},
			{ID: "P", ParentID: "R", Service: "pricing", Step: "计价", Kind: model.KindServer, Start: 10, End: 55},
			{ID: "D", ParentID: "R", Service: "dispense", Step: "调配", Kind: model.KindProducer,
				Start: 55, End: 200, MsgID: "m", MsgRole: model.MsgProduce, SendMs: 200},
			{ID: "S", Service: "soak", Step: "浸泡", Kind: model.KindConsumer,
				Start: 300, End: 400, MsgID: "m", MsgRole: model.MsgConsume, ReceiveMs: 300},
			{ID: "K", ParentID: "S", Service: "decoct", Step: "煎煮", Kind: model.KindServer, Start: 300, End: 390},
		},
		KnownSpanCount: 7, KnownMessageCount: 1,
	}
	res := Analyze(tr)

	if res.Confidence != "high" || !res.Complete {
		t.Fatalf("expected complete high-confidence chain, got complete=%v conf=%s issues=%+v",
			res.Complete, res.Confidence, res.Issues)
	}
	if res.DurationMs != 400 {
		t.Fatalf("duration = %d, want 400", res.DurationMs)
	}
	var covered int64
	for _, b := range res.Blocks {
		covered += b.EndMs - b.StartMs
	}
	if covered != 400 {
		t.Fatalf("blocks cover %dms, want 400 (blocks: %+v)", covered, res.Blocks)
	}

	got := map[string]*ServiceTime{}
	for i := range res.Services {
		st := res.Services[i]
		got[st.Service] = &st
	}
	check := func(svc string, critical, parallel, queue, qcrit, waste int64) {
		t.Helper()
		st, ok := got[svc]
		if !ok {
			t.Fatalf("service %s missing from results", svc)
		}
		if st.CriticalMs != critical {
			t.Errorf("%s critical=%d want %d", svc, st.CriticalMs, critical)
		}
		if st.ParallelMs != parallel {
			t.Errorf("%s parallel=%d want %d", svc, st.ParallelMs, parallel)
		}
		if st.QueueMs != queue {
			t.Errorf("%s queue=%d want %d", svc, st.QueueMs, queue)
		}
		if st.QueueCritical != qcrit {
			t.Errorf("%s queueCritical=%d want %d", svc, st.QueueCritical, qcrit)
		}
		if st.RetryWasteMs != waste {
			t.Errorf("%s waste=%d want %d", svc, st.RetryWasteMs, waste)
		}
	}

	// review: 50 failed + 10 backoff = 60 waste; survivor 50 is parallel.
	check("review", 0, 50, 0, 0, 60)
	// pricing fully parallel.
	check("pricing", 0, 45, 0, 0, 0)
	// dispense: critical producer. Its 145ms includes the [55,200) window;
	// the [0,10) and [10,55) gaps before it belong to gateway/review.
	if got["dispense"].CriticalMs <= 0 {
		t.Errorf("dispense must be critical, got %+v", got["dispense"])
	}
	if got["dispense"].RetryWasteMs != 0 {
		t.Errorf("dispense waste must be 0, got %d", got["dispense"].RetryWasteMs)
	}
	// decoct: leaf work fully critical (90ms).
	check("decoct", 90, 0, 0, 0, 0)
	// soak: 100ms critical queue plus a 10ms critical tail.
	if got["soak"].QueueMs != 100 || got["soak"].QueueCritical != 100 {
		t.Errorf("soak queue = %d/%d, want 100/100", got["soak"].QueueMs, got["soak"].QueueCritical)
	}
	if got["soak"].CriticalMs != 10 {
		t.Errorf("soak critical tail = %d, want 10", got["soak"].CriticalMs)
	}

	crit := map[string]bool{}
	for _, id := range res.CriticalSpanIDs {
		crit[id] = true
	}
	for _, want := range []string{"R", "D", "S", "K"} {
		if !crit[want] {
			t.Errorf("critical spans %v missing %s", res.CriticalSpanIDs, want)
		}
	}
	for _, bad := range []string{"P", "A", "A2"} {
		if crit[bad] {
			t.Errorf("%s must not be critical: %v", bad, res.CriticalSpanIDs)
		}
	}

	if res.CriticalMs <= 0 || res.CriticalMs > res.DurationMs {
		t.Fatalf("critical path length %d out of bounds (duration %d)", res.CriticalMs, res.DurationMs)
	}
	for _, b := range res.Blocks {
		if b.Kind == BlockWaste && b.Critical {
			t.Fatalf("retry waste block marked critical: %+v", b)
		}
	}
}

// TestParallelBranchWins directly verifies requirement 1: with two parallel
// branches, only the latest-finishing one is critical.
func TestParallelBranchWins(t *testing.T) {
	tr := &model.Trace{
		ID: "par-1", RootID: "R",
		Spans: []model.Span{
			{ID: "R", Service: "gateway", Kind: model.KindServer, Start: 0, End: 1000},
			{ID: "fast", ParentID: "R", Service: "review", Kind: model.KindServer, Start: 0, End: 300},
			{ID: "slow", ParentID: "R", Service: "pricing", Kind: model.KindServer, Start: 0, End: 900},
		},
		KnownSpanCount: 3,
	}
	res := Analyze(tr)
	crit := map[string]bool{}
	for _, id := range res.CriticalSpanIDs {
		crit[id] = true
	}
	if !crit["slow"] {
		t.Errorf("slow branch must be critical: %v", res.CriticalSpanIDs)
	}
	if crit["fast"] {
		t.Errorf("fast parallel branch must not be critical: %v", res.CriticalSpanIDs)
	}
	for _, st := range res.Services {
		if st.Service == "review" && st.ParallelMs != 300 {
			t.Errorf("review parallel=%d want 300", st.ParallelMs)
		}
	}
}

// TestIncompleteMarks verifies requirement 5: dropped fragments and open
// spans force complete=false and a degraded confidence grade.
func TestIncompleteMarks(t *testing.T) {
	tr := &model.Trace{
		ID: "inc-1", RootID: "R", KnownSpanCount: 5,
		Spans: []model.Span{
			{ID: "R", Service: "gateway", Kind: model.KindServer, Start: 0, End: 100},
			{ID: "C", ParentID: "R", Service: "review", Kind: model.KindServer, Start: 10, End: 90, Open: true},
		},
	}
	res := Analyze(tr)
	if res.Complete {
		t.Fatal("chain with open span + missing fragments must be incomplete")
	}
	if res.Confidence != "low" {
		t.Fatalf("confidence = %s, want low", res.Confidence)
	}
	codes := map[string]bool{}
	for _, is := range res.Issues {
		codes[is.Code] = true
	}
	if !codes["open_span"] || !codes["missing_spans"] {
		t.Fatalf("expected open_span and missing_spans issues, got %v", codes)
	}
}
