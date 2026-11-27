package timeline

import "testing"

func TestCutPartitionAndCriticality(t *testing.T) {
	// R[0,200] -> leaf D[55,200] --m--> S[300,400] -> leaf K[300,390]
	in := Input{
		Spans: []Span{
			{ID: "R", Service: "gateway", Start: 0, End: 200},
			{ID: "D", ParentID: "R", Service: "dispense", Start: 55, End: 200},
			{ID: "S", Service: "soak", Start: 300, End: 400},
			{ID: "K", ParentID: "S", Service: "decoct", Start: 300, End: 390},
		},
		Messages: []Message{{ID: "m", ProducerID: "D", ConsumerID: "S",
			ProducerEnd: 200, ConsumerStart: 300}},
		CriticalSpans: map[string]bool{"R": true, "D": true, "S": true, "K": true},
		CriticalMsgs:  map[string]bool{"m": true},
	}
	blocks := Cut(in)

	// Blocks must partition [0,400) exactly once.
	var covered int64
	prevEnd := int64(0)
	for _, b := range blocks {
		if b.StartMs != prevEnd {
			t.Fatalf("gap/overlap at %d: block %+v", prevEnd, b)
		}
		prevEnd = b.EndMs
		covered += b.EndMs - b.StartMs
	}
	if covered != 400 || prevEnd != 400 {
		t.Fatalf("coverage = %d ending %d, want full 400", covered, prevEnd)
	}

	// The queue block exists and is critical.
	var sawQueue bool
	for _, b := range blocks {
		if b.Kind == KindQueue {
			sawQueue = true
			if b.MessageID != "m" || !b.Critical {
				t.Fatalf("queue block wrong: %+v", b)
			}
			if b.EndMs-b.StartMs != 100 {
				t.Fatalf("queue duration = %d want 100", b.EndMs-b.StartMs)
			}
		}
		if b.Kind == KindWaste && b.Critical {
			t.Fatal("waste must never be critical")
		}
	}
	if !sawQueue {
		t.Fatal("no queue block produced")
	}
}

func TestRetryWasteAndBackoff(t *testing.T) {
	in := Input{
		Spans: []Span{
			{ID: "R", Service: "gateway", Start: 0, End: 200},
			{ID: "A", ParentID: "R", Service: "review", Start: 10, End: 60, Failed: true},
			{ID: "A2", ParentID: "R", Service: "review", Start: 70, End: 120},
		},
		RetryGroups:   map[string][]string{"rg": {"A", "A2"}},
		CriticalSpans: map[string]bool{"R": true, "A2": true},
		CriticalMsgs:  map[string]bool{},
	}
	blocks := Cut(in)
	var waste int64
	for _, b := range blocks {
		if b.Kind == KindWaste {
			if b.Service != "review" {
				t.Fatalf("waste attributed to %s, want review", b.Service)
			}
			waste += b.EndMs - b.StartMs // failed 50ms + backoff 10ms
		}
	}
	if waste != 60 {
		t.Fatalf("retry waste = %d want 60 (50 failed + 10 backoff)", waste)
	}
}
