package criticalpath

import "testing"

func TestSimpleParallel(t *testing.T) {
	// R [0,1000] parent of fast[0,300] and slow[0,900].
	spans := []Span{
		{ID: "R", Start: 0, End: 1000, IsLeaf: false},
		{ID: "fast", ParentID: "R", Start: 0, End: 300, IsLeaf: true},
		{ID: "slow", ParentID: "R", Start: 0, End: 900, IsLeaf: true},
	}
	res := Solve(spans, nil)
	if !res.CriticalSpans["slow"] {
		t.Errorf("slow must be critical, got %v", res.CriticalSpans)
	}
	if res.CriticalSpans["fast"] {
		t.Errorf("fast must not be critical, got %v", res.CriticalSpans)
	}
	if !res.CriticalSpans["R"] {
		t.Errorf("parent R must be critical, got %v", res.CriticalSpans)
	}
	if res.Length != 1000 {
		t.Errorf("length=%d want 1000", res.Length)
	}
}

func TestMessageChain(t *testing.T) {
	// R[0,200] -> D(leaf)[55,200] --msg--> S[300,400] -> K(leaf)[300,390]
	spans := []Span{
		{ID: "R", Start: 0, End: 200, IsLeaf: false},
		{ID: "D", ParentID: "R", Start: 55, End: 200, IsLeaf: true},
		{ID: "S", Start: 300, End: 400, IsLeaf: false},
		{ID: "K", ParentID: "S", Start: 300, End: 390, IsLeaf: true},
	}
	msgs := []Message{{ID: "m", ProducerID: "D", ConsumerID: "S"}}
	res := Solve(spans, msgs)
	for _, want := range []string{"R", "D", "S", "K"} {
		if !res.CriticalSpans[want] {
			t.Errorf("missing critical span %s, got %v", want, res.CriticalSpans)
		}
	}
	if !res.CriticalMsgs["m"] {
		t.Errorf("message m must be critical, got %v", res.CriticalMsgs)
	}
}
