package skew

import (
	"testing"

	"traceanalyzer/internal/model"
)

// TestSkewRecovery builds a parent on gateway (offset 0) and a child on a
// service whose clock is 500ms behind. The estimator must produce an offset
// that restores correct nesting in corrected time.
func TestSkewRecovery(t *testing.T) {
	// True global: parent [1000,2000], child [1100,1900].
	// review clock is 500ms behind, so its raw stamps are shifted -500.
	spans := []model.Span{
		{ID: "P", Service: "gateway", Kind: model.KindServer, Start: 1000, End: 2000},
		{ID: "C", ParentID: "P", Service: "review", Kind: model.KindServer, Start: 600, End: 1400},
	}
	off, issues := Estimate(spans, "gateway")
	if len(issues) != 0 {
		t.Fatalf("unexpected issues: %v", issues)
	}
	// Corrected child stamps must nest inside the parent.
	cStart := int64(600) + off["review"]
	cEnd := int64(1400) + off["review"]
	if cStart < 1000 || cEnd > 2000 {
		t.Fatalf("corrected child [%d,%d] not nested in parent [1000,2000], offsets=%v", cStart, cEnd, off)
	}
	if off["gateway"] != 0 {
		t.Errorf("root offset = %d, want 0", off["gateway"])
	}
}

// TestMessageHappensBefore ensures a producer-before-consumer constraint is
// respected even when raw clocks put the consumer stamp earlier.
func TestMessageHappensBefore(t *testing.T) {
	spans := []model.Span{
		{ID: "P", Service: "dispense", Kind: model.KindProducer, Start: 0, End: 1000,
			MsgID: "m", MsgRole: model.MsgProduce},
		{ID: "C", Service: "soak", Kind: model.KindConsumer, Start: 700, End: 900,
			MsgID: "m", MsgRole: model.MsgConsume},
	}
	off, _ := Estimate(spans, "dispense")
	correctedConsumerStart := int64(700) + off["soak"]
	correctedProducerEnd := int64(1000) + off["dispense"]
	if correctedConsumerStart < correctedProducerEnd {
		t.Fatalf("message ordering violated: consumer %d before producer %d, offsets=%v",
			correctedConsumerStart, correctedProducerEnd, off)
	}
}
