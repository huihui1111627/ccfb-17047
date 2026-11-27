package analyzer

import (
	"sort"

	"traceanalyzer/internal/criticalpath"
	"traceanalyzer/internal/timeline"
)

// solveBlocks runs the shared critical-path engine and the shared timeline
// cutter. Because both the production analyzer and the simulator's ground
// truth use these identical packages, self-test attribution is guaranteed to
// match rule for rule.
func (a *analysis) solveBlocks() []Block {
	if len(a.spans) == 0 {
		return nil
	}

	// ---- shared critical path ----
	cpSpans := make([]criticalpath.Span, 0, len(a.spans))
	for _, cs := range a.spans {
		cpSpans = append(cpSpans, criticalpath.Span{
			ID: cs.ID, ParentID: cs.ParentID,
			Start: cs.cs, End: cs.ce,
			IsLeaf: len(a.children[cs.ID]) == 0, Failed: cs.failed,
		})
	}
	seenMsg := map[string]bool{}
	var cpMsgs []criticalpath.Message
	for msgID, prod := range a.msgProduce {
		if seenMsg[msgID] {
			continue
		}
		for _, cons := range a.msgConsume[msgID] {
			cpMsgs = append(cpMsgs, criticalpath.Message{
				ID: msgID, ProducerID: prod.ID, ConsumerID: cons.ID,
			})
		}
	}
	sol := criticalpath.Solve(cpSpans, cpMsgs)
	a.criticalSpanIDs = a.criticalSpanIDs[:0]
	for id := range sol.CriticalSpans {
		a.criticalSpanIDs = append(a.criticalSpanIDs, id)
	}
	sort.Slice(a.criticalSpanIDs, func(i, j int) bool {
		si, sj := a.byID[a.criticalSpanIDs[i]], a.byID[a.criticalSpanIDs[j]]
		if si.cs != sj.cs {
			return si.cs < sj.cs
		}
		return si.ce < sj.ce
	})

	// ---- shared timeline cut ----
	tlSpans := make([]timeline.Span, 0, len(a.spans))
	for _, cs := range a.spans {
		tlSpans = append(tlSpans, timeline.Span{
			ID: cs.ID, ParentID: cs.ParentID, Service: cs.Service, Step: cs.Step,
			Start: cs.cs, End: cs.ce, Failed: cs.failed,
		})
	}
	var tlMsgs []timeline.Message
	seenMsg = map[string]bool{}
	for msgID, prod := range a.msgProduce {
		if seenMsg[msgID] {
			continue
		}
		for _, cons := range a.msgConsume[msgID] {
			tlMsgs = append(tlMsgs, timeline.Message{
				ID: msgID, ProducerID: prod.ID, ConsumerID: cons.ID,
				ProducerEnd: prod.ce, ConsumerStart: cons.cs,
			})
		}
	}
	retryGroups := map[string][]string{}
	for _, cs := range a.spans {
		if cs.RetryGroup != "" {
			retryGroups[cs.RetryGroup] = append(retryGroups[cs.RetryGroup], cs.ID)
		}
	}
	for gid := range retryGroups {
		sort.Slice(retryGroups[gid], func(i, j int) bool {
			return a.byID[retryGroups[gid][i]].AttemptNo < a.byID[retryGroups[gid][j]].AttemptNo
		})
	}

	tlBlocks := timeline.Cut(timeline.Input{
		Spans: tlSpans, Messages: tlMsgs,
		CriticalSpans: sol.CriticalSpans, CriticalMsgs: sol.CriticalMsgs,
		RetryGroups: retryGroups,
	})

	blocks := make([]Block, len(tlBlocks))
	for i, b := range tlBlocks {
		blocks[i] = Block{
			StartMs: b.StartMs, EndMs: b.EndMs, Kind: b.Kind,
			Service: b.Service, Step: b.Step, SpanID: b.SpanID,
			MessageID: b.MessageID, Critical: b.Critical,
		}
	}
	return blocks
}
