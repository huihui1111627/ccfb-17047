package simulator

import "traceanalyzer/internal/model"

// applyLoss simulates collector problems and returns the surviving spans.
// The original slice is not mutated.
//
//   - DropSpanRate: the fragment is simply absent (its children then dangle
//     or the chain loses a subtree).
//   - OpenSpanRate: the fragment is present but marked still running.
//   - DropMsgRate: the message linkage is removed on one side, so the async
//     edge looks lost and the chain splits into fragments.
//
// Root spans and final attempts are never dropped, to keep every trace
// analyzable; drops still produce enough incomplete traces for the
// completeness/confidence checks.
func (g *Generator) applyLoss(spans []*genSpan, msgCount int) []*genSpan {
	kept := make([]*genSpan, 0, len(spans))
	for _, s := range spans {
		if s.parent != "" && !s.final && g.rng.Float64() < g.cfg.DropSpanRate {
			continue
		}
		if s.parent != "" && s.final && g.rng.Float64() < g.cfg.DropSpanRate*0.4 {
			continue
		}
		cp := *s
		if !cp.failed && g.rng.Float64() < g.cfg.OpenSpanRate {
			cp.open = true
		}
		kept = append(kept, &cp)
	}

	// Message linkage loss.
	if g.cfg.DropMsgRate > 0 {
		ids := map[string]bool{}
		for _, s := range kept {
			ids[s.id] = true
		}
		for _, s := range kept {
			if s.msgID == "" || g.rng.Float64() >= g.cfg.DropMsgRate {
				continue
			}
			// Break either the producer or consumer side of the linkage.
			if s.msgRole == model.MsgProduce {
				s.msgID = ""
				s.msgRole = model.MsgNone
				s.sendMs = 0
				s.kind = model.KindServer
			} else if s.msgRole == model.MsgConsume {
				s.msgID = ""
				s.msgRole = model.MsgNone
				s.recvMs = 0
				s.kind = model.KindServer
			}
		}
	}
	return kept
}
