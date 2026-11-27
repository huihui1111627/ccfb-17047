package simulator

import (
	"fmt"

	"traceanalyzer/internal/model"
)

// BuildOne generates one chain (global, un-skewed plan) plus its ground
// truth, then applies clock skew and collector data loss.
func (g *Generator) BuildOne(idx int) Generated {
	traceID := fmt.Sprintf("trace-%06d", idx)
	urgency := g.cfg.SeedUrgencies[idx%len(g.cfg.SeedUrgencies)]
	day := g.cfg.Days[idx%len(g.cfg.Days)]

	var spans []*genSpan
	msgCount := 0
	rootID := g.nextID("sp")
	traceStart := int64(1_700_000_000_000) + int64(idx)*120_000 // arbitrary ms epoch

	// emit creates one span in true global time.
	emit := func(parent, svc string, kind model.SpanKind, start, end int64) *genSpan {
		s := &genSpan{
			id:      g.nextID("sp"),
			parent:  parent,
			service: svc,
			kind:    kind,
			startMs: start,
			endMs:   end,
			final:   true,
		}
		spans = append(spans, s)
		return s
	}

	root := &genSpan{
		id: rootID, service: "gateway", kind: model.KindServer,
		startMs: traceStart, final: true,
	}
	spans = append(spans, root)

	// ---- synchronous phase under gateway ----
	const entryGap int64 = 15
	cursor := traceStart + entryGap

	// Parallel children: review / pricing / notify. All start at the same
	// instant parStart and end independently; the slowest sets parEnd.
	type par struct {
		svc string
		end int64
	}
	var pars []par
	parStart := cursor
	for _, svc := range []string{"review", "pricing", "notify"} {
		var d int64
		if svc == "notify" {
			// deliberately slow but usually loses to the real workflow
			d = int64(float64(g.dur("decoct", urgency)) * 0.6)
		} else {
			d = g.dur(svc, urgency)
		}
		cs := emit(rootID, svc, model.KindServer, parStart, parStart+d)
		if svc == "review" {
			cs = g.maybeRetry(cs, emit, spans)
		}
		pars = append(pars, par{svc, cs.endMs})
	}
	var parEnd int64
	for _, p := range pars {
		if p.end > parEnd {
			parEnd = p.end
		}
	}
	cursor = parEnd + 20

	// dispense (sync, sequential), closes the gateway fragment.
	disp := emit(rootID, "dispense", model.KindServer, cursor, cursor+g.dur("dispense", urgency))
	root.endMs = disp.endMs // gateway returns when the sync phase ends

	// ---- async phase ----
	// dispense -(m1)-> soak{decoct} -(m2)-> package -(m3)-> delivery.
	// Every async boundary has a strictly positive queue wait, so consumer
	// starts always follow the producer's send instant.
	msgCount++
	m1 := fmt.Sprintf("msg-%06d-a", idx)
	q1 := g.queueWait(urgency)
	disp.kind = model.KindProducer
	disp.msgRole = model.MsgProduce
	disp.msgID = m1
	disp.sendMs = disp.endMs

	soakStart := disp.endMs + q1
	soak := emit("", "soak", model.KindConsumer, soakStart, soakStart)
	soak.msgRole = model.MsgConsume
	soak.msgID = m1
	soak.recvMs = soakStart

	// decoct nested inside soak, with possible retries; soak closes around it.
	dec := emit(soak.id, "decoct", model.KindServer, soakStart+30, soakStart+30)
	dec.endMs = dec.startMs + g.dur("decoct", urgency)
	dec = g.maybeRetry(dec, emit, spans)
	soak.endMs = dec.endMs + 20

	// message 2: decoct -> package
	msgCount++
	m2 := fmt.Sprintf("msg-%06d-b", idx)
	q2 := g.queueWait(urgency)
	dec.kind = model.KindProducer
	dec.msgRole = model.MsgProduce
	dec.msgID = m2
	dec.sendMs = dec.endMs
	pkgStart := dec.endMs + q2
	pkg := emit("", "package", model.KindConsumer, pkgStart, pkgStart+g.dur("package", urgency))
	pkg.msgRole = model.MsgConsume
	pkg.msgID = m2
	pkg.recvMs = pkgStart
	pkg = g.maybeRetry(pkg, emit, spans)

	// message 3: package -> delivery, via an explicit short producer child.
	msgCount++
	m3 := fmt.Sprintf("msg-%06d-c", idx)
	q3 := g.queueWait(urgency)
	prod3 := emit(pkg.id, "package", model.KindProducer, pkg.endMs-5, pkg.endMs)
	prod3.msgRole = model.MsgProduce
	prod3.msgID = m3
	prod3.sendMs = pkg.endMs

	delStart := pkg.endMs + q3
	del := emit("", "delivery", model.KindConsumer, delStart, delStart+g.dur("delivery", urgency))
	del.msgRole = model.MsgConsume
	del.msgID = m3
	del.recvMs = delStart

	globalEnd := del.endMs

	// ---- independent ground truth on the full plan ----
	truth := ComputeTruth(spans, traceStart, globalEnd)

	// ---- apply collector data loss ----
	planned := make([]genSpan, len(spans))
	for i, s := range spans {
		planned[i] = *s
	}
	kept := g.applyLoss(spans, msgCount)
	trace := &model.Trace{
		ID:                traceID,
		Urgency:           urgency,
		RootID:            rootID,
		DayBucket:         day,
		KnownSpanCount:    len(spans),
		KnownMessageCount: msgCount,
	}
	for _, s := range kept {
		off := g.skew[s.service]
		ms := model.Span{
			ID: s.id, ParentID: s.parent, TraceID: traceID,
			Service: s.service, Step: stepOf[s.service], Name: s.service,
			Kind:  s.kind,
			Start: s.startMs + off, End: s.endMs + off,
			MsgID: s.msgID, MsgRole: s.msgRole,
			SendMs: addOff(s.sendMs, off), ReceiveMs: addOff(s.recvMs, off),
			RetryGroup: s.retry, AttemptNo: s.attempt, Final: s.final,
			Error: s.failed, Open: s.open,
		}
		trace.Spans = append(trace.Spans, ms)
	}
	return Generated{Trace: trace, Truth: truth, Planned: planned}
}

func addOff(t int64, off int64) int64 {
	if t == 0 {
		return 0
	}
	return t + off
}

// maybeRetry turns a planned span into a retry group: the original becomes a
// failed attempt and one or more follow-up attempts are emitted after short
// backoffs. The last attempt always succeeds. It returns the surviving
// (final) attempt span. Parent spans are grown to keep the group nested.
func (g *Generator) maybeRetry(first *genSpan, emit func(parent, svc string, kind model.SpanKind, start, end int64) *genSpan, spans []*genSpan) *genSpan {
	if g.rng.Float64() >= 0.35 {
		first.final = true
		return first
	}
	gid := fmt.Sprintf("rg-%d", g.seq)
	first.retry = gid
	first.attempt = 1
	first.final = false
	first.failed = true
	first.kind = model.KindServer

	byID := map[string]*genSpan{}
	for _, s := range spans {
		byID[s.id] = s
	}
	growAncestors := func(until int64) {
		if first.parent == "" {
			return
		}
		p := byID[first.parent]
		if p != nil && until > p.endMs {
			p.endMs = until
		}
	}

	n := 1 + g.rng.Intn(2) // 1 or 2 extra attempts
	prev := first
	for i := 2; i <= n+1; i++ {
		backoff := int64(50 + g.rng.Int63n(400))
		dur := prev.endMs - prev.startMs
		st := prev.endMs + backoff
		ns := emit(prev.parent, prev.service, model.KindServer, st, st+dur)
		ns.retry = gid
		ns.attempt = i
		ns.final = i == n+1
		ns.failed = !ns.final
		growAncestors(ns.endMs)
		prev = ns
	}
	// Re-assign the producer/consumer message role to the final attempt if
	// the first attempt carried one.
	if first.msgID != "" {
		prev.msgID = first.msgID
		prev.msgRole = first.msgRole
		prev.sendMs = first.sendMs
		prev.recvMs = first.recvMs
		if first.msgRole == model.MsgProduce {
			prev.kind = model.KindProducer
		} else {
			prev.kind = model.KindConsumer
		}
		first.msgID = ""
		first.msgRole = model.MsgNone
		first.sendMs = 0
		first.recvMs = 0
		first.kind = model.KindServer
	}
	return prev
}
