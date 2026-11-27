// Package timeline cuts a corrected call-chain timeline into a partition of
// non-overlapping, fully-covering blocks and labels which blocks lie on the
// critical path. Both the production analyzer and the simulator's ground
// truth call this same code, so block-level attribution cannot diverge
// between them.
package timeline

// Span is the neutral fragment description the cutter needs.
type Span struct {
	ID       string
	ParentID string
	Service  string
	Step     string
	Start    int64
	End      int64
	Failed   bool
}

// Message carries the async linkage and resolved producer/consumer times.
type Message struct {
	ID            string
	ProducerID    string
	ConsumerID    string
	ProducerEnd   int64
	ConsumerStart int64
}

// Block kinds.
const (
	KindService = "service"
	KindQueue   = "queue"
	KindWaste   = "waste"
	KindIdle    = "idle"
)

// Block is one non-overlapping timeline interval.
type Block struct {
	StartMs   int64
	EndMs     int64
	Kind      string
	Service   string
	Step      string
	SpanID    string
	MessageID string
	Critical  bool
}

type iv struct{ lo, hi int64 }

type group struct {
	gid     string
	service string
	step    string
	members []string // span ids in attempt order
}

// Input bundles everything the cutter needs.
type Input struct {
	Spans         []Span
	Messages      []Message
	CriticalSpans map[string]bool
	CriticalMsgs  map[string]bool
	// RetryGroups maps group id -> ordered member span ids. Failed members
	// are flagged on the span itself.
	RetryGroups map[string][]string
}

// Cut partitions [minStart, maxEnd) into blocks and labels criticality.
func Cut(in Input) []Block {
	if len(in.Spans) == 0 {
		return nil
	}
	byID := map[string]Span{}
	var minStart, maxEnd int64
	minStart = in.Spans[0].Start
	for _, s := range in.Spans {
		byID[s.ID] = s
		if s.Start < minStart {
			minStart = s.Start
		}
		if s.End > maxEnd {
			maxEnd = s.End
		}
	}

	kids := map[string][]string{}
	for _, s := range in.Spans {
		if s.ParentID != "" {
			kids[s.ParentID] = append(kids[s.ParentID], s.ID)
		}
	}

	// ---- retry waste intervals per service, including backoff gaps ----
	wasteBySvc := map[string][]iv{}
	wasteStep := map[string]string{}
	wasteSpan := map[string]string{}
	subtree := func(root string) []iv {
		var out []iv
		seen := map[string]bool{}
		var walk func(id string)
		walk = func(id string) {
			if seen[id] {
				return
			}
			seen[id] = true
			sp := byID[id]
			out = append(out, iv{sp.Start, sp.End})
			for _, c := range kids[id] {
				walk(c)
			}
		}
		walk(root)
		return mergeIV(out)
	}
	for _, members := range in.RetryGroups {
		var ordered []Span
		for _, id := range members {
			ordered = append(ordered, byID[id])
		}
		sortSpans(ordered)
		for _, sp := range ordered {
			if sp.Failed {
				wasteBySvc[sp.Service] = append(wasteBySvc[sp.Service], subtree(sp.ID)...)
				wasteStep[sp.Service] = sp.Step
				wasteSpan[sp.Service] = sp.ID
			}
		}
		for i := 0; i+1 < len(ordered); i++ {
			prev, next := ordered[i], ordered[i+1]
			if next.Start > prev.End {
				wasteBySvc[prev.Service] = append(wasteBySvc[prev.Service], iv{prev.End, next.Start})
			}
		}
	}
	wasteIVs := map[string][]iv{}
	for svc, ivs := range wasteBySvc {
		wasteIVs[svc] = mergeIV(ivs)
	}

	// ---- queue intervals: producer.end -> consumer.start ----
	type qiv struct {
		iv      iv
		msgID   string
		service string
		step    string
		spanID  string
	}
	var queues []qiv
	consByMsg := map[string]Span{}
	for _, m := range in.Messages {
		if c, ok := byID[m.ConsumerID]; ok {
			consByMsg[m.ID] = c
		}
	}
	for _, m := range in.Messages {
		lo, hi := m.ProducerEnd, m.ConsumerStart
		if hi <= lo {
			continue
		}
		c := byID[m.ConsumerID]
		queues = append(queues, qiv{iv{lo, hi}, m.ID, c.Service, c.Step, c.ID})
	}

	// ---- event boundaries ----
	bounds := map[int64]struct{}{minStart: {}, maxEnd: {}}
	for _, s := range in.Spans {
		bounds[s.Start] = struct{}{}
		bounds[s.End] = struct{}{}
	}
	for _, q := range queues {
		bounds[q.iv.lo] = struct{}{}
		bounds[q.iv.hi] = struct{}{}
	}
	for _, ivs := range wasteIVs {
		for _, v := range ivs {
			bounds[v.lo] = struct{}{}
			bounds[v.hi] = struct{}{}
		}
	}
	var pts []int64
	for p := range bounds {
		pts = append(pts, p)
	}
	sortInt64(pts)

	deepest := func(t int64) Span {
		var best Span
		found := false
		for _, s := range in.Spans {
			if s.Start <= t && t < s.End {
				if !found || (s.End-s.Start) < (best.End-best.Start) ||
					((s.End-s.Start) == (best.End-best.Start) && s.End > best.End) ||
					((s.End-s.Start) == (best.End-best.Start) && s.End == best.End && s.ID < best.ID) {
					best = s
					found = true
				}
			}
		}
		return best
	}

	var blocks []Block
	for k := 0; k+1 < len(pts); k++ {
		lo, hi := pts[k], pts[k+1]
		if hi <= lo {
			continue
		}
		mid := lo + (hi-lo)/2

		// 1) queue first (unowned time by definition)
		var hitQ *qiv
		for i := range queues {
			if queues[i].iv.lo <= mid && mid < queues[i].iv.hi {
				hitQ = &queues[i]
				break
			}
		}
		if hitQ != nil {
			blocks = append(blocks, Block{
				StartMs: lo, EndMs: hi, Kind: KindQueue,
				Service: hitQ.service, Step: hitQ.step,
				SpanID: hitQ.spanID, MessageID: hitQ.msgID,
			})
			continue
		}

		// 2) retry waste, attributed to the failing service
		var wasteSvc string
		for svc, ivs := range wasteIVs {
			for _, v := range ivs {
				if v.lo <= mid && mid < v.hi {
					wasteSvc = svc
					break
				}
			}
			if wasteSvc != "" {
				break
			}
		}
		if wasteSvc != "" {
			blocks = append(blocks, Block{
				StartMs: lo, EndMs: hi, Kind: KindWaste,
				Service: wasteSvc, Step: wasteStep[wasteSvc], SpanID: wasteSpan[wasteSvc],
			})
			continue
		}

		// 3) service work / 4) idle, via deepest covering span
		owner, found := deepest(mid), false
		_ = owner
		bestSpan := deepest(mid)
		if bestSpan.ID != "" {
			found = true
		}
		if found && !bestSpan.Failed {
			blocks = append(blocks, Block{
				StartMs: lo, EndMs: hi, Kind: KindService,
				Service: bestSpan.Service, Step: bestSpan.Step, SpanID: bestSpan.ID,
			})
		} else {
			b := Block{StartMs: lo, EndMs: hi, Kind: KindIdle}
			if found {
				b.Service, b.Step, b.SpanID = bestSpan.Service, bestSpan.Step, bestSpan.ID
			}
			blocks = append(blocks, b)
		}
	}
	blocks = mergeBlocks(blocks)

	// ---- critical-span-first reattribution ----
	criticalOwner := func(t int64) (Span, bool) {
		var best Span
		found := false
		for _, s := range in.Spans {
			if !in.CriticalSpans[s.ID] || s.Failed {
				continue
			}
			if s.Start <= t && t < s.End {
				if !found || (s.End-s.Start) < (best.End-best.Start) ||
					((s.End-s.Start) == (best.End-best.Start) && s.ID < best.ID) {
					best = s
					found = true
				}
			}
		}
		return best, found
	}
	for i := range blocks {
		b := &blocks[i]
		if b.Kind != KindService && b.Kind != KindIdle {
			continue
		}
		mid := b.StartMs + (b.EndMs-b.StartMs)/2
		if co, ok := criticalOwner(mid); ok && co.ID != b.SpanID {
			b.Service, b.Step, b.SpanID = co.Service, co.Step, co.ID
			b.Kind = KindService
		}
	}
	blocks = mergeBlocks(blocks)

	// ---- label criticality as whole units ----
	for i := range blocks {
		b := &blocks[i]
		switch b.Kind {
		case KindWaste:
			b.Critical = false
		case KindQueue:
			b.Critical = in.CriticalMsgs[b.MessageID]
		case KindService, KindIdle:
			b.Critical = b.SpanID != "" && in.CriticalSpans[b.SpanID]
		}
	}
	return blocks
}

func mergeIV(in []iv) []iv {
	if len(in) == 0 {
		return nil
	}
	sortIV(in)
	out := []iv{in[0]}
	for _, v := range in[1:] {
		last := &out[len(out)-1]
		if v.lo <= last.hi {
			if v.hi > last.hi {
				last.hi = v.hi
			}
		} else {
			out = append(out, v)
		}
	}
	return out
}

func sortIV(in []iv) {
	for i := 1; i < len(in); i++ {
		for j := i; j > 0 && (in[j].lo < in[j-1].lo || (in[j].lo == in[j-1].lo && in[j].hi < in[j-1].hi)); j-- {
			in[j], in[j-1] = in[j-1], in[j]
		}
	}
}

func sortInt64(a []int64) {
	for i := 1; i < len(a); i++ {
		for j := i; j > 0 && a[j] < a[j-1]; j-- {
			a[j], a[j-1] = a[j-1], a[j]
		}
	}
}

func sortSpans(a []Span) {
	// Retry groups are already ordered by attempt number by the caller; this
	// orders by start as a stable fallback.
	for i := 1; i < len(a); i++ {
		for j := i; j > 0 && a[j].Start < a[j-1].Start; j-- {
			a[j], a[j-1] = a[j-1], a[j]
		}
	}
}

func mergeBlocks(in []Block) []Block {
	if len(in) == 0 {
		return nil
	}
	for i := 1; i < len(in); i++ {
		for j := i; j > 0 && in[j].StartMs < in[j-1].StartMs; j-- {
			in[j], in[j-1] = in[j-1], in[j]
		}
	}
	out := []Block{in[0]}
	for _, b := range in[1:] {
		last := &out[len(out)-1]
		same := last.Kind == b.Kind && last.Service == b.Service &&
			last.SpanID == b.SpanID && last.MessageID == b.MessageID
		if same && last.EndMs == b.StartMs {
			last.EndMs = b.EndMs
		} else {
			out = append(out, b)
		}
	}
	return out
}
