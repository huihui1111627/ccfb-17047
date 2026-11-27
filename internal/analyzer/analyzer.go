// Package analyzer reconstructs the critical path of one collected call
// chain and attributes wall-clock time to services.
//
// Approach:
//  1. Correct service clock skew (see package skew).
//  2. Merge failed retry attempts into per-service "retry waste" intervals.
//  3. Cut the global timeline into non-overlapping blocks via an
//     event-boundary sweep: every block is either service work, message
//     queue wait, retry waste, or unowned idle time.
//  4. Build the causal DAG (parent edges + async message edges) and run
//     longest-path DP. A block is critical only if it belongs to the
//     longest chain from a root to the latest end; parallel branches that
//     finish earlier never make the critical path even when they are slow.
package analyzer

import (
	"traceanalyzer/internal/model"
	"traceanalyzer/internal/skew"
)

// Block kinds on the cut timeline.
const (
	BlockService = "service" // real work attributed to one span/service
	BlockQueue   = "queue"   // waiting between producer send and consumer receive
	BlockWaste   = "waste"   // time burned by failed retry attempts
	BlockIdle    = "idle"    // unowned gap inside a critical span
)

// Block is one non-overlapping timeline interval.
type Block struct {
	StartMs   int64  `json:"start_ms"`
	EndMs     int64  `json:"end_ms"`
	Kind      string `json:"kind"`
	Service   string `json:"service,omitempty"`
	Step      string `json:"step,omitempty"`
	SpanID    string `json:"span_id,omitempty"`
	MessageID string `json:"msg_id,omitempty"`
	Critical  bool   `json:"critical"`
}

func (b Block) dur() int64 { return b.EndMs - b.StartMs }

// Issue flags a data-quality problem with the chain.
type Issue struct {
	Code     string `json:"code"`
	Message  string `json:"message"`
	Severity string `json:"severity"` // warn / error
}

// ServiceTime summarizes one service inside this chain.
type ServiceTime struct {
	Service       string `json:"service"`
	Step          string `json:"step,omitempty"`
	CriticalMs    int64  `json:"critical_ms"` // on the critical path, real work
	ParallelMs    int64  `json:"parallel_ms"` // work not on the critical path
	QueueMs       int64  `json:"queue_ms"`    // queue waits attributed to messages consumed by the service
	QueueCritical int64  `json:"queue_critical_ms"`
	RetryWasteMs  int64  `json:"retry_waste_ms"` // failed attempts, never useful work
	WasteCritical int64  `json:"retry_waste_critical_ms"`
	Calls         int    `json:"calls"` // attempts that were not failed tries
	CriticalCalls int    `json:"critical_calls"`
}

// TraceResult is the full analysis output for one chain.
type TraceResult struct {
	TraceID    string        `json:"trace_id"`
	Urgency    string        `json:"urgency"`
	DayBucket  string        `json:"day_bucket"`
	StartMs    int64         `json:"start_ms"`
	EndMs      int64         `json:"end_ms"`
	DurationMs int64         `json:"duration_ms"`
	CriticalMs int64         `json:"critical_path_ms"`
	Complete   bool          `json:"complete"`
	Confidence string        `json:"confidence"` // high / medium / low
	Issues     []Issue       `json:"issues"`
	Blocks     []Block       `json:"blocks"`
	Services   []ServiceTime `json:"services"`
	RootID     string        `json:"root_id"`
	// CriticalSpanIDs in timeline order (unique), i.e. "the string of
	// fragments that actually decides total duration".
	CriticalSpanIDs []string `json:"critical_span_ids"`
}

type cspan struct {
	model.Span
	cs, ce int64 // corrected start/end
	failed bool  // belongs to a failed retry attempt
}

type analysis struct {
	t          *model.Trace
	spans      []*cspan
	byID       map[string]*cspan
	children   map[string][]*cspan // parentID -> children (tree edges only)
	msgConsume map[string][]*cspan // msgID -> consumers
	msgProduce map[string]*cspan   // msgID -> producer
	issues     []Issue
	complete   bool

	criticalSpanIDs []string
}

// Analyze runs the full pipeline on one chain.
func Analyze(t *model.Trace) TraceResult {
	a := &analysis{
		t:          t,
		byID:       map[string]*cspan{},
		children:   map[string][]*cspan{},
		msgConsume: map[string][]*cspan{},
		msgProduce: map[string]*cspan{},
		complete:   true,
	}

	a.loadAndCorrect()
	a.markRetries()
	a.buildDAG()
	blocks := a.solveBlocks()

	return a.assemble(blocks)
}

func (a *analysis) loadAndCorrect() {
	seen := map[string]bool{}
	rootService := ""
	if a.t.RootID != "" {
		for _, s := range a.t.Spans {
			if s.ID == a.t.RootID {
				rootService = s.Service
			}
		}
	}

	var raw []model.Span
	for _, s := range a.t.Spans {
		if seen[s.ID] {
			a.addIssue("duplicate_span", "duplicate span id "+s.ID, "error")
			continue
		}
		seen[s.ID] = true
		raw = append(raw, s)
		if rootService == "" && s.ParentID == "" {
			rootService = s.Service
		}
	}
	if len(raw) == 0 {
		a.complete = false
		a.addIssue("empty_trace", "chain contains no fragments", "error")
		return
	}

	off, skewIssues := skew.Estimate(raw, rootService)
	for _, msg := range skewIssues {
		a.addIssue("clock_skew", msg, "warn")
	}

	for i := range raw {
		s := raw[i]
		cs := &cspan{Span: s, cs: s.Start + off[s.Service], ce: s.End + off[s.Service]}
		if cs.ce <= cs.cs {
			a.addIssue("bad_duration", "span "+s.ID+" has non-positive duration after skew correction", "error")
		}
		a.spans = append(a.spans, cs)
		a.byID[cs.ID] = cs
		if cs.ParentID != "" {
			a.children[cs.ParentID] = append(a.children[cs.ParentID], cs)
		}
		if cs.MsgRole == model.MsgConsume && cs.MsgID != "" {
			a.msgConsume[cs.MsgID] = append(a.msgConsume[cs.MsgID], cs)
		}
		if cs.MsgRole == model.MsgProduce && cs.MsgID != "" {
			a.msgProduce[cs.MsgID] = cs
		}
	}

	// Structural data-quality checks.
	for _, cs := range a.spans {
		if cs.ParentID != "" {
			if _, ok := a.byID[cs.ParentID]; !ok {
				a.complete = false
				a.addIssue("dangling_parent", "span "+cs.ID+" references missing parent "+cs.ParentID, "error")
			}
		}
		if cs.Open {
			a.complete = false
			a.addIssue("open_span", "span "+cs.ID+" was still running when collected", "error")
		}
		if cs.MsgRole == model.MsgConsume {
			if _, ok := a.msgProduce[cs.MsgID]; !ok {
				a.complete = false
				a.addIssue("missing_producer", "consumer "+cs.ID+" has no producer for message "+cs.MsgID, "error")
			}
		}
		if cs.MsgRole == model.MsgProduce {
			if len(a.msgConsume[cs.MsgID]) == 0 {
				a.complete = false
				a.addIssue("missing_consumer", "producer "+cs.ID+" message "+cs.MsgID+" has no consumer yet", "error")
			}
		}
	}
	if a.t.KnownSpanCount > 0 && a.t.KnownSpanCount != len(a.spans) {
		a.complete = false
		a.addIssue("missing_spans", "manifest says "+itoa(a.t.KnownSpanCount)+" fragments, only "+itoa(len(a.spans))+" present", "error")
	}
	if a.t.KnownMessageCount > 0 {
		got := len(a.msgProduce)
		if got != a.t.KnownMessageCount {
			a.complete = false
			a.addIssue("missing_messages", "manifest says "+itoa(a.t.KnownMessageCount)+" messages, only "+itoa(got)+" present", "error")
		}
	}
}

func (a *analysis) addIssue(code, msg, sev string) {
	a.issues = append(a.issues, Issue{Code: code, Message: msg, Severity: sev})
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [24]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}
