// Package model defines the collected trace data model used by the analyzer.
//
// All timestamps are integer milliseconds on the service-local (possibly
// skewed) clock as observed by the collector. The analyzer estimates per
// service clock offsets and works on corrected time internally.
package model

// SpanKind classifies a fragment.
type SpanKind string

const (
	KindInternal SpanKind = "internal" // synchronous processing inside one service
	KindClient   SpanKind = "client"   // outbound synchronous call
	KindServer   SpanKind = "server"   // inbound synchronous call (the callee side)
	KindProducer SpanKind = "producer" // publishes an async message
	KindConsumer SpanKind = "consumer" // triggered by an async message
)

// MsgRole tags how a span participates in an asynchronous message exchange.
type MsgRole string

const (
	MsgNone    MsgRole = ""         // synchronous span
	MsgProduce MsgRole = "producer" // span publishes MessageID
	MsgConsume MsgRole = "consumer" // span is triggered by MessageID
)

// Span is one collected fragment on a chain.
type Span struct {
	ID       string   `json:"id"`
	ParentID string   `json:"parent_id"` // empty for roots; for consumer spans it points to the consumer's local parent (may be empty)
	TraceID  string   `json:"trace_id"`
	Service  string   `json:"service"`
	Step     string   `json:"step"` // pharmacy step name, e.g. 审方/煎煮
	Name     string   `json:"name"`
	Kind     SpanKind `json:"kind"`

	Start int64 `json:"start_ms"` // service-local clock
	End   int64 `json:"end_ms"`

	// Async message linkage. A producer span and the consumer span(s) it
	// triggers share the same MessageID.
	MsgID   string  `json:"msg_id,omitempty"`
	MsgRole MsgRole `json:"msg_role,omitempty"`
	// SendMs / ReceiveMs are the broker timestamps (already on a common
	// broker clock); when present they give an exact queue-wait interval.
	SendMs    int64 `json:"send_ms,omitempty"`
	ReceiveMs int64 `json:"receive_ms,omitempty"`

	// Retry linkage. Attempts of the same logical call share RetryGroup;
	// AttemptNo is 1-based. Final=true marks the attempt that closed the
	// call (success, or the last one before giving up).
	RetryGroup string `json:"retry_group,omitempty"`
	AttemptNo  int    `json:"attempt_no,omitempty"`
	Final      bool   `json:"final,omitempty"`
	Error      bool   `json:"error,omitempty"`

	// Open=true means the fragment was still running when the collector
	// exported the trace (end is an estimate or missing).
	Open bool `json:"open,omitempty"`
}

// Duration returns the observed local duration; zero/negative spans are
// treated as data-quality issues by the analyzer.
func (s Span) Duration() int64 { return s.End - s.Start }

// Trace is one complete (or partially collected) call chain envelope.
//
// KnownSpanCount/KnownMessageCount, when > 0, are ground-truth counts from
// the generator / collector manifest so the analyzer can tell which chains
// are incomplete. Production collectors that lack a manifest leave them 0
// and the analyzer falls back to structural heuristics (open spans,
// dangling references, missing producer/consumer peers).
type Trace struct {
	ID                string            `json:"id"`
	Urgency           string            `json:"urgency"` // e.g. emergency / normal
	RootID            string            `json:"root_id,omitempty"`
	Spans             []Span            `json:"spans"`
	Attrs             map[string]string `json:"attrs,omitempty"`
	KnownSpanCount    int               `json:"known_span_count,omitempty"`
	KnownMessageCount int               `json:"known_message_count,omitempty"`
	// DayBucket groups traces into analysis periods (e.g. "2026-11-28").
	DayBucket string `json:"day_bucket,omitempty"`
}
