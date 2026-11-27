// Package simulator generates realistic pharmacy call chains with a known
// ground-truth critical path, using a fixed seed for reproducible self-tests.
//
// Every generated chain deliberately contains a mix of:
//   - synchronous nested calls with parallel branches,
//   - asynchronous message hand-offs with non-trivial queue waits,
//   - failed retry attempts,
//   - per-service constant clock skew (recoverable by the analyzer),
//   - dropped / still-open fragments and lost messages.
//
// The ground truth is computed by an independent event-graph longest-path
// implementation in truth.go (not shared with the analyzer) and attached to
// the generated envelope for exhaustive self-test comparison.
package simulator

import (
	"fmt"
	"math/rand"

	"traceanalyzer/internal/model"
)

// Services and pharmacy steps. Order mirrors the real workflow.
var Services = []string{
	"gateway", "review", "pricing", "dispense", "soak",
	"decoct", "package", "delivery", "notify",
}

var stepOf = map[string]string{
	"gateway":  "开方接入",
	"review":   "审方",
	"pricing":  "计价",
	"dispense": "调配",
	"soak":     "浸泡",
	"decoct":   "煎煮",
	"package":  "包装",
	"delivery": "配送",
	"notify":   "通知",
}

// AsyncEdges are message boundaries: source service publishes, target
// service consumes after a queue wait.
var AsyncEdges = []struct{ From, To string }{
	{"dispense", "soak"},
	{"decoct", "package"},
	{"package", "delivery"},
}

// ParallelGroups are sibling services invoked concurrently by their parent.
var ParallelGroups = [][]string{
	{"review", "pricing"}, // 审方 and 计价 run in parallel under gateway
}

// Config controls one simulation run.
type Config struct {
	Seed          int64
	Count         int     // number of complete chains to generate
	DropSpanRate  float64 // probability a fragment is lost by the collector
	OpenSpanRate  float64 // probability a fragment is exported still open
	DropMsgRate   float64 // probability a message peer is lost
	ZeroSkew      bool    // when true, all service clocks are perfectly aligned
	SeedUrgencies []string
	Days          []string // day buckets spread across generated traces
}

// Generator produces traces and their independent ground truth.
type Generator struct {
	rng  *rand.Rand
	cfg  Config
	skew map[string]int64 // service -> constant clock offset applied to raw stamps
	seq  int
}

// NewGenerator builds a generator; the clock skew table is derived from the
// seed so every run with the same seed is identical.
func NewGenerator(cfg Config) *Generator {
	if len(cfg.SeedUrgencies) == 0 {
		cfg.SeedUrgencies = []string{"normal", "emergency"}
	}
	if len(cfg.Days) == 0 {
		cfg.Days = []string{"2026-11-27", "2026-11-28"}
	}
	g := &Generator{
		rng:  rand.New(rand.NewSource(cfg.Seed)),
		cfg:  cfg,
		skew: map[string]int64{},
	}
	// Per-service clock offset. With ZeroSkew every clock is perfectly
	// aligned, which makes exact millisecond attribution testable against the
	// global-time ground truth. Otherwise offsets are fixed per seed in
	// [-2000, +2000) ms, gateway anchored at 0.
	for _, svc := range Services {
		g.skew[svc] = 0
	}
	if !cfg.ZeroSkew {
		skewRng := rand.New(rand.NewSource(cfg.Seed ^ 0x5eed))
		for _, svc := range Services[1:] {
			g.skew[svc] = skewRng.Int63n(4001) - 2000
		}
	}
	return g
}

type genSpan struct {
	id      string
	parent  string
	service string
	kind    model.SpanKind
	startMs int64 // true global time
	endMs   int64
	msgID   string
	msgRole model.MsgRole
	sendMs  int64
	recvMs  int64
	retry   string
	attempt int
	final   bool
	failed  bool
	open    bool
}

// Generated is one chain plus the truth computed before data loss is applied.
type Generated struct {
	Trace *model.Trace
	Truth Truth
	// Planned is the pre-loss span set (used by the self-test to evaluate
	// partial traces against the surviving subset).
	Planned []genSpan
}

func (g *Generator) nextID(prefix string) string {
	g.seq++
	return fmt.Sprintf("%s-%d", prefix, g.seq)
}

// dur draws a service processing duration (ms) for the given urgency.
func (g *Generator) dur(svc, urgency string) int64 {
	base := map[string][2]int64{
		"gateway":  {20, 60},
		"review":   {300, 1500},
		"pricing":  {150, 800},
		"dispense": {800, 4000},
		"soak":     {15000, 30000},
		"decoct":   {10000, 45000},
		"package":  {500, 2500},
		"delivery": {2000, 12000},
	}[svc]
	d := base[0] + g.rng.Int63n(base[1]-base[0]+1)
	if urgency == "emergency" {
		d = int64(float64(d) * (0.45 + g.rng.Float64()*0.2))
	}
	return d
}

func (g *Generator) queueWait(urgency string) int64 {
	q := int64(100 + g.rng.Int63n(3000))
	if urgency == "emergency" {
		q = int64(float64(q) * 0.3)
	}
	return q
}
