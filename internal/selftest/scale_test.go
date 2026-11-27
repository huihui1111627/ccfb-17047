package selftest

import (
	"runtime"
	"testing"

	"traceanalyzer/internal/aggregate"
	"traceanalyzer/internal/analyzer"
	"traceanalyzer/internal/simulator"
)

// TestScaleThroughputAndMemory runs hundreds of thousands of chains through
// the full pipeline and verifies throughput and bounded-memory aggregation.
func TestScaleThroughputAndMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("scale test skipped in short mode")
	}
	const n = 200000
	gen := simulator.NewGenerator(simulator.Config{
		Seed: 99, Count: n, ZeroSkew: true,
		DropSpanRate: 0.03, OpenSpanRate: 0.01, DropMsgRate: 0.02,
	})
	agg := aggregate.New(200, 5)

	var memBefore, memAfter runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&memBefore)

	var analyzed int
	start := nanotime()
	for i := 0; i < n; i++ {
		g := gen.BuildOne(i)
		res := analyzer.Analyze(g.Trace)
		agg.Add(res)
		analyzed++
	}
	elapsed := nanotime() - start

	runtime.GC()
	runtime.ReadMemStats(&memAfter)

	perChainUs := float64(elapsed) / float64(analyzed) / 1000.0
	t.Logf("analyzed=%d elapsed_ms=%d per_chain_us=%.2f", analyzed, elapsed/1e6, perChainUs)
	t.Logf("heap before=%dMB after=%dMB growth=%dMB",
		memBefore.HeapAlloc/1e6, memAfter.HeapAlloc/1e6,
		(memAfter.HeapAlloc-memBefore.HeapAlloc)/1e6)

	if analyzed != n {
		t.Fatalf("analyzed %d want %d", analyzed, n)
	}
	// Throughput: must keep up with millions/day. 200k chains should finish
	// well within the test window; assert a generous per-chain ceiling.
	if perChainUs > 1000 {
		t.Fatalf("too slow: %.2f us/chain", perChainUs)
	}
	// Memory must not scale with chain count: aggregator retains bounded
	// samples plus small per-service maps. Allow a generous ceiling.
	growthMB := int64(memAfter.HeapAlloc) - int64(memBefore.HeapAlloc)
	if growthMB > 200*1024*1024 {
		t.Fatalf("heap grew %d bytes, aggregation is not bounded", growthMB)
	}
	// Every chain was rolled up even though only a bounded sample is stored.
	total := int64(0)
	for _, b := range agg.Buckets() {
		total += b.ChainCount
	}
	if total != n {
		t.Fatalf("aggregated chains %d want %d", total, n)
	}
}
