// Command traceanalyzer generates (or ingests) pharmacy call chains, runs the
// critical-path analysis, aggregates them with bounded memory, and serves the
// web UI.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"traceanalyzer/internal/aggregate"
	"traceanalyzer/internal/analyzer"
	"traceanalyzer/internal/model"
	"traceanalyzer/internal/simulator"
	"traceanalyzer/internal/web"
)

func main() {
	var (
		seed      = flag.Int64("seed", 20261128, "fixed RNG seed for reproducible simulation")
		count     = flag.Int("count", 50000, "number of simulated chains")
		dropSpan  = flag.Float64("drop-span", 0.05, "simulated fragment loss rate")
		openSpan  = flag.Float64("open-span", 0.02, "simulated still-open span rate")
		dropMsg   = flag.Float64("drop-msg", 0.04, "simulated message-link loss rate")
		zeroSkew  = flag.Bool("zero-skew", false, "align all service clocks (exact attribution demo)")
		input     = flag.String("input", "", "path to a JSON lines file of model.Trace (skips simulation)")
		addr      = flag.String("addr", ":8080", "HTTP listen address")
		reservoir = flag.Int("reservoir", 300, "max detailed chains retained per bucket")
	)
	flag.Parse()

	agg := aggregate.New(*reservoir, *seed)
	start := time.Now()

	if *input != "" {
		n, err := ingestFile(*input, agg)
		if err != nil {
			log.Fatalf("ingest failed: %v", err)
		}
		log.Printf("ingested %d chains from %s in %s", n, *input, time.Since(start))
	} else {
		n := generateAndAnalyze(*seed, *count, *dropSpan, *openSpan, *dropMsg, *zeroSkew, agg)
		log.Printf("generated+analyzed %d chains in %s (%.0f chains/s)",
			n, time.Since(start), float64(n)/time.Since(start).Seconds())
	}

	srv := web.New(agg)
	log.Printf("serving UI and API on http://localhost%s", *addr)
	if err := http.ListenAndServe(*addr, srv.Handler()); err != nil {
		log.Fatal(err)
	}
}

func generateAndAnalyze(seed int64, count int, dropSpan, openSpan, dropMsg float64, zeroSkew bool, agg *aggregate.Aggregator) int {
	gen := simulator.NewGenerator(simulator.Config{
		Seed: seed, Count: count,
		DropSpanRate: dropSpan, OpenSpanRate: openSpan, DropMsgRate: dropMsg,
		ZeroSkew: zeroSkew,
	})
	for i := 0; i < count; i++ {
		g := gen.BuildOne(i)
		agg.Add(analyzer.Analyze(g.Trace))
	}
	return count
}

// ingestFile reads newline-delimited JSON traces, the format a real collector
// export would use.
func ingestFile(path string, agg *aggregate.Aggregator) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	dec := json.NewDecoder(f)
	n := 0
	for dec.More() {
		var tr model.Trace
		if err := dec.Decode(&tr); err != nil {
			return n, fmt.Errorf("trace %d: %w", n, err)
		}
		agg.Add(analyzer.Analyze(&tr))
		n++
	}
	return n, nil
}
