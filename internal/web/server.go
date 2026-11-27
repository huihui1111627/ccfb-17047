// Package web serves the analysis UI and a small JSON API over an Aggregator.
package web

import (
	"embed"
	"encoding/json"
	"net/http"
	"sort"

	"traceanalyzer/internal/aggregate"
	"traceanalyzer/internal/analyzer"
)

//go:embed static/*
var staticFS embed.FS

// Server exposes the aggregator over HTTP.
type Server struct {
	Agg *aggregate.Aggregator
	mux *http.ServeMux
}

// New builds a Server.
func New(agg *aggregate.Aggregator) *Server {
	s := &Server{Agg: agg, mux: http.NewServeMux()}
	s.routes()
	return s
}

func (s *Server) routes() {
	// Exact API patterns take precedence; the file server is mounted last and
	// only serves non-API paths, otherwise its "/" pattern would shadow them.
	s.mux.HandleFunc("/api/buckets", s.handleBuckets)
	s.mux.HandleFunc("/api/ranking", s.handleRanking)
	s.mux.HandleFunc("/api/compare", s.handleCompare)
	s.mux.HandleFunc("/api/trace", s.handleTrace)
	s.mux.HandleFunc("/api/samples", s.handleSamples)

	fileServer := http.FileServer(http.FS(staticFS))
	s.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if len(r.URL.Path) >= 5 && r.URL.Path[:5] == "/api/" {
			http.NotFound(w, r)
			return
		}
		fileServer.ServeHTTP(w, r)
	})
}

// Handler returns the root HTTP handler.
func (s *Server) Handler() http.Handler { return s.mux }

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func (s *Server) handleBuckets(w http.ResponseWriter, r *http.Request) {
	buckets := s.Agg.Buckets()
	writeJSON(w, buckets)
}

func (s *Server) handleRanking(w http.ResponseWriter, r *http.Request) {
	period := r.URL.Query().Get("period")
	urgency := r.URL.Query().Get("urgency")
	b, ok := s.Agg.Snapshot(period, urgency)
	if !ok {
		writeJSON(w, map[string]any{"period": period, "urgency": urgency, "ranked": []aggregate.ServiceStat{}})
		return
	}
	writeJSON(w, b)
}

func (s *Server) handleCompare(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	cmp := s.Agg.Compare(q.Get("before"), q.Get("after"), q.Get("urgency"))
	writeJSON(w, cmp)
}

func (s *Server) handleTrace(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	res, ok := s.Agg.SampleResult(id)
	if !ok {
		http.Error(w, "trace not in reservoir sample", http.StatusNotFound)
		return
	}
	writeJSON(w, res)
}

func (s *Server) handleSamples(w http.ResponseWriter, r *http.Request) {
	period := r.URL.Query().Get("period")
	urgency := r.URL.Query().Get("urgency")
	ids := s.Agg.SampleIDs(period, urgency)
	sort.Strings(ids)
	// Keep the response compact even for large reservoirs.
	if len(ids) > 200 {
		ids = ids[:200]
	}
	writeJSON(w, map[string]any{"ids": ids})
}

// ensure analyzer types are referenced for docs tooling.
var _ = analyzer.TraceResult{}
