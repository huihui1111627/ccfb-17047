// Package skew estimates per-service clock offsets from nesting and
// message-happens-before constraints.
//
// Let off[S] be the value such that corrected(t) = raw(t) + off[S].
//
// For a parent span on P and child on C, nesting requires:
//
//	child.start + off[C] >= parent.start + off[P] -> off[P] <= off[C] + (child.start - parent.start)
//	child.end   + off[C] <= parent.end   + off[P] -> off[C] <= off[P] + (parent.end   - child.end)
//
// For a producer P and consumer C joined by a message:
//
//	consumer.start + off[C] >= producer.end + off[P] -> off[P] <= off[C] + (consumer.start - producer.end)
//
// These are ordinary difference constraints off[v] <= off[u] + w. The
// weights are frequently negative (skewed raw clocks routinely put a child
// "before" its parent); that is exactly what the solver must compensate for.
// They are solved as shortest paths from a virtual super-source (every
// distance initialized to 0), then shifted so the root service has offset 0.
package skew

import (
	"fmt"

	"traceanalyzer/internal/model"
)

type edge struct {
	u, v string
	w    int64
	kind int
}

const (
	edgeNest = 1
	edgeMsg  = 2
)

// Estimate returns service -> offset (corrected = raw + offset) plus issues.
// A genuine negative cycle (constraints no constant offsets can satisfy,
// meaning corrupt rather than merely skewed data) degrades to a best-effort
// solution built from the physically stronger nesting constraints.
func Estimate(spans []model.Span, rootService string) (map[string]int64, []string) {
	var issues []string

	byID := make(map[string]model.Span, len(spans))
	services := make(map[string]struct{})
	for _, s := range spans {
		byID[s.ID] = s
		services[s.Service] = struct{}{}
		if s.End <= s.Start {
			issues = append(issues, fmt.Sprintf("span %s on %s has non-positive duration", s.ID, s.Service))
		}
	}
	if rootService == "" && len(spans) > 0 {
		rootService = spans[0].Service
	}
	services[rootService] = struct{}{}

	var edges []edge
	add := func(u, v string, w int64, kind int) { edges = append(edges, edge{u, v, w, kind}) }

	producers := map[string]model.Span{}
	for _, s := range spans {
		if s.MsgRole == model.MsgProduce && s.MsgID != "" {
			producers[s.MsgID] = s
		}
	}

	for _, c := range spans {
		if c.End <= c.Start {
			continue
		}
		if c.ParentID != "" {
			if p, ok := byID[c.ParentID]; ok && p.End > p.Start && p.Service != c.Service {
				add(c.Service, p.Service, c.Start-p.Start, edgeNest)
				add(p.Service, c.Service, p.End-c.End, edgeNest)
			}
		}
		if c.MsgRole == model.MsgConsume && c.MsgID != "" {
			if p, ok := producers[c.MsgID]; ok && p.Service != c.Service {
				add(c.Service, p.Service, c.Start-p.End, edgeMsg)
			}
		}
	}

	n := len(services)
	res, inconsistent := bf(edges, zeroDist(services), n)
	if inconsistent {
		// Genuinely unsatisfiable (data corruption, not skew). Fall back to
		// nesting constraints alone so a bad message edge cannot poison
		// every offset; flag the reduced confidence.
		var treeEdges []edge
		for _, e := range edges {
			if e.kind == edgeNest {
				treeEdges = append(treeEdges, e)
			}
		}
		off2, bad := bf(treeEdges, zeroDist(services), n)
		if !bad {
			res = off2
			issues = append(issues, "message ordering conflicts with span nesting; message edges ignored for skew")
		} else {
			issues = append(issues, "clock constraints are inconsistent (negative cycle); skew correction is best-effort")
		}
	}

	shift := res[rootService]
	out := make(map[string]int64, len(res))
	for svc, d := range res {
		out[svc] = d - shift
	}
	return out, issues
}

func zeroDist(services map[string]struct{}) map[string]int64 {
	dist := make(map[string]int64, len(services))
	for svc := range services {
		dist[svc] = 0
	}
	return dist
}

// bf runs Bellman-Ford from a virtual super-source. Negative weights are
// normal here; only a negative cycle surviving n passes is an error.
func bf(edges []edge, dist map[string]int64, n int) (map[string]int64, bool) {
	inconsistent := false
	for i := 0; i < n; i++ {
		changed := false
		for _, e := range edges {
			if nd := dist[e.u] + e.w; nd < dist[e.v] {
				dist[e.v] = nd
				changed = true
				if i == n-1 {
					inconsistent = true
				}
			}
		}
		if !changed {
			break
		}
	}
	return dist, inconsistent
}
