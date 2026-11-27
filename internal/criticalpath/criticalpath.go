// Package criticalpath is the single, shared longest-path (CPM) engine used
// by both the production analyzer and the simulator's independent ground
// truth. Sharing one implementation guarantees that "the string of fragments
// that decides total duration" is computed identically in the self-test and
// in production.
package criticalpath

import "sort"

// Span is the neutral description of one fragment in corrected global time.
type Span struct {
	ID       string
	ParentID string
	Start    int64
	End      int64
	IsLeaf   bool // true when the span has no tree children
	Failed   bool // failed retry attempt (never on the useful critical path)
}

// Message links a producer span to a consumer span across an async boundary.
type Message struct {
	ID         string
	ProducerID string
	ConsumerID string
}

// Result is the solved critical path.
type Result struct {
	CriticalSpans map[string]bool
	CriticalMsgs  map[string]bool
	Length        int64
	SinkID        string
}

type node struct {
	spanID string
	end    bool
	t      int64
}

type edge struct {
	from, to int
	w        int64
	owner    string
	msg      string
}

// Solve computes the critical path for spans and messages in corrected time.
func Solve(spans []Span, msgs []Message) Result {
	res := Result{CriticalSpans: map[string]bool{}, CriticalMsgs: map[string]bool{}}
	if len(spans) == 0 {
		return res
	}
	byID := map[string]Span{}
	for _, s := range spans {
		byID[s.ID] = s
	}

	idx := map[string][2]int{}
	var nodes []node
	for k, s := range spans {
		idx[s.ID] = [2]int{2 * k, 2*k + 1}
		nodes = append(nodes,
			node{s.ID, false, s.Start},
			node{s.ID, true, s.End},
		)
	}

	var edges []edge
	link := func(a, b int, w int64, owner, msg string) {
		if a == b || nodes[b].t < nodes[a].t {
			return
		}
		edges = append(edges, edge{a, b, w, owner, msg})
	}
	// Leaf spans own their duration; orchestrators rely on nesting edges.
	for _, s := range spans {
		if !s.IsLeaf {
			continue
		}
		ij := idx[s.ID]
		link(ij[0], ij[1], s.End-s.Start, s.ID, "")
	}
	for _, s := range spans {
		if s.ParentID == "" {
			continue
		}
		p, ok := byID[s.ParentID]
		if !ok {
			continue
		}
		pj, ij := idx[p.ID], idx[s.ID]
		link(pj[0], ij[0], s.Start-p.Start, p.ID, "")
		link(ij[1], pj[1], p.End-s.End, p.ID, "")
	}
	for _, m := range msgs {
		p, okp := byID[m.ProducerID]
		c, okc := byID[m.ConsumerID]
		if !okp || !okc {
			continue
		}
		link(idx[p.ID][1], idx[c.ID][0], c.Start-p.End, c.ID, m.ID)
	}

	// Build a deterministic topological order with Kahn's algorithm. The
	// ready queue is sorted by (time, start-before-end, span id) so equal
	// timestamps resolve consistently. Coincident zero-weight edges are
	// honored as real precedence constraints, which removes every back-edge.
	indeg := make([]int, len(nodes))
	adj := make([][]edge, len(nodes))
	for _, e := range edges {
		adj[e.from] = append(adj[e.from], e)
		indeg[e.to]++
	}
	nodeLess := func(a, b int) bool {
		x, y := nodes[a], nodes[b]
		if x.t != y.t {
			return x.t < y.t
		}
		if x.end != y.end {
			return !x.end
		}
		return x.spanID < y.spanID
	}
	var ready []int
	for i := range nodes {
		if indeg[i] == 0 {
			ready = append(ready, i)
		}
	}
	var topo []int
	for len(ready) > 0 {
		sort.Slice(ready, func(i, j int) bool { return nodeLess(ready[i], ready[j]) })
		n := ready[0]
		ready = ready[1:]
		topo = append(topo, n)
		for _, e := range adj[n] {
			indeg[e.to]--
			if indeg[e.to] == 0 {
				ready = append(ready, e.to)
			}
		}
	}
	// Defensive: if a cycle (corrupt data) prevents full ordering, append the
	// remaining nodes in deterministic order so the sweep still completes.
	if len(topo) < len(nodes) {
		seen := make([]bool, len(nodes))
		for _, n := range topo {
			seen[n] = true
		}
		var rest []int
		for i := range nodes {
			if !seen[i] {
				rest = append(rest, i)
			}
		}
		sort.Slice(rest, func(i, j int) bool { return nodeLess(rest[i], rest[j]) })
		topo = append(topo, rest...)
	}

	// Multi-source longest path over the topological order.
	const neg = int64(-1)
	best := make([]int64, len(nodes))
	pred := make([]edge, len(nodes))
	hasPred := make([]bool, len(nodes))
	for i := range nodes {
		best[i] = neg
	}
	for _, n := range topo {
		if best[n] == neg {
			if !nodes[n].end {
				best[n] = 0 // source start event
			}
		}
		if best[n] == neg {
			continue
		}
		for _, e := range adj[n] {
			cand := best[n] + e.w
			if best[e.to] == neg || cand > best[e.to] ||
				(cand == best[e.to] && edgeDominates(e, pred[e.to], nodes)) {
				best[e.to] = cand
				pred[e.to] = e
				hasPred[e.to] = true
			}
		}
	}

	// Sink = end node at the latest physical timestamp; ties use best score.
	sink := -1
	for i, n := range nodes {
		if !n.end {
			continue
		}
		if sink == -1 ||
			n.t > nodes[sink].t ||
			(n.t == nodes[sink].t && best[i] > best[sink]) ||
			(n.t == nodes[sink].t && best[i] == best[sink] && n.spanID < nodes[sink].spanID) {
			sink = i
		}
	}
	if sink == -1 {
		return res
	}
	res.SinkID = nodes[sink].spanID
	res.Length = best[sink]

	cur := sink
	for hasPred[cur] {
		e := pred[cur]
		if e.owner != "" && !byID[e.owner].Failed {
			res.CriticalSpans[e.owner] = true
		}
		if e.msg != "" {
			res.CriticalMsgs[e.msg] = true
		}
		cur = e.from
	}
	if sid := nodes[sink].spanID; sid != "" && !byID[sid].Failed {
		res.CriticalSpans[sid] = true
	}
	return res
}

// edgeDominates breaks an equal-weight tie at a node: prefer the incoming
// edge whose source event is later (the latest-finishing upstream branch),
// then the edge with the lexicographically smaller owner for determinism.
// This makes parallel branches resolve to the one that actually ends last.
func edgeDominates(a, b edge, nodes []node) bool {
	if nodes[a.from].t != nodes[b.from].t {
		return nodes[a.from].t > nodes[b.from].t
	}
	if a.owner != b.owner {
		return a.owner < b.owner
	}
	return a.msg < b.msg
}
