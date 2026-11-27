package analyzer

import (
	"sort"
)

// markRetries identifies failed attempts (error spans that are not the final
// attempt of their retry group) and flags them. The shared timeline cutter
// turns flagged spans and their backoff gaps into retry-waste blocks.
func (a *analysis) markRetries() {
	groups := map[string][]*cspan{}
	for _, cs := range a.spans {
		if cs.RetryGroup != "" {
			groups[cs.RetryGroup] = append(groups[cs.RetryGroup], cs)
		}
	}
	for gid, members := range groups {
		sort.Slice(members, func(i, j int) bool { return members[i].AttemptNo < members[j].AttemptNo })
		var finals int
		for _, m := range members {
			if m.Final {
				finals++
			}
			if m.Error && !m.Final {
				m.failed = true
			}
		}
		if finals == 0 {
			a.addIssue("retry_open", "retry group "+gid+" has no final attempt", "warn")
		}
		if finals > 1 {
			a.addIssue("retry_ambiguous", "retry group "+gid+" has multiple final attempts", "warn")
		}
	}
}

// dag is the causal graph: tree edges plus async message edges. It is used for
// structural data-quality checks (multiple roots, cycles, dangling parents).
type dag struct {
	next     map[string][]*cspan
	pred     map[string][]*cspan
	roots    []*cspan
	reach    map[string]map[string]bool
	hasCycle bool
}

func (a *analysis) buildDAG() *dag {
	d := &dag{next: map[string][]*cspan{}, pred: map[string][]*cspan{}}
	hasParent := map[string]bool{}
	for _, cs := range a.spans {
		if cs.ParentID != "" {
			if p, ok := a.byID[cs.ParentID]; ok {
				d.next[p.ID] = append(d.next[p.ID], cs)
				d.pred[cs.ID] = append(d.pred[cs.ID], p)
				hasParent[cs.ID] = true
			}
		}
	}
	for msgID, prod := range a.msgProduce {
		for _, cons := range a.msgConsume[msgID] {
			d.next[prod.ID] = append(d.next[prod.ID], cons)
			d.pred[cons.ID] = append(d.pred[cons.ID], prod)
			hasParent[cons.ID] = true
		}
	}
	for _, cs := range a.spans {
		if !hasParent[cs.ID] {
			d.roots = append(d.roots, cs)
		}
	}
	sort.Slice(d.roots, func(i, j int) bool { return d.roots[i].cs < d.roots[j].cs })
	if len(d.roots) > 1 {
		a.addIssue("multiple_roots", "chain has "+itoa(len(d.roots))+" disconnected fragments; missing links suspected", "warn")
	}

	d.reach = map[string]map[string]bool{}
	color := map[string]int{}
	var visit func(cs *cspan)
	visit = func(cs *cspan) {
		if color[cs.ID] == 1 {
			d.hasCycle = true
			return
		}
		if color[cs.ID] == 2 {
			return
		}
		color[cs.ID] = 1
		set := map[string]bool{cs.ID: true}
		for _, nx := range d.next[cs.ID] {
			visit(nx)
			for k := range d.reach[nx.ID] {
				set[k] = true
			}
		}
		color[cs.ID] = 2
		d.reach[cs.ID] = set
	}
	for _, cs := range a.spans {
		visit(cs)
	}
	if d.hasCycle {
		a.complete = false
		a.addIssue("cycle", "causal graph contains a cycle; some references are corrupt", "error")
	}
	return d
}
