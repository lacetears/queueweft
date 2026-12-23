package main

import (
	"regexp"
	"slices"
	"strings"
	"sync"
)

type Command struct {
	Request, Op, ID, Note string
	Keys                  []string
	Token, Lease          int64
}
type Result struct {
	Code, ID     string
	Token, Until int64
	Keys         []string
}
type receipt struct {
	Input  string
	Result Result
}
type Job struct {
	ID, State, Resolution   string
	Keys, Parents, Children []string
	Remaining               int
	Token, Until            int64
}
type Queue struct {
	Jobs         map[string]*Job
	Tail         map[string]string
	Ready, Order []string
	Seen         map[string]receipt
	Serial       int64
}

func fresh() Queue {
	return Queue{Jobs: map[string]*Job{}, Tail: map[string]string{}, Seen: map[string]receipt{}}
}

var label = regexp.MustCompile("^[A-Za-z0-9_.-]{1,64}$")

func (c Command) valid() bool {
	if !label.MatchString(c.Request) || len(c.Note) > 160 || len(c.Keys) > 16 {
		return false
	}
	for _, k := range c.Keys {
		if !label.MatchString(k) {
			return false
		}
	}
	switch c.Op {
	case "claim":
		return c.Lease >= 10 && c.Lease <= 600000
	case "submit":
		return label.MatchString(c.ID) && len(c.Keys) > 0
	case "resolve":
		return label.MatchString(c.ID) && strings.TrimSpace(c.Note) != ""
	case "retry", "complete", "fail":
		return label.MatchString(c.ID) && c.Token > 0
	}
	return false
}
func (q *Queue) apply(c Command, now int64) Result {
	if !c.valid() {
		return Result{Code: "invalid"}
	}
	key := string(encode(c))
	if r, ok := q.Seen[c.Request]; ok {
		if r.Input != key {
			return Result{Code: "request-conflict"}
		}
		return r.Result
	}
	r := q.step(c, now)
	q.Seen[c.Request] = receipt{key, r}
	return r
}
func (q *Queue) step(c Command, now int64) Result {
	j := q.Jobs[c.ID]
	switch c.Op {
	case "submit":
		if j != nil {
			return Result{Code: "duplicate"}
		}
		keys := slices.Clone(c.Keys)
		slices.Sort(keys)
		j = &Job{ID: c.ID, State: "waiting", Keys: slices.Compact(keys)}
		for _, k := range j.Keys {
			if p := q.Tail[k]; p != "" && !slices.Contains(j.Parents, p) {
				j.Parents = append(j.Parents, p)
				q.Jobs[p].Children = append(q.Jobs[p].Children, c.ID)
			}
			q.Tail[k] = j.ID
		}
		q.Jobs[j.ID] = j
		q.Order = append(q.Order, j.ID)
		j.Remaining = len(j.Parents)
		if j.Remaining == 0 {
			q.enqueue(j)
		}
	case "claim":
		for _, id := range q.Order {
			x := q.Jobs[id]
			if x.State == "leased" && x.Until <= now {
				q.enqueue(x)
			}
		}
		if len(q.Ready) == 0 {
			return Result{Code: "empty"}
		}
		j = q.Jobs[q.Ready[0]]
		q.Ready = q.Ready[1:]
		q.Serial++
		j.Token = q.Serial
		j.Until = now + c.Lease
		j.State = "leased"
	case "resolve":
		if j == nil || j.State != "failed" {
			return Result{Code: "not-failed"}
		}
		j.Resolution = c.Note
		q.release(j)
	default:
		if j == nil || j.State != "leased" || c.Token != j.Token || now >= j.Until {
			return Result{Code: "stale"}
		}
		switch c.Op {
		case "retry":
			q.enqueue(j)
		case "fail":
			j.State = "failed"
		case "complete":
			q.release(j)
		}
	}
	return Result{"ok", j.ID, j.Token, j.Until, j.Keys}
}
func (q *Queue) enqueue(j *Job) { j.State = "ready"; j.Until = 0; q.Ready = append(q.Ready, j.ID) }
func (q *Queue) release(j *Job) {
	j.State = "done"
	for _, k := range j.Keys {
		if q.Tail[k] == j.ID {
			delete(q.Tail, k)
		}
	}
	for _, id := range j.Children {
		x := q.Jobs[id]
		x.Remaining--
		if x.Remaining == 0 {
			q.enqueue(x)
		}
	}
}

type Explanation struct {
	Job                    *Job
	Blockers, WouldRelease []string
}

func (q *Queue) explain(id string) Explanation {
	j := q.Jobs[id]
	e := Explanation{Job: j}
	if j == nil {
		return e
	}
	seen := map[string]bool{}
	var walk func(*Job)
	walk = func(x *Job) {
		for _, p := range x.Parents {
			if !seen[p] && q.Jobs[p].State != "done" {
				seen[p] = true
				e.Blockers = append(e.Blockers, p)
				walk(q.Jobs[p])
			}
		}
	}
	walk(j)
	if j.State == "failed" {
		for _, child := range j.Children {
			if q.Jobs[child].Remaining == 1 {
				e.WouldRelease = append(e.WouldRelease, child)
			}
		}
	}
	return e
}

// Destination models an atomic effect store with a per-resource high water mark.
type Destination struct {
	mu      sync.Mutex
	fence   map[string]int64
	effects map[string]int64
}

func (d *Destination) Write(r Result) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if r.Code != "ok" || r.Token <= 0 || len(r.Keys) == 0 {
		return false
	}
	if d.fence == nil {
		d.fence = map[string]int64{}
		d.effects = map[string]int64{}
	}
	for _, k := range r.Keys {
		if d.fence[k] > r.Token {
			return false
		}
	}
	for _, k := range r.Keys {
		d.fence[k] = r.Token
	}
	if d.effects[r.ID] == 0 {
		d.effects[r.ID] = r.Token
	}
	return true
}
