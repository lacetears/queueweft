package main

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"
)

func TestModel(t *testing.T) {
	g := rand.New(rand.NewSource(21))
	q := fresh()
	for i := 0; i < 600; i++ {
		id := fmt.Sprint(i)
		if g.Intn(2) == 0 {
			q.apply(Command{Request: id, Op: "submit", ID: id, Keys: []string{fmt.Sprint(g.Intn(20)), fmt.Sprint(g.Intn(20))}}, 0)
		} else {
			r := q.apply(Command{Request: id, Op: "claim", Lease: 100}, 1)
			if r.Code == "ok" {
				q.apply(Command{Request: "a" + id, Op: "complete", ID: r.ID, Token: r.Token}, 2)
			}
		}
		busy := map[string]bool{}
		for _, k := range q.Order {
			j := q.Jobs[k]
			if j.State == "done" {
				continue
			}
			blocked := false
			for _, key := range j.Keys {
				blocked = blocked || busy[key]
				busy[key] = true
			}
			if blocked != (j.State == "waiting") || blocked == slices.Contains(q.Ready, k) {
				t.Fatal(i, j)
			}
		}
	}
}
func TestLease(t *testing.T) {
	q := fresh()
	c := Command{Request: "a", Op: "submit", ID: "x", Keys: []string{"A", "A"}}
	if q.apply(c, 0).Code != "ok" || q.apply(c, 0).Code != "ok" || len(q.Ready) != 1 {
		t.Fatal()
	}
	c.ID = "y"
	if q.apply(c, 0).Code != "request-conflict" {
		t.Fatal()
	}
	a := q.apply(Command{Request: "b", Op: "claim", Lease: 10}, 0)
	b := q.apply(Command{Request: "c", Op: "claim", Lease: 10}, 10)
	var d Destination
	if !d.Write(b) || d.Write(a) || !d.Write(b) || len(d.effects) != 1 {
		t.Fatal(a, b)
	}
	if q.apply(Command{Request: "d", Op: "complete", ID: "x", Token: a.Token}, 11).Code != "stale" {
		t.Fatal()
	}
	if q.apply(Command{Request: "e", Op: "retry", ID: "x", Token: b.Token}, 12).Code != "ok" || len(q.Ready) != 1 {
		t.Fatal()
	}
}

func TestInputBounds(t *testing.T) {
	q := fresh()
	before := digest(q)
	for _, c := range []Command{
		{Op: "submit", ID: "x", Keys: []string{"key"}},
		{Request: "a", Op: "submit", ID: "x", Keys: []string{"bad key"}},
		{Request: "a", Op: "submit", ID: "x", Keys: make([]string, 17)},
		{Request: "a", Op: "resolve", ID: "x", Note: "  "},
		{Request: "a", Op: "claim", Lease: 9},
		{Request: "a", Op: "claim", Lease: 600001},
		{Request: "a", Op: "complete", ID: "x"},
	} {
		if q.apply(c, 1).Code != "invalid" || digest(q) != before {
			t.Fatal(c)
		}
	}
}
func TestJoin(t *testing.T) {
	q := fresh()
	for _, s := range []struct {
		id   string
		keys []string
	}{{"A", []string{"a", "b"}}, {"B", []string{"c"}}, {"C", []string{"a", "b", "c"}}} {
		q.apply(Command{Request: s.id, Op: "submit", ID: s.id, Keys: s.keys}, 1)
	}
	if q.Jobs["C"].Remaining != 2 {
		t.Fatal("duplicate parent")
	}
	for _, id := range []string{"A", "B"} {
		r := q.apply(Command{Request: "get" + id, Op: "claim", Lease: 100}, 2)
		if r.ID != id || q.apply(Command{Request: "fail" + id, Op: "fail", ID: id, Token: r.Token}, 3).Code != "ok" {
			t.Fatal(r)
		}
	}
	if len(q.explain("A").WouldRelease) != 0 {
		t.Fatal("second parent still blocks")
	}
	for _, id := range []string{"A", "B"} {
		q.apply(Command{Request: "resolve" + id, Op: "resolve", ID: id, Note: "checked"}, 4)
		if id == "A" && !slices.Equal(q.explain("B").WouldRelease, []string{"C"}) {
			t.Fatal("missing impact")
		}
	}
	if !slices.Equal(q.Ready, []string{"C"}) {
		t.Fatal(q.Ready)
	}
}
