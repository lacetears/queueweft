package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

type network struct {
	nodes    map[int]*Node
	isolated int
}

func (w *network) RoundTrip(req *http.Request) (*http.Response, error) {
	defer req.Body.Close()
	id, _ := strconv.Atoi(req.URL.Port())
	var m RPC
	if err := json.NewDecoder(req.Body).Decode(&m); err != nil {
		return nil, err
	}
	if id == w.isolated || m.From == w.isolated {
		return nil, errors.New("partition")
	}
	out := w.nodes[id].receive(m)
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(encode(out))))}, nil
}
func TestPartition(t *testing.T) {
	w := &network{nodes: map[int]*Node{}}
	for i := 1; i <= 3; i++ {
		w.nodes[i] = &Node{path: filepath.Join(t.TempDir(), "state"), d: Disk{Member: i, Image: Image{Snapshot: fresh()}}}
	}
	old := transport
	transport = &http.Client{Transport: w}
	defer func() { transport = old }()
	a, b := w.nodes[1], w.nodes[2]
	a.tick()
	c := Command{Request: "one", Op: "submit", ID: "1", Keys: []string{"x"}}
	if a.command(c).Code != "ok" {
		t.Fatal("leader missing")
	}
	w.isolated = 1
	c.Request = "two"
	c.ID = "2"
	if a.command(c).Code != "unavailable" {
		t.Fatal("minority success")
	}
	b.deadline = time.Time{}
	b.tick()
	c.Request = "three"
	c.ID = "3"
	if b.command(c).Code != "ok" {
		t.Fatal("majority blocked")
	}
	w.isolated = 0
	b.tick()
	if a.leader || a.q.Jobs["2"] != nil || a.q.Jobs["1"] == nil || digest(a.q) != digest(b.q) {
		t.Fatal("divergent log after heal")
	}
}
