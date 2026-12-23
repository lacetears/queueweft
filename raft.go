package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"sync"
	"time"
)

type Node struct {
	mu, round    sync.Mutex
	d            Disk
	path         string
	q            Queue
	leader       bool
	deadline     time.Time
	lastMajority time.Time
}
type RPC struct {
	Term, From, Last, LastTerm int
	Image                      *Image
}
type Reply struct {
	Term int
	OK   bool
}

func (n *Node) persist() {
	if err := save(n.path, n.d, nil); err != nil {
		log.Fatal(err)
	}
}
func (n *Node) reset() {
	n.deadline = time.Now().Add(time.Duration(450+rand.Intn(450)) * time.Millisecond)
}
func (n *Node) advance(term int) {
	n.leader = false
	n.lastMajority = time.Time{}
	n.d.Term = term
	n.d.Vote = 0
	n.persist()
}
func (n *Node) receive(m RPC) Reply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if m.Term > n.d.Term {
		n.advance(m.Term)
	}
	no := Reply{Term: n.d.Term}
	if m.Term != n.d.Term || m.From < 1 || m.From > 3 || m.From == n.d.Member {
		return no
	}
	i := n.d.Image
	if m.Image == nil {
		if n.d.Vote != 0 && n.d.Vote != m.From || m.LastTerm < i.lastTerm() || m.LastTerm == i.lastTerm() && m.Last < i.last() {
			return no
		}
		n.d.Vote = m.From
		n.persist()
	} else {
		n.leader = false
		a := *m.Image
		// A complete leader image includes every committed prefix. Reject delayed
		// packets that would move a commit or this term's suffix backwards.
		if a.Base < 0 || a.Commit < a.Base || a.Commit > a.last() || a.last() < i.Commit || a.Snapshot.Jobs == nil || a.lastTerm() > m.Term || i.lastTerm() == m.Term && a.last() < i.last() {
			return no
		}
		// A newly elected leader may know less about commitment than a
		// follower even when its log contains all the committed entries.
		a.Commit = max(a.Commit, i.Commit)
		if i.last() != a.last() || i.lastTerm() != a.lastTerm() || i.Commit != a.Commit || i.Base != a.Base {
			n.d.Image = a
			n.persist()
			n.q = a.replay()
		}
	}
	n.reset()
	return Reply{n.d.Term, true}
}

var transport = &http.Client{Timeout: 200 * time.Millisecond, Transport: &http.Transport{MaxIdleConnsPerHost: 4}}

func url(port, id int) string { return fmt.Sprintf("http://127.0.0.1:%d", port+id) }
func post(endpoint string, x, y any) error {
	resp, err := transport.Post(endpoint, "application/json", bytes.NewReader(encode(x)))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(y)
}

// Caller serializes outbound rounds. Inbound RPCs can still advance the term.
func (n *Node) majority(m RPC) bool {
	port := n.d.Port
	replies := make(chan Reply, 2)
	for id := 1; id <= 3; id++ {
		if id != m.From {
			go func() { var r Reply; _ = post(url(port, id)+"/peer", m, &r); replies <- r }()
		}
	}
	n.mu.Unlock()
	count := 1
	term := m.Term
	for range 2 {
		r := <-replies
		if r.Term > term {
			term = r.Term
		}
		if r.OK && r.Term == m.Term {
			count++
		}
	}
	n.mu.Lock()
	if term > n.d.Term {
		n.advance(term)
	}
	return n.d.Term == m.Term && count >= 2
}
func (n *Node) tick() {
	n.round.Lock()
	defer n.round.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.leader {
		if time.Now().Before(n.deadline) {
			return
		}
		n.reset()
		n.d.Term++
		n.d.Vote = n.d.Member
		n.persist()
		i := n.d.Image
		if !n.majority(RPC{Term: n.d.Term, From: n.d.Member, Last: i.last(), LastTerm: i.lastTerm()}) {
			return
		}
		n.leader = true
		n.d.Image.Log = append(i.Log, Entry{Term: n.d.Term})
		n.persist()
	}
	n.replicate()
}
func (n *Node) replicate() bool {
	image := n.d.Image
	if !n.majority(RPC{Term: n.d.Term, From: n.d.Member, Image: &image}) || !n.leader {
		return false
	}
	n.lastMajority = time.Now()
	i := &n.d.Image
	if i.Commit < i.last() && i.lastTerm() == n.d.Term {
		i.Commit = i.last()
		n.q = i.replay()
		if len(i.Log) >= 32 {
			*i = Image{Base: i.Commit, BaseTerm: n.d.Term, Commit: i.Commit, Snapshot: n.q}
		}
		n.persist()
	}
	return true
}
func (n *Node) command(c Command) Result {
	if !c.valid() {
		return Result{Code: "invalid"}
	}
	n.round.Lock()
	defer n.round.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.leader {
		return Result{Code: "not-leader"}
	}
	i := &n.d.Image
	if i.last()-i.Commit >= 64 {
		return Result{Code: "unavailable"}
	}
	i.Log = append(i.Log, Entry{n.d.Term, time.Now().UnixMilli(), c})
	n.persist()
	if !n.replicate() {
		return Result{Code: "unavailable"}
	}
	r := n.q.Seen[c.Request]
	if r.Input != string(encode(c)) {
		return Result{Code: "request-conflict"}
	}
	return r.Result
}

type Status struct {
	Member, Term, Commit, Base, Ready, Waiting, Leased int
	Leader, RecentMajority                             bool
	Digest                                             string
}

func (n *Node) status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	s := Status{Member: n.d.Member, Term: n.d.Term, Commit: n.d.Image.Commit, Base: n.d.Image.Base, Leader: n.leader, RecentMajority: n.leader && time.Since(n.lastMajority) < time.Second, Ready: len(n.q.Ready), Digest: digest(n.q)}
	for _, j := range n.q.Jobs {
		switch j.State {
		case "waiting":
			s.Waiting++
		case "leased":
			s.Leased++
		}
	}
	return s
}
