package main

import (
	"path/filepath"
	"testing"
)

func TestTermAndVote(t *testing.T) {
	n := &Node{path: filepath.Join(t.TempDir(), "state"), d: Disk{Member: 1, Image: Image{Snapshot: fresh()}}}
	if !n.receive(RPC{Term: 2, From: 2}).OK || n.receive(RPC{Term: 2, From: 3}).OK {
		t.Fatal("double vote")
	}
	disk, err := load(n.path)
	if err != nil || disk.Vote != 2 || disk.Term != 2 {
		t.Fatal(disk, err)
	}
	i := Image{Log: []Entry{{Term: 2}}, Snapshot: fresh(), Commit: 1}
	if !n.receive(RPC{Term: 2, From: 2, Image: &i}).OK {
		t.Fatal()
	}
	if n.receive(RPC{Term: 3, From: 3}).OK || n.receive(RPC{Term: 2, From: 2, Image: &i}).OK {
		t.Fatal("stale history")
	}
}

func TestCommitDoesNotRegress(t *testing.T) {
	i := Image{Snapshot: fresh(), Commit: 1, Log: []Entry{{Term: 1}}}
	n := &Node{path: filepath.Join(t.TempDir(), "state"), d: Disk{Member: 2, Term: 1, Image: i}}
	next := Image{Snapshot: fresh(), Log: []Entry{{Term: 1}, {Term: 2}}}
	if !n.receive(RPC{Term: 2, From: 1, Image: &next}).OK || n.d.Image.Commit != 1 {
		t.Fatal("failed leader transition")
	}
}
func TestReplayIsolation(t *testing.T) {
	q := fresh()
	q.apply(Command{Request: "a", Op: "submit", ID: "a", Keys: []string{"key"}}, 0)
	before := digest(q)
	i := Image{Snapshot: q, Log: []Entry{{Cmd: Command{Request: "b", Op: "submit", ID: "b", Keys: []string{"key"}}}, {Cmd: Command{Request: "c", Op: "claim", Lease: 200}}}, Commit: 2}
	after := i.replay()
	if before != digest(q) || after.Jobs["a"].State != "leased" || after.Jobs["b"].Remaining != 1 {
		t.Fatal("snapshot mutated")
	}
}
