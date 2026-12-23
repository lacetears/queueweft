package main

import (
	"strconv"
	"testing"
)

func BenchmarkReplay(b *testing.B) {
	q := fresh()
	for i := range 100 {
		id := strconv.Itoa(i)
		q.apply(Command{Request: id, Op: "submit", ID: id, Keys: []string{id}}, 1)
	}
	image := Image{Snapshot: q, Base: 100, Commit: 120}
	for i := range 20 {
		image.Log = append(image.Log, Entry{Cmd: Command{Request: "x" + strconv.Itoa(i), Op: "claim", Lease: 100}})
	}
	b.ResetTimer()
	for b.Loop() {
		image.replay()
	}
}
