package main

import (
	"encoding/json"
	"errors"
	"hash/crc32"
	"maps"
	"os"
	"path/filepath"
	"slices"
)

type Entry struct {
	Term int
	At   int64
	Cmd  Command
}
type Image struct {
	Base, BaseTerm, Commit int
	Snapshot               Queue
	Log                    []Entry
}
type Disk struct {
	Member, Port, Term, Vote int
	Image                    Image
}

func (i Image) last() int { return i.Base + len(i.Log) }
func (i Image) lastTerm() int {
	if len(i.Log) == 0 {
		return i.BaseTerm
	}
	return i.Log[len(i.Log)-1].Term
}
func (i Image) replay() Queue {
	// Keys, parents and receipt results are immutable after insertion.
	src := i.Snapshot
	q := Queue{Jobs: make(map[string]*Job, len(src.Jobs)), Tail: maps.Clone(src.Tail), Seen: maps.Clone(src.Seen), Serial: src.Serial, Order: slices.Clone(src.Order), Ready: slices.Clone(src.Ready)}
	for id, j := range src.Jobs {
		copyJob := *j
		copyJob.Children = slices.Clone(j.Children)
		q.Jobs[id] = &copyJob
	}
	for _, e := range i.Log[:i.Commit-i.Base] {
		if e.Cmd.Op != "" {
			q.apply(e.Cmd, e.At)
		}
	}
	return q
}

type record struct {
	CRC  uint32
	Body json.RawMessage
}

func load(path string) (Disk, error) {
	var r record
	var d Disk
	b, err := os.ReadFile(path)
	if err != nil {
		return d, err
	}
	if json.Unmarshal(b, &r) != nil || crc32.ChecksumIEEE(r.Body) != r.CRC || json.Unmarshal(r.Body, &d) != nil || d.Image.Commit < d.Image.Base || d.Image.Commit > d.Image.last() || d.Image.Snapshot.Jobs == nil {
		return d, errors.New("invalid state checksum or log bounds")
	}
	return d, nil
}
func save(path string, d Disk, hook func(string)) error {
	body := encode(d)
	data := encode(record{crc32.ChecksumIEEE(body), body})
	f, err := os.OpenFile(path+".next", os.O_WRONLY|os.O_TRUNC|os.O_CREATE, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		if hook != nil {
			hook("written")
		}
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if hook != nil {
		hook("synced")
	}
	if err = os.Rename(path+".next", path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
