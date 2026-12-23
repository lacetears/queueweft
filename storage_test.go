package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestCrash(t *testing.T) {
	if phase := os.Getenv("QW_TEST_PHASE"); phase != "" {
		path := os.Getenv("QW_TEST_FILE")
		d, err := load(path)
		if err != nil {
			t.Fatal(err)
		}
		d.Term++
		d.Image.Base = 32
		d.Image.Commit = 32
		save(path, d, func(at string) {
			if at == phase {
				os.Exit(77)
			}
		})
		t.Fatal("missed crash")
	}
	path := filepath.Join(t.TempDir(), "state")
	d := Disk{Term: 3, Image: Image{Snapshot: fresh()}}
	if err := save(path, d, nil); err != nil {
		t.Fatal(err)
	}
	for _, phase := range []string{"written", "synced"} {
		c := exec.Command(os.Args[0], "-test.run=^TestCrash$")
		c.Env = append(os.Environ(), "QW_TEST_PHASE="+phase, "QW_TEST_FILE="+path)
		var ex *exec.ExitError
		if !errors.As(c.Run(), &ex) || ex.ExitCode() != 77 {
			t.Fatal(phase)
		}
		restored, err := load(path)
		if err != nil || restored.Term != 3 || restored.Image.Base != 0 {
			t.Fatal(err, restored)
		}
	}
	if err := os.Truncate(path, 12); err != nil {
		t.Fatal(err)
	}
	if _, err := load(path); err == nil {
		t.Fatal("accepted torn log")
	}
	if save(filepath.Join(path, "missing"), d, nil) == nil {
		t.Fatal("accepted failed write")
	}
}
