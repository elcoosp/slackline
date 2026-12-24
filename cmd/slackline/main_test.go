package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestVersionAndDemo(t *testing.T) {
	var out, errBuf bytes.Buffer
	if err := run([]string{"version"}, &out, &errBuf); err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(out.String()) != "slackline 0.1.0" {
		t.Fatalf("version output = %q", out.String())
	}
	out.Reset()
	if err := run([]string{"demo"}, &out, &errBuf); err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(out.String(), "mode=batch"); got != 2 {
		t.Fatalf("demo output:\n%s", out.String())
	}
	out.Reset()
	if err := run([]string{"nope"}, &out, &errBuf); err == nil {
		t.Fatal("unknown command accepted")
	}
}

func TestSweepWritesFigures(t *testing.T) {
	dir := t.TempDir()
	var out, errBuf bytes.Buffer
	if err := run([]string{"sweep", "-out", dir, "-seeds", "2", "-tasks", "3"}, &out, &errBuf); err != nil {
		t.Fatalf("sweep: %v (stderr %s)", err, errBuf.String())
	}
	for _, name := range []string{"pareto.json", "pareto.md", "pareto.svg"} {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("%s missing: %v", name, err)
		}
		if len(b) == 0 {
			t.Fatalf("%s empty", name)
		}
		if name == "pareto.svg" && !bytes.Contains(b, []byte("<svg")) {
			t.Fatalf("svg does not contain an svg element")
		}
	}
}
