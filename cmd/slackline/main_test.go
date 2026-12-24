package main

import (
	"bytes"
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
