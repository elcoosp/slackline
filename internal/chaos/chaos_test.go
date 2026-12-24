package chaos

import (
	"reflect"
	"testing"
)

func TestChaosBrownoutAndClockJumps500SeededRuns(t *testing.T) {
	rep := Run(Config{Seed: 1, Runs: 500})
	if !rep.OK() {
		t.Fatalf("chaos failures (%d): %+v", len(rep.Failures), rep.Failures[:min(5, len(rep.Failures))])
	}
	if rep.Runs != 500 {
		t.Fatalf("runs = %d", rep.Runs)
	}
}

func TestChaosIsReproducibleBySeed(t *testing.T) {
	a := Run(Config{Seed: 99, Runs: 40})
	b := Run(Config{Seed: 99, Runs: 40})
	if !reflect.DeepEqual(a, b) {
		t.Fatal("same seed produced different chaos reports")
	}
	if !a.OK() {
		t.Fatalf("seed 99 failed: %+v", a.Failures)
	}
}

func TestDiskFullFaultInjection(t *testing.T) {
	rep := RunDiskFull(Config{Seed: 7, Runs: 200})
	if !rep.OK() {
		t.Fatalf("disk full failures (%d): %+v", len(rep.Failures), rep.Failures[:min(5, len(rep.Failures))])
	}
}

func TestCrashBoundarySeededScenarios(t *testing.T) {
	rep := RunCrashBoundary(Config{Seed: 1, Runs: 150})
	if !rep.OK() {
		t.Fatalf("crash boundary failures (%d): %+v", len(rep.Failures), rep.Failures[:min(5, len(rep.Failures))])
	}
	if rep.Runs != 150 {
		t.Fatalf("runs = %d", rep.Runs)
	}
}

func TestCrashBoundaryReproducibleBySeed(t *testing.T) {
	a := RunCrashBoundary(Config{Seed: 42, Runs: 30})
	b := RunCrashBoundary(Config{Seed: 42, Runs: 30})
	if !reflect.DeepEqual(a, b) {
		t.Fatal("same seed produced different crash boundary reports")
	}
	if !a.OK() {
		t.Fatalf("seed 42 failed: %+v", a.Failures)
	}
}
