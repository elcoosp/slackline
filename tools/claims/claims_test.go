package main

import "testing"

func TestClaimsAreLedgerBacked(t *testing.T) {
	if err := Validate("../.."); err != nil {
		t.Fatal(err)
	}
}
