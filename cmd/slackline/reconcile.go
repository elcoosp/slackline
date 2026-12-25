package main

import (
	"flag"
	"fmt"
	"io"

	"github.com/elcoosp/slackline/internal/reconcile"
)

func runReconcile(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("reconcile", flag.ContinueOnError)
	fs.SetOutput(stderr)
	journalPath := fs.String("journal", "journal.wal", "path to the journal WAL")
	billingPath := fs.String("billing", "", "path to the provider billing export (JSON or CSV)")
	csvMode := fs.Bool("csv", false, "force CSV billing export parsing")
	jsonOut := fs.Bool("json", false, "print the report as JSON")
	absTol := fs.Float64("abs-tolerance", reconcile.DefaultAbsTolerance, "absolute USD delta tolerance")
	pctTol := fs.Float64("percent-tolerance", reconcile.DefaultPercentTolerance, "relative tolerance in percent of the ledger amount")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("usage: slackline reconcile -journal path -billing path [-csv]")
	}
	if *billingPath == "" {
		return fmt.Errorf("reconcile: -billing path is required")
	}
	format := reconcile.FormatAuto
	if *csvMode {
		format = reconcile.FormatCSV
	}
	rep, err := reconcile.Run(reconcile.Options{
		JournalPath:      *journalPath,
		BillingPath:      *billingPath,
		Format:           format,
		AbsTolerance:     *absTol,
		PercentTolerance: *pctTol,
	})
	if err != nil {
		return err
	}
	if *jsonOut {
		if err := reconcile.WriteJSON(stdout, rep); err != nil {
			return err
		}
	} else if err := reconcile.WriteText(stdout, rep); err != nil {
		return err
	}
	if rep.ExitCode() != 0 {
		return fmt.Errorf("reconcile: %d unexplained mismatch(es)", rep.Summary.Unexplained)
	}
	return nil
}
