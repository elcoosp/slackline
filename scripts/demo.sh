#!/usr/bin/env bash
# End-to-end demo: deterministic decision + explain, sweep + Pareto figures,
# generated trade-offs document, measured ledger and claims validation.
set -euo pipefail
cd "$(dirname "$0")/.."

go run ./cmd/slackline demo
go run ./cmd/slackline sweep -out bench/sweep -seeds 30 -tasks 20
go run ./cmd/slackline tradeoffs -in bench/sweep/pareto.json -out docs/trade-offs.md
go run ./cmd/slackline bench -out bench/ledger.jsonl
go run ./tools/claims -render
