# Contributing to slackline

Thanks for helping improve slackline. This guide covers the local workflow and
the invariants a change must preserve.

## Requirements

- Go 1.27.5 (the version pinned in `go.mod` and CI).
- `golangci-lint` v2, invoked through `go run` by the lint target.
- `make` for the convenience targets; every target also works as a direct `go`
  command.

## Getting started

```sh
git clone https://github.com/elcoosp/slackline.git
cd slackline
make build
make test
```

## Before opening a pull request

Run the full local gate:

```sh
make check
```

`make check` runs `build`, `vet`, `test`, `race`, `lint`, and `claims`. CI runs
the same checks plus `gofmt -l .` and `govulncheck`.

Useful individual targets:

| Target | Command |
|---|---|
| `make build` | `go build ./...` |
| `make vet` | `go vet ./...` |
| `make test` | `go test -count=1 ./...` |
| `make race` | `go test -race -count=1 ./...` |
| `make lint` | `golangci-lint run --timeout 5m` |
| `make sweep` | regenerate Pareto sweep outputs under `bench/sweep` |
| `make bench` | measure throughput/latency and write `bench/ledger.jsonl` |
| `make claims` | validate every ledger-backed claim in the repository |

Changes to measured numbers require regenerating the relevant ledger or sweep
artifacts and leaving the claims validator green.

## Code conventions

- Time comes from the injected `Clock`. Only `internal/clock/real.go` may call
  the `time` package's wall-clock functions (`Now`, `Sleep`, `After`,
  `NewTimer`). Tests and simulations use `NewVirtualClock`.
- Randomness is seeded per instance from configuration; never use the global
  `math/rand` source.
- Keep the pure policy free of I/O. The live gateway and the simulator must
  share the same decision function.
- The journal is written before any provider call. Respect the invariants
  checked by the tests and chaos campaigns:
  - **I1**: at most one delivered result per idempotency key.
  - **I2**: a journaled intent precedes its provider call.
  - **I3**: every provider charge, including rescue duplicates, is counted.
  - **I4**: overload is shed or deferred deterministically, not unbounded.
- Errors carry context and wrap sentinel errors with `%w`. Do not discard
  errors silently.
- Public API additions belong in the root `slackline` package as aliases or
  thin wrappers; keep implementation packages under `internal/`.
- Keep changes deterministic: fixed seeds, virtual clocks, and stable ordering
  so tests and examples reproduce byte for byte.

## Tests and examples

- Add or update tests next to the code they cover, including edge cases and
  error paths.
- Never weaken or remove an existing test to make a change pass; fix the
  behavior instead.
- The root `Example` in `example_test.go` must compile and run with
  `go test -run Example ./` and produce deterministic output.
- Fuzz targets live with their packages; run one with
  `go test ./internal/<pkg> -run=^$ -fuzz=<Target> -fuzztime=30s`.

## Documentation

- Update `docs/library.md` when the public API changes and `CHANGELOG.md` for
  user-visible changes.
- Keep `docs/STATUS.md` and `docs/status.json` in sync with the milestone
  ratchet; do not edit milestone files unless a milestone is being changed.
- Generated artifacts (`bench/ledger.jsonl`, `bench/sweep/*`, parts of the
  README) are produced by commands, not hand-edited.

## Commits and pull requests

- Use focused commits with imperative subjects (for example
  `feat(dispatcher): ...` or `docs: ...`).
- Keep each pull request scoped to one change. Describe what changed, why, and
  the local verification output.
- Make sure `make check` passes before requesting review. Report any check you
  could not run and why.

## Security

Do not commit credentials, tokens, or customer data. Journal payloads are
redacted for sensitive key names on write; report vulnerabilities as described
in [docs/SECURITY.md](docs/SECURITY.md).
