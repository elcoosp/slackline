# Slackline — status

Single source of truth for milestone progress. `docs/status.json` is generated from
`milestones/*.md` front matter by `go run ./tools/statusgen`.

| Milestone | Status | Gate | Deps | Evidence |
|---|---|---|---|---|
| SL-P0-01 | done | G0 | — | `go build ./... && go vet ./...` clean |
