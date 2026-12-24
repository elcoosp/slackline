# Slackline — status

Single source of truth for milestone progress. `docs/status.json` is generated from
`milestones/*.md` front matter by `go run ./tools/statusgen`.

| Milestone | Status | Gate | Deps | Evidence |
|---|---|---|---|---|
| SL-P0-01 | done | G0 | — | `go build ./... && go vet ./...` clean |
| SL-P0-02 | done | G0 | SL-P0-01 | module path, repo hygiene, runnable Example |
