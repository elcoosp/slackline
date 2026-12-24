GO ?= go
GOLANGCI_LINT_VERSION ?= latest
GOLANGCI_LINT := github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

.PHONY: all build vet fmt test race lint sweep bench claims check clean

all: check

build:
	$(GO) build ./...

vet:
	$(GO) vet ./...

fmt:
	test -z "$$(gofmt -l .)"

test:
	$(GO) test -count=1 ./...

race:
	$(GO) test -race -count=1 ./...

lint:
	$(GO) run $(GOLANGCI_LINT) run --timeout 5m

sweep:
	$(GO) run ./cmd/slackline sweep -out bench/sweep -seeds 30 -tasks 20

bench:
	$(GO) run ./cmd/slackline bench -out bench/ledger.jsonl

claims:
	$(GO) run ./tools/claims -root .

check: build vet fmt test race lint claims

clean:
	rm -rf bench/sweep bench/demo
