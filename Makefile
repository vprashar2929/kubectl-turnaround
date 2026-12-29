GO ?= go
.PHONY: build test check

build:
	mkdir -p bin
	$(GO) build -trimpath -o bin/kubectl-turnaround ./cmd/kubectl-turnaround

test:
	$(GO) test -race ./...

check: test
	$(GO) vet ./...
	@test -z "$$(gofmt -l cmd internal)"
	@for f in test/lab/*.sh; do bash -n "$$f" || exit 1; done
