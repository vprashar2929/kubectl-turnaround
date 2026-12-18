GO ?= go
.PHONY: build helper test check

build:
	mkdir -p bin
	$(GO) build -trimpath -o bin/kubectl-turnaround ./cmd/kubectl-turnaround

helper:
	mkdir -p bin
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 $(GO) build -trimpath -o bin/turnaround-helper ./cmd/turnaround-helper

test:
	$(GO) test -race ./...

check: test
	$(GO) vet ./...
	@test -z "$$(gofmt -l cmd internal)"
	@for f in test/lab/*.sh; do bash -n "$$f" || exit 1; done
