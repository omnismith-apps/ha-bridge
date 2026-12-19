BINARY   := ha-bridge
VERSION  ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS  := -s -w -X main.version=$(VERSION)

SANDBOX_ENV ?= .env.sandbox

.PHONY: sandbox all build run test test-race lint vet fmt tidy addon-image clean help

all: fmt vet lint test build ## Full local gate

build: ## Build ./bin/ha-bridge (static, CGO-free)
	@mkdir -p bin
	CGO_ENABLED=0 go build -trimpath -ldflags '$(LDFLAGS)' -o bin/$(BINARY) ./cmd/$(BINARY)

run: ## Run from source: make run ARGS="schema plan" (sources ./.env if present)
	@set -a; [ -f .env ] && . ./.env; set +a; go run ./cmd/$(BINARY) $(ARGS)

test: ## Unit tests
	go test ./...

test-race: ## Unit tests with the race detector and coverage
	go test -race -coverprofile=coverage.out -covermode=atomic ./...

sandbox: ## Restart check against a real Omnismith test project (reads $(SANDBOX_ENV))
	@[ -f $(SANDBOX_ENV) ] || { echo "$(SANDBOX_ENV) is missing: set OMNISMITH_BASE_URL, OMNISMITH_ACCESS_TOKEN and OMNISMITH_PROJECT_ID of a test project"; exit 1; }
	@set -a; . ./$(SANDBOX_ENV); set +a; go test -tags sandbox -count=1 -run Sandbox -v ./internal/engine/

lint: ## golangci-lint (install: https://golangci-lint.run/docs/welcome/install/)
	golangci-lint run ./...

vet: ## go vet
	go vet ./...

fmt: ## gofmt check (fails on unformatted files)
	@out=$$(gofmt -l . 2>/dev/null); if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

tidy: ## go mod tidy and verify
	go mod tidy
	go mod verify

addon-image: ## Build the add-on image for amd64 as ha-bridge:dev
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags '-s -w -X main.version=dev' -o ha_bridge/$(BINARY) ./cmd/$(BINARY)
	docker build --build-arg BUILD_ARCH=amd64 --build-arg BUILD_VERSION=dev -t ha-bridge:dev ha_bridge

clean: ## Remove build output
	rm -rf bin coverage.out

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  %-14s %s\n", $$1, $$2}'
