.PHONY: all build test clean proto lint run-node run-worker docker-build docker-up docker-down

# Build variables
BINARY_NAME=dqueue
VERSION?=0.1.0
BUILD_TIME=$(shell date -u '+%Y-%m-%d_%H:%M:%S')
LDFLAGS=-ldflags "-X main.Version=$(VERSION) -X main.BuildTime=$(BUILD_TIME)"

# Go parameters
GOCMD=go
GOBUILD=$(GOCMD) build
GOTEST=$(GOCMD) test
GOGET=$(GOCMD) get
GOMOD=$(GOCMD) mod

all: build

## build: Build all binaries
build: build-node build-worker build-cli

build-node:
	$(GOBUILD) $(LDFLAGS) -o bin/dqueue ./cmd/dqueue

build-worker:
	$(GOBUILD) $(LDFLAGS) -o bin/dqueue-worker ./cmd/dqueue-worker

build-cli:
	$(GOBUILD) $(LDFLAGS) -o bin/dqueue-cli ./cmd/dqueue-cli

## test: Run all tests
test:
	$(GOTEST) -v -race -cover ./...

## test-coverage: Run tests with coverage report
test-coverage:
	$(GOTEST) -v -race -coverprofile=coverage.out ./...
	$(GOCMD) tool cover -html=coverage.out -o coverage.html

## lint: Run linter
lint:
	golangci-lint run ./...

## proto: Generate protobuf code
proto:
	protoc --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		proto/*.proto

## clean: Clean build artifacts
clean:
	rm -rf bin/
	rm -f coverage.out coverage.html

## deps: Download dependencies
deps:
	$(GOMOD) download
	$(GOMOD) tidy

## run-node: Run a single queue node (use NODE_ID and PEERS env vars)
run-node:
	$(GOBUILD) -o bin/dqueue ./cmd/dqueue && \
	./bin/dqueue --id=$(NODE_ID) --data-dir=./data/$(NODE_ID) --http-addr=:$(HTTP_PORT) --grpc-addr=:$(GRPC_PORT) --peers=$(PEERS)

## docker-build: Build Docker image
docker-build:
	docker build -t dqueue:$(VERSION) .

## docker-up: Start cluster with docker-compose
docker-up:
	docker-compose -f deploy/docker-compose.yml up -d

## docker-down: Stop cluster
docker-down:
	docker-compose -f deploy/docker-compose.yml down

## docker-logs: View cluster logs
docker-logs:
	docker-compose -f deploy/docker-compose.yml logs -f

## demo-basic: Run basic demo (enqueue and process tasks)
demo-basic:
	./scripts/demo-basic.sh

## demo-failover: Run failover demo (kill leader, watch re-election)
demo-failover:
	./scripts/demo-failover.sh

## bench: Run benchmarks
bench:
	k6 run benchmarks/k6/load-test.js

## help: Show this help
help:
	@echo "Distributed Task Queue - Available targets:"
	@echo ""
	@sed -n 's/^##//p' $(MAKEFILE_LIST) | column -t -s ':' | sed -e 's/^/ /'
