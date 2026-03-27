# Makefile

.PHONY: build run run-dev test test-unit test-integration test-load test-bench \
        test-race test-coverage coverage-report test-shutdown test-all \
        fmt lint vet tidy clean docker-build docker-run docs-serve \
        bench-report deps all

# ─── Binary Detection ─────────────────────────────────────────────────────────

BINARY_NAME=streaming-platform
ifeq ($(OS),Windows_NT)
    BINARY_NAME=streaming-platform.exe
    RM_BIN  = if exist bin rmdir /s /q bin
    RM_COV  = if exist coverage.out del coverage.out & if exist coverage.html del coverage.html
else
    RM_BIN  = rm -rf bin/
    RM_COV  = rm -f coverage.out coverage.html
endif

# ─── Build ────────────────────────────────────────────────────────────────────

# Build the binary
build:
	go build -o bin/$(BINARY_NAME) cmd/server/main.go

# Build optimised release binary (smaller, no debug info)
build-release:
	CGO_ENABLED=0 go build -ldflags="-s -w" -o bin/$(BINARY_NAME) cmd/server/main.go

# ─── Run ──────────────────────────────────────────────────────────────────────

# Build then run (Ctrl-C exits cleanly on Windows with the '-' prefix)
run: build
	-./bin/$(BINARY_NAME)

# Run without a prior build step
run-dev:
	-go run cmd/server/main.go

# ─── Unit Tests ───────────────────────────────────────────────────────────────

# All internal unit tests
test:
	go test ./internal/... -v -timeout 60s

test-unit:
	go test ./internal/... -v -timeout 60s

# Shutdown package only
test-shutdown:
	go test ./internal/shutdown/... -v -timeout 30s

# ─── Integration Tests ────────────────────────────────────────────────────────

# End-to-end integration tests (require -tags=integration)
test-integration:
	go test ./test/integration/... -v -tags=integration -timeout 2m

# ─── Load Tests ───────────────────────────────────────────────────────────────

# Load / stress tests (require -tags=load)
test-load:
	go test ./test/load/... -v -tags=load -timeout 5m

# ─── Benchmark Tests ──────────────────────────────────────────────────────────

# Full benchmark suite with memory allocation tracking
test-bench:
	go test ./test/benchmark/... -bench=. -benchmem -benchtime=3s -timeout 5m

# Quick benchmarks (1 s per benchmark)
test-bench-short:
	go test ./test/benchmark/... -bench=. -benchmem -benchtime=1s -timeout 2m

# Save benchmark results to file
bench-report:
	go test ./test/benchmark/... -bench=. -benchmem -benchtime=2s -timeout 3m 2>&1 | tee bench_results.txt
	@echo "Results saved to bench_results.txt"

# ─── Race Detector ────────────────────────────────────────────────────────────

# Run internal tests with the race detector
test-race:
	go test ./internal/... -race -timeout 90s

# ─── Coverage ─────────────────────────────────────────────────────────────────

# Generate HTML coverage report for internal packages
test-coverage:
	go test ./internal/... -coverprofile=coverage.out -timeout 90s
	go tool cover -func=coverage.out | tail -5
	go tool cover -html=coverage.out -o coverage.html
	@echo "Open coverage.html to view the report"

# Legacy alias kept for backwards compatibility
coverage-report:
	go test ./... -coverprofile=coverage.out
	go tool cover -html=coverage.out -o coverage.html

# ─── Full Suite ───────────────────────────────────────────────────────────────

test-all: test-unit test-integration

# ─── Code Quality ─────────────────────────────────────────────────────────────

# Format all Go source files
fmt:
	go fmt ./...

# Run go vet
vet:
	go vet ./...

# Lint (requires golangci-lint: https://golangci-lint.run/usage/install/)
lint:
	golangci-lint run

# Tidy module dependencies
tidy:
	go mod tidy

# Show module graph
deps:
	go mod graph

# ─── Clean ────────────────────────────────────────────────────────────────────

clean:
	$(RM_BIN)
	$(RM_COV)

# ─── Docker ───────────────────────────────────────────────────────────────────

docker-build:
	docker build -t streaming-platform:latest .

docker-run:
	docker run --rm -p 8080:8080 streaming-platform:latest

# ─── Documentation ────────────────────────────────────────────────────────────

docs-serve:
	@echo ""
	@echo "  Documentation is in docs/"
	@echo ""
	@echo "  docs/README.md          Main project README"
	@echo "  docs/ARCHITECTURE.md    System architecture"
	@echo "  docs/API.md             HTTP + WebSocket API reference"
	@echo "  docs/DEVELOPER.md       Developer guide"
	@echo "  docs/CONFIGURATION.md   Configuration reference"
	@echo "  docs/TESTING.md         Testing guide"
	@echo "  docs/PERFORMANCE.md     Performance documentation"
	@echo "  docs/DEPLOYMENT.md      Deployment guide"
	@echo "  docs/CHANGELOG.md       Version history"
	@echo "  docs/diagrams/          ASCII architecture diagrams"
	@echo ""

# ─── Default ──────────────────────────────────────────────────────────────────

# Build everything and run all checks
all: fmt vet test build
