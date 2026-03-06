.PHONY: help build test test-unit test-fuzz test-chaos test-amplifier test-e2e test-all lint race coverage fmt vet clean

# Colors for output
BLUE := \033[0;34m
GREEN := \033[0;32m
RED := \033[0;31m
YELLOW := \033[0;33m
NC := \033[0m # No Color

# Variables
TIMEOUT := 120s
FUZZ_TIME := 30s
COVERAGE_FILE := coverage.out
COVERAGE_HTML := coverage.html

help: ## Show this help message
	@echo "$(BLUE)GRIP Library - Development Commands$(NC)"
	@echo ""
	@echo "$(GREEN)Building:$(NC)"
	@echo "  make build              Build the library"
	@echo ""
	@echo "$(GREEN)Testing - Quick:$(NC)"
	@echo "  make test-unit          Run unit tests only"
	@echo "  make test-e2e           Run end-to-end tests only"
	@echo "  make test-all           Run all basic tests (unit + e2e)"
	@echo ""
	@echo "$(GREEN)Testing - Extended:$(NC)"
	@echo "  make test-fuzz          Run fuzz tests (30s per test)"
	@echo "  make test-chaos         Run chaos tests (failure injection)"
	@echo "  make test-amplifier     Run amplifier tests (stress/load)"
	@echo "  make test-extended      Run all extended tests (fuzz + chaos + amplifier)"
	@echo ""
	@echo "$(GREEN)Quality Checks:$(NC)"
	@echo "  make race               Run tests with race detector enabled"
	@echo "  make lint               Run linter (golangci-lint)"
	@echo "  make vet                Run go vet for code analysis"
	@echo "  make fmt                Format code with gofmt"
	@echo ""
	@echo "$(GREEN)Coverage:$(NC)"
	@echo "  make coverage           Generate coverage report"
	@echo "  make coverage-html      Generate and open HTML coverage report"
	@echo ""
	@echo "$(GREEN)Development:$(NC)"
	@echo "  make clean              Remove build artifacts and test files"
	@echo "  make dev                Full developer flow (build + test + lint + race)"
	@echo ""

build: ## Build the library
	@echo "$(BLUE)Building...$(NC)"
	@go build ./...
	@echo "$(GREEN)✓ Build successful$(NC)"

# ============================================================================
# QUICK TESTS
# ============================================================================

test-unit: ## Run unit tests only
	@echo "$(BLUE)Running unit tests...$(NC)"
	@go test -v -timeout $(TIMEOUT) -run 'Test[^_]' ./... 2>&1 | grep -E "^(PASS|FAIL|ok|---)" || go test -v -timeout $(TIMEOUT) -run 'Test[^_]' ./...
	@echo "$(GREEN)✓ Unit tests completed$(NC)"

test-e2e: ## Run end-to-end tests
	@echo "$(BLUE)Running end-to-end tests...$(NC)"
	@go test -v -timeout $(TIMEOUT) -run 'E2E|Integration' ./... 2>&1 | grep -E "^(PASS|FAIL|ok|---)" || go test -v -timeout $(TIMEOUT) -run 'E2E|Integration' ./...
	@echo "$(GREEN)✓ E2E tests completed$(NC)"

test-all: ## Run all basic tests (unit + e2e)
	@echo "$(BLUE)Running all basic tests...$(NC)"
	@go test -v -timeout $(TIMEOUT) ./...
	@echo "$(GREEN)✓ All basic tests completed$(NC)"

# ============================================================================
# EXTENDED TESTS
# ============================================================================

test-fuzz: ## Run fuzz tests (30s per test)
	@echo "$(BLUE)Running fuzz tests (30s each)...$(NC)"
	@echo "  • Backpressure controller acquire/release..."
	@go test ./backpressure/test -fuzz=FuzzController_AcquireRelease -fuzztime=$(FUZZ_TIME) -timeout 40s 2>&1 | tail -5
	@echo "  • BidiStream state transitions..."
	@go test ./bidistream/test -fuzz=FuzzStreamStateTransitions -fuzztime=$(FUZZ_TIME) -timeout 40s 2>&1 | tail -5
	@echo "  • ClientStream..."
	@go test ./clientstream/test -fuzz=FuzzClientStream -fuzztime=$(FUZZ_TIME) -timeout 40s 2>&1 | tail -5
	@echo "  • Internal execution..."
	@go test ./internal/execution -fuzz=FuzzExecutor_Execute -fuzztime=$(FUZZ_TIME) -timeout 40s 2>&1 | tail -5
	@echo "  • Internal stream ordering..."
	@go test ./internal/stream -fuzz=FuzzFIFOOrdering -fuzztime=$(FUZZ_TIME) -timeout 40s 2>&1 | tail -5
	@echo "  • ServerStream..."
	@go test ./serverstream -fuzz=FuzzServerStream_StreamSafety -fuzztime=$(FUZZ_TIME) -timeout 40s 2>&1 | tail -5
	@echo "  • Unary E2E..."
	@go test ./unary/test -fuzz=FuzzUnary_E2E -fuzztime=$(FUZZ_TIME) -timeout 40s 2>&1 | tail -5
	@echo "  • Supervisor policies..."
	@go test ./supervisor/test -fuzz=FuzzSupervisor_Run -fuzztime=$(FUZZ_TIME) -timeout 40s 2>&1 | tail -5
	@echo "  • Rate limiter token bucket..."
	@go test ./internal/ratelimit -fuzz=FuzzTokenBucket_Allow -fuzztime=$(FUZZ_TIME) -timeout 40s 2>&1 | tail -5
	@echo "  • Circuit breaker lifecycle..."
	@go test ./internal/circuitbreaker -fuzz=FuzzBreaker_Lifecycle -fuzztime=$(FUZZ_TIME) -timeout 40s 2>&1 | tail -5
	@echo "  • Load shedder admit..."
	@go test ./internal/loadshed -fuzz=FuzzShedder_Admit -fuzztime=$(FUZZ_TIME) -timeout 40s 2>&1 | tail -5
	@echo "$(GREEN)✓ Fuzz tests completed$(NC)"

test-chaos: ## Run chaos tests (failure injection)
	@echo "$(BLUE)Running chaos tests (failure injection)...$(NC)"
	@echo "  • Unary chaos (100 iterations)..."
	@go test ./unary/test -run TestUnary_Chaos -v -timeout 60s 2>&1 | tail -3
	@echo "  • BidiStream chaos (100+ operations)..."
	@go test ./bidistream/test -run TestChaos_BidirectionalStream -v -timeout 60s 2>&1 | tail -3
	@echo "  • ClientStream chaos..."
	@go test ./clientstream/test -run TestClientStream_Chaos -v -timeout 60s 2>&1 | tail -3
	@echo "  • ServerStream chaos (100 iterations)..."
	@go test ./serverstream -run TestServerStream_Chaos -v -timeout 60s 2>&1 | tail -3
	@echo "$(GREEN)✓ Chaos tests completed$(NC)"

test-amplifier: ## Run amplifier tests (stress/load)
	@echo "$(BLUE)Running amplifier tests (stress/load)...$(NC)"
	@echo "  • Unary amplifier (7 scenarios)..."
	@go test ./unary/test -run TestUnary_Amplifier -v -timeout 60s 2>&1 | tail -3
	@echo "  • ClientStream amplifier (100+ concurrent)..."
	@go test ./clientstream/test -run TestClientStream_Amplifier -v -timeout 60s 2>&1 | tail -3
	@echo "  • BidiStream amplifier (1000s ops)..."
	@go test ./bidistream/test -run TestAmplifier_BidirectionalStream -v -timeout 60s 2>&1 | tail -3
	@echo "  • ServerStream amplifier..."
	@go test ./serverstream -run TestServerStream_Amplifier -v -timeout 60s 2>&1 | tail -3
	@echo "$(GREEN)✓ Amplifier tests completed$(NC)"

test-extended: test-fuzz test-chaos test-amplifier ## Run all extended tests
	@echo "$(GREEN)✓ All extended tests completed$(NC)"

# ============================================================================
# QUALITY CHECKS
# ============================================================================

race: ## Run tests with race detector enabled
	@echo "$(BLUE)Running tests with race detector...$(NC)"
	@go test -race -timeout $(TIMEOUT) ./...
	@echo "$(GREEN)✓ Race detector check completed$(NC)"

lint: ## Run linter (golangci-lint)
	@echo "$(BLUE)Running linter...$(NC)"
	@command -v golangci-lint >/dev/null 2>&1 || { echo "$(RED)✗ golangci-lint not installed$(NC)"; echo "  Install with: go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest"; exit 1; }
	@golangci-lint run ./... --timeout 5m
	@echo "$(GREEN)✓ Linter check passed$(NC)"

vet: ## Run go vet for code analysis
	@echo "$(BLUE)Running go vet...$(NC)"
	@go vet ./...
	@echo "$(GREEN)✓ Go vet check passed$(NC)"

fmt: ## Format code with gofmt
	@echo "$(BLUE)Formatting code...$(NC)"
	@go fmt ./...
	@echo "$(GREEN)✓ Code formatted$(NC)"

# ============================================================================
# COVERAGE
# ============================================================================

coverage: ## Generate coverage report
	@echo "$(BLUE)Generating coverage report...$(NC)"
	@go test -v -coverprofile=$(COVERAGE_FILE) -coverpkg=./... -timeout $(TIMEOUT) ./...
	@go tool cover -func=$(COVERAGE_FILE) | tail -1
	@echo "$(GREEN)✓ Coverage report generated: $(COVERAGE_FILE)$(NC)"

coverage-html: coverage ## Generate and open HTML coverage report
	@echo "$(BLUE)Generating HTML coverage report...$(NC)"
	@go tool cover -html=$(COVERAGE_FILE) -o $(COVERAGE_HTML)
	@echo "$(GREEN)✓ HTML coverage report generated: $(COVERAGE_HTML)$(NC)"
	@echo "  Run 'open $(COVERAGE_HTML)' to view in browser"

# ============================================================================
# DEVELOPMENT
# ============================================================================

dev: build test-all lint vet race ## Full developer flow (build + test + lint + race)
	@echo ""
	@echo "$(GREEN)✓✓✓ All checks passed! Ready to commit. ✓✓✓$(NC)"

clean: ## Remove build artifacts and test files
	@echo "$(BLUE)Cleaning up...$(NC)"
	@rm -f $(COVERAGE_FILE) $(COVERAGE_HTML)
	@go clean ./...
	@echo "$(GREEN)✓ Cleanup completed$(NC)"

# ============================================================================
# QUICK REFERENCE
# ============================================================================

.DEFAULT_GOAL := help

# Special targets for common workflows
quick-test: test-all ## Alias for test-all
check: lint vet ## Alias for lint + vet
validate: test-all race ## Validate code (tests + race detector)
stress: test-extended ## Run extended tests (fuzz, chaos, amplifier)
