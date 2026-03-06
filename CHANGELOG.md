# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] — 2026-03-06

### Added
- **Rate Limiting** — Token bucket (in-memory) and Redis sliding window adapters via `ratelimit` package
- **Circuit Breaker** — 3-state machine (closed/open/half-open) via `circuitbreaker` package
- **Load Shedding** — Priority-based admission (5 levels) via `loadshed` package
- **Tracing** — OpenTelemetry trace span integration via `tracing` package
- **Health Check** — Multi-component health monitoring via `healthcheck` package
- **Dynamic Configuration** — Runtime policy swaps via `dynconfig` package
- `doc.go` files for all 19 public packages (complete GoDoc on pkg.go.dev)
- `SECURITY.md` — Vulnerability disclosure policy
- `CODE_OF_CONDUCT.md` — Contributor Covenant v2.1
- `CHANGELOG.md` — This file
- `.goreleaser.yml` — Reproducible release configuration
- Architecture documentation (C4 model, 12 Mermaid diagrams)
- Usage guide (1,500+ lines, comprehensive API reference)

## [0.1.0] — 2026-02-09

### Added
- **Unary RPC** — `unary.New()` with interceptor adapter
- **Server Streaming** — `serverstream.NewEngine()` with stream lifecycle
- **Client Streaming** — `clientstream.NewEngine()` with gate-based admission
- **Bidirectional Streaming** — `bidistream.NewSession()` with full state machine
- **Supervisor** — Retry, restart, and escalation policies with hooks
- **Admission Control** — Semaphore-based concurrency limiting
- **Backpressure** — Queue + limiter + policy controller
- **Stream Ordering** — FIFO and keyed-FIFO (per-key sequential, cross-key parallel)
- **Error Classification** — Priority-based gRPC status code mapping
- **Graceful Shutdown** — LIFO hook execution with coordinated drain
- **Panic Recovery** — Automatic recovery with stack trace preservation
- **Deadline Enforcement** — Before-admission, after-admission, and ignore modes
- **Metrics** — Prometheus (`prommetrics`) and OpenTelemetry (`otelmetrics`) sinks
- **Context Propagation** — Deadline, cancellation, and metadata flow-through
- Public facade packages: `admission`, `lifecycle`, `metrics`, `streaming`
- 180+ unit tests, 21 fuzz tests, chaos tests, amplifier tests, benchmarks
- 7 runnable examples covering all RPC types
- Architecture documentation (1,400+ lines)
- Usage guide (1,220+ lines)
- Migration guide with before/after code
- CI workflows: build, test, lint, extended-tests, release
- `CONTRIBUTING.md`, issue templates, PR template

[0.2.0]: https://github.com/abhipray-cpu/grip/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/abhipray-cpu/grip/releases/tag/v0.1.0
