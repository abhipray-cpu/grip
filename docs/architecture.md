# GRIP Architecture

> **An Architectural Deep-Dive into Graceful gRPC Orchestration**
>
> This document explains the architectural decisions, trade-offs, and patterns behind GRIP's design. We use C4 Model diagrams to visualize structure, but this is not a UML specification—it's the story of how and why GRIP works the way it does.

---

## Table of Contents

1. [The Problem Space](#the-problem-space)
2. [Architectural Vision](#architectural-vision)
3. [System Context — Where GRIP Lives](#system-context--where-grip-lives)
4. [Container Architecture — The Five Layers](#container-architecture--the-five-layers)
5. [Component Design — How Requests Flow](#component-design--how-requests-flow)
6. [Key Architectural Patterns](#key-architectural-patterns)
7. [Execution Model](#execution-model)
8. [Design Principles and Trade-offs](#design-principles-and-trade-offs)
9. [Performance Architecture](#performance-architecture)

---

## The Problem Space

### What We're Solving

gRPC services in production face a perfect storm of challenges:

1. **The Reliability Problem**: Handlers panic, networks fail, dependencies timeout. Without coordination, these failures cascade and bring down entire services.

2. **The Capacity Problem**: Traffic spikes overwhelm services. Traditional solutions either reject too aggressively (bad UX) or accept too liberally (service crashes).

3. **The Streaming Problem**: Bidirectional streams are powerful but complex. Message ordering, backpressure, half-close semantics, and graceful shutdown become tangled nightmares.

4. **The Observability Problem**: When things go wrong, you need to know *what failed*, *why*, and *where*. But integrating metrics, traces, and logs across retry loops, admission control, and stream processing is tedious and error-prone.

5. **The Integration Tax**: Each solution (retries, circuit breakers, rate limiting) comes from a different library with different patterns. Wiring them together creates a Frankenstein codebase.

### Why Existing Solutions Fall Short

- **grpc-go**: Gives you the transport, but you're on your own for everything else
- **go-grpc-middleware**: Provides interceptors, but no unified execution pipeline
- **grpc_retry**: Retries unary RPCs only, no streaming support
- **gobreaker**: Circuit breaker pattern, but doesn't understand gRPC failure modes
- **golang.org/x/time/rate**: Rate limiting, but not integrated with admission control

**The Gap**: There's no unified middleware that understands gRPC's four RPC types (unary, server stream, client stream, bidirectional), coordinates their execution with retry/restart policies, manages capacity with admission control and backpressure, classifies failures consistently, and integrates observability across the entire pipeline.

---

## Architectural Vision

### Core Philosophy

GRIP is built on three architectural pillars:

#### 1. **Pipeline as First-Class Citizen**

Every request—whether unary or streaming—flows through a coordinated pipeline. This isn't just middleware composition; it's a stateful orchestration layer that understands:
- Where capacity limits should apply (before execution)
- When deadlines should be enforced (configurable: before or after admission)
- How failures should be classified (9 distinct kinds)
- Whether retries make sense (based on failure classification)
- When to escalate vs. give up (policy-driven supervision)

#### 2. **Streaming-First Design**

Most middleware treats streaming as an afterthought. GRIP inverts this:
- The **stream engine** is the core execution model
- Unary RPCs are treated as single-message streams
- Per-message admission, ordering, and backpressure work universally
- Session lifecycle management (Init → Open → Draining → Closed) provides predictable cleanup

#### 3. **Zero-Cost Abstraction**

Coordination shouldn't cost performance:
- Lock-free admission control (~3.2 ns)
- Atomic-based load shedding and dynamic config (~1-4 ns)
- Channel-based ordering only when needed
- Noop implementations for metrics/tracing when disabled
- Total overhead: ~1.2 µs for full unary pipeline (negligible for any real I/O)

### Design Constraints

1. **No Breaking Changes to gRPC**: GRIP is middleware, not a fork. It must work with standard `grpc.UnaryServerInterceptor` and `grpc.StreamServerInterceptor`.

2. **Panic Safety Everywhere**: A single panic in a handler should never crash the server. Recovery, classification, and optional retry must be automatic.

3. **Graceful Degradation**: When limits are hit, the system should degrade gracefully—reject with proper gRPC codes, queue if possible, signal backpressure, never crash.

4. **Observable by Default**: Every execution path emits structured events that can be consumed by Prometheus, OpenTelemetry, or custom sinks—but with zero overhead if disabled.

---

## System Context — Where GRIP Lives

GRIP sits between the gRPC transport and your business logic, coordinating execution across four actors:

```mermaid
flowchart TB
    classDef person fill:#08427B,color:#fff,stroke:#073B6F
    classDef system fill:#1168BD,color:#fff,stroke:#0E5CA6
    classDef external fill:#999,color:#fff,stroke:#888

    Client["👤 gRPC Client<br/><i>Sends unary, streaming,<br/>and bidi requests</i>"]:::person

    Service["🖥️ gRPC Service<br/><i>Go application using<br/>GRIP middleware</i>"]:::system

    GRIP["📦 GRIP Library<br/><i>Execution pipeline with<br/>resilience, ordering,<br/>and observability</i>"]:::system

    Prom["📊 Prometheus<br/><i>Metrics scraping</i>"]:::external
    OTel["📡 OpenTelemetry Collector<br/><i>Traces and metrics</i>"]:::external
    Redis["🗄️ Redis<br/><i>Optional: distributed<br/>rate limiting</i>"]:::external

    Client -->|"gRPC calls"| Service
    Service -->|"Embeds as middleware"| GRIP
    GRIP -.->|"Counters, histograms"| Prom
    GRIP -.->|"Spans, metrics"| OTel
    GRIP -.->|"Sliding window queries"| Redis
```

### Architectural Boundaries

**What GRIP Controls:**
- Request admission decisions (reject/queue/allow)
- Execution lifecycle (start, retry, escalate, give up)
- Failure classification (9 distinct failure kinds)
- Message ordering in streams (FIFO, keyed FIFO, or none)
- Graceful shutdown coordination

**What GRIP Doesn't Touch:**
- Your handler logic (it's just a function)
- gRPC encoding/decoding (handled by grpc-go)
- Network transport (handled by grpc-go)
- Service discovery (orthogonal concern)

**Key Design Choice**: GRIP is **composable**, not prescriptive. You can use admission control without retries, retries without backpressure, or mix-and-match based on your needs.

---

## Container Architecture — The Five Layers

GRIP is organized into five conceptual layers. This isn't a strict layering (no layer depends on layers above it), but rather a **functional decomposition** that separates concerns:


```mermaid
flowchart TB
    classDef api fill:#1168BD,color:#fff,stroke:#0E5CA6
    classDef core fill:#438DD5,color:#fff,stroke:#3C7FBF
    classDef infra fill:#85BBF0,color:#000,stroke:#78A8D8
    classDef resil fill:#2D882D,color:#fff,stroke:#257A25
    classDef observe fill:#AA6C39,color:#fff,stroke:#955F33

    subgraph GRIP["GRIP Library"]
        direction TB

        subgraph API["RPC API Layer"]
            direction LR
            UNARY["Unary<br/><i>unary/</i>"]:::api
            SS["Server Stream<br/><i>serverstream/</i>"]:::api
            CS["Client Stream<br/><i>clientstream/</i>"]:::api
            BIDI["Bidi Stream<br/><i>bidistream/</i>"]:::api
        end

        subgraph ORCH["Orchestration Layer"]
            direction LR
            SUP["Supervisor<br/><i>supervisor/</i><br/>Retry, restart,<br/>escalation"]:::core
            EXEC["Executor<br/><i>internal/execution/</i><br/>Panic recovery,<br/>deadline enforcement"]:::core
            SENG["Stream Engine<br/><i>internal/stream/</i><br/>Ordering, pipeline"]:::core
        end

        subgraph INFRA["Infrastructure Layer"]
            direction LR
            ADM["Admission<br/><i>admission/</i><br/>Concurrency limit"]:::infra
            BP["Backpressure<br/><i>backpressure/</i><br/>Queue + limiter"]:::infra
            LIFE["Lifecycle<br/><i>lifecycle/</i><br/>Graceful shutdown"]:::infra
            CORE["Core Types<br/><i>core/</i><br/>Contracts, enums"]:::infra
        end

        subgraph RESIL["Resilience Layer"]
            direction LR
            RL["Rate Limiter<br/><i>ratelimit/</i><br/>Token bucket,<br/>Redis sliding window"]:::resil
            CB["Circuit Breaker<br/><i>circuitbreaker/</i><br/>3-state machine"]:::resil
            LS["Load Shedder<br/><i>loadshed/</i><br/>Priority-based"]:::resil
            DC["Dynamic Config<br/><i>dynconfig/</i><br/>Atomic Value"]:::resil
        end

        subgraph OBS["Observability Layer"]
            direction LR
            MET["Metrics Sink<br/><i>metrics/</i><br/>Interface + Noop"]:::observe
            PROM["Prometheus<br/><i>prommetrics/</i><br/>Counters"]:::observe
            OTEL["OpenTelemetry<br/><i>otelmetrics/</i><br/>Meters"]:::observe
            TRACE["Tracing<br/><i>tracing/</i><br/>Spans, events"]:::observe
            HC["Health Check<br/><i>healthcheck/</i><br/>Component status"]:::observe
        end
    end

    UNARY --> SUP
    SS --> SUP
    CS --> SENG
    BIDI --> SENG
    SENG --> SUP
    SUP --> EXEC
    EXEC --> ADM
    EXEC --> LIFE
    SENG --> BP
    SUP --> MET
    EXEC --> MET
```

### Layer 1: RPC API Layer

**Purpose**: Adapt gRPC's four RPC patterns to GRIP's unified pipeline.

**Why Four Packages?** Each RPC type has fundamentally different characteristics:
- **Unary**: Single request-response, simplest case
- **Server Stream**: One request, many responses—server controls flow
- **Client Stream**: Many requests, one response—client controls flow, needs per-message admission
- **Bidirectional**: Concurrent sends and receives, complex session lifecycle

**Key Decision**: We don't force-fit all four into one abstraction. Each package exposes the right API for its RPC type, then internally routes to the appropriate orchestration components.

### Layer 2: Orchestration Layer

**Purpose**: Coordinate execution with retry/restart policies and guarantee ordering.

**Components:**

1. **Supervisor** (`supervisor/`): Implements the supervisor pattern from Erlang/OTP. When a handler fails:
   - Classify the failure (9 distinct kinds)
   - Decide: retry, restart, escalate, or give up
   - Apply backoff policy between retries
   - Emit lifecycle events (OnStart, OnRetry, OnGiveUp, etc.)

2. **Executor** (`internal/execution/`): The low-level execution primitive:
   - Apply deadline policy (before or after admission)
   - Run handler with panic recovery
   - Coordinate cancellation (context, shutdown, admission timeout)
   - Build typed results with failure classification

3. **Stream Engine** (`internal/stream/`): Message orchestration for streams:
   - Enforce ordering policies (FIFO, keyed FIFO, or none)
   - Apply backpressure per message
   - Coordinate with supervisor for retries
   - Manage draining during shutdown

**Why Split Supervisor and Executor?** 
- **Executor** is pure: given a function, run it safely and return a classified result
- **Supervisor** is stateful: tracks retry attempts, applies policies, maintains execution history

This separation enables:
- Testing executor in isolation (panic recovery, deadline handling)
- Composing multiple executors under one supervisor
- Swapping supervision strategies without changing execution mechanics

### Layer 3: Infrastructure Layer

**Purpose**: Provide cross-cutting capabilities that all execution paths need.

**Components:**

1. **Admission Control** (`admission/`): Concurrency limiting with three modes:
   - **Hard Reject**: Fail-fast when at capacity
   - **Queue**: Buffer requests up to a limit
   - **Soft Allow**: Admit anyway but signal backpressure

   **Why Three Modes?** Different use cases:
   - Hard reject: Latency-sensitive APIs (better to fail fast than queue)
   - Queue: Batch processing (smooth out spikes)
   - Soft allow: Graceful degradation (let slow downstream dictate pace)

2. **Backpressure** (`backpressure/`): Stream-specific capacity management:
   - Combines a limiter (active messages) with a queue (pending messages)
   - Policy-driven: DropOldest, HardReject, or Queue
   - Used by client/bidi streams for per-message flow control

3. **Lifecycle** (`lifecycle/`): Graceful shutdown orchestration:
   - Idempotent shutdown (calling multiple times is safe)
   - LIFO hook execution (last registered, first executed)
   - Context-based cancellation propagation

4. **Core Types** (`core/`): Single source of truth for:
   - `FailureKind` enum (9 failure types)
   - Admission/deadline policies
   - Execution contracts (interfaces)

**Architectural Choice**: These packages are internal primitives. Users configure them via higher-level APIs (unary options, stream options), not directly.

### Layer 4: Resilience Layer

**Purpose**: Advanced resilience patterns integrated with GRIP's execution pipeline.

**Why a Separate Layer?** These aren't *required* for basic operation—they're **opt-in enhancements**. You can use GRIP without rate limiting or circuit breakers.

**Components:**

1. **Rate Limiter** (`ratelimit/`):
   - **Token Bucket** (in-memory): Per-key rate limiting with burst support
   - **Redis Sliding Window** (distributed): Cross-instance rate limiting
   - **Ports & Adapters**: `RedisClient` interface supports any Redis client library

2. **Circuit Breaker** (`circuitbreaker/`):
   - 3-state machine: Closed → Open → Half-Open → Closed
   - Configurable thresholds and timeout
   - State change callbacks for alerting

3. **Load Shedder** (`loadshed/`):
   - Priority-based admission (Critical, High, Normal, Low, BestEffort)
   - Utilization-based thresholds (shed low priority first)
   - OnShed callbacks for observability

4. **Dynamic Config** (`dynconfig/`):
   - Atomic value updates (1.8 ns reads, 0 allocations)
   - Change listeners for reactive reconfiguration

**Integration Point**: These can be wired into GRIP interceptors or used independently in handler logic.

### Layer 5: Observability Layer

**Purpose**: Zero-overhead observability when enabled, truly zero cost when disabled.

**The Problem**: Adding metrics to every execution path adds allocation and lock contention. Traditional solutions: sampling, batching, async queues. But these add complexity and lose precision.

**GRIP's Solution**: Interface-based metrics with a `NoopSink` default:
- When disabled: zero allocations, zero calls (inlined by compiler)
- When enabled: structured events at every lifecycle point

**Components:**

1. **Metrics Sink** (`metrics/`): Interface for lifecycle events
2. **Prometheus** (`prommetrics/`): Counter-based implementation
3. **OpenTelemetry** (`otelmetrics/`): Meter-based implementation
4. **Tracing** (`tracing/`): Span creation and event recording
5. **Health Check** (`healthcheck/`): Component-level health monitoring

**Key Decision**: Observability is **pull-based** (sinks consume events) not **push-based** (execution pushes to sinks). This inverts the dependency and keeps the hot path allocation-free.

---

## C4 Level 3 — Component Architecture

This level shows the internal components within GRIP's orchestration and infrastructure layers, focusing on how execution flows through the pipeline.

### Orchestration Components

```mermaid
flowchart TB
    subgraph Interceptor["gRPC Interceptor Layer"]
        UI[Unary Interceptor]
        SI[Stream Interceptor]
    end

    subgraph Admission["Admission Control"]
        AC[Controller]
        AL[Limiter]
        AQ[Queue]
    end

    subgraph Orchestration["Execution Orchestration"]
        SUP[Supervisor]
        EXEC[Executor]
        POL[Policy Engine]
        
        subgraph StreamEngine["Stream Engine"]
            SE[Session Manager]
            ORD[Ordering Controller]
            BP[Backpressure Manager]
        end
    end

    subgraph Resilience["Resilience Components"]
        RL[Rate Limiter]
        CB[Circuit Breaker]
        LS[Load Shedder]
    end

    subgraph Observability["Observability"]
        MS[Metrics Sink]
        TR[Tracer]
        HC[Health Check]
    end

    UI --> AC
    SI --> AC
    AC --> AL
    AC --> AQ
    AL --> SUP
    AQ --> SUP
    
    SUP --> POL
    SUP --> EXEC
    
    SI --> SE
    SE --> ORD
    SE --> BP
    ORD --> SUP
    BP --> SUP
    
    EXEC --> RL
    EXEC --> CB
    EXEC --> LS
    
    SUP --> MS
    EXEC --> MS
    SE --> MS
    
    EXEC --> TR
    
    style Interceptor fill:#e1f5ff
    style Admission fill:#fff4e1
    style Orchestration fill:#e8f5e8
    style Resilience fill:#ffe8e8
    style Observability fill:#f0e8ff
```

**Component Responsibilities:**

- **Admission Control**: Decides whether to accept, queue, or reject requests based on capacity
- **Supervisor**: Manages retry/restart policies and execution lifecycle
- **Executor**: Runs handlers with panic recovery and deadline enforcement
- **Stream Engine**: Coordinates message ordering and backpressure for streaming RPCs
- **Policy Engine**: Evaluates retry conditions, backoff strategies, and escalation rules
- **Resilience Components**: Optional integrations for rate limiting, circuit breaking, and load shedding

### Infrastructure Components

```mermaid
flowchart LR
    subgraph Core["Core Package"]
        FK[FailureKind Enum]
        CT[Contracts/Interfaces]
        POL[Policy Types]
    end

    subgraph Execution["Execution Package"]
        EX[Executor]
        DL[Deadline Manager]
        PR[Panic Recovery]
        RS[Result Builder]
    end

    subgraph Lifecycle["Lifecycle Package"]
        SD[Shutdown Coordinator]
        HK[Hook Registry]
        CN[Context Manager]
    end

    subgraph Metrics["Metrics Package"]
        SI[Sink Interface]
        NO[Noop Sink]
        PM[Prom Adapter]
        OT[OTEL Adapter]
    end

    EX --> FK
    EX --> CT
    RS --> FK
    
    EX --> DL
    EX --> PR
    EX --> RS
    
    SD --> HK
    SD --> CN
    
    SI --> NO
    SI --> PM
    SI --> OT
    
    style Core fill:#ffd700
    style Execution fill:#87ceeb
    style Lifecycle fill:#98fb98
    style Metrics fill:#dda0dd
```

**Infrastructure Highlights:**

- **Core Package**: Single source of truth for failure classification and execution contracts
- **Execution Package**: Atomic unit of work execution with full error handling
- **Lifecycle Package**: Graceful shutdown with LIFO hook execution
- **Metrics Package**: Zero-cost abstraction with swappable implementations

---

## C4 Level 4 — Detailed Component Logic

This level shows the internal algorithms and control flow within critical components.

### Admission Decision Algorithm

```mermaid
flowchart TB
    START([Request Arrives]) --> CHECK{Check Limit}
    
    CHECK -->|Below Limit| ACQUIRE[Atomic CAS<br/>Increment Counter]
    CHECK -->|At Limit| MODE{Admission Mode?}
    
    ACQUIRE -->|Success| ADMIT[Admit: Allow]
    ACQUIRE -->|Race Lost| CHECK
    
    MODE -->|Hard Reject| REJECT[Reject:<br/>ResourceExhausted]
    MODE -->|Queue| ENQUEUE{Queue Full?}
    MODE -->|Soft Allow| SIGNAL[Allow with<br/>Backpressure Signal]
    
    ENQUEUE -->|No| QUEUE[Add to Queue<br/>Wait for Slot]
    ENQUEUE -->|Yes| REJECT
    
    QUEUE -->|Slot Available| ACQUIRE
    QUEUE -->|Timeout| REJECT
    
    ADMIT --> EXEC[Execute Handler]
    SIGNAL --> EXEC
    REJECT --> END([Return Error])
    EXEC --> RELEASE[Atomic CAS<br/>Decrement Counter]
    RELEASE --> END
    
    style ADMIT fill:#90EE90
    style REJECT fill:#FFB6C1
    style SIGNAL fill:#FFD700
    style EXEC fill:#87CEEB
```

### Supervisor Retry Logic

```mermaid
flowchart TB
    START([Handler Execution]) --> RUN[Execute via Executor]
    
    RUN --> CLASSIFY{Classify Result}
    
    CLASSIFY -->|Success| SUCCESS[Return Success]
    CLASSIFY -->|Failure| CHECK{Is Retryable?}
    
    CHECK -->|Not Retryable| FAIL[Return Failure]
    CHECK -->|Retryable| ATTEMPT{Attempts Left?}
    
    ATTEMPT -->|No| ESCALATE{Escalation Policy?}
    ATTEMPT -->|Yes| BACKOFF[Apply Backoff Delay]
    
    BACKOFF --> EMIT[Emit OnRetry Event]
    EMIT --> RUN
    
    ESCALATE -->|None| GIVEUP[Emit OnGiveUp<br/>Return Failure]
    ESCALATE -->|Restart| RESTART[Restart Handler<br/>Reset Attempts]
    ESCALATE -->|Custom| CUSTOM[Call Custom Handler]
    
    RESTART --> RUN
    CUSTOM --> DECISION{Custom Decision}
    DECISION -->|Retry| RUN
    DECISION -->|Give Up| GIVEUP
    
    SUCCESS --> END([Done])
    FAIL --> END
    GIVEUP --> END
    
    style SUCCESS fill:#90EE90
    style FAIL fill:#FFB6C1
    style GIVEUP fill:#FF6347
    style BACKOFF fill:#FFD700
```

### Stream Ordering Resolution

```mermaid
flowchart TB
    START([Message Received]) --> TYPE{Ordering Type?}
    
    TYPE -->|None| DIRECT[Direct Execution]
    TYPE -->|FIFO| FIFO_CHAN[Send to FIFO Channel]
    TYPE -->|Keyed| EXTRACT[Extract Key]
    
    EXTRACT --> LOOKUP{Key Channel<br/>Exists?}
    LOOKUP -->|Yes| KEY_CHAN[Send to Key Channel]
    LOOKUP -->|No| CREATE[Create Channel for Key]
    CREATE --> KEY_CHAN
    
    FIFO_CHAN --> FIFO_WORKER[FIFO Worker Goroutine]
    KEY_CHAN --> KEY_WORKER[Per-Key Worker Goroutine]
    
    FIFO_WORKER --> PROCESS[Process Message]
    KEY_WORKER --> PROCESS
    DIRECT --> PROCESS
    
    PROCESS --> BP{Backpressure?}
    BP -->|Acquire| EXEC[Execute Handler]
    BP -->|Full| POLICY{Queue Policy?}
    
    POLICY -->|Queue| WAIT[Wait for Capacity]
    POLICY -->|Drop Oldest| DROP[Drop & Continue]
    POLICY -->|Reject| REJECT[Return Error]
    
    WAIT --> EXEC
    DROP --> EXEC
    EXEC --> RELEASE[Release BP Slot]
    RELEASE --> COMPLETE[Signal Complete]
    
    REJECT --> ERR([Return Error])
    COMPLETE --> DONE([Done])
    
    style DIRECT fill:#90EE90
    style EXEC fill:#87CEEB
    style REJECT fill:#FFB6C1
    style DROP fill:#FFD700
```

### Failure Classification Priority

```mermaid
flowchart TB
    START([Execution Complete]) --> PANIC{Panic Recovered?}
    
    PANIC -->|Yes| F_PANIC[FailurePanic]
    PANIC -->|No| ADMITTED{Was Admitted?}
    
    ADMITTED -->|No| ADM_MODE{Admission Result?}
    ADMITTED -->|Yes| CTX{Context Status?}
    
    ADM_MODE -->|Rejected| F_REJECTED[FailureAdmissionRejected]
    ADM_MODE -->|Signaled| F_SIGNALED[FailureAdmissionSignaled]
    
    CTX -->|Cancelled| F_CANCELLED[FailureContextCancelled]
    CTX -->|Deadline| F_TIMEOUT[FailureHandlerTimeout]
    CTX -->|Active| ERROR{Error Present?}
    
    ERROR -->|No| F_SUCCESS[FailureSuccess]
    ERROR -->|Yes| CLASSIFY[Classify Error Type]
    
    CLASSIFY --> USER{User Error?}
    USER -->|Yes| F_USER[FailureUserError]
    USER -->|No| STREAM{Stream Error?}
    
    STREAM -->|Yes| F_STREAM[FailureStreamError]
    STREAM -->|No| HANDLER{Handler Error?}
    
    HANDLER -->|Yes| F_HANDLER[FailureHandlerError]
    HANDLER -->|No| F_UNKNOWN[FailureUnknown]
    
    F_PANIC --> MAP[Map to gRPC Code]
    F_REJECTED --> MAP
    F_SIGNALED --> MAP
    F_CANCELLED --> MAP
    F_TIMEOUT --> MAP
    F_SUCCESS --> MAP
    F_USER --> MAP
    F_STREAM --> MAP
    F_HANDLER --> MAP
    F_UNKNOWN --> MAP
    
    MAP --> END([Return Result])
    
    style F_PANIC fill:#FF6347
    style F_SUCCESS fill:#90EE90
    style F_REJECTED fill:#FFB6C1
    style F_HANDLER fill:#FFA07A
    style F_TIMEOUT fill:#FFD700
```

**Key Algorithmic Decisions:**

1. **Admission**: Lock-free atomic CAS for performance, with fallback to queuing
2. **Retry Logic**: Policy-driven with backoff, escalation on exhaustion
3. **Ordering**: Channel-based workers ensure sequential processing per FIFO/key
4. **Classification**: Priority-based (panic > admission > context > error type)

---

## Component Design — How Requests Flow

Let's trace two representative flows: a unary RPC and a bidirectional stream.

### Unary RPC Flow

```mermaid
flowchart LR
    INT[Interceptor] --> ADM{Admission}
    ADM -->|Reject| ERR1[ResourceExhausted]
    ADM -->|Allow| SUP[Supervisor]
    SUP --> EXEC[Executor]
    EXEC --> HAND[Handler]
    HAND -->|Success| OK[Response]
    HAND -->|Error| RETRY{Retry?}
    RETRY -->|Yes| SUP
    RETRY -->|No| ERR2[Error]
```

**Step by Step:**

1. **Interceptor**: Request arrives, GRIP intercepts before handler
2. **Admission**: Check capacity
   - If rejected: return `codes.ResourceExhausted` immediately
   - If allowed: acquire slot, proceed
3. **Supervisor**: Wrap execution in retry loop
4. **Executor**: Run handler with panic recovery and deadline enforcement
5. **Handler**: User code executes
6. **Result Classification**: Did it succeed, panic, timeout, or error?
7. **Retry Decision**: Is this failure retryable? Have we exhausted attempts?
8. **Response**: Return result to client with appropriate gRPC code

**Architectural Properties:**
- **Fail-Fast**: Admission rejects before handler runs (no wasted work)
- **Transparent Retry**: Handler doesn't know it might be retried
- **Typed Errors**: gRPC codes derived from failure classification, not ad-hoc error inspection

### Bidirectional Stream Flow

```mermaid
sequenceDiagram
    participant C as Client
    participant R as Receiver
    participant O as Ordering
    participant B as Backpressure
    participant E as Engine
    participant H as Handler

    C->>R: Message 1
    R->>O: Wait for turn
    O->>B: Acquire capacity
    B->>E: Process
    E->>H: Execute
    H-->>E: Result
    E-->>B: Release
    B-->>O: Release
    
    C->>R: Message 2
    R->>O: Wait for turn (blocked until M1 releases)
    Note over O: FIFO ordering enforced
```

**Key Differences from Unary:**

1. **Per-Message Pipeline**: Each message goes through admission/ordering/execution independently
2. **Ordering Guarantee**: With FIFO, Message 2 waits until Message 1 completes
3. **Backpressure**: If capacity is full, new messages queue or get rejected
4. **Session Lifecycle**: Stream state machine (Init → Open → ClientClosed → Draining → Closed) manages cleanup

**Why This Is Hard**: Bidirectional streams are fully concurrent. The client can send while the server sends. Messages can fail independently. The client can close their send side while the server is still sending. GRIP's state machine ensures predictable cleanup.

---

## Key Architectural Patterns

### Pattern 1: Failure as First-Class Type

**The Problem**: Go's `error` is untyped. Is it retryable? User error? Panic recovery? You have to inspect error messages or wrap with custom types.

**GRIP's Solution**: `FailureKind` enum with 9 distinct values:

```
FailureSuccess             — Success (not a failure)
FailureUserError           — Client error (4xx equivalent)
FailureHandlerError        — Server error (5xx equivalent)
FailureHandlerTimeout      — Deadline exceeded
FailureContextCancelled    — Client cancelled
FailureAdmissionRejected   — Too busy
FailureAdmissionSignaled   — Queued with backpressure
FailureStreamError         — Stream closed unexpectedly
FailurePanic               — Panic recovered
FailureUnknown             — Unclassified
```

**Benefits:**
- **Consistent Retry Logic**: Retry only `FailureHandlerError` and `FailureHandlerTimeout`
- **Accurate Metrics**: Count panics separately from handler errors
- **gRPC Code Mapping**: Deterministic mapping from FailureKind to gRPC status codes
- **Priority Order**: Admission errors take precedence over handler errors (more specific diagnosis)

### Pattern 2: Pipeline Composition via Functional Options

**The Problem**: Configuring middleware gets messy with builder patterns or config structs.

**GRIP's Solution**: Functional options pattern everywhere:

```go
u := unary.New(
    unary.WithAdmissionLimit(100),
    unary.WithSupervisorPolicy(retryPolicy),
    unary.WithMetricsSink(promSink),
    unary.WithShutdown(shutdown),
)
```

**Benefits:**
- **Discoverable**: IDE autocomplete shows all options
- **Backwards Compatible**: New options don't break existing code
- **Optional**: Only specify what you need
- **Composable**: Options can be generated programmatically

### Pattern 3: Single Source of Truth

**The Problem**: When types are duplicated across packages, they drift. `backpressure.FailureKind` differs from `supervisor.FailureKind`.

**GRIP's Solution**: `core/` package owns all shared types. Other packages use type aliases:

```go
// In core/failure.go
package core
type FailureKind int

// In supervisor/policies.go
package supervisor
type FailureKind = core.FailureKind
```

**Benefits:**
- **No Drift**: Only one definition exists
- **Backward Compatible**: Old code using `supervisor.FailureKind` still works
- **Refactoring Safe**: Change propagates automatically

### Pattern 4: Ports & Adapters for External Dependencies

**The Problem**: Hardcoding Redis client library creates tight coupling.

**GRIP's Solution**: Define ports (interfaces), provide adapters:

```go
// Port
type RedisClient interface {
    Eval(ctx, script, keys, args) (any, error)
}

// Adapters (user-provided)
type GoRedisAdapter struct { client *redis.Client }
type RedigoAdapter struct { conn redis.Conn }
```

**Benefits:**
- **Library Agnostic**: Works with go-redis, redigo, radix, etc.
- **Testable**: Mock with in-memory implementation
- **Future-Proof**: New Redis libraries? Just implement the interface

---

## Execution Model

### The Supervision Tree (Conceptual)

GRIP doesn't use actual process supervision (this is Go, not Erlang), but the pattern is similar:

```
Interceptor
    └─ Admission Controller (gatekeeper)
        └─ Supervisor (retry loop)
            └─ Executor (panic-safe runner)
                └─ Handler (user code)
```

**Failure Propagation:**
- Handler panics → Executor recovers → Supervisor retries (if policy allows)
- Executor fails → Supervisor escalates or gives up
- Supervisor fails → Interceptor maps to gRPC code
- Admission rejects → Interceptor returns immediately (no supervisor involved)

### State Machines

#### Circuit Breaker

```mermaid
stateDiagram-v2
    [*] --> Closed
    Closed --> Open : failures >= threshold
    Open --> HalfOpen : timeout elapsed
    HalfOpen --> Closed : successes >= threshold
    HalfOpen --> Open : failure
    Closed --> [*]
```

**Why This Matters**: Circuit breakers prevent cascading failures. When a dependency is down, don't waste resources calling it—fail fast instead. The Half-Open state allows probing: "Is it back up yet?"

**Integration**: Use `breaker.Allow()` before calling external services. On `ErrCircuitOpen`, return immediately with `codes.Unavailable`.

#### Stream Session Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Init
    Init --> Open : Start
    Open --> ClientClosed : Client EOF
    ClientClosed --> Draining : Begin drain
    Draining --> Closed : All messages complete
    Closed --> [*]
```

**Why This Matters**: Bidirectional streams are tricky to clean up correctly. The client can close their send side while the server is still sending (half-close). GRIP's state machine ensures:
- Init: Session created but not started
- Open: Both sides active
- ClientClosed: Client sent EOF, server can still send
- Draining: No new messages accepted, waiting for in-flight to complete
- Closed: All resources released

---

## Design Principles and Trade-offs

### Principle 1: Performance is a Feature

**Decision**: Lock-free primitives wherever possible.

**Trade-offs:**
- ✅ Admission control uses atomic CAS (~3.2 ns)
- ✅ Load shedder uses atomic counters (~3.7 ns)
- ✅ Dynamic config uses atomic.Value for reads (~1.8 ns)
- ❌ Circuit breaker uses mutex (~7.8 ns, still acceptable)
- ❌ Per-key rate limiting uses mutexes (one per key, minimizes contention)

**Why Not Lock-Free Everything?** Circuit breaker needs to atomically update multiple fields (state, counters, timestamps). Per-key rate limiting needs floating-point math (tokens). Mutexes are fine here because:
- Circuit breaker is called once per *request*, not per *message*
- Rate limiter mutexes are per-key, so contention is distributed

### Principle 2: Streams Are First-Class

**Decision**: Design for streaming, adapt unary to streaming model.

**Why?** Streaming is the complex case. If your architecture handles bidirectional streams correctly, unary is trivial. The reverse isn't true—retrofitting streaming into a unary-first design leads to hacks.

**Benefits:**
- Ordering, backpressure, and per-message admission work uniformly
- Session lifecycle management is consistent
- Graceful shutdown drains streams predictably

### Principle 3: Observable by Default, Zero Cost When Disabled

**Decision**: All execution paths emit lifecycle events, but with a noop sink by default.

**Trade-off:**
- ✅ When disabled: compiler inlines noop calls, zero overhead
- ✅ When enabled: rich structured metrics at every step
- ❌ If you implement a custom sink poorly (e.g., blocking), it will slow down your hot path

**Guideline**: Metrics sinks should be fire-and-forget. Use buffered channels, async logging, or pre-allocated counters.

### Principle 4: Fail-Safe Defaults

**Decision**: Sane defaults for every option.

**Examples:**
- Admission limit: 0 (unlimited, equivalent to no admission control)
- Retry policy: nil (no retries)
- Backpressure policy: Soft allow (don't drop messages by default)
- Metrics sink: NoopSink (zero overhead)

**Why?** You can adopt GRIP incrementally. Start with basic panic recovery and graceful shutdown. Add admission control when you need it. Layer in retries when you're ready.

### Principle 5: No Magic

**Decision**: Explicit configuration over implicit behavior.

**Anti-Example**: Automatically retrying all errors is magic—sometimes you *want* to fail fast.

**GRIP's Approach**: You specify `RetryableKinds`. Want to retry only timeouts? Set `RetryableKinds: []FailureKind{FailureHandlerTimeout}`. Want to retry everything? Set it to all kinds.

**Trade-off:**
- ❌ More verbose configuration
- ✅ No surprises in production
- ✅ Explicit is auditable (see exactly what will retry from config)

---

## Performance Architecture

### Hot Path Overhead

From benchmarks on Apple M1 Pro:

| Operation | Latency | Why It's Fast |
|-----------|---------|---------------|
| Admission acquire+release | ~3.2 ns | Lock-free atomic CAS |
| Load shedder Admit | ~3.7 ns | Single atomic counter |
| Dynamic config Get | ~1.8 ns | atomic.Value read |
| Token bucket Allow | ~51 ns | Per-key mutex, float math |
| Circuit breaker Allow | ~7.8 ns | Mutex check of state |
| Full unary pipeline (noop) | ~1.2 µs | All components combined |

### Architectural Implications

**~1 µs overhead is negligible for real I/O**:
- Database query: ~1-10 ms (1,000x slower)
- External API call: ~50-200 ms (50,000x slower)
- Even in-memory cache: ~100 µs (100x slower)

**For CPU-bound work**, GRIP is measurable but still minor:
- Pure computation (1 ms): ~0.1% overhead
- Cryptographic operation (10 ms): ~0.01% overhead

### Concurrency Model

**Lock-Free Path** (admission, load shedder, dynamic config):
- Uses `sync/atomic` package
- CAS loops for updates
- No goroutine blocking
- Scales linearly with CPU cores

**Mutex-Protected Path** (circuit breaker, per-key rate limiting):
- Short critical sections (<10 instructions)
- Per-key mutexes reduce contention
- Still sub-10ns overhead

**Channel-Based Path** (FIFO ordering):
- Used only when ordering is required
- Buffered channels minimize blocking
- Draining mechanism prevents leaks

**Design Choice**: We don't use goroutine pools or worker queues. Handler execution happens synchronously in the gRPC server's goroutine. This keeps GRIP's overhead predictable and avoids context-switching costs.

---

## Conclusion

GRIP isn't a framework—it's a **composable orchestration layer** for gRPC services. The architecture prioritizes:

1. **Correctness**: Panic recovery, graceful shutdown, and failure classification are automatic
2. **Performance**: Sub-microsecond overhead for the full pipeline
3. **Flexibility**: Opt-in to the features you need, ignore the rest
4. **Observability**: Rich metrics when you want them, zero cost when you don't

The five-layer architecture (API, Orchestration, Infrastructure, Resilience, Observability) isn't academic—it's how we isolate concerns while maintaining composability. Each layer can be used independently or orchestrated together.

Most importantly, GRIP **understands gRPC**. It doesn't treat streaming as an afterthought. It doesn't assume all failures are retryable. It doesn't crash when handlers panic. It's built by people who've run gRPC in production and know where the rough edges are.

---

*Architecture document by GRIP maintainers | February 2025 | Based on 2+ years production experience*
