package backpressure

// Decision represents what to do with an incoming request.
type Decision int

const (
	// Reject immediately
	DecisionReject Decision = iota

	// Allow immediately (consume capacity)
	DecisionAllow

	// Queue for later execution
	DecisionQueue

	// Allow but emit a signal(degraded mode)
	DecisionAllowWithSignal
)

// Policy defines how backpressure behaves under pressure.
type Policy int

const (
	// Reject immediately when capacity is exhausted
	PolicyHardReject Policy = iota

	// Queue when capacity is exhausted.
	PolicyQueue

	// Allow execution even when capacity is exhausted.
	PolicySoftAllow

	// Allow execution but signal pressure to caller.
	PolicySoftAllowWithSignal
)

// State represents the current pressure state.
type State struct {
	// Whether capacity is currently available
	HasCapacity bool

	// Whether queue has space
	QueueAvailable bool
}

// ResolveDecision decides what to do given policy and state.
/*
Invariants:
- DecisionReject MUST NOT execute or enqueue
- DecisionAllow MUST consume capacity
- DecisionQueue MUST NOT consume capacity
- DecisionAllowWithSignal MUST consume capacity
- Unknown policy MUST fail closed
*/
func ResolveDecision(policy Policy, state State) Decision {
	switch policy {

	case PolicyHardReject:
		if state.HasCapacity {
			return DecisionAllow
		}
		return DecisionReject

	case PolicyQueue:
		if state.HasCapacity {
			return DecisionAllow
		}
		if state.QueueAvailable {
			return DecisionQueue
		}
		return DecisionReject

	case PolicySoftAllow:
		return DecisionAllow

	case PolicySoftAllowWithSignal:
		if state.HasCapacity {
			return DecisionAllow
		}
		return DecisionAllowWithSignal

	default:
		return DecisionReject
	}
}
