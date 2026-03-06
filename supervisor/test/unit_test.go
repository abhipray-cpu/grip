package supervisortest

import (
	"testing"

	"github.com/abhipray-cpu/grip/supervisor"
)

func TestSupervisorPolicy_ShouldRetry(t *testing.T) {
	tests := []struct {
		name    string
		policy  supervisor.SupervisorPolicy
		kind    supervisor.FailureKind
		attempt int
		expect  bool
	}{
		{
			name: "retry on error allowed",
			policy: supervisor.SupervisorPolicy{
				Retry: supervisor.RetryPolicy{
					MaxRetries:   3,
					RetryOnError: true,
				},
			},
			kind:    supervisor.FailureErr,
			attempt: 0,
			expect:  true,
		},
		{
			name: "retry on error exhausted",
			policy: supervisor.SupervisorPolicy{
				Retry: supervisor.RetryPolicy{
					MaxRetries:   1,
					RetryOnError: true,
				},
			},
			kind:    supervisor.FailureErr,
			attempt: 1,
			expect:  false,
		},
		{
			name: "retry on panic disabled",
			policy: supervisor.SupervisorPolicy{
				Retry: supervisor.RetryPolicy{
					MaxRetries:   3,
					RetryOnPanic: false,
				},
			},
			kind:    supervisor.FailurePanic,
			attempt: 0,
			expect:  false,
		},
		{
			name: "never retry cancellation",
			policy: supervisor.SupervisorPolicy{
				Retry: supervisor.RetryPolicy{
					MaxRetries:   10,
					RetryOnError: true,
					RetryOnPanic: true,
				},
			},
			kind:    supervisor.FailureCancelled,
			attempt: 0,
			expect:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.policy.ShouldRetry(tt.kind, tt.attempt)
			if got != tt.expect {
				t.Fatalf("expected %v got %v", tt.expect, got)
			}
		})
	}
}

func TestSupervisorPolicy_ShouldRestart(t *testing.T) {
	tests := []struct {
		name   string
		policy supervisor.SupervisorPolicy
		kind   supervisor.FailureKind
		expect bool
	}{
		{
			name:   "restart never",
			policy: supervisor.SupervisorPolicy{Restart: supervisor.RestartNever},
			kind:   supervisor.FailureErr,
			expect: false,
		},
		{
			name:   "restart on failure (error)",
			policy: supervisor.SupervisorPolicy{Restart: supervisor.RestartOnFailure},
			kind:   supervisor.FailureErr,
			expect: true,
		},
		{
			name:   "restart on failure (panic)",
			policy: supervisor.SupervisorPolicy{Restart: supervisor.RestartOnFailure},
			kind:   supervisor.FailurePanic,
			expect: true,
		},
		{
			name:   "restart on failure ignores success",
			policy: supervisor.SupervisorPolicy{Restart: supervisor.RestartOnFailure},
			kind:   supervisor.FailureSuccess,
			expect: false,
		},
		{
			name:   "restart always",
			policy: supervisor.SupervisorPolicy{Restart: supervisor.RestartAlways},
			kind:   supervisor.FailureSuccess,
			expect: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.policy.ShouldRestart(tt.kind)
			if got != tt.expect {
				t.Fatalf("expected %v got %v", tt.expect, got)
			}
		})
	}
}

func TestSupervisorPolicy_ShouldEscalate(t *testing.T) {
	tests := []struct {
		name    string
		policy  supervisor.SupervisorPolicy
		kind    supervisor.FailureKind
		exhaust bool
		expect  bool
	}{
		{
			name: "never escalate cancellation",
			policy: supervisor.SupervisorPolicy{
				Escalation: supervisor.EscalationPolicy{
					EscalateOnPanic: true,
				},
			},
			kind:    supervisor.FailureCancelled,
			exhaust: false,
			expect:  false,
		},
		{
			name: "escalate on panic",
			policy: supervisor.SupervisorPolicy{
				Escalation: supervisor.EscalationPolicy{
					EscalateOnPanic: true,
				},
			},
			kind:    supervisor.FailurePanic,
			exhaust: false,
			expect:  true,
		},
		{
			name: "escalate when retries exhausted",
			policy: supervisor.SupervisorPolicy{
				Escalation: supervisor.EscalationPolicy{
					EscalateOnRetryExhausted: true,
				},
			},
			kind:    supervisor.FailureErr,
			exhaust: true,
			expect:  true,
		},
		{
			name: "do not escalate normal error by default",
			policy: supervisor.SupervisorPolicy{
				Escalation: supervisor.EscalationPolicy{},
			},
			kind:    supervisor.FailureErr,
			exhaust: false,
			expect:  false,
		},
		{
			name: "never escalate shutdown",
			policy: supervisor.SupervisorPolicy{
				Escalation: supervisor.EscalationPolicy{
					EscalateOnPanic: true,
				},
			},
			kind:    supervisor.FailureShutdown,
			exhaust: true,
			expect:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.policy.ShouldEscalate(tt.kind, tt.exhaust)
			if got != tt.expect {
				t.Fatalf("expected %v got %v", tt.expect, got)
			}
		})
	}
}

func TestExponentialBackoff(t *testing.T) {
	b := supervisor.ExponentialBackoff{
		Base: 10,
		Max:  80,
	}

	tests := []struct {
		attempt int
		expect  int
	}{
		{0, 10},
		{1, 20},
		{2, 40},
		{3, 80},
		{4, 80}, // capped
	}

	for _, tt := range tests {
		t.Run("", func(t *testing.T) {
			got := int(b.NextDelay(tt.attempt))
			if got != tt.expect {
				t.Fatalf("expected %d got %d", tt.expect, got)
			}
		})
	}
}
