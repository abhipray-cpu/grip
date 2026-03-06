package prometheus

import "github.com/prometheus/client_golang/prometheus"

type promMetrics struct {
	supervisorStart   prometheus.Counter
	supervisorSuccess prometheus.Counter
	supervisorFailure *prometheus.CounterVec
	supervisorRetry   *prometheus.CounterVec
	supervisorGiveUp  *prometheus.CounterVec
}

func newMetrics(reg prometheus.Registerer, ns, subsys string) *promMetrics {
	m := &promMetrics{
		supervisorStart: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns,
			Subsystem: subsys,
			Name:      "supervisor_start_total",
			Help:      "Supervisor executions started",
		}),
		supervisorSuccess: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns,
			Subsystem: subsys,
			Name:      "supervisor_success_total",
			Help:      "Supervisor executions succeeded",
		}),
		supervisorFailure: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: ns,
				Subsystem: subsys,
				Name:      "supervisor_failure_total",
				Help:      "Supervisor executions failed",
			},
			[]string{"failure_kind"},
		),
		supervisorRetry: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: ns,
				Subsystem: subsys,
				Name:      "supervisor_retry_total",
				Help:      "Supervisor retries",
			},
			[]string{"attempt"},
		),
		supervisorGiveUp: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: ns,
				Subsystem: subsys,
				Name:      "supervisor_give_up_total",
				Help:      "Supervisor gave up",
			},
			[]string{"failure_kind"},
		),
	}

	reg.MustRegister(
		m.supervisorStart,
		m.supervisorSuccess,
		m.supervisorFailure,
		m.supervisorRetry,
		m.supervisorGiveUp,
	)

	return m
}
