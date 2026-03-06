package prometheus

import "github.com/prometheus/client_golang/prometheus"

type Options struct {
	Registry  prometheus.Registerer
	Namespace string
	Subsystem string
}

func DefaultOptions() Options {
	return Options{
		Registry:  prometheus.DefaultRegisterer,
		Namespace: "grip",
		Subsystem: "supervisor",
	}
}
