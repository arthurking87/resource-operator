// internal/metrics/metrics.go
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

const labelResource = "resource"

var (
	BufferRemaining = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "resource_operator_buffer_remaining",
		Help: "Current unallocated buffer per resource dimension.",
	}, []string{labelResource})

	NamespaceUsageRatio = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "resource_operator_namespace_usage_ratio",
		Help: "Current usage ratio (used/hard) per managed namespace and resource.",
	}, []string{"namespace", labelResource})

	ReallocationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "resource_operator_reallocations_total",
		Help: "Count of reallocations applied, by namespace, resource, and direction.",
	}, []string{"namespace", labelResource, "direction"})

	ReconcileErrorsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "resource_operator_reconcile_errors_total",
		Help: "Count of reconcile errors.",
	})
)

func init() {
	metrics.Registry.MustRegister(BufferRemaining, NamespaceUsageRatio, ReallocationsTotal, ReconcileErrorsTotal)
}
