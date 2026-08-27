// internal/metrics/metrics_test.go
package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestMetrics_SetAndRead(t *testing.T) {
	BufferRemaining.WithLabelValues("requests.cpu").Set(1.5)
	if got := testutil.ToFloat64(BufferRemaining.WithLabelValues("requests.cpu")); got != 1.5 {
		t.Fatalf("got %v want 1.5", got)
	}

	NamespaceUsageRatio.WithLabelValues("team-a", "requests.cpu").Set(0.9)
	if got := testutil.ToFloat64(NamespaceUsageRatio.WithLabelValues("team-a", "requests.cpu")); got != 0.9 {
		t.Fatalf("got %v want 0.9", got)
	}

	ReallocationsTotal.WithLabelValues("team-a", "requests.cpu", "increase").Inc()
	if got := testutil.ToFloat64(ReallocationsTotal.WithLabelValues("team-a", "requests.cpu", "increase")); got != 1 {
		t.Fatalf("got %v want 1", got)
	}

	ReconcileErrorsTotal.Inc()
	if got := testutil.ToFloat64(ReconcileErrorsTotal); got != 1 {
		t.Fatalf("got %v want 1", got)
	}
}
