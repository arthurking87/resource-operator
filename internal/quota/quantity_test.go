// internal/quota/quantity_test.go
package quota

import (
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
)

func TestQuantityRoundTrip(t *testing.T) {
	cases := []struct {
		name  string
		input string
	}{
		{"cpu millis", "500m"},
		{"cpu whole", "2"},
		{"memory", "512Mi"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			q := resource.MustParse(c.input)
			f := QuantityToFloat64(q)
			back := Float64ToQuantity(f, q.Format)
			gotF := QuantityToFloat64(back)
			if diff := gotF - f; diff > 0.001 || diff < -0.001 {
				t.Fatalf("round trip mismatch: got %v want %v", gotF, f)
			}
		})
	}
}

func TestFloat64ToQuantityBasic(t *testing.T) {
	q := Float64ToQuantity(1.5, resource.DecimalSI)
	if got := QuantityToFloat64(q); got < 1.499 || got > 1.501 {
		t.Fatalf("got %v want ~1.5", got)
	}
}
