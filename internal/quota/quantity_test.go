// internal/quota/quantity_test.go
package quota

import (
	"math"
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

// TestFloat64ToQuantity_NoOverflowAtPetabyteScale pins the I4 fix: a
// multi-PiB requests.storage value exceeds math.MaxInt64/1000, so the old
// milli-unit-only implementation wrapped int64 and produced a garbage
// (frequently negative) quantity.
func TestFloat64ToQuantity_NoOverflowAtPetabyteScale(t *testing.T) {
	cases := []struct {
		name  string
		input string
	}{
		{"16 PiB", "16Pi"},
		{"512 PiB", "512Pi"},
		{"1 EiB", "1Ei"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			q := resource.MustParse(c.input)
			want := QuantityToFloat64(q)
			if want <= maxMilliRepresentable {
				t.Fatalf("test case %s (%v) is below the milli-unit overflow "+
					"threshold %v and would not have exercised the bug", c.name, want, maxMilliRepresentable)
			}

			got := QuantityToFloat64(Float64ToQuantity(want, q.Format))

			if got <= 0 {
				t.Fatalf("overflowed: got %v, want ~%v", got, want)
			}
			// Relative tolerance: float64 has ~15-16 significant digits, so an
			// exabyte-scale value cannot be compared to the byte.
			if rel := math.Abs(got-want) / want; rel > 1e-9 {
				t.Fatalf("got %v want ~%v (relative error %v)", got, want, rel)
			}
		})
	}
}
