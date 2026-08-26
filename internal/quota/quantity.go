// internal/quota/quantity.go
package quota

import (
	"math"

	"k8s.io/apimachinery/pkg/api/resource"
)

func QuantityToFloat64(q resource.Quantity) float64 {
	return q.AsApproximateFloat64()
}

// Float64ToQuantity rebuilds a Quantity from a float64 using milli-units
// internally so both fractional (e.g. CPU "500m") and whole-unit (e.g.
// memory bytes) values round-trip without losing precision the planner
// cares about; the resulting string form may show as e.g. "2000m" for a
// value that could be written "2" — cosmetic only, value is exact.
func Float64ToQuantity(v float64, format resource.Format) resource.Quantity {
	milli := int64(math.Round(v * 1000))
	return *resource.NewMilliQuantity(milli, format)
}
