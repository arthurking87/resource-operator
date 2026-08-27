// internal/quota/quantity.go
package quota

import (
	"math"

	"k8s.io/apimachinery/pkg/api/resource"
)

func QuantityToFloat64(q resource.Quantity) float64 {
	return q.AsApproximateFloat64()
}

// maxMilliRepresentable is the largest float64 magnitude that can still be
// expressed in milli-units inside an int64 (math.MaxInt64 / 1000, i.e. about
// 9.22e15 — roughly 8.19 PiB when the dimension is bytes). Above this,
// `v * 1000` no longer fits in an int64 and the conversion must fall back to
// whole units.
const maxMilliRepresentable = float64(math.MaxInt64 / 1000)

// Float64ToQuantity rebuilds a Quantity from a float64 using milli-units
// internally so both fractional (e.g. CPU "500m") and whole-unit (e.g.
// memory bytes) values round-trip without losing precision the planner
// cares about; the resulting string form may show as e.g. "2000m" for a
// value that could be written "2" — cosmetic only, value is exact.
//
// For magnitudes too large for milli-units to fit in an int64 (multi-PiB
// `requests.storage` pools are not exotic), the milli-unit multiplication
// would silently overflow and produce a garbage — possibly negative —
// quantity. Those values fall back to whole units instead: sub-unit
// precision is meaningless at that scale, and a byte-accurate huge value is
// vastly better than a wrapped negative one.
func Float64ToQuantity(v float64, format resource.Format) resource.Quantity {
	if math.Abs(v) > maxMilliRepresentable {
		return *resource.NewQuantity(int64(math.Round(v)), format)
	}
	milli := int64(math.Round(v * 1000))
	return *resource.NewMilliQuantity(milli, format)
}
