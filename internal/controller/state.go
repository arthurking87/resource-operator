// internal/controller/state.go
package controller

import (
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"resource-operator/internal/quota"
)

const minFloorAnnotationPrefix = "resource-operator/min-floor."

// resolveFloor computes, for each resource dimension in hard, the minimum
// hard value a namespace may be reclaimed down to: the namespace's
// annotation override if present and parseable, otherwise
// defaultRatio * current hard.
//
// An unparseable annotation falls back to the default ratio rather than
// failing the namespace — a typo in one override should not stop the operator
// managing that namespace — but it is logged, because silently ignoring an
// explicit floor an admin wrote down is exactly the kind of thing that only
// gets noticed after a namespace is reclaimed below where they wanted it.
func resolveFloor(
	log logr.Logger,
	ns corev1.Namespace,
	hard map[corev1.ResourceName]resource.Quantity,
	defaultRatio float64,
) map[corev1.ResourceName]resource.Quantity {
	floor := map[corev1.ResourceName]resource.Quantity{}
	for res, h := range hard {
		key := minFloorAnnotationPrefix + string(res)
		if v, ok := ns.Annotations[key]; ok {
			q, err := resource.ParseQuantity(v)
			if err == nil {
				floor[res] = q
				continue
			}
			log.Error(err, "ignoring unparseable min-floor annotation, using the default ratio instead",
				"namespace", ns.Name, "annotation", key, "value", v)
		}
		floor[res] = quota.Float64ToQuantity(quota.QuantityToFloat64(h)*defaultRatio, h.Format)
	}
	return floor
}
