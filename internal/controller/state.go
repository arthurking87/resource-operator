// internal/controller/state.go
package controller

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"resource-operator/internal/quota"
)

const minFloorAnnotationPrefix = "resource-operator/min-floor."

// resolveFloor computes, for each resource dimension in hard, the minimum
// hard value a namespace may be reclaimed down to: the namespace's
// annotation override if present and parseable, otherwise
// defaultRatio * current hard.
func resolveFloor(ns corev1.Namespace, hard map[corev1.ResourceName]resource.Quantity, defaultRatio float64) map[corev1.ResourceName]resource.Quantity {
	floor := map[corev1.ResourceName]resource.Quantity{}
	for res, h := range hard {
		key := minFloorAnnotationPrefix + string(res)
		if v, ok := ns.Annotations[key]; ok {
			if q, err := resource.ParseQuantity(v); err == nil {
				floor[res] = q
				continue
			}
		}
		floor[res] = quota.Float64ToQuantity(quota.QuantityToFloat64(h)*defaultRatio, h.Format)
	}
	return floor
}
