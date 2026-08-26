// internal/controller/state_test.go
package controller

import (
	"testing"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"resource-operator/internal/quota"
)

func TestResolveFloor_UsesAnnotationWhenPresent(t *testing.T) {
	ns := corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-a",
			Annotations: map[string]string{
				minFloorAnnotationPrefix + testRequestsCPU: "500m",
			},
		},
	}
	hard := map[corev1.ResourceName]resource.Quantity{testRequestsCPU: resource.MustParse("2")}

	floor := resolveFloor(logr.Discard(), ns, hard, 0.1)

	got := quota.QuantityToFloat64(floor[testRequestsCPU])
	if got < 0.499 || got > 0.501 {
		t.Fatalf("got %v want 0.5 (from annotation)", got)
	}
}

func TestResolveFloor_FallsBackToDefaultRatio(t *testing.T) {
	ns := corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-b"}}
	hard := map[corev1.ResourceName]resource.Quantity{testRequestsCPU: resource.MustParse("2")}

	floor := resolveFloor(logr.Discard(), ns, hard, 0.1)

	got := quota.QuantityToFloat64(floor[testRequestsCPU])
	if got < 0.199 || got > 0.201 {
		t.Fatalf("got %v want 0.2 (2 * 0.1 default ratio)", got)
	}
}

func TestResolveFloor_UnparseableAnnotationFallsBackToDefaultRatio(t *testing.T) {
	ns := corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-c",
			Annotations: map[string]string{
				minFloorAnnotationPrefix + testRequestsCPU: "not-a-quantity",
			},
		},
	}
	hard := map[corev1.ResourceName]resource.Quantity{testRequestsCPU: resource.MustParse("2")}

	// A typo in one override must not drop the namespace out of management;
	// it falls back to the default ratio (and is logged, see resolveFloor).
	floor := resolveFloor(logr.Discard(), ns, hard, 0.1)

	got := quota.QuantityToFloat64(floor[testRequestsCPU])
	if got < 0.199 || got > 0.201 {
		t.Fatalf("got %v want 0.2 (2 * 0.1 default ratio)", got)
	}
}
