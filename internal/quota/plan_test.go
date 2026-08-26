// internal/quota/plan_test.go
package quota

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func almostEqual(a, b, eps float64) bool {
	d := a - b
	if d < 0 {
		d = -d
	}
	return d <= eps
}

func findAdjustment(plan Plan, ns string) (Adjustment, bool) {
	for _, a := range plan.Adjustments {
		if a.Namespace == ns {
			return a, true
		}
	}
	return Adjustment{}, false
}

func TestComputePlan_GrowsFromBuffer_RealNeed(t *testing.T) {
	state := State{
		PoolTotal: map[corev1.ResourceName]resource.Quantity{
			"requests.cpu": resource.MustParse("10"),
		},
		Namespaces: []NamespaceState{
			{
				Name: "team-a",
				Used: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("1.9")},
				Hard: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("2")},
			},
			{
				Name: "team-b",
				Used: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("1")},
				Hard: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("3")},
			},
		},
	}
	// pool total 10, allocated 2+3=5, buffer=5.
	cfg := Config{Resources: []corev1.ResourceName{"requests.cpu"}, HighThreshold: 0.9, LowThreshold: 0.3}

	plan := ComputePlan(state, cfg)

	adj, ok := findAdjustment(plan, "team-a")
	if !ok {
		t.Fatalf("expected an adjustment for team-a, got none. plan=%+v", plan)
	}
	// target hard = used/high = 1.9/0.9 = 2.111..., need = 0.111...
	got := QuantityToFloat64(adj.NewHard["requests.cpu"])
	want := 1.9 / 0.9
	if !almostEqual(got, want, 0.01) {
		t.Fatalf("got new hard %v want ~%v", got, want)
	}
	if _, ok := findAdjustment(plan, "team-b"); ok {
		t.Fatalf("team-b should not be touched (buffer covers team-a's need)")
	}
	if len(plan.Warnings) != 0 {
		t.Fatalf("expected no warnings, got %v", plan.Warnings)
	}
}
