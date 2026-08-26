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

func TestComputePlan_ReclaimsWhenBufferInsufficient(t *testing.T) {
	state := State{
		PoolTotal: map[corev1.ResourceName]resource.Quantity{
			"requests.cpu": resource.MustParse("5"),
		},
		Namespaces: []NamespaceState{
			{
				Name:  "hungry",
				Used:  map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("2.85")},
				Hard:  map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("3")},
				Floor: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("0")},
			},
			{
				Name:  "idle",
				Used:  map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("0.1")},
				Hard:  map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("2")},
				Floor: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("0")},
			},
		},
	}
	// pool total 5, allocated 3+2=5, buffer=0. hungry needs 2.85/0.9 - 3 = 0.1667.
	// idle is at ratio 0.05 <= lowThreshold 0.3, reclaimable = 2 - max(0.1, floor 0) = 1.9.
	cfg := Config{Resources: []corev1.ResourceName{"requests.cpu"}, HighThreshold: 0.9, LowThreshold: 0.3}

	plan := ComputePlan(state, cfg)

	hungryAdj, ok := findAdjustment(plan, "hungry")
	if !ok {
		t.Fatalf("expected hungry to grow")
	}
	gotHungry := QuantityToFloat64(hungryAdj.NewHard["requests.cpu"])
	wantHungry := 2.85 / 0.9
	if !almostEqual(gotHungry, wantHungry, 0.01) {
		t.Fatalf("hungry new hard = %v, want ~%v", gotHungry, wantHungry)
	}

	idleAdj, ok := findAdjustment(plan, "idle")
	if !ok {
		t.Fatalf("expected idle to be reclaimed from")
	}
	gotIdle := QuantityToFloat64(idleAdj.NewHard["requests.cpu"])
	wantIdle := 2 - (wantHungry - 3) // hard minus reclaimed amount
	if !almostEqual(gotIdle, wantIdle, 0.01) {
		t.Fatalf("idle new hard = %v, want ~%v", gotIdle, wantIdle)
	}
	if len(plan.Warnings) != 0 {
		t.Fatalf("expected demand fully satisfiable, got warnings %v", plan.Warnings)
	}
}
