// internal/quota/plan_test.go
package quota

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const (
	requestsCPU corev1.ResourceName = "requests.cpu"
	hungryNS                        = "hungry"
	idleNS                          = "idle"
	testEpsilon                     = 0.01
)

func almostEqual(a, b float64) bool {
	d := a - b
	if d < 0 {
		d = -d
	}
	return d <= testEpsilon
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
			requestsCPU: resource.MustParse("10"),
		},
		Namespaces: []NamespaceState{
			{
				Name: "team-a",
				Used: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("1.9")},
				Hard: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("2")},
			},
			{
				Name: "team-b",
				Used: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("1")},
				Hard: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("3")},
			},
		},
	}
	// pool total 10, allocated 2+3=5, buffer=5.
	cfg := Config{Resources: []corev1.ResourceName{requestsCPU}, HighThreshold: 0.9, LowThreshold: 0.3}

	plan := ComputePlan(state, cfg)

	adj, ok := findAdjustment(plan, "team-a")
	if !ok {
		t.Fatalf("expected an adjustment for team-a, got none. plan=%+v", plan)
	}
	// target hard = used/high = 1.9/0.9 = 2.111..., need = 0.111...
	got := QuantityToFloat64(adj.NewHard[requestsCPU])
	want := 1.9 / 0.9
	if !almostEqual(got, want) {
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
			requestsCPU: resource.MustParse("5"),
		},
		Namespaces: []NamespaceState{
			{
				Name:  hungryNS,
				Used:  map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("2.85")},
				Hard:  map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("3")},
				Floor: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("0")},
			},
			{
				Name:  idleNS,
				Used:  map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("0.1")},
				Hard:  map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("2")},
				Floor: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("0")},
			},
		},
	}
	// pool total 5, allocated 3+2=5, buffer=0. hungry needs 2.85/0.9 - 3 = 0.1667.
	// idle is at ratio 0.05 <= lowThreshold 0.3, reclaimable = 2 - max(0.1, floor 0) = 1.9.
	cfg := Config{Resources: []corev1.ResourceName{requestsCPU}, HighThreshold: 0.9, LowThreshold: 0.3}

	plan := ComputePlan(state, cfg)

	hungryAdj, ok := findAdjustment(plan, hungryNS)
	if !ok {
		t.Fatalf("expected hungry to grow")
	}
	gotHungry := QuantityToFloat64(hungryAdj.NewHard[requestsCPU])
	wantHungry := 2.85 / 0.9
	if !almostEqual(gotHungry, wantHungry) {
		t.Fatalf("hungry new hard = %v, want ~%v", gotHungry, wantHungry)
	}

	idleAdj, ok := findAdjustment(plan, idleNS)
	if !ok {
		t.Fatalf("expected idle to be reclaimed from")
	}
	gotIdle := QuantityToFloat64(idleAdj.NewHard[requestsCPU])
	wantIdle := 2 - (wantHungry - 3) // hard minus reclaimed amount
	if !almostEqual(gotIdle, wantIdle) {
		t.Fatalf("idle new hard = %v, want ~%v", gotIdle, wantIdle)
	}
	if len(plan.Warnings) != 0 {
		t.Fatalf("expected demand fully satisfiable, got warnings %v", plan.Warnings)
	}
}

func TestComputePlan_RespectsFloor(t *testing.T) {
	state := State{
		PoolTotal: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("5")},
		Namespaces: []NamespaceState{
			{
				Name: hungryNS,
				Used: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("2.85")},
				Hard: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("3")},
			},
			{
				Name:  idleNS,
				Used:  map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("0.1")},
				Hard:  map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("2")},
				Floor: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("1.9")},
			},
		},
	}
	cfg := Config{Resources: []corev1.ResourceName{requestsCPU}, HighThreshold: 0.9, LowThreshold: 0.3}

	plan := ComputePlan(state, cfg)

	idleAdj, ok := findAdjustment(plan, idleNS)
	if !ok {
		t.Fatalf("expected idle to be reclaimed from up to its floor")
	}
	got := QuantityToFloat64(idleAdj.NewHard[requestsCPU])
	if !almostEqual(got, 1.9) {
		t.Fatalf("idle new hard = %v, want floor 1.9 (reclaimable capped at hard-floor=0.1)", got)
	}
	if len(plan.Warnings) == 0 {
		t.Fatalf("expected a warning: buffer(0) + reclaimable(0.1) < need(~0.1667)")
	}
}

func TestComputePlan_NegativeBufferNoGrowth(t *testing.T) {
	state := State{
		PoolTotal: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("4")},
		Namespaces: []NamespaceState{
			{
				Name: "over-allocated-but-not-hungry",
				Used: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("1")},
				Hard: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("3")},
			},
			{
				Name: hungryNS,
				Used: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("2.85")},
				Hard: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("3")},
			},
		},
	}
	// allocated 3+3=6 > pool total 4 -> negative buffer.
	cfg := Config{Resources: []corev1.ResourceName{requestsCPU}, HighThreshold: 0.9, LowThreshold: 0.3}

	plan := ComputePlan(state, cfg)

	if len(plan.Warnings) == 0 {
		t.Fatalf("expected a negative-buffer warning")
	}
	if adj, ok := findAdjustment(plan, hungryNS); ok && QuantityToFloat64(adj.NewHard[requestsCPU]) > 3 {
		t.Fatalf("hungry should not grow when buffer is negative and no reclaimers exist, got %+v", adj)
	}
}

func TestComputePlan_NegativeBufferFreezesGrowthEvenWithReclaimCandidate(t *testing.T) {
	state := State{
		PoolTotal: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("4")},
		Namespaces: []NamespaceState{
			{
				Name: hungryNS,
				Used: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("2.85")},
				Hard: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("3")},
			},
			{
				Name: idleNS,
				Used: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("0.3")},
				Hard: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("3")},
			},
		},
	}
	// pool total 4, allocated 3+3=6 -> buffer = 4-6 = -2 (negative). hungry is a grower
	// (need ~0.1667) and idle is a reclaim candidate (ratio 0.1 <= lowThreshold 0.3,
	// reclaimable = 3-0.3 = 2.7). A negative buffer must freeze ALL growth this round,
	// so hungry must not grow even though idle has plenty to reclaim from.
	cfg := Config{Resources: []corev1.ResourceName{requestsCPU}, HighThreshold: 0.9, LowThreshold: 0.3}

	plan := ComputePlan(state, cfg)

	if len(plan.Warnings) == 0 {
		t.Fatalf("expected a negative-buffer warning")
	}
	if adj, ok := findAdjustment(plan, hungryNS); ok && QuantityToFloat64(adj.NewHard[requestsCPU]) > 3 {
		t.Fatalf("hungry should not grow when buffer is negative, even with a reclaim candidate present, got %+v", adj)
	}
	if adj, ok := findAdjustment(plan, idleNS); ok {
		t.Fatalf("idle should not be reclaimed from when no growth is being funded this round, got %+v", adj)
	}
}

func TestComputePlan_NoManagedNamespaces(t *testing.T) {
	state := State{PoolTotal: map[corev1.ResourceName]resource.Quantity{requestsCPU: resource.MustParse("10")}}
	cfg := Config{Resources: []corev1.ResourceName{requestsCPU}, HighThreshold: 0.9, LowThreshold: 0.3}

	plan := ComputePlan(state, cfg)

	if len(plan.Adjustments) != 0 || len(plan.Warnings) != 0 {
		t.Fatalf("expected empty plan, got %+v", plan)
	}
}
