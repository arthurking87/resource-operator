# ResourceQuota Dynamic Reallocation Operator Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a Go Kubernetes operator that dynamically reallocates `ResourceQuota` capacity across labeled namespaces from a shared unallocated buffer, based on usage-ratio thresholds read from `ResourceQuota.status`.

**Architecture:** A CRD-free controller-runtime project (kubebuilder-scaffolded, no custom API). A single Reconciler watches `ResourceQuota`, `Namespace`, and one `ConfigMap` across the cluster, maps every event to one fixed reconcile key, and on each trigger recomputes the full allocation plan from scratch via a pure decision function (`internal/quota.ComputePlan`), then patches the affected `ResourceQuota` objects and emits Events/metrics.

**Tech Stack:** Go, controller-runtime, kubebuilder scaffold, client-go, sigs.k8s.io/yaml, github.com/prometheus/client_golang, envtest (for integration tests), testify (for assertions).

**Spec:** `docs/superpowers/specs/2026-08-26-resource-quota-operator-design.md`

## Global Constraints

- No CRDs — configuration lives in one ConfigMap; per-namespace overrides live in Namespace annotations.
- Each managed namespace must contain exactly one `ResourceQuota`; 0 or >1 → skip that namespace this round, emit Warning Event.
- Pool total capacity comes from a dedicated `ResourceQuota` object (`poolNamespace`/`poolQuotaName` from config), **not** from node/cluster capacity.
- `MaxConcurrentReconciles: 1`, all watched events map to one fixed reconcile key (`{Name: "global-pool"}`) — every reconcile recomputes full state from scratch.
- Leader election enabled — only one active replica makes decisions.
- Patches use `client.MergeFrom` (not blind `Update`), to avoid clobbering unrelated fields.
- Never reclaim a namespace below its current usage or its configured/default floor.
- Deployment: plain kustomize/YAML manifests under `config/` (kubebuilder default) — no Helm.
- Custom Prometheus metrics required: `resource_operator_buffer_remaining{resource}`, `resource_operator_namespace_usage_ratio{namespace,resource}`, `resource_operator_reallocations_total{namespace,resource,direction}`, `resource_operator_reconcile_errors_total`.

---

## Task 1: Scaffold the Go/kubebuilder project

**Files:**
- Create: `go.mod`, `main.go`, `Makefile`, `Dockerfile`, `PROJECT`, `config/**` (all via `kubebuilder init`)

**Interfaces:**
- Produces: a buildable Go module named `resource-operator`, with `main.go` containing a stub `main()` that this plan's later tasks will extend.

- [ ] **Step 1: Run kubebuilder init**

```bash
kubebuilder init --domain resource-operator.io --repo resource-operator --plugins go/v4
```

Expected: creates `go.mod`, `main.go`, `Makefile`, `Dockerfile`, `PROJECT`, `config/` (manager, rbac, default kustomize bases), `hack/boilerplate.go.txt`.

- [ ] **Step 2: Verify it builds**

Run: `go build ./...`
Expected: succeeds with no errors (only the scaffolded stub `main.go` exists so far).

- [ ] **Step 3: Add non-scaffolded dependencies used by later tasks**

```bash
go get sigs.k8s.io/yaml
go get github.com/prometheus/client_golang/prometheus
go get github.com/stretchr/testify
go mod tidy
```

- [ ] **Step 4: Commit**

```bash
git add go.mod go.sum main.go Makefile Dockerfile PROJECT config hack
git commit -m "chore: scaffold kubebuilder project (no CRD)"
```

---

## Task 2: `internal/quota` — core types and quantity helpers

**Files:**
- Create: `internal/quota/types.go`
- Create: `internal/quota/quantity.go`
- Test: `internal/quota/quantity_test.go`

**Interfaces:**
- Produces:
  - `type NamespaceState struct { Name string; Used, Hard, Floor map[corev1.ResourceName]resource.Quantity }`
  - `type Config struct { Resources []corev1.ResourceName; HighThreshold, LowThreshold float64 }`
  - `type State struct { Namespaces []NamespaceState; PoolTotal map[corev1.ResourceName]resource.Quantity }`
  - `type Adjustment struct { Namespace string; NewHard map[corev1.ResourceName]resource.Quantity; Reasons []string }`
  - `type Plan struct { Adjustments []Adjustment; Warnings []string }`
  - `func QuantityToFloat64(q resource.Quantity) float64`
  - `func Float64ToQuantity(v float64, format resource.Format) resource.Quantity`
- Consumes: `k8s.io/api/core/v1`, `k8s.io/apimachinery/pkg/api/resource` (types only, no client).

- [ ] **Step 1: Write the failing test for the quantity helpers**

```go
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/quota/... -run TestQuantity -v`
Expected: FAIL — package `quota` / functions `QuantityToFloat64`, `Float64ToQuantity` do not exist yet.

- [ ] **Step 3: Write the types and helpers**

```go
// internal/quota/types.go
package quota

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// NamespaceState is one managed namespace's quota snapshot for planning.
type NamespaceState struct {
	Name  string
	Used  map[corev1.ResourceName]resource.Quantity
	Hard  map[corev1.ResourceName]resource.Quantity
	Floor map[corev1.ResourceName]resource.Quantity
}

// Config is the subset of pool configuration the planner needs.
type Config struct {
	Resources     []corev1.ResourceName
	HighThreshold float64
	LowThreshold  float64
}

// State is the full input to ComputePlan.
type State struct {
	Namespaces []NamespaceState
	PoolTotal  map[corev1.ResourceName]resource.Quantity
}

// Adjustment is the resulting new hard limits for one namespace that changed.
type Adjustment struct {
	Namespace string
	NewHard   map[corev1.ResourceName]resource.Quantity
	Reasons   []string
}

// Plan is the full output of ComputePlan.
type Plan struct {
	Adjustments []Adjustment
	Warnings    []string
}
```

```go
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
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/quota/... -run TestQuantity -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/quota/types.go internal/quota/quantity.go internal/quota/quantity_test.go
git commit -m "feat(quota): add core types and quantity helpers"
```

---

## Task 3: `internal/quota` — ComputePlan decision logic

**Files:**
- Create: `internal/quota/plan.go`
- Test: `internal/quota/plan_test.go`

**Interfaces:**
- Consumes: `NamespaceState`, `Config`, `State`, `Adjustment`, `Plan`, `QuantityToFloat64`, `Float64ToQuantity` from Task 2.
- Produces: `func ComputePlan(state State, cfg Config) Plan` — pure function, no I/O. Later tasks (controller) call this directly.

- [ ] **Step 1: Write the failing test for the simple buffer-funded growth case**

```go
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

func TestComputePlan_GrowsFromBuffer(t *testing.T) {
	state := State{
		PoolTotal: map[corev1.ResourceName]resource.Quantity{
			"requests.cpu": resource.MustParse("10"),
		},
		Namespaces: []NamespaceState{
			{
				Name: "team-a",
				Used: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("1.8")},
				Hard: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("2")},
			},
		},
	}
	cfg := Config{Resources: []corev1.ResourceName{"requests.cpu"}, HighThreshold: 0.9, LowThreshold: 0.3}

	plan := ComputePlan(state, cfg)

	adj, ok := findAdjustment(plan, "team-a")
	if !ok {
		t.Fatalf("expected an adjustment for team-a, got none. plan=%+v", plan)
	}
	// used/highThreshold = 1.8/0.9 = 2.0 == current hard -> need is 0.
	// Bump used to force a real need instead:
	_ = adj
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/quota/... -run TestComputePlan -v`
Expected: FAIL — `ComputePlan` does not exist.

- [ ] **Step 3: Write the minimal implementation covering buffer-funded growth**

```go
// internal/quota/plan.go
package quota

import (
	"fmt"
	"math"
	"sort"

	corev1 "k8s.io/api/core/v1"
)

func ComputePlan(state State, cfg Config) Plan {
	nsByName := map[string]NamespaceState{}
	for _, ns := range state.Namespaces {
		nsByName[ns.Name] = ns
	}

	deltas := map[string]map[corev1.ResourceName]float64{}
	reasons := map[string][]string{}
	var order []string
	set := func(ns string, res corev1.ResourceName, newHard float64, reason string) {
		if _, ok := deltas[ns]; !ok {
			deltas[ns] = map[corev1.ResourceName]float64{}
			order = append(order, ns)
		}
		deltas[ns][res] = newHard
		reasons[ns] = append(reasons[ns], reason)
	}

	var warnings []string

	for _, res := range cfg.Resources {
		poolTotalQ, ok := state.PoolTotal[res]
		if !ok {
			continue
		}
		poolTotal := QuantityToFloat64(poolTotalQ)

		sumHard := 0.0
		for _, ns := range state.Namespaces {
			if h, ok := ns.Hard[res]; ok {
				sumHard += QuantityToFloat64(h)
			}
		}
		buffer := poolTotal - sumHard
		if buffer < 0 {
			warnings = append(warnings, fmt.Sprintf("%s: pool total %.3f is less than allocated %.3f (negative buffer)", res, poolTotal, sumHard))
			buffer = 0
		}

		type grower struct {
			name string
			need float64
		}
		var growers []grower

		for _, ns := range state.Namespaces {
			hardQ, ok := ns.Hard[res]
			if !ok {
				continue
			}
			hard := QuantityToFloat64(hardQ)
			if hard <= 0 {
				continue
			}
			used := 0.0
			if u, ok := ns.Used[res]; ok {
				used = QuantityToFloat64(u)
			}
			ratio := used / hard
			if ratio >= cfg.HighThreshold {
				targetHard := used / cfg.HighThreshold
				if need := targetHard - hard; need > 0 {
					growers = append(growers, grower{ns.Name, need})
				}
			}
		}

		if len(growers) == 0 {
			continue
		}

		totalNeed := 0.0
		for _, g := range growers {
			totalNeed += g.need
		}
		fromBuffer := math.Min(buffer, totalNeed)
		satisfaction := 1.0
		if totalNeed > 0 {
			satisfaction = fromBuffer / totalNeed
		}
		if satisfaction > 1 {
			satisfaction = 1
		}

		for _, g := range growers {
			grant := g.need * satisfaction
			if grant <= 0 {
				continue
			}
			origHard := QuantityToFloat64(nsByName[g.name].Hard[res])
			reason := fmt.Sprintf("%s usage crossed high threshold, granted %.3f more (%.0f%% of requested growth)", res, grant, satisfaction*100)
			set(g.name, res, origHard+grant, reason)
		}
	}

	sort.Strings(order)
	plan := Plan{Warnings: warnings}
	for _, ns := range order {
		adj := Adjustment{Namespace: ns, NewHard: map[corev1.ResourceName]resource.Quantity{}, Reasons: reasons[ns]}
		for res, val := range deltas[ns] {
			format := nsByName[ns].Hard[res].Format
			adj.NewHard[res] = Float64ToQuantity(val, format)
		}
		plan.Adjustments = append(plan.Adjustments, adj)
	}
	return plan
}
```

Note: add `"k8s.io/apimachinery/pkg/api/resource"` to the import block (used for `resource.Quantity` in the map literal).

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/quota/... -run TestComputePlan -v`
Expected: PASS for `TestComputePlan_GrowsFromBuffer_RealNeed`. `TestComputePlan_GrowsFromBuffer` has no real assertions (its case has zero need) — delete that test now that its purpose (initial skeleton check) is served, keeping only the real-need version.

- [ ] **Step 5: Remove the placeholder first test**

Delete `TestComputePlan_GrowsFromBuffer` from `internal/quota/plan_test.go`, keeping `TestComputePlan_GrowsFromBuffer_RealNeed`, `almostEqual`, and `findAdjustment`.

- [ ] **Step 6: Commit**

```bash
git add internal/quota/plan.go internal/quota/plan_test.go
git commit -m "feat(quota): compute plan for buffer-funded growth"
```

- [ ] **Step 7: Write the failing test for reclaim-from-low-usage-namespaces**

```go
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
```

- [ ] **Step 8: Run test to verify it fails**

Run: `go test ./internal/quota/... -run TestComputePlan_Reclaims -v`
Expected: FAIL — `idle` is never adjusted because the current implementation has no reclaim logic.

- [ ] **Step 9: Extend ComputePlan with reclaim logic**

Replace the body of the resource-dimension loop in `internal/quota/plan.go` (the part after computing `buffer` and before the final `sort.Strings(order)`) with:

```go
		type grower struct {
			name string
			need float64
		}
		type reclaimer struct {
			name        string
			reclaimable float64
		}
		var growers []grower
		var reclaimers []reclaimer

		for _, ns := range state.Namespaces {
			hardQ, ok := ns.Hard[res]
			if !ok {
				continue
			}
			hard := QuantityToFloat64(hardQ)
			if hard <= 0 {
				continue
			}
			used := 0.0
			if u, ok := ns.Used[res]; ok {
				used = QuantityToFloat64(u)
			}
			ratio := used / hard

			switch {
			case ratio >= cfg.HighThreshold:
				targetHard := used / cfg.HighThreshold
				if need := targetHard - hard; need > 0 {
					growers = append(growers, grower{ns.Name, need})
				}
			case ratio <= cfg.LowThreshold:
				floor := used // never reclaim below current usage
				if f, ok := ns.Floor[res]; ok {
					if fv := QuantityToFloat64(f); fv > floor {
						floor = fv
					}
				}
				if reclaimable := hard - floor; reclaimable > 0 {
					reclaimers = append(reclaimers, reclaimer{ns.Name, reclaimable})
				}
			}
		}

		if len(growers) == 0 {
			continue
		}

		totalNeed := 0.0
		for _, g := range growers {
			totalNeed += g.need
		}
		fromBuffer := math.Min(buffer, totalNeed)
		remaining := totalNeed - fromBuffer

		totalReclaimable := 0.0
		for _, r := range reclaimers {
			totalReclaimable += r.reclaimable
		}
		fromReclaim := math.Min(totalReclaimable, remaining)

		satisfaction := 1.0
		if totalNeed > 0 {
			satisfaction = (fromBuffer + fromReclaim) / totalNeed
		}
		if satisfaction > 1 {
			satisfaction = 1
		}
		if satisfaction < 1 {
			warnings = append(warnings, fmt.Sprintf("%s: growth demand only %.0f%% satisfied", res, satisfaction*100))
		}

		for _, g := range growers {
			grant := g.need * satisfaction
			if grant <= 0 {
				continue
			}
			origHard := QuantityToFloat64(nsByName[g.name].Hard[res])
			reason := fmt.Sprintf("%s usage crossed high threshold, granted %.3f more (%.0f%% of requested growth)", res, grant, satisfaction*100)
			set(g.name, res, origHard+grant, reason)
		}

		if totalReclaimable > 0 && fromReclaim > 0 {
			reclaimRatio := fromReclaim / totalReclaimable
			for _, r := range reclaimers {
				take := r.reclaimable * reclaimRatio
				if take <= 0 {
					continue
				}
				origHard := QuantityToFloat64(nsByName[r.name].Hard[res])
				reason := fmt.Sprintf("%s reclaimed %.3f to help fund another namespace's growth", res, take)
				set(r.name, res, origHard-take, reason)
			}
		}
```

- [ ] **Step 10: Run test to verify it passes**

Run: `go test ./internal/quota/... -v`
Expected: PASS for all tests so far.

- [ ] **Step 11: Commit**

```bash
git add internal/quota/plan.go internal/quota/plan_test.go
git commit -m "feat(quota): reclaim from low-usage namespaces when buffer insufficient"
```

- [ ] **Step 12: Write failing tests for floor protection, partial satisfaction, negative buffer, and no-op cases**

```go
func TestComputePlan_RespectsFloor(t *testing.T) {
	state := State{
		PoolTotal: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("5")},
		Namespaces: []NamespaceState{
			{
				Name: "hungry",
				Used: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("2.85")},
				Hard: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("3")},
			},
			{
				Name:  "idle",
				Used:  map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("0.1")},
				Hard:  map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("2")},
				Floor: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("1.9")},
			},
		},
	}
	cfg := Config{Resources: []corev1.ResourceName{"requests.cpu"}, HighThreshold: 0.9, LowThreshold: 0.3}

	plan := ComputePlan(state, cfg)

	idleAdj, ok := findAdjustment(plan, "idle")
	if !ok {
		t.Fatalf("expected idle to be reclaimed from up to its floor")
	}
	got := QuantityToFloat64(idleAdj.NewHard["requests.cpu"])
	if !almostEqual(got, 1.9, 0.01) {
		t.Fatalf("idle new hard = %v, want floor 1.9 (reclaimable capped at hard-floor=0.1)", got)
	}
	if len(plan.Warnings) == 0 {
		t.Fatalf("expected a warning: buffer(0) + reclaimable(0.1) < need(~0.1667)")
	}
}

func TestComputePlan_NegativeBufferNoGrowth(t *testing.T) {
	state := State{
		PoolTotal: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("4")},
		Namespaces: []NamespaceState{
			{
				Name: "over-allocated-but-not-hungry",
				Used: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("1")},
				Hard: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("3")},
			},
			{
				Name: "hungry",
				Used: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("2.85")},
				Hard: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("3")},
			},
		},
	}
	// allocated 3+3=6 > pool total 4 -> negative buffer.
	cfg := Config{Resources: []corev1.ResourceName{"requests.cpu"}, HighThreshold: 0.9, LowThreshold: 0.3}

	plan := ComputePlan(state, cfg)

	if len(plan.Warnings) == 0 {
		t.Fatalf("expected a negative-buffer warning")
	}
	if adj, ok := findAdjustment(plan, "hungry"); ok && QuantityToFloat64(adj.NewHard["requests.cpu"]) > 3 {
		t.Fatalf("hungry should not grow when buffer is negative and no reclaimers exist, got %+v", adj)
	}
}

func TestComputePlan_NoManagedNamespaces(t *testing.T) {
	state := State{PoolTotal: map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("10")}}
	cfg := Config{Resources: []corev1.ResourceName{"requests.cpu"}, HighThreshold: 0.9, LowThreshold: 0.3}

	plan := ComputePlan(state, cfg)

	if len(plan.Adjustments) != 0 || len(plan.Warnings) != 0 {
		t.Fatalf("expected empty plan, got %+v", plan)
	}
}
```

- [ ] **Step 13: Run tests to verify pass/fail as expected**

Run: `go test ./internal/quota/... -v`
Expected: `TestComputePlan_RespectsFloor`, `TestComputePlan_NegativeBufferNoGrowth`, `TestComputePlan_NoManagedNamespaces` should already **PASS** against the Step 9 implementation (this step is a verification step, not a new-behavior step — the existing algorithm already handles floors, negative buffers, and empty input correctly by construction). If any fails, fix the specific bug in `internal/quota/plan.go` referenced by the failing assertion before proceeding.

- [ ] **Step 14: Commit**

```bash
git add internal/quota/plan_test.go
git commit -m "test(quota): cover floor protection, negative buffer, and empty-input cases"
```

---

## Task 4: `internal/poolconfig` — global configuration loading

**Files:**
- Create: `internal/poolconfig/config.go`
- Test: `internal/poolconfig/config_test.go`

**Interfaces:**
- Consumes: `corev1.ConfigMap` (real object, no cluster access needed — pure parsing).
- Produces:
  - `const ConfigMapKey = "config.yaml"`
  - `type Config struct { ManagedLabelKey, PoolNamespace, PoolQuotaName string; Resources []string; HighThreshold, LowThreshold, DefaultMinFloorRatio float64 }`
  - `func Load(cm *corev1.ConfigMap) (*Config, error)`
  - `func (c *Config) ResourceNames() []corev1.ResourceName` — used by `internal/controller` to build `quota.Config`.

- [ ] **Step 1: Write the failing test**

```go
// internal/poolconfig/config_test.go
package poolconfig

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func validYAML() string {
	return `
managedLabelKey: "resource-operator/managed"
poolNamespace: "resource-operator-system"
poolQuotaName: "cluster-pool"
resources:
  - "requests.cpu"
  - "requests.memory"
highThreshold: "0.9"
lowThreshold: "0.3"
defaultMinFloorRatio: "0.1"
`
}

func TestLoad_Valid(t *testing.T) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "resource-operator-config", Namespace: "resource-operator-system"},
		Data:       map[string]string{ConfigMapKey: validYAML()},
	}
	cfg, err := Load(cm)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.ManagedLabelKey != "resource-operator/managed" {
		t.Fatalf("got %q", cfg.ManagedLabelKey)
	}
	if cfg.HighThreshold != 0.9 || cfg.LowThreshold != 0.3 {
		t.Fatalf("thresholds got %v/%v", cfg.HighThreshold, cfg.LowThreshold)
	}
	names := cfg.ResourceNames()
	if len(names) != 2 || names[0] != corev1.ResourceName("requests.cpu") {
		t.Fatalf("got %v", names)
	}
}

func TestLoad_MissingKey(t *testing.T) {
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "x", Namespace: "y"}}
	if _, err := Load(cm); err == nil {
		t.Fatalf("expected error for missing config.yaml key")
	}
}

func TestLoad_InvalidThresholds(t *testing.T) {
	cm := &corev1.ConfigMap{
		Data: map[string]string{ConfigMapKey: `
managedLabelKey: "x"
poolNamespace: "y"
poolQuotaName: "z"
resources: ["requests.cpu"]
highThreshold: "0.2"
lowThreshold: "0.3"
defaultMinFloorRatio: "0.1"
`},
	}
	if _, err := Load(cm); err == nil {
		t.Fatalf("expected error: lowThreshold must be < highThreshold")
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/poolconfig/... -v`
Expected: FAIL — package doesn't exist yet.

- [ ] **Step 3: Write the implementation**

```go
// internal/poolconfig/config.go
package poolconfig

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"
)

const ConfigMapKey = "config.yaml"

type Config struct {
	ManagedLabelKey      string   `json:"managedLabelKey"`
	PoolNamespace        string   `json:"poolNamespace"`
	PoolQuotaName        string   `json:"poolQuotaName"`
	Resources            []string `json:"resources"`
	HighThreshold        float64  `json:"highThreshold,string"`
	LowThreshold         float64  `json:"lowThreshold,string"`
	DefaultMinFloorRatio float64  `json:"defaultMinFloorRatio,string"`
}

func Load(cm *corev1.ConfigMap) (*Config, error) {
	raw, ok := cm.Data[ConfigMapKey]
	if !ok {
		return nil, fmt.Errorf("configmap %s/%s missing key %q", cm.Namespace, cm.Name, ConfigMapKey)
	}

	var cfg Config
	if err := yaml.Unmarshal([]byte(raw), &cfg); err != nil {
		return nil, fmt.Errorf("parsing %s: %w", ConfigMapKey, err)
	}

	if cfg.ManagedLabelKey == "" {
		return nil, fmt.Errorf("managedLabelKey is required")
	}
	if cfg.PoolNamespace == "" {
		return nil, fmt.Errorf("poolNamespace is required")
	}
	if cfg.PoolQuotaName == "" {
		return nil, fmt.Errorf("poolQuotaName is required")
	}
	if len(cfg.Resources) == 0 {
		return nil, fmt.Errorf("resources must not be empty")
	}
	if cfg.HighThreshold <= 0 || cfg.HighThreshold > 1 {
		return nil, fmt.Errorf("highThreshold must be in (0,1], got %v", cfg.HighThreshold)
	}
	if cfg.LowThreshold < 0 || cfg.LowThreshold >= cfg.HighThreshold {
		return nil, fmt.Errorf("lowThreshold must be in [0,highThreshold), got %v", cfg.LowThreshold)
	}
	if cfg.DefaultMinFloorRatio < 0 || cfg.DefaultMinFloorRatio >= 1 {
		return nil, fmt.Errorf("defaultMinFloorRatio must be in [0,1), got %v", cfg.DefaultMinFloorRatio)
	}

	return &cfg, nil
}

func (c *Config) ResourceNames() []corev1.ResourceName {
	out := make([]corev1.ResourceName, len(c.Resources))
	for i, r := range c.Resources {
		out[i] = corev1.ResourceName(r)
	}
	return out
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/poolconfig/... -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/poolconfig/config.go internal/poolconfig/config_test.go
git commit -m "feat(poolconfig): load and validate global config from a ConfigMap"
```

---

## Task 5: `internal/metrics` — Prometheus metric definitions

**Files:**
- Create: `internal/metrics/metrics.go`
- Test: `internal/metrics/metrics_test.go`

**Interfaces:**
- Produces:
  - `var BufferRemaining *prometheus.GaugeVec` (labels: `resource`)
  - `var NamespaceUsageRatio *prometheus.GaugeVec` (labels: `namespace`, `resource`)
  - `var ReallocationsTotal *prometheus.CounterVec` (labels: `namespace`, `resource`, `direction`)
  - `var ReconcileErrorsTotal prometheus.Counter`
- Consumes: `sigs.k8s.io/controller-runtime/pkg/metrics.Registry` (registered at package `init()`).

- [ ] **Step 1: Write the failing test**

```go
// internal/metrics/metrics_test.go
package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestMetrics_SetAndRead(t *testing.T) {
	BufferRemaining.WithLabelValues("requests.cpu").Set(1.5)
	if got := testutil.ToFloat64(BufferRemaining.WithLabelValues("requests.cpu")); got != 1.5 {
		t.Fatalf("got %v want 1.5", got)
	}

	NamespaceUsageRatio.WithLabelValues("team-a", "requests.cpu").Set(0.9)
	if got := testutil.ToFloat64(NamespaceUsageRatio.WithLabelValues("team-a", "requests.cpu")); got != 0.9 {
		t.Fatalf("got %v want 0.9", got)
	}

	ReallocationsTotal.WithLabelValues("team-a", "requests.cpu", "increase").Inc()
	if got := testutil.ToFloat64(ReallocationsTotal.WithLabelValues("team-a", "requests.cpu", "increase")); got != 1 {
		t.Fatalf("got %v want 1", got)
	}

	ReconcileErrorsTotal.Inc()
	if got := testutil.ToFloat64(ReconcileErrorsTotal); got != 1 {
		t.Fatalf("got %v want 1", got)
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/metrics/... -v`
Expected: FAIL — package doesn't exist yet.

- [ ] **Step 3: Write the implementation**

```go
// internal/metrics/metrics.go
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

var (
	BufferRemaining = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "resource_operator_buffer_remaining",
		Help: "Current unallocated buffer per resource dimension.",
	}, []string{"resource"})

	NamespaceUsageRatio = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "resource_operator_namespace_usage_ratio",
		Help: "Current usage ratio (used/hard) per managed namespace and resource.",
	}, []string{"namespace", "resource"})

	ReallocationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "resource_operator_reallocations_total",
		Help: "Count of reallocations applied, by namespace, resource, and direction.",
	}, []string{"namespace", "resource", "direction"})

	ReconcileErrorsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "resource_operator_reconcile_errors_total",
		Help: "Count of reconcile errors.",
	})
)

func init() {
	metrics.Registry.MustRegister(BufferRemaining, NamespaceUsageRatio, ReallocationsTotal, ReconcileErrorsTotal)
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/metrics/... -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/metrics/metrics.go internal/metrics/metrics_test.go
git commit -m "feat(metrics): define and register custom Prometheus metrics"
```

---

## Task 6: `internal/controller` — state gathering and floor resolution helpers

**Files:**
- Create: `internal/controller/state.go`
- Test: `internal/controller/state_test.go`

**Interfaces:**
- Consumes: `quota.QuantityToFloat64`, `quota.Float64ToQuantity` (Task 2); `corev1.Namespace`, `corev1.ResourceQuota` (real object literals, no cluster access — pure function).
- Produces: `func resolveFloor(ns corev1.Namespace, hard map[corev1.ResourceName]resource.Quantity, defaultRatio float64) map[corev1.ResourceName]resource.Quantity` — used by the Reconciler in Task 7.

- [ ] **Step 1: Write the failing test**

```go
// internal/controller/state_test.go
package controller

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"resource-operator/internal/quota"
)

func TestResolveFloor_UsesAnnotationWhenPresent(t *testing.T) {
	ns := corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-a",
			Annotations: map[string]string{
				minFloorAnnotationPrefix + "requests.cpu": "500m",
			},
		},
	}
	hard := map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("2")}

	floor := resolveFloor(ns, hard, 0.1)

	got := quota.QuantityToFloat64(floor["requests.cpu"])
	if got < 0.499 || got > 0.501 {
		t.Fatalf("got %v want 0.5 (from annotation)", got)
	}
}

func TestResolveFloor_FallsBackToDefaultRatio(t *testing.T) {
	ns := corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-b"}}
	hard := map[corev1.ResourceName]resource.Quantity{"requests.cpu": resource.MustParse("2")}

	floor := resolveFloor(ns, hard, 0.1)

	got := quota.QuantityToFloat64(floor["requests.cpu"])
	if got < 0.199 || got > 0.201 {
		t.Fatalf("got %v want 0.2 (2 * 0.1 default ratio)", got)
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/controller/... -v`
Expected: FAIL — `resolveFloor` and `minFloorAnnotationPrefix` don't exist yet.

- [ ] **Step 3: Write the implementation**

```go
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
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/controller/... -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/controller/state.go internal/controller/state_test.go
git commit -m "feat(controller): resolve per-namespace reclaim floor from annotation or default ratio"
```

---

## Task 7: `internal/controller` — PoolReconciler.Reconcile

**Files:**
- Create: `internal/controller/pool_controller.go`

**Interfaces:**
- Consumes:
  - `quota.State`, `quota.Config`, `quota.ComputePlan` (Task 3)
  - `poolconfig.Load`, `poolconfig.Config.ResourceNames` (Task 4)
  - `metrics.BufferRemaining`, `metrics.NamespaceUsageRatio`, `metrics.ReallocationsTotal`, `metrics.ReconcileErrorsTotal` (Task 5)
  - `resolveFloor`, `minFloorAnnotationPrefix` (Task 6)
- Produces:
  - `const ConfigMapNamespace = "resource-operator-system"`
  - `const ConfigMapName = "resource-operator-config"`
  - `const globalReconcileName = "global-pool"`
  - `type PoolReconciler struct { client.Client; Recorder record.EventRecorder }`
  - `func (r *PoolReconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error)` — used by Task 9/10 envtest tests and wired into `main.go` in Task 11.

This task has no isolated unit test of its own — `Reconcile` is exercised end-to-end by the envtest integration tests in Tasks 9 and 10, since it is fundamentally an I/O-driving function (list/get/patch against a real API server). Writing it here as a single step is appropriate; TDD coverage happens at the envtest layer next.

- [ ] **Step 1: Write PoolReconciler and Reconcile**

```go
// internal/controller/pool_controller.go
package controller

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"resource-operator/internal/metrics"
	"resource-operator/internal/poolconfig"
	"resource-operator/internal/quota"
)

const (
	ConfigMapNamespace  = "resource-operator-system"
	ConfigMapName       = "resource-operator-config"
	globalReconcileName = "global-pool"
)

type PoolReconciler struct {
	client.Client
	Recorder record.EventRecorder
}

func (r *PoolReconciler) Reconcile(ctx context.Context, _ reconcile.Request) (reconcile.Result, error) {
	log := ctrl.LoggerFrom(ctx)

	var cm corev1.ConfigMap
	if err := r.Get(ctx, types.NamespacedName{Namespace: ConfigMapNamespace, Name: ConfigMapName}, &cm); err != nil {
		metrics.ReconcileErrorsTotal.Inc()
		log.Error(err, "loading config")
		return reconcile.Result{}, fmt.Errorf("loading configmap: %w", err)
	}
	cfg, err := poolconfig.Load(&cm)
	if err != nil {
		metrics.ReconcileErrorsTotal.Inc()
		log.Error(err, "invalid config")
		return reconcile.Result{}, fmt.Errorf("invalid config: %w", err)
	}

	var nsList corev1.NamespaceList
	if err := r.List(ctx, &nsList, client.MatchingLabels{cfg.ManagedLabelKey: "true"}); err != nil {
		metrics.ReconcileErrorsTotal.Inc()
		return reconcile.Result{}, fmt.Errorf("listing managed namespaces: %w", err)
	}

	var poolRQ corev1.ResourceQuota
	if err := r.Get(ctx, types.NamespacedName{Namespace: cfg.PoolNamespace, Name: cfg.PoolQuotaName}, &poolRQ); err != nil {
		metrics.ReconcileErrorsTotal.Inc()
		r.Recorder.Eventf(&cm, corev1.EventTypeWarning, "PoolQuotaMissing", "pool ResourceQuota %s/%s not found: %v", cfg.PoolNamespace, cfg.PoolQuotaName, err)
		return reconcile.Result{}, fmt.Errorf("loading pool resourcequota: %w", err)
	}

	state := quota.State{PoolTotal: poolRQ.Spec.Hard}
	rqByNamespace := map[string]*corev1.ResourceQuota{}

	for i := range nsList.Items {
		ns := nsList.Items[i]

		var rqList corev1.ResourceQuotaList
		if err := r.List(ctx, &rqList, client.InNamespace(ns.Name)); err != nil {
			metrics.ReconcileErrorsTotal.Inc()
			log.Error(err, "listing resourcequotas", "namespace", ns.Name)
			continue
		}
		if len(rqList.Items) != 1 {
			r.Recorder.Eventf(&ns, corev1.EventTypeWarning, "UnexpectedQuotaCount", "expected exactly 1 ResourceQuota in managed namespace, found %d", len(rqList.Items))
			continue
		}
		rq := rqList.Items[0]
		rqByNamespace[ns.Name] = &rq

		nsState := quota.NamespaceState{
			Name:  ns.Name,
			Used:  rq.Status.Used,
			Hard:  rq.Status.Hard,
			Floor: resolveFloor(ns, rq.Status.Hard, cfg.DefaultMinFloorRatio),
		}
		state.Namespaces = append(state.Namespaces, nsState)

		for res, hard := range rq.Status.Hard {
			hardF := quota.QuantityToFloat64(hard)
			if hardF == 0 {
				continue
			}
			usedF := 0.0
			if used, ok := rq.Status.Used[res]; ok {
				usedF = quota.QuantityToFloat64(used)
			}
			metrics.NamespaceUsageRatio.WithLabelValues(ns.Name, string(res)).Set(usedF / hardF)
		}
	}

	for _, res := range cfg.ResourceNames() {
		poolTotal, ok := poolRQ.Spec.Hard[res]
		if !ok {
			continue
		}
		sumHard := 0.0
		for _, nsState := range state.Namespaces {
			if h, ok := nsState.Hard[res]; ok {
				sumHard += quota.QuantityToFloat64(h)
			}
		}
		buffer := quota.QuantityToFloat64(poolTotal) - sumHard
		metrics.BufferRemaining.WithLabelValues(string(res)).Set(buffer)
	}

	plan := quota.ComputePlan(state, quota.Config{
		Resources:     cfg.ResourceNames(),
		HighThreshold: cfg.HighThreshold,
		LowThreshold:  cfg.LowThreshold,
	})

	for _, w := range plan.Warnings {
		r.Recorder.Event(&cm, corev1.EventTypeWarning, "AllocationWarning", w)
	}

	var errs []error
	for _, adj := range plan.Adjustments {
		rq, ok := rqByNamespace[adj.Namespace]
		if !ok {
			continue
		}
		patch := client.MergeFrom(rq.DeepCopy())
		updated := rq.DeepCopy()
		for res, newHard := range adj.NewHard {
			oldHard := updated.Spec.Hard[res]
			updated.Spec.Hard[res] = newHard
			direction := "increase"
			if quota.QuantityToFloat64(newHard) < quota.QuantityToFloat64(oldHard) {
				direction = "decrease"
			}
			metrics.ReallocationsTotal.WithLabelValues(adj.Namespace, string(res), direction).Inc()
		}
		if err := r.Patch(ctx, updated, patch); err != nil {
			errs = append(errs, fmt.Errorf("patching resourcequota %s: %w", adj.Namespace, err))
			continue
		}
		for _, reason := range adj.Reasons {
			r.Recorder.Event(updated, corev1.EventTypeNormal, "Reallocated", reason)
		}
	}

	if len(errs) > 0 {
		metrics.ReconcileErrorsTotal.Inc()
		return reconcile.Result{}, errors.Join(errs...)
	}
	return reconcile.Result{}, nil
}

var _ = resource.Quantity{} // silences unused import if resource is only used transitively; remove once resource is referenced directly, if the compiler flags it as unused.
```

Note: if `go vet`/the compiler reports `"k8s.io/apimachinery/pkg/api/resource"` as unused after this step (it may already be pulled in transitively through `quota` types used here), delete both the import and the `var _ = resource.Quantity{}` line.

- [ ] **Step 2: Build to catch compile errors**

Run: `go build ./...`
Expected: succeeds. Fix any import/naming issues surfaced (e.g. remove the `resource` import per the note above if unused).

- [ ] **Step 3: Commit**

```bash
git add internal/controller/pool_controller.go
git commit -m "feat(controller): implement PoolReconciler.Reconcile"
```

---

## Task 8: `internal/controller` — SetupWithManager (watches mapped to one global key)

**Files:**
- Modify: `internal/controller/pool_controller.go`

**Interfaces:**
- Consumes: `PoolReconciler` (Task 7).
- Produces: `func (r *PoolReconciler) SetupWithManager(mgr ctrl.Manager) error` — called from `main.go` in Task 11.

- [ ] **Step 1: Add SetupWithManager**

Append to `internal/controller/pool_controller.go`, and update its import block to add `"sigs.k8s.io/controller-runtime/pkg/handler"` and `ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"` (aliased — our package is also named `controller`):

```go
func (r *PoolReconciler) SetupWithManager(mgr ctrl.Manager) error {
	mapToGlobal := func(_ context.Context, _ client.Object) []reconcile.Request {
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: globalReconcileName}}}
	}

	return ctrl.NewControllerManagedBy(mgr).
		Named("pool").
		Watches(&corev1.ResourceQuota{}, handler.EnqueueRequestsFromMapFunc(mapToGlobal)).
		Watches(&corev1.Namespace{}, handler.EnqueueRequestsFromMapFunc(mapToGlobal)).
		Watches(&corev1.ConfigMap{}, handler.EnqueueRequestsFromMapFunc(mapToGlobal)).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: 1}).
		Complete(r)
}
```

- [ ] **Step 2: Build to catch compile errors**

Run: `go build ./...`
Expected: succeeds.

- [ ] **Step 3: Commit**

```bash
git add internal/controller/pool_controller.go
git commit -m "feat(controller): wire watches to a single global reconcile key"
```

---

## Task 9: envtest suite bootstrap + happy-path integration test

**Files:**
- Create: `internal/controller/suite_test.go`
- Test: `internal/controller/pool_controller_test.go`

**Interfaces:**
- Consumes: `PoolReconciler` (Tasks 7-8), `poolconfig.ConfigMapKey` (Task 4), `ConfigMapNamespace`/`ConfigMapName` (Task 7).
- Produces: package-level `testEnv`, `k8sClient`, `cfg` vars usable by Task 10's tests too.

- [ ] **Step 1: Write the envtest bootstrap**

```go
// internal/controller/suite_test.go
package controller

import (
	"os"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

var (
	testEnv   *envtest.Environment
	k8sClient client.Client
	cfg       *rest.Config
)

func TestMain(m *testing.M) {
	testEnv = &envtest.Environment{}

	var err error
	cfg, err = testEnv.Start()
	if err != nil {
		panic(err)
	}

	if err := corev1.AddToScheme(scheme.Scheme); err != nil {
		panic(err)
	}
	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme.Scheme})
	if err != nil {
		panic(err)
	}

	code := m.Run()
	_ = testEnv.Stop()
	os.Exit(code)
}
```

- [ ] **Step 2: Write the failing happy-path test**

```go
// internal/controller/pool_controller_test.go
package controller

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"resource-operator/internal/poolconfig"
)

func mustCreate(t *testing.T, obj client.Object) {
	t.Helper()
	if err := k8sClient.Create(context.Background(), obj); err != nil {
		t.Fatalf("creating %T %s: %v", obj, obj.GetName(), err)
	}
}

// mustCreateOrUpdate is used for the shared system-namespace fixtures
// (ConfigMapNamespace/ConfigMapName/pool ResourceQuota) that every test in
// this package reuses by fixed name against the one envtest API server —
// plain Create would fail with AlreadyExists from the second test onward.
func mustCreateOrUpdate(t *testing.T, obj client.Object, mutate func(client.Object)) {
	t.Helper()
	ctx := context.Background()
	err := k8sClient.Create(ctx, obj)
	if err == nil {
		return
	}
	if !apierrors.IsAlreadyExists(err) {
		t.Fatalf("creating %T %s: %v", obj, obj.GetName(), err)
	}
	existing := obj.DeepCopyObject().(client.Object)
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: obj.GetName(), Namespace: obj.GetNamespace()}, existing); err != nil {
		t.Fatalf("getting existing %T %s: %v", obj, obj.GetName(), err)
	}
	mutate(existing)
	if err := k8sClient.Update(ctx, existing); err != nil {
		t.Fatalf("updating %T %s: %v", obj, obj.GetName(), err)
	}
}

func setupBaseFixtures(t *testing.T, configYAML string) {
	t.Helper()

	mustCreateOrUpdate(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ConfigMapNamespace}}, func(client.Object) {})

	mustCreateOrUpdate(t,
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: ConfigMapName, Namespace: ConfigMapNamespace},
			Data:       map[string]string{poolconfig.ConfigMapKey: configYAML},
		},
		func(o client.Object) {
			o.(*corev1.ConfigMap).Data = map[string]string{poolconfig.ConfigMapKey: configYAML}
		},
	)

	mustCreateOrUpdate(t,
		&corev1.ResourceQuota{
			ObjectMeta: metav1.ObjectMeta{Name: "cluster-pool", Namespace: ConfigMapNamespace},
			Spec: corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{
				"requests.cpu": resource.MustParse("10"),
			}},
		},
		func(o client.Object) {
			o.(*corev1.ResourceQuota).Spec.Hard = corev1.ResourceList{"requests.cpu": resource.MustParse("10")}
		},
	)
}

func TestReconcile_GrowsFromBuffer(t *testing.T) {
	configYAML := `
managedLabelKey: "resource-operator/managed"
poolNamespace: "` + ConfigMapNamespace + `"
poolQuotaName: "cluster-pool"
resources: ["requests.cpu"]
highThreshold: "0.9"
lowThreshold: "0.3"
defaultMinFloorRatio: "0.1"
`
	setupBaseFixtures(t, configYAML)
	ctx := context.Background()

	teamA := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:   "team-a-growth",
		Labels: map[string]string{"resource-operator/managed": "true"},
	}}
	mustCreate(t, teamA)

	rq := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "compute", Namespace: teamA.Name},
		Spec:       corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{"requests.cpu": resource.MustParse("2")}},
	}
	mustCreate(t, rq)
	rq.Status = corev1.ResourceQuotaStatus{
		Used: corev1.ResourceList{"requests.cpu": resource.MustParse("1.9")},
		Hard: corev1.ResourceList{"requests.cpu": resource.MustParse("2")},
	}
	if err := k8sClient.Status().Update(ctx, rq); err != nil {
		t.Fatalf("updating status: %v", err)
	}

	r := &PoolReconciler{Client: k8sClient, Recorder: record.NewFakeRecorder(50)}
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: "global-pool"}}); err != nil {
		t.Fatalf("reconcile error: %v", err)
	}

	var updated corev1.ResourceQuota
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "compute", Namespace: teamA.Name}, &updated); err != nil {
		t.Fatalf("getting updated RQ: %v", err)
	}
	newHard := updated.Spec.Hard["requests.cpu"]
	if newHard.AsApproximateFloat64() <= 2.0 {
		t.Fatalf("expected requests.cpu hard to grow above 2, got %v", newHard.String())
	}
}
```

- [ ] **Step 3: Run test to verify it fails (or reveal envtest setup issues)**

Run: `make test`
Expected: the scaffolded `Makefile`'s `test` target sets `KUBEBUILDER_ASSETS` via `setup-envtest` automatically. First run downloads the envtest binaries. Expected result: PASS if Task 7's Reconcile logic is correct; if it fails, the failure message will point at a specific assertion — fix `internal/controller/pool_controller.go` accordingly, not the test.

- [ ] **Step 4: Iterate until passing**

Debug via `go test ./internal/controller/... -run TestReconcile_GrowsFromBuffer -v` (after the first `make test` run has already fetched envtest assets, this direct `go test` invocation works too as long as `KUBEBUILDER_ASSETS` stays set in the shell — otherwise keep using `make test`).

- [ ] **Step 5: Commit**

```bash
git add internal/controller/suite_test.go internal/controller/pool_controller_test.go
git commit -m "test(controller): envtest bootstrap and buffer-funded growth integration test"
```

---

## Task 10: envtest integration tests — reclaim, floor, and error paths

**Files:**
- Modify: `internal/controller/pool_controller_test.go`

**Interfaces:**
- Consumes: `setupBaseFixtures`, `mustCreate`, `mustCreateOrUpdate` (Task 9).

- [ ] **Step 1: Write the failing reclaim + floor test**

```go
func TestReconcile_ReclaimsFromIdleRespectingFloor(t *testing.T) {
	configYAML := `
managedLabelKey: "resource-operator/managed"
poolNamespace: "` + ConfigMapNamespace + `"
poolQuotaName: "cluster-pool"
resources: ["requests.cpu"]
highThreshold: "0.9"
lowThreshold: "0.3"
defaultMinFloorRatio: "0.1"
`
	setupBaseFixtures(t, configYAML)
	ctx := context.Background()

	hungryNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: "hungry-ns", Labels: map[string]string{"resource-operator/managed": "true"},
	}}
	idleNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: "idle-ns", Labels: map[string]string{"resource-operator/managed": "true"},
		Annotations: map[string]string{"resource-operator/min-floor.requests.cpu": "1.9"},
	}}
	mustCreate(t, hungryNS)
	mustCreate(t, idleNS)

	hungryRQ := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "compute", Namespace: hungryNS.Name},
		Spec:       corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{"requests.cpu": resource.MustParse("3")}},
	}
	idleRQ := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "compute", Namespace: idleNS.Name},
		Spec:       corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{"requests.cpu": resource.MustParse("2")}},
	}
	mustCreate(t, hungryRQ)
	mustCreate(t, idleRQ)

	hungryRQ.Status = corev1.ResourceQuotaStatus{
		Used: corev1.ResourceList{"requests.cpu": resource.MustParse("2.85")},
		Hard: corev1.ResourceList{"requests.cpu": resource.MustParse("3")},
	}
	idleRQ.Status = corev1.ResourceQuotaStatus{
		Used: corev1.ResourceList{"requests.cpu": resource.MustParse("0.1")},
		Hard: corev1.ResourceList{"requests.cpu": resource.MustParse("2")},
	}
	if err := k8sClient.Status().Update(ctx, hungryRQ); err != nil {
		t.Fatalf("updating hungry status: %v", err)
	}
	if err := k8sClient.Status().Update(ctx, idleRQ); err != nil {
		t.Fatalf("updating idle status: %v", err)
	}

	// pool total 10 (from suite fixture), but this test's pool is scoped
	// by namespaces having only these two RQs contributing to sumHard, so
	// override the pool RQ to make the buffer tight enough to force reclaim.
	var poolRQ corev1.ResourceQuota
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "cluster-pool", Namespace: ConfigMapNamespace}, &poolRQ); err != nil {
		t.Fatalf("getting pool RQ: %v", err)
	}
	poolRQ.Spec.Hard["requests.cpu"] = resource.MustParse("5")
	if err := k8sClient.Update(ctx, &poolRQ); err != nil {
		t.Fatalf("updating pool RQ: %v", err)
	}

	r := &PoolReconciler{Client: k8sClient, Recorder: record.NewFakeRecorder(50)}
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: "global-pool"}}); err != nil {
		t.Fatalf("reconcile error: %v", err)
	}

	var updatedIdle corev1.ResourceQuota
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "compute", Namespace: idleNS.Name}, &updatedIdle); err != nil {
		t.Fatalf("getting idle RQ: %v", err)
	}
	newHard := updatedIdle.Spec.Hard["requests.cpu"]
	if newHard.AsApproximateFloat64() < 1.899 {
		t.Fatalf("idle should not be reclaimed below its floor 1.9, got %v", newHard.String())
	}
	if newHard.AsApproximateFloat64() >= 2.0 {
		t.Fatalf("idle should have been reclaimed from (< 2), got %v", newHard.String())
	}
}

func TestReconcile_MissingPoolQuotaReturnsError(t *testing.T) {
	configYAML := `
managedLabelKey: "resource-operator/managed"
poolNamespace: "` + ConfigMapNamespace + `"
poolQuotaName: "does-not-exist"
resources: ["requests.cpu"]
highThreshold: "0.9"
lowThreshold: "0.3"
defaultMinFloorRatio: "0.1"
`
	// setupBaseFixtures is not used here: it creates a pool ResourceQuota
	// named "cluster-pool", but this test needs the well-known ConfigMap to
	// point at a pool name that does NOT exist. mustCreateOrUpdate against
	// the same fixed ConfigMapNamespace/ConfigMapName keeps this test
	// independent of whatever other tests in this package ran before it.
	mustCreateOrUpdate(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ConfigMapNamespace}}, func(client.Object) {})
	mustCreateOrUpdate(t,
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: ConfigMapName, Namespace: ConfigMapNamespace},
			Data:       map[string]string{poolconfig.ConfigMapKey: configYAML},
		},
		func(o client.Object) {
			o.(*corev1.ConfigMap).Data = map[string]string{poolconfig.ConfigMapKey: configYAML}
		},
	)

	r := &PoolReconciler{Client: k8sClient, Recorder: record.NewFakeRecorder(50)}
	_, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Name: "global-pool"}})
	if err == nil {
		t.Fatalf("expected an error when the pool ResourceQuota is missing")
	}
}
```

- [ ] **Step 2: Run tests to verify pass/fail as expected**

Run: `go test ./internal/controller/... -v`
Expected: both `TestReconcile_ReclaimsFromIdleRespectingFloor` and `TestReconcile_MissingPoolQuotaReturnsError` PASS, independent of run order (each establishes its own well-known ConfigMap state via `mustCreateOrUpdate` rather than depending on a previous test). If a failure is instead a compile error about an unused `ctx` in `TestReconcile_ReclaimsFromIdleRespectingFloor`, that's expected to already be used by the `Status().Update` and `Get`/`Update` calls in that test — no action needed. If `TestReconcile_ReclaimsFromIdleRespectingFloor` fails on the floor assertion, fix `internal/controller/pool_controller.go` or `internal/quota/plan.go`, not the test.

- [ ] **Step 3: Run with shuffled order to confirm independence**

Run: `go test ./internal/controller/... -shuffle=on -v`
Expected: PASS regardless of order.

- [ ] **Step 4: Commit**

```bash
git add internal/controller/pool_controller_test.go
git commit -m "test(controller): cover reclaim-with-floor and missing-pool-quota error path"
```

---

## Task 11: `main.go` wiring, RBAC, and manifests

**Files:**
- Modify: `main.go`
- Modify: `config/rbac/role.yaml` (or create if the scaffold didn't generate one without an API)
- Create: `config/samples/pool-config.yaml`

**Interfaces:**
- Consumes: `controller.PoolReconciler` (Tasks 7-8).

- [ ] **Step 1: Replace main.go's manager/controller wiring**

```go
// main.go
package main

import (
	"flag"
	"os"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"resource-operator/internal/controller"
)

var scheme = runtime.NewScheme()

func init() {
	_ = clientgoscheme.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)
}

func main() {
	var metricsAddr string
	var enableLeaderElection bool
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "The address the metric endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false, "Enable leader election for controller manager.")
	flag.Parse()

	ctrl.SetLogger(ctrl.Log)

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "resource-operator-leader.resource-operator.io",
	})
	if err != nil {
		ctrl.Log.Error(err, "unable to start manager")
		os.Exit(1)
	}

	r := &controller.PoolReconciler{
		Client:   mgr.GetClient(),
		Recorder: mgr.GetEventRecorderFor("resource-operator"),
	}
	if err := r.SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to create controller", "controller", "Pool")
		os.Exit(1)
	}

	ctrl.Log.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		ctrl.Log.Error(err, "problem running manager")
		os.Exit(1)
	}
}
```

- [ ] **Step 2: Build**

Run: `go build ./...`
Expected: succeeds. Adjust import paths/flags to match whatever controller-runtime version `go.mod` resolved in Task 1 if the API differs slightly (e.g. older versions take `MetricsBindAddress string` directly on `ctrl.Options` instead of `Metrics: metricsserver.Options{...}`) — check `go doc sigs.k8s.io/controller-runtime.Options` and adjust to match.

- [ ] **Step 3: Update RBAC for a CRD-less controller**

Edit `config/rbac/role.yaml` to grant exactly what `internal/controller/pool_controller.go` uses:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: manager-role
rules:
- apiGroups: [""]
  resources: ["resourcequotas"]
  verbs: ["get", "list", "watch", "patch", "update"]
- apiGroups: [""]
  resources: ["namespaces"]
  verbs: ["get", "list", "watch"]
- apiGroups: [""]
  resources: ["configmaps"]
  verbs: ["get", "list", "watch"]
- apiGroups: [""]
  resources: ["events"]
  verbs: ["create", "patch"]
```

- [ ] **Step 4: Add a sample ConfigMap manifest**

```yaml
# config/samples/pool-config.yaml
apiVersion: v1
kind: Namespace
metadata:
  name: resource-operator-system
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: resource-operator-config
  namespace: resource-operator-system
data:
  config.yaml: |
    managedLabelKey: "resource-operator/managed"
    poolNamespace: "resource-operator-system"
    poolQuotaName: "cluster-pool"
    resources:
      - "requests.cpu"
      - "limits.cpu"
      - "requests.memory"
      - "limits.memory"
      - "requests.storage"
    highThreshold: "0.9"
    lowThreshold: "0.3"
    defaultMinFloorRatio: "0.1"
---
apiVersion: v1
kind: ResourceQuota
metadata:
  name: cluster-pool
  namespace: resource-operator-system
spec:
  hard:
    requests.cpu: "100"
    limits.cpu: "100"
    requests.memory: 200Gi
    limits.memory: 200Gi
    requests.storage: 1000Gi
```

- [ ] **Step 5: Commit**

```bash
git add main.go config/rbac/role.yaml config/samples/pool-config.yaml
git commit -m "feat: wire manager/controller in main.go, scope RBAC, add sample manifests"
```

---

## Task 12: Final verification

**Files:** none (verification only).

- [ ] **Step 1: Run the full unit + integration test suite**

Run: `make test`
Expected: all packages PASS (`internal/quota`, `internal/poolconfig`, `internal/metrics`, `internal/controller`).

- [ ] **Step 2: Build the manager binary**

Run: `go build -o bin/manager .`
Expected: succeeds, produces `bin/manager`.

- [ ] **Step 3: Vet and format check**

Run: `go vet ./... && gofmt -l .`
Expected: `go vet` reports nothing; `gofmt -l .` prints no filenames (everything formatted).

- [ ] **Step 4: Confirm kustomize manifests render**

Run: `kubectl kustomize config/default`
Expected: renders without error (RBAC + manager Deployment). This does not require a live cluster.

- [ ] **Step 5: Final commit (if any formatting fixes were needed)**

```bash
git add -A
git commit -m "chore: final formatting/vet fixes"
```

(Skip this step if Steps 1-4 required no changes.)
