// internal/quota/plan.go
package quota

import (
	"fmt"
	"math"
	"sort"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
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
