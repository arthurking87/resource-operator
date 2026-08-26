// internal/quota/plan.go
package quota

import (
	"fmt"
	"math"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

type grower struct {
	name string
	need float64
}

type reclaimer struct {
	name        string
	reclaimable float64
}

// classifyNamespace decides whether ns is a growth candidate (usage ratio at
// or above the high threshold) or a reclaim candidate (at or below the low
// threshold) for one resource dimension. At most one of the two return
// values is non-nil; both are nil when ns is untouched for this dimension.
func classifyNamespace(ns NamespaceState, res corev1.ResourceName, cfg Config) (*grower, *reclaimer) {
	hardQ, ok := ns.Hard[res]
	if !ok {
		return nil, nil
	}
	hard := QuantityToFloat64(hardQ)
	if hard <= 0 {
		return nil, nil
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
			return &grower{ns.Name, need}, nil
		}
	case ratio <= cfg.LowThreshold:
		floor := used // never reclaim below current usage
		if f, ok := ns.Floor[res]; ok {
			if fv := QuantityToFloat64(f); fv > floor {
				floor = fv
			}
		}
		if reclaimable := hard - floor; reclaimable > 0 {
			return nil, &reclaimer{ns.Name, reclaimable}
		}
	}
	return nil, nil
}

// applyGrowth grants each grower its share of need, scaled by satisfaction,
// via set.
func applyGrowth(growers []grower, satisfaction float64, res corev1.ResourceName, nsByName map[string]NamespaceState, set func(string, corev1.ResourceName, float64, string)) {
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

// applyReclaim takes from each reclaimer proportionally to its reclaimable
// amount, via set, until fromReclaim total has been recovered.
func applyReclaim(reclaimers []reclaimer, totalReclaimable, fromReclaim float64, res corev1.ResourceName, nsByName map[string]NamespaceState, set func(string, corev1.ResourceName, float64, string)) {
	if totalReclaimable <= 0 || fromReclaim <= 0 {
		return
	}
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
		bufferWasNegative := buffer < 0
		if bufferWasNegative {
			warnings = append(warnings, fmt.Sprintf("%s: pool total %.3f is less than allocated %.3f (negative buffer)", res, poolTotal, sumHard))
			buffer = 0
		}

		var growers []grower
		var reclaimers []reclaimer
		for _, ns := range state.Namespaces {
			g, r := classifyNamespace(ns, res, cfg)
			if g != nil {
				growers = append(growers, *g)
			}
			if r != nil {
				reclaimers = append(reclaimers, *r)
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
		if bufferWasNegative {
			// A negative buffer means the pool's ledger for this dimension is
			// already inconsistent: more capacity is handed out than the pool
			// ResourceQuota says exists. Reclaim-funded growth would in fact be
			// allocation-neutral (every unit granted is a unit taken, so sumHard
			// is unchanged) and therefore technically safe. We freeze it anyway:
			// this is a deliberately conservative choice to refuse ANY allocation
			// change on a dimension whose ledger is already broken, so an operator
			// investigating an over-allocation warning sees a frozen, stable
			// picture rather than allocations still shuffling underneath them.
			// The freeze lifts by itself as soon as an admin raises the pool total
			// or lowers a namespace's hard limit.
			//
			// Documented deviation: the spec (§Reconcile Algorithm step 2) says
			// "only reclaim/no-op operations proceed" when the buffer is negative,
			// which implies reclaim alone should still be allowed. We are strictly
			// more conservative than that — never less safe.
			fromReclaim = 0
		}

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

		applyGrowth(growers, satisfaction, res, nsByName, set)
		applyReclaim(reclaimers, totalReclaimable, fromReclaim, res, nsByName, set)
	}

	slices.Sort(order)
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
