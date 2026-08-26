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
