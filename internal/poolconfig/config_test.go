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
