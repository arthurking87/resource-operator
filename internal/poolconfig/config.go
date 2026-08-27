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
