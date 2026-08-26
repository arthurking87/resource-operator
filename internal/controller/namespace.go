// internal/controller/namespace.go
package controller

import (
	"fmt"
	"os"
	"strings"
)

// ServiceAccountNamespaceFile is the standard in-cluster path at which the
// kubelet projects the Pod's own namespace into every container.
const ServiceAccountNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// PodNamespaceEnvVar is the conventional downward-API environment variable
// carrying a Pod's own namespace.
const PodNamespaceEnvVar = "POD_NAMESPACE"

// ResolveConfigNamespace determines which namespace the operator reads its
// own configuration ConfigMap from, and which namespace its ConfigMap
// informer cache is scoped to.
//
// This is deliberately NOT a compile-time constant: the deployed namespace is
// chosen by kustomize (config/default/kustomization.yaml derives it from
// PROJECT's projectName), so any constant baked into this package is a
// standing bet that two files agree. When that bet loses, the manager cannot
// find its config and error-loops forever.
//
// Resolution order, most explicit first:
//  1. the --config-namespace flag, when set;
//  2. the POD_NAMESPACE environment variable, when set (downward API);
//  3. the in-cluster serviceaccount namespace file — the operator's true own
//     namespace, correct by construction however it was deployed.
//
// If none resolve, this returns an error rather than falling back to a
// guessed namespace. An operator running out of cluster (`make run`) must say
// which namespace holds its config; silently defaulting to "default" would
// reintroduce exactly the hardcoded-namespace failure this replaces, only
// harder to diagnose.
func ResolveConfigNamespace(override string) (string, error) {
	return resolveConfigNamespace(override, os.Getenv(PodNamespaceEnvVar), ServiceAccountNamespaceFile)
}

func resolveConfigNamespace(override, envValue, saFile string) (string, error) {
	if ns := strings.TrimSpace(override); ns != "" {
		return ns, nil
	}
	if ns := strings.TrimSpace(envValue); ns != "" {
		return ns, nil
	}

	data, err := os.ReadFile(saFile)
	if err != nil {
		return "", fmt.Errorf("determining the operator's own namespace: reading %s: %w "+
			"(running out of cluster? pass --config-namespace or set %s)", saFile, err, PodNamespaceEnvVar)
	}
	ns := strings.TrimSpace(string(data))
	if ns == "" {
		return "", fmt.Errorf("determining the operator's own namespace: %s is empty "+
			"(pass --config-namespace or set %s)", saFile, PodNamespaceEnvVar)
	}
	return ns, nil
}
