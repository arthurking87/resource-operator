// internal/controller/namespace_test.go
package controller

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeNamespaceFile(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "namespace")
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatalf("writing fake namespace file: %v", err)
	}
	return path
}

func TestResolveConfigNamespace_PrefersOverride(t *testing.T) {
	saFile := writeNamespaceFile(t, "from-serviceaccount")

	got, err := resolveConfigNamespace("  from-flag  ", "from-env", saFile)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "from-flag" {
		t.Fatalf("got %q, want %q", got, "from-flag")
	}
}

func TestResolveConfigNamespace_FallsBackToEnv(t *testing.T) {
	saFile := writeNamespaceFile(t, "from-serviceaccount")

	got, err := resolveConfigNamespace("", "from-env", saFile)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "from-env" {
		t.Fatalf("got %q, want %q", got, "from-env")
	}
}

func TestResolveConfigNamespace_FallsBackToServiceAccountFile(t *testing.T) {
	// The kubelet writes the namespace with no trailing newline, but tolerate
	// one either way rather than propagating whitespace into a Get key.
	saFile := writeNamespaceFile(t, "resourcequota-pool-operator-system\n")

	got, err := resolveConfigNamespace("", "", saFile)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "resourcequota-pool-operator-system" {
		t.Fatalf("got %q, want %q", got, "resourcequota-pool-operator-system")
	}
}

func TestResolveConfigNamespace_ErrorsWhenUnresolvable(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist")

	_, err := resolveConfigNamespace("", "", missing)
	if err == nil {
		t.Fatalf("expected an error when no override, no env var, and no serviceaccount file")
	}
	// The error must tell an out-of-cluster operator how to proceed; a silent
	// hardcoded default here is the bug this function exists to prevent.
	if !strings.Contains(err.Error(), "--config-namespace") {
		t.Fatalf("error should name the --config-namespace escape hatch, got: %v", err)
	}
}

func TestResolveConfigNamespace_ErrorsOnEmptyServiceAccountFile(t *testing.T) {
	saFile := writeNamespaceFile(t, "  \n")

	if _, err := resolveConfigNamespace("", "", saFile); err == nil {
		t.Fatalf("expected an error when the serviceaccount namespace file is blank")
	}
}
