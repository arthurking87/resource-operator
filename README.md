# ResourceQuota Pool Operator

A Kubernetes operator (Go, controller-runtime, **no CRDs**) that dynamically
reallocates `ResourceQuota` capacity across a labeled set of namespaces,
drawing from a shared unallocated buffer pool.

Namespaces under pressure grow; idle namespaces are gently reclaimed from — and
no namespace is ever reduced below what it currently uses or below its
configured floor.

## What it does

On every reconcile the operator recomputes the whole allocation picture from
scratch:

1. Loads its configuration from a ConfigMap in its own namespace.
2. Lists namespaces carrying the managed label (default
   `resource-operator/managed: "true"`), and reads the single `ResourceQuota`
   in each. A namespace with zero or more than one `ResourceQuota` is skipped
   for that round with an `UnexpectedQuotaCount` Warning Event.
3. Reads the **pool** `ResourceQuota` — a dedicated object whose `.spec.hard`
   declares the total capacity available for distribution. Pool capacity is
   *not* derived from node or cluster capacity.
4. Computes, per resource dimension:
   `buffer = poolTotal − Σ(hard of every managed namespace)`.
5. Classifies each namespace by `used / hard`:
   - at or above `highThreshold` → growth candidate, targeting
     `used / highThreshold`;
   - at or below `lowThreshold` → reclaim candidate, reclaimable down to
     `max(used, floor)`;
   - otherwise untouched.
6. Funds growth from the buffer first, then proportionally from reclaim
   candidates. If supply still falls short, growers get a partial increase and
   a shortfall Warning Event is emitted — that is not an error.
7. `Patch`es each changed `ResourceQuota`'s `.spec.hard`, emits a `Reallocated`
   Event per change, and updates Prometheus metrics.

The operator runs with `MaxConcurrentReconciles: 1` and leader election
enabled, so exactly one replica makes allocation decisions, serially.

### Notable behaviors

- **Negative buffer** (an admin allocated more than the pool declares): all
  allocation changes for that dimension freeze, with a Warning Event, until the
  ledger is corrected. This is deliberately more conservative than allowing
  reclaim-only movement.
- **No-op adjustments are suppressed**: a computed target that rounds to the
  current hard value produces no Patch, no Event, and no metric increment.
- **The pool namespace is never managed**: even if it carries the managed
  label, it is excluded from the namespace set so the pool `ResourceQuota`
  cannot be counted into its own budget or patched by the operator.

## Configuration

### Global ConfigMap

The operator reads a ConfigMap named **`resource-operator-config`** from **its
own namespace** — resolved at runtime from the Pod's `POD_NAMESPACE` env var or
the in-cluster serviceaccount namespace file, overridable with the
`--config-namespace` flag. Nothing about the namespace is compiled in.

The whole config lives under the `config.yaml` key:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: resource-operator-config
  namespace: resourcequota-pool-operator-system
data:
  config.yaml: |
    managedLabelKey: "resource-operator/managed"   # namespace opt-in label key; value compared against "true"
    poolNamespace: "resourcequota-pool-operator-system"  # namespace holding the pool ResourceQuota
    poolQuotaName: "cluster-pool"                  # name of the pool ResourceQuota
    resources:                                     # dimensions actively managed
      - "requests.cpu"
      - "limits.cpu"
      - "requests.memory"
      - "limits.memory"
      - "requests.storage"
    highThreshold: "0.9"          # usage ratio >= this triggers growth
    lowThreshold: "0.3"           # usage ratio <= this makes a namespace a reclaim candidate
    defaultMinFloorRatio: "0.1"   # fallback floor = this fraction of the namespace's current hard
```

| Key | Type | Constraint |
|---|---|---|
| `managedLabelKey` | string | required |
| `poolNamespace` | string | required |
| `poolQuotaName` | string | required |
| `resources` | list of strings | required, non-empty |
| `highThreshold` | quoted number | in `(0, 1]` |
| `lowThreshold` | quoted number | in `[0, highThreshold)` |
| `defaultMinFloorRatio` | quoted number | in `[0, 1)` |

All numbers are quoted strings — that is intentional, not a typo.

A missing or invalid ConfigMap is treated as fatal for that reconcile: the
operator does no reallocation, logs an error, emits a Warning Event, and relies
on controller-runtime's backoff to retry. It never assumes defaults.

### Opting a namespace in

```bash
kubectl label namespace team-a resource-operator/managed=true
```

The namespace must contain exactly one `ResourceQuota`.

### Per-namespace floor overrides (optional)

Annotate the `Namespace`, one annotation per dimension:

```yaml
metadata:
  annotations:
    resource-operator/min-floor.requests.cpu: "500m"
    resource-operator/min-floor.requests.memory: "512Mi"
```

Absent (or unparseable) annotations fall back to
`defaultMinFloorRatio × current hard`.

## Deploying

Order matters: the operator error-loops until its config exists, which is
harmless but noisy, so apply the config first.

```bash
# 1. Build and push the manager image.
make docker-build docker-push IMG=<registry>/resourcequota-pool-operator:tag

# 2. Install RBAC, the manager Deployment, and the
#    resourcequota-pool-operator-system namespace.
make deploy IMG=<registry>/resourcequota-pool-operator:tag

# 3. Apply the config ConfigMap and the pool ResourceQuota.
kubectl apply -f config/samples/pool-config.yaml

# 4. Confirm the manager found its config.
kubectl -n resourcequota-pool-operator-system logs deploy/resourcequota-pool-operator-controller-manager
```

`make deploy` installs into **`resourcequota-pool-operator-system`** (derived
from `projectName` in `PROJECT` by `config/default/kustomization.yaml`), and
`config/samples/pool-config.yaml` targets that same namespace. If you change
the deploy namespace, change every `namespace:` in the sample and the
`poolNamespace` value to match.

`config/samples/pool-config.yaml` is deliberately **not** part of the default
kustomization: that kustomization applies `namePrefix:
resourcequota-pool-operator-`, which would rename the ConfigMap to
`resourcequota-pool-operator-resource-operator-config` and the pool
`ResourceQuota` to `resourcequota-pool-operator-cluster-pool` — away from the
fixed names the operator looks up. Apply it directly with `kubectl apply -f`.

To uninstall: `make undeploy`, then
`kubectl delete -f config/samples/pool-config.yaml`.

### Running out of cluster

There is no serviceaccount namespace file outside a Pod, so the namespace must
be given explicitly — the operator refuses to guess:

```bash
make run ARGS="--config-namespace=resourcequota-pool-operator-system"
# or: POD_NAMESPACE=... go run ./cmd/main.go
```

## RBAC

Cluster-scoped (`ClusterRole` `manager-role`), because the operator genuinely
needs these everywhere:

| Resource | Verbs |
|---|---|
| `resourcequotas` | get, list, watch, patch, update |
| `namespaces` | get, list, watch |
| `events` | create, patch |

Namespace-scoped (`Role` `configmap-reader-role`, bound only in the operator's
own namespace):

| Resource | Verbs |
|---|---|
| `configmaps` | get, list, watch |

The manager's ConfigMap informer cache is scoped to the same single namespace,
so it never lists or watches ConfigMaps cluster-wide.

## Observability

`/metrics` serves the controller-runtime defaults plus:

| Metric | Type | Labels |
|---|---|---|
| `resource_operator_buffer_remaining` | gauge | `resource` |
| `resource_operator_namespace_usage_ratio` | gauge | `namespace`, `resource` |
| `resource_operator_reallocations_total` | counter | `namespace`, `resource`, `direction` (`increase`/`decrease`) |
| `resource_operator_reconcile_errors_total` | counter | — |

Both gauges are reset at the start of each reconcile's metric-population phase
(after the config and pool fetches succeed) so series for namespaces that
stopped being managed do not leak.

## Development

```bash
make test      # unit + envtest integration tests
make lint      # golangci-lint
make build     # compile the manager binary
```

Design documents live under `docs/superpowers/`.
