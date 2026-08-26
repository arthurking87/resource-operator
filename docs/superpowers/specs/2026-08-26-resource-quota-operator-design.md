# ResourceQuota Dynamic Reallocation Operator — Design

## Purpose

A Kubernetes operator (Go, controller-runtime) that dynamically reallocates
`ResourceQuota` (core/v1) capacity across a designated set of namespaces,
drawing from a shared, unallocated buffer pool, so that namespaces under
pressure can temporarily grow while idle namespaces are gently reclaimed
from — without any namespace ever being reduced below what it currently
uses (or below its configured floor).

No new CRDs are introduced. All configuration lives in a single ConfigMap;
per-namespace overrides live in Namespace/annotations.

## Scope

- Resource dimensions managed: `requests.cpu`, `limits.cpu`,
  `requests.memory`, `limits.memory`, `requests.storage` (configurable
  subset via ConfigMap).
- Namespaces are opted in via a configurable label
  (default key `resource-operator/managed`, value `"true"`).
- Each managed namespace is expected to contain **exactly one**
  `ResourceQuota` object — that object is the one the operator reads and
  patches. If a managed namespace has zero or more than one ResourceQuota,
  it is skipped for that reconcile with a Warning Event.
- The total poolable capacity is **not** derived from cluster/node
  capacity. It comes from a dedicated `ResourceQuota` object living in a
  designated "pool" namespace; its `.spec.hard` represents the total
  capacity available to be distributed across all managed namespaces.

## Non-goals (MVP)

- No CRDs.
- No anti-thrashing (cooldown / hysteresis bands) — noted as a future
  extension point, not implemented now.
- No e2e tests against a real cluster — `envtest` integration coverage
  only.
- No Helm chart — plain kustomize/YAML manifests (kubebuilder default).

## Configuration

### Global ConfigMap

Lives in the operator's own namespace (e.g. `resource-operator-system`),
named `resource-operator-config`.

```yaml
managedLabelKey: "resource-operator/managed"   # namespace opt-in label key; value compared against "true"
poolNamespace: "resource-operator-system"       # namespace holding the total-capacity ResourceQuota
poolQuotaName: "cluster-pool"                   # name of that ResourceQuota
resources:                                      # dimensions actively managed
  - "requests.cpu"
  - "limits.cpu"
  - "requests.memory"
  - "limits.memory"
  - "requests.storage"
highThreshold: "0.9"          # usage ratio >= this triggers growth
lowThreshold: "0.3"           # usage ratio <= this makes a namespace a reclaim candidate
defaultMinFloorRatio: "0.1"   # fallback floor = this fraction of the namespace's current baseline hard, when no per-namespace override is set
```

Invalid or missing ConfigMap → operator treats config as unusable, does no
reallocation this reconcile, logs an error, emits a Warning Event, and
relies on controller-runtime's default requeue/backoff to retry.

### Per-namespace override (optional)

Annotations on the `Namespace` object, one per resource dimension:

```yaml
resource-operator/min-floor.requests.cpu: "500m"
resource-operator/min-floor.requests.memory: "512Mi"
```

When absent, the floor for that dimension defaults to
`defaultMinFloorRatio * baseline hard` (baseline = the namespace's
ResourceQuota `.spec.hard` value at the time it most recently stabilized;
operationally this is just "current hard" going into the reconcile, since
there's no separately tracked baseline snapshot).

## Architecture

- Scaffolded with `kubebuilder`, but with **no custom API/CRD** — a
  controller-only project.
- Single Reconciler, watching three resource kinds, all mapped to one
  fixed reconcile key (e.g. `{Name: "global-pool"}`) via
  `handler.EnqueueRequestsFromMapFunc`:
  - `corev1.ResourceQuota` (all namespaces) — primary data source
    (`.status.used`, `.status.hard`) and patch target.
  - `corev1.Namespace` — determines the managed set via label.
  - `corev1.ConfigMap` — the global config object specifically.
- `MaxConcurrentReconciles: 1` — every trigger recomputes full pool state
  from scratch and serializes decisions; this avoids races between
  concurrent reconciles competing for the same buffer.
- Leader election enabled (controller-runtime built-in) for HA: only one
  active replica makes allocation decisions at a time.

### Package layout

- `internal/poolconfig` — loads/validates the ConfigMap into a typed
  config struct.
- `internal/quota` — pure decision logic: given current state (namespace
  usage/hard, pool total, config) as plain Go structs, returns a plan of
  namespace → new hard values. No Kubernetes client calls; unit-testable
  in isolation.
- `internal/controller` — the Reconciler: gathers cluster state via the
  client, calls `internal/quota` for the plan, applies patches, emits
  Events, updates metrics.

## Reconcile Algorithm

1. **Gather state**
   - Load and validate ConfigMap config.
   - List namespaces with `managedLabelKey=true`.
   - For each, fetch its single ResourceQuota → `used[ns][res]`,
     `hard[ns][res]`. Skip (Warning Event) namespaces with 0 or >1 RQ.
   - Fetch the pool ResourceQuota → `poolTotal[res]`.

2. **Compute buffer** (per resource dimension)
   ```
   buffer[res] = poolTotal[res] - Σ(hard[ns][res] for ns in managed)
   ```
   If `buffer[res] < 0` (admin over-allocated manually): log + Warning
   Event, do not grow anyone this round for that dimension; only
   reclaim/no-op operations proceed.

3. **Classify namespaces** (per resource dimension)
   - `ratio = used[ns][res] / hard[ns][res]`
   - `ratio >= highThreshold` → growth candidate.
   - `ratio <= lowThreshold` → reclaim candidate; reclaimable amount =
     `hard[ns][res] - max(used[ns][res], floor[ns][res])` (never reclaims
     below current usage or the configured floor).
   - Otherwise: untouched.

4. **Allocate**
   - Each growth candidate draws from `buffer[res]` first.
   - If buffer is insufficient, remaining need is covered by taking from
     reclaim candidates **proportionally** to their individual
     reclaimable amount.
   - If total available (buffer + reclaimable) still can't fully satisfy
     demand, growth candidates receive a partial increase (whatever is
     available); this is not an error — log + Event noting the shortfall.

5. **Apply**
   - `Patch` (not `Update`) each ResourceQuota whose computed hard value
     changed, to avoid clobbering unrelated fields another actor may have
     set.
   - Emit an Event per changed namespace/dimension explaining the reason
     (e.g. `requests.cpu usage 92% > 90%, borrowed 500m from buffer`).
   - Update Prometheus metrics (see Observability).

## Error Handling

| Condition | Behavior |
|---|---|
| Pool ResourceQuota missing | No changes this round; Error log + Warning Event; reconcile returns error → default backoff retry |
| ConfigMap missing/invalid | Same as above — fail safe, no assumed defaults |
| Namespace's managed dimension absent from its ResourceQuota | Skip that dimension for that namespace only |
| Patch conflict/failure on one namespace | Does not block others; error collected, Event emitted for that namespace; reconcile returns an aggregated error to trigger retry. Already-applied patches are not rolled back — the next reconcile recomputes correct state and converges |
| `buffer[res] < 0` | No growth for that dimension this round; Warning Event; resolves naturally once usage drops or admin corrects allocations |

## RBAC

- `resourcequotas`: get, list, watch, patch, update
- `namespaces`: get, list, watch
- `configmaps`: get, list, watch (scoped to the operator's own namespace)
- `events`: create, patch

## Observability

- Structured logging via the controller-runtime default (zap).
- `/metrics` endpoint (controller-runtime default, Prometheus format) plus
  custom metrics:
  - `resource_operator_buffer_remaining{resource}` — current buffer per
    resource dimension.
  - `resource_operator_namespace_usage_ratio{namespace,resource}` —
    current usage ratio per managed namespace/dimension.
  - `resource_operator_reallocations_total{namespace,resource,direction}`
    — counter, `direction` ∈ {increase, decrease}.
  - `resource_operator_reconcile_errors_total` — counter.

## Deployment

Plain kustomize/YAML manifests under `config/` (kubebuilder default),
deployable via `make deploy`. No Helm chart for MVP.

## Testing Strategy

- `internal/quota` (pure logic): table-driven unit tests, no K8s
  dependency. Cases: normal buffer-funded growth; buffer insufficient →
  proportional reclaim; floor respected; partial satisfaction when supply
  is insufficient; negative buffer → no growth; no managed namespaces
  (no-op).
- `internal/controller`: `envtest`-based integration tests exercising real
  reconciles against a lightweight API server, asserting on patched
  ResourceQuota values and emitted Events.
- No e2e/kind-cluster tests for MVP.

## Future Extensions (explicitly out of scope now)

- Anti-thrashing: per-namespace cooldown window after an adjustment, and/or
  a hysteresis band (separate thresholds for triggering growth vs.
  triggering reclaim) to avoid oscillation near a single threshold.
- Helm chart packaging.
- e2e test suite against a real/kind cluster.
