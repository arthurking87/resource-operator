# ResourceQuota Pool Operator — Kind Cluster Test Report

**Date:** 2026-08-27
**Branch:** `feature/resourcequota-pool-operator`
**Commit:** `5653348` (chore(main): document and suppress SA1019 on GetEventRecorderFor)
**Image:** `controller:kindtest` (built locally, 76.9MB)
**Cluster:** kind (`kindest/node:v1.35.0`, context `kind-kind`)

## Summary

Manually deployed the operator to a local kind cluster and verified end-to-end
that it detects high ResourceQuota usage in a managed namespace and grows that
namespace's quota by drawing from the cluster-wide pool buffer. No crashes or
unexpected errors were observed.

There is no automated e2e/kind test suite in this repo by design — the design
spec scopes MVP testing to envtest integration coverage only (see commit
`39f1935`, "chore: remove the e2e suite, Kind CI job, and e2e make targets").
This was a manual, one-off validation, not a repeatable test job.

## Environment notes / workarounds

- **No local Go toolchain** on the test machine. `make docker-build` still
  worked because the Dockerfile builds inside a `golang` build stage.
- **`make deploy` could not be used as-is** because its `manifests` /
  `kustomize` prerequisites shell out to `go install`. Worked around by:
  - Downloading a static `kustomize` binary via the upstream install script
    (no Go required) into `bin/kustomize`.
  - Skipping `controller-gen` entirely — this project defines no CRDs, and
    the RBAC/manifest YAML under `config/` is already checked into git, so
    regeneration wasn't needed for a deploy smoke test.
  - Ran `kustomize edit set image` + `kustomize build config/default | kubectl apply -f -` directly instead of `make deploy`.

## Steps performed

1. **Build & load image**
   - `make docker-build IMG=controller:kindtest` — succeeded.
   - `kind load docker-image controller:kindtest` — loaded into `kind-control-plane`.

2. **Deploy manager**
   - Applied `config/default` via kustomize (namespace, ServiceAccount, RBAC,
     metrics Service, Deployment).
   - Pod `resourcequota-pool-operator-controller-manager-*` reached
     `1/1 Running`; leader election succeeded.

3. **Bootstrap operator config**
   - Applied `config/samples/pool-config.yaml`:
     - ConfigMap `resource-operator-config` (namespace `resourcequota-pool-operator-system`)
     - Pool ResourceQuota `cluster-pool` (hard: 100 CPU / 200Gi mem / 1000Gi storage)
   - Confirmed the initial `ConfigMapMissing` / `PoolQuotaMissing` warning
     events cleared once both objects existed, and the reconciler proceeded
     without error on subsequent runs.

4. **Managed namespace + quota**
   - Created namespace `demo-team` labeled `resource-operator/managed=true`.
   - Created `ResourceQuota demo-team-quota` (hard: 1 CPU / 2Gi mem / 5Gi storage requests+limits).
   - Observed one expected transient warning event, `UnexpectedQuotaCount`,
     from a benign race (namespace watch fired before the ResourceQuota in
     the same `kubectl apply` had been created) — self-resolved on the next
     reconcile once the quota existed.

5. **Trigger high-usage growth**
   - Created pod `heavy-workload` (image `registry.k8s.io/pause:3.10`,
     already cached on the kind node) with requests = limits = `950m` CPU /
     `1900Mi` memory — 95% of `demo-team-quota`'s original hard limits.
   - Pod admission updated the ResourceQuota's `status.used`, which the
     operator watches directly (no polling needed).

## Result

The operator grew `demo-team-quota` on the very next reconcile after the pod
was admitted:

| Resource         | Before  | After         | Granted     |
|------------------|---------|---------------|-------------|
| `requests.cpu`   | 1       | 1056m         | +56m        |
| `limits.cpu`     | 1       | 1056m         | +56m        |
| `requests.memory`| 2Gi     | ~2.06Gi (2213660444444m) | +66176796.444 (bytes) |
| `limits.memory`  | 2Gi     | ~2.06Gi (2213660444444m) | +66176796.444 (bytes) |

Four `Reallocated` events were emitted on `resourcequota/demo-team-quota`,
one per resource dimension, each stating the reason and that growth was
"100% of requested growth" (fully buffer-funded — the pool quota
`cluster-pool` had ample headroom: 100 CPU hard vs. ~0.5 CPU used).

```
requests.cpu usage crossed high threshold, granted 0.056 more (100% of requested growth)
limits.cpu usage crossed high threshold, granted 0.056 more (100% of requested growth)
requests.memory usage crossed high threshold, granted 66176796.444 more (100% of requested growth)
limits.memory usage crossed high threshold, granted 66176796.444 more (100% of requested growth)
```

`cluster-pool`'s own hard limits were unchanged (100 CPU / 200Gi / 1000Gi) —
growth came out of the buffer headroom, not by shrinking the pool itself,
as expected since no other namespace needed reclaiming from.

## Additional test cases

### 6. Pod requesting more than the current hard limit is rejected outright

Growth is threshold-triggered off existing usage, not demand-triggered — a
pod asking for more than the namespace currently has available should be
blocked by Kubernetes' own ResourceQuota admission control before the
operator ever sees it. Verified by requesting a pod needing 2 CPU against a
namespace whose hard limit was already grown to 1056m:

```bash
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: Pod
metadata:
  name: too-big-workload
  namespace: demo-team
spec:
  containers:
  - name: pause
    image: registry.k8s.io/pause:3.10
    resources:
      requests: {cpu: "2", memory: "1Mi"}
      limits:   {cpu: "2", memory: "1Mi"}
EOF
```

Result — rejected synchronously by the API server, pod never created:

```
Error from server (Forbidden): pods "too-big-workload" is forbidden:
exceeded quota: demo-team-quota,
requested: limits.cpu=2, requests.cpu=2,
used: limits.cpu=950m, requests.cpu=950m,
limited: limits.cpu=1056m, requests.cpu=1056m
```

Confirmed with `kubectl get pod too-big-workload -n demo-team` → `NotFound`.
No operator log activity, no events — since nothing was actually admitted,
`ResourceQuota.status.used` never changed, so there was no state change for
the watch to react to. This confirms growth only ever happens *proactively*,
in small steps keyed off past usage crossing `highThreshold`, never
reactively to satisfy a single oversized request.

### 7. A newly created namespace is NOT managed by default

Checked whether the operator picks up every new namespace automatically, or
only ones explicitly opted in. Per `internal/poolconfig/config.go` +
`internal/controller/pool_controller.go:79`, the operator lists namespaces
with `client.MatchingLabels{cfg.ManagedLabelKey: "true"}` — an exact-match
label selector (`resource-operator/managed=true` in this deployment's
config), not "any namespace".

Verified by creating `unmanaged-team` **without** the label, giving it a
1 CPU / 2Gi quota, and admitting a pod at 950m / 1900Mi (95% usage, same as
the `demo-team` case that triggered growth):

```bash
kubectl create namespace unmanaged-team
# ResourceQuota unmanaged-quota: hard 1 CPU / 2Gi, same as demo-team-quota
# Pod heavy-in-unmanaged: requests=limits= 950m CPU / 1900Mi memory
```

Result after 5s: **no `Reallocated` events, hard limit unchanged** at
`1` CPU / `2Gi` despite 95% usage — confirming the operator completely
ignores namespaces lacking the managed label, even under identical
high-usage conditions that triggered growth in a labeled namespace.

Then labeled the same namespace and re-checked without touching anything
else:

```bash
kubectl label namespace unmanaged-team resource-operator/managed=true
```

Result 5s later: **immediately picked up** — 4 `Reallocated` events fired
(same as the `demo-team` case) and hard grew from `1`/`2Gi` to `1056m`/
`~2.06Gi`. Labeling (and, by the same mechanism, unlabeling) takes effect
on the very next reconcile — no operator restart needed, since Namespace is
one of the three watched resource kinds (`pool_controller.go:257`).

**Answer:** a brand-new namespace is *not* automatically managed. It must
explicitly carry the `resource-operator/managed=true` label; the label is
checked live on every reconcile, so adding or removing it toggles
management in real time.

### 8. A second ResourceQuota in a managed namespace halts management entirely

Kubernetes does not limit a namespace to one ResourceQuota (e.g. a
scope-selector quota for a specific priority class, or a team adding their
own `count/pods` quota, can coexist with the pool-managed one), so the
"expected exactly 1" guard in `pool_controller.go:127-134` is reachable in
practice, not defensive-only. Verified by adding a second, unrelated quota
to the already-managed `demo-team`:

```bash
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: ResourceQuota
metadata:
  name: demo-team-quota-2
  namespace: demo-team
spec:
  hard:
    count/pods: "10"
EOF
```

Result: the very next reconcile emitted `UnexpectedQuotaCount` and skipped
the *entire* namespace — including `demo-team-quota`, the one already under
active management — even though nothing about `demo-team-quota` itself
changed:

```
managed namespace demo-team: expected exactly 1 ResourceQuota, found 2 — skipping it this round
```

Operational note: since the event's `involvedObject` is the cluster-scoped
`Namespace`, the Event object itself lands in the `default` namespace, not
in `demo-team` — `kubectl get events -n demo-team` shows nothing; the
warning only turns up via `kubectl get events -n default --field-selector reason=UnexpectedQuotaCount`
(or `kubectl get events -A | grep UnexpectedQuotaCount`).

**Implication:** adding any second ResourceQuota to a pool-managed namespace
silently freezes that namespace's growth/reclaim — it neither errors loudly
in a namespace-local place nor blocks the offending quota from being
created. A namespace that outgrows its allocation right after someone adds
an unrelated second quota would see no further reallocation and no obvious
in-namespace signal why.

### 9. Flat `deploy.yaml` (no kustomize) deploys and behaves identically

Added `deploy.yaml` at the repo root: a single flattened manifest —
Namespace, ServiceAccount, 2 Roles, 3 ClusterRoles, 2 RoleBindings, 2
ClusterRoleBindings, 1 Service, 1 Deployment (13 objects) — generated from
`bin/kustomize build config/default`, with kustomize-only artifacts (the
`app.kubernetes.io/managed-by: kustomize` label) dropped and every object
commented in place so the deployment shape can be read top-to-bottom
without following kustomize's layers/patches. `config/` stays the source of
truth; `deploy.yaml` is regenerated from it, not hand-maintained in
parallel.

Validated as a genuine from-scratch replacement, not just an overlay on
top of the existing kustomize-managed objects:

```bash
# 1. Tear down everything the kustomize path had created
bin/kustomize build config/default | kubectl delete -f -

# 2. Deploy purely from deploy.yaml (image placeholder swapped to the
#    locally-built test tag first)
sed 's/image: controller:latest/image: controller:kindtest/' deploy.yaml \
  | kubectl apply -f -
```

Result: all 13 objects created, pod reached `1/1 Running`, zero `Forbidden`
errors in the logs. Re-applied `config/samples/pool-config.yaml` and the
reconciler picked up exactly where the kustomize-deployed instance had left
off — pre-existing state from earlier test cases was untouched and behaved
identically post-redeploy:

- `unmanaged-team`'s quota still showed its earlier buffer-funded growth
  (`1056m` / `~2.06Gi`), confirming redeploying the manager doesn't touch
  ResourceQuota/ConfigMap state (that lives independently in the cluster).
- `demo-team` was still correctly skipped with `UnexpectedQuotaCount`
  (still has the second quota from test #8).

**Conclusion:** `deploy.yaml` is a drop-in, verified equivalent to
`kustomize build config/default | kubectl apply -f -` — `kubectl apply -f deploy.yaml` / `kubectl delete -f deploy.yaml` work standalone with no kustomize
binary required.

## Observations

- Successful reconciles are silent by design (only `V(1)`/debug-level logs
  and error paths log anything) — absence of log lines after config bootstrap
  is expected behavior, not a sign the controller is idle. This was
  confirmed by forcing watch events (annotating objects) and by the
  eventual pod-triggered reallocation.
- RBAC (`config/rbac/role.yaml`) was sufficient as checked into git —
  no `Forbidden` errors observed for ConfigMap, Namespace, or ResourceQuota
  access.

## Conclusion

Core reconcile loop, config bootstrap, buffer-funded growth logic, native
quota-admission enforcement, label-gated namespace management, the
single-ResourceQuota invariant, and the flat `deploy.yaml` manifest all
behave as documented/expected when exercised against a real cluster. One
notable gap worth a follow-up issue: the "second quota freezes management"
case (#8) has no in-namespace-visible signal. No functional or RBAC issues
found. Test resources (`demo-team` — now with two ResourceQuotas — and
`unmanaged-team` namespaces and their pods, plus the operator deployment,
now running via `deploy.yaml`) were left running in the kind cluster
pending cleanup.
