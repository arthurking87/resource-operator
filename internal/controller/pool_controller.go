// internal/controller/pool_controller.go
package controller

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"resource-operator/internal/metrics"
	"resource-operator/internal/poolconfig"
	"resource-operator/internal/quota"
)

const (
	ConfigMapName       = "resource-operator-config"
	globalReconcileName = "global-pool"
)

type PoolReconciler struct {
	client.Client
	Recorder record.EventRecorder

	// ConfigNamespace is the namespace holding the operator's own
	// configuration ConfigMap (named ConfigMapName). It is resolved at
	// startup from the manager's OWN namespace — see ResolveConfigNamespace
	// — rather than hardcoded here, because the deployed namespace is chosen
	// by kustomize and this package has no way to know it at compile time.
	ConfigNamespace string
}

func (r *PoolReconciler) Reconcile(ctx context.Context, _ reconcile.Request) (reconcile.Result, error) {
	log := ctrl.LoggerFrom(ctx)

	if r.ConfigNamespace == "" {
		metrics.ReconcileErrorsTotal.Inc()
		err := errors.New("PoolReconciler.ConfigNamespace is unset")
		log.Error(err, "cannot locate the operator's own config")
		return reconcile.Result{}, err
	}

	// configRef stands in for the ConfigMap when emitting Events about it.
	// When the object is missing there is nothing to attach an Event to, so
	// the reference is built from the coordinates the operator looked up —
	// the Event still lands under the right name/namespace for `kubectl
	// describe configmap` and `kubectl get events` to surface.
	configRef := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: r.ConfigNamespace, Name: ConfigMapName},
	}

	var cm corev1.ConfigMap
	if err := r.Get(ctx, types.NamespacedName{Namespace: r.ConfigNamespace, Name: ConfigMapName}, &cm); err != nil {
		metrics.ReconcileErrorsTotal.Inc()
		log.Error(err, "loading config")
		r.Recorder.Eventf(configRef, corev1.EventTypeWarning, "ConfigMapMissing",
			"cannot load configuration ConfigMap %s/%s: %v", r.ConfigNamespace, ConfigMapName, err)
		return reconcile.Result{}, fmt.Errorf("loading configmap: %w", err)
	}
	cfg, err := poolconfig.Load(&cm)
	if err != nil {
		metrics.ReconcileErrorsTotal.Inc()
		log.Error(err, "invalid config")
		r.Recorder.Eventf(&cm, corev1.EventTypeWarning, "ConfigMapInvalid",
			"configuration ConfigMap %s/%s is invalid, no reallocation this round: %v",
			r.ConfigNamespace, ConfigMapName, err)
		return reconcile.Result{}, fmt.Errorf("invalid config: %w", err)
	}

	var nsList corev1.NamespaceList
	if err := r.List(ctx, &nsList, client.MatchingLabels{cfg.ManagedLabelKey: "true"}); err != nil {
		metrics.ReconcileErrorsTotal.Inc()
		return reconcile.Result{}, fmt.Errorf("listing managed namespaces: %w", err)
	}

	var poolRQ corev1.ResourceQuota
	if err := r.Get(ctx, types.NamespacedName{Namespace: cfg.PoolNamespace, Name: cfg.PoolQuotaName}, &poolRQ); err != nil {
		metrics.ReconcileErrorsTotal.Inc()
		r.Recorder.Eventf(&cm, corev1.EventTypeWarning, "PoolQuotaMissing", "pool ResourceQuota %s/%s not found: %v", cfg.PoolNamespace, cfg.PoolQuotaName, err)
		return reconcile.Result{}, fmt.Errorf("loading pool resourcequota: %w", err)
	}

	// Both gauges are fully repopulated below, so reset them here to drop
	// series for namespaces and dimensions that are no longer managed —
	// otherwise their last-known values persist for the operator's lifetime
	// and cardinality grows without bound in a cluster with namespace churn.
	// This deliberately happens AFTER the config and pool-RQ fetches have
	// succeeded: a transient config-load error must not blank the dashboards.
	metrics.NamespaceUsageRatio.Reset()
	metrics.BufferRemaining.Reset()

	state := quota.State{PoolTotal: poolRQ.Spec.Hard}
	rqByNamespace := map[string]*corev1.ResourceQuota{}
	var errs []error

	for i := range nsList.Items {
		ns := nsList.Items[i]

		// Never manage the pool namespace, even if someone labels it. Its
		// ResourceQuota is the ledger this whole algorithm is measured
		// against: counting it into sumHard would guarantee a permanently
		// negative buffer, and patching it would corrupt the operator's own
		// source of truth.
		if ns.Name == cfg.PoolNamespace {
			log.V(1).Info("skipping the pool namespace: it cannot be a managed namespace",
				"namespace", ns.Name)
			continue
		}

		var rqList corev1.ResourceQuotaList
		if err := r.List(ctx, &rqList, client.InNamespace(ns.Name)); err != nil {
			metrics.ReconcileErrorsTotal.Inc()
			log.Error(err, "listing resourcequotas", "namespace", ns.Name)
			r.Recorder.Eventf(&ns, corev1.EventTypeWarning, "ResourceQuotaListFailed", "failed to list ResourceQuotas in managed namespace: %v", err)
			errs = append(errs, fmt.Errorf("listing resourcequotas in namespace %s: %w", ns.Name, err))
			continue
		}
		if len(rqList.Items) != 1 {
			// The namespace name is repeated into the message (it is already
			// the Event's involved object) so the reason is self-describing
			// in aggregated log/event streams that drop involvedObject.
			r.Recorder.Eventf(&ns, corev1.EventTypeWarning, "UnexpectedQuotaCount",
				"managed namespace %s: expected exactly 1 ResourceQuota, found %d — skipping it this round",
				ns.Name, len(rqList.Items))
			continue
		}
		rq := rqList.Items[0]
		rqByNamespace[ns.Name] = &rq

		// Allocation ("hard") is read from .spec.hard, usage from
		// .status.used. The asymmetry is deliberate: .spec.hard is what this
		// operator itself writes, so it is the authoritative allocation
		// ledger, and it is where the pool total is already read from.
		// .status.hard lags .spec.hard until kube-controller-manager's quota
		// controller catches up after a patch, so reading it would let the
		// very next reconcile compute a buffer larger than reality and
		// over-grant. .status.used has no such counterpart in spec — it is
		// genuinely observed usage — so it stays.
		nsState := quota.NamespaceState{
			Name:  ns.Name,
			Used:  rq.Status.Used,
			Hard:  rq.Spec.Hard,
			Floor: resolveFloor(log, ns, rq.Spec.Hard, cfg.DefaultMinFloorRatio),
		}
		state.Namespaces = append(state.Namespaces, nsState)

		for res, hard := range rq.Spec.Hard {
			hardF := quota.QuantityToFloat64(hard)
			if hardF == 0 {
				continue
			}
			usedF := 0.0
			if used, ok := rq.Status.Used[res]; ok {
				usedF = quota.QuantityToFloat64(used)
			}
			metrics.NamespaceUsageRatio.WithLabelValues(ns.Name, string(res)).Set(usedF / hardF)
		}
	}

	for _, res := range cfg.ResourceNames() {
		poolTotal, ok := poolRQ.Spec.Hard[res]
		if !ok {
			continue
		}
		sumHard := 0.0
		for _, nsState := range state.Namespaces {
			if h, ok := nsState.Hard[res]; ok {
				sumHard += quota.QuantityToFloat64(h)
			}
		}
		buffer := quota.QuantityToFloat64(poolTotal) - sumHard
		metrics.BufferRemaining.WithLabelValues(string(res)).Set(buffer)
	}

	plan := quota.ComputePlan(state, quota.Config{
		Resources:     cfg.ResourceNames(),
		HighThreshold: cfg.HighThreshold,
		LowThreshold:  cfg.LowThreshold,
	})

	for _, w := range plan.Warnings {
		r.Recorder.Event(&cm, corev1.EventTypeWarning, "AllocationWarning", w)
	}

	for _, adj := range plan.Adjustments {
		rq, ok := rqByNamespace[adj.Namespace]
		if !ok {
			continue
		}
		patch := client.MergeFrom(rq.DeepCopy())
		updated := rq.DeepCopy()
		if updated.Spec.Hard == nil {
			updated.Spec.Hard = corev1.ResourceList{}
		}
		directions := make(map[corev1.ResourceName]string, len(adj.NewHard))
		for res, newHard := range adj.NewHard {
			oldHard := updated.Spec.Hard[res]

			// Drop dimensions whose "new" value is numerically identical to
			// the current one. Float64ToQuantity rounds to whole milli-units,
			// so a growth target can land exactly on the existing hard limit
			// while the namespace stays above HighThreshold — which would
			// otherwise re-emit the same Patch, Event, and metric increment
			// on every reconcile, forever, changing nothing.
			if oldHard.Cmp(newHard) == 0 {
				continue
			}

			updated.Spec.Hard[res] = newHard
			direction := "increase"
			if quota.QuantityToFloat64(newHard) < quota.QuantityToFloat64(oldHard) {
				direction = "decrease"
			}
			directions[res] = direction
		}
		// Every dimension was a no-op: skip the namespace entirely rather
		// than issuing an empty Patch.
		if len(directions) == 0 {
			log.V(1).Info("skipping no-op adjustment", "namespace", adj.Namespace)
			continue
		}
		if err := r.Patch(ctx, updated, patch); err != nil {
			errs = append(errs, fmt.Errorf("patching resourcequota %s: %w", adj.Namespace, err))
			continue
		}
		for res, direction := range directions {
			metrics.ReallocationsTotal.WithLabelValues(adj.Namespace, string(res), direction).Inc()
		}
		for _, reason := range adj.Reasons {
			r.Recorder.Event(updated, corev1.EventTypeNormal, "Reallocated", reason)
		}
	}

	if len(errs) > 0 {
		metrics.ReconcileErrorsTotal.Inc()
		return reconcile.Result{}, errors.Join(errs...)
	}
	return reconcile.Result{}, nil
}

func (r *PoolReconciler) SetupWithManager(mgr ctrl.Manager) error {
	mapToGlobal := func(_ context.Context, _ client.Object) []reconcile.Request {
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: globalReconcileName}}}
	}

	return ctrl.NewControllerManagedBy(mgr).
		Named("pool").
		Watches(&corev1.ResourceQuota{}, handler.EnqueueRequestsFromMapFunc(mapToGlobal)).
		Watches(&corev1.Namespace{}, handler.EnqueueRequestsFromMapFunc(mapToGlobal)).
		Watches(&corev1.ConfigMap{}, handler.EnqueueRequestsFromMapFunc(mapToGlobal)).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: 1}).
		Complete(r)
}
