// internal/controller/pool_controller.go
package controller

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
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

	var cm corev1.ConfigMap
	if err := r.Get(ctx, types.NamespacedName{Namespace: r.ConfigNamespace, Name: ConfigMapName}, &cm); err != nil {
		metrics.ReconcileErrorsTotal.Inc()
		log.Error(err, "loading config")
		return reconcile.Result{}, fmt.Errorf("loading configmap: %w", err)
	}
	cfg, err := poolconfig.Load(&cm)
	if err != nil {
		metrics.ReconcileErrorsTotal.Inc()
		log.Error(err, "invalid config")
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

	state := quota.State{PoolTotal: poolRQ.Spec.Hard}
	rqByNamespace := map[string]*corev1.ResourceQuota{}
	var errs []error

	for i := range nsList.Items {
		ns := nsList.Items[i]

		var rqList corev1.ResourceQuotaList
		if err := r.List(ctx, &rqList, client.InNamespace(ns.Name)); err != nil {
			metrics.ReconcileErrorsTotal.Inc()
			log.Error(err, "listing resourcequotas", "namespace", ns.Name)
			r.Recorder.Eventf(&ns, corev1.EventTypeWarning, "ResourceQuotaListFailed", "failed to list ResourceQuotas in managed namespace: %v", err)
			errs = append(errs, fmt.Errorf("listing resourcequotas in namespace %s: %w", ns.Name, err))
			continue
		}
		if len(rqList.Items) != 1 {
			r.Recorder.Eventf(&ns, corev1.EventTypeWarning, "UnexpectedQuotaCount", "expected exactly 1 ResourceQuota in managed namespace, found %d", len(rqList.Items))
			continue
		}
		rq := rqList.Items[0]
		rqByNamespace[ns.Name] = &rq

		nsState := quota.NamespaceState{
			Name:  ns.Name,
			Used:  rq.Status.Used,
			Hard:  rq.Status.Hard,
			Floor: resolveFloor(ns, rq.Status.Hard, cfg.DefaultMinFloorRatio),
		}
		state.Namespaces = append(state.Namespaces, nsState)

		for res, hard := range rq.Status.Hard {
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
		directions := make(map[corev1.ResourceName]string, len(adj.NewHard))
		for res, newHard := range adj.NewHard {
			oldHard := updated.Spec.Hard[res]
			updated.Spec.Hard[res] = newHard
			direction := "increase"
			if quota.QuantityToFloat64(newHard) < quota.QuantityToFloat64(oldHard) {
				direction = "decrease"
			}
			directions[res] = direction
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
