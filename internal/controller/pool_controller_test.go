// internal/controller/pool_controller_test.go
package controller

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"resource-operator/internal/poolconfig"
)

func mustCreate(t *testing.T, obj client.Object) {
	t.Helper()
	if err := k8sClient.Create(context.Background(), obj); err != nil {
		t.Fatalf("creating %T %s: %v", obj, obj.GetName(), err)
	}
}

// mustCreateOrUpdate is used for the shared system-namespace fixtures
// (ConfigMapNamespace/ConfigMapName/pool ResourceQuota) that every test in
// this package reuses by fixed name against the one envtest API server —
// plain Create would fail with AlreadyExists from the second test onward.
func mustCreateOrUpdate(t *testing.T, obj client.Object, mutate func(client.Object)) {
	t.Helper()
	ctx := context.Background()
	err := k8sClient.Create(ctx, obj)
	if err == nil {
		return
	}
	if !apierrors.IsAlreadyExists(err) {
		t.Fatalf("creating %T %s: %v", obj, obj.GetName(), err)
	}
	existing := obj.DeepCopyObject().(client.Object)
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: obj.GetName(), Namespace: obj.GetNamespace()}, existing); err != nil {
		t.Fatalf("getting existing %T %s: %v", obj, obj.GetName(), err)
	}
	mutate(existing)
	if err := k8sClient.Update(ctx, existing); err != nil {
		t.Fatalf("updating %T %s: %v", obj, obj.GetName(), err)
	}
}

func setupBaseFixtures(t *testing.T, configYAML string) {
	t.Helper()

	mustCreateOrUpdate(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ConfigMapNamespace}}, func(client.Object) {})

	mustCreateOrUpdate(t,
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: ConfigMapName, Namespace: ConfigMapNamespace},
			Data:       map[string]string{poolconfig.ConfigMapKey: configYAML},
		},
		func(o client.Object) {
			o.(*corev1.ConfigMap).Data = map[string]string{poolconfig.ConfigMapKey: configYAML}
		},
	)

	mustCreateOrUpdate(t,
		&corev1.ResourceQuota{
			ObjectMeta: metav1.ObjectMeta{Name: "cluster-pool", Namespace: ConfigMapNamespace},
			Spec: corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{
				"requests.cpu": resource.MustParse("10"),
			}},
		},
		func(o client.Object) {
			o.(*corev1.ResourceQuota).Spec.Hard = corev1.ResourceList{"requests.cpu": resource.MustParse("10")}
		},
	)
}

func TestReconcile_GrowsFromBuffer(t *testing.T) {
	configYAML := `
managedLabelKey: "resource-operator/managed"
poolNamespace: "` + ConfigMapNamespace + `"
poolQuotaName: "cluster-pool"
resources: ["requests.cpu"]
highThreshold: "0.9"
lowThreshold: "0.3"
defaultMinFloorRatio: "0.1"
`
	setupBaseFixtures(t, configYAML)
	ctx := context.Background()

	teamA := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:   "team-a-growth",
		Labels: map[string]string{"resource-operator/managed": "true"},
	}}
	mustCreate(t, teamA)

	rq := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "compute", Namespace: teamA.Name},
		Spec:       corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{"requests.cpu": resource.MustParse("2")}},
	}
	mustCreate(t, rq)
	rq.Status = corev1.ResourceQuotaStatus{
		Used: corev1.ResourceList{"requests.cpu": resource.MustParse("1.9")},
		Hard: corev1.ResourceList{"requests.cpu": resource.MustParse("2")},
	}
	if err := k8sClient.Status().Update(ctx, rq); err != nil {
		t.Fatalf("updating status: %v", err)
	}

	r := &PoolReconciler{Client: k8sClient, Recorder: record.NewFakeRecorder(50)}
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: "global-pool"}}); err != nil {
		t.Fatalf("reconcile error: %v", err)
	}

	var updated corev1.ResourceQuota
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "compute", Namespace: teamA.Name}, &updated); err != nil {
		t.Fatalf("getting updated RQ: %v", err)
	}
	newHard := updated.Spec.Hard["requests.cpu"]
	if newHard.AsApproximateFloat64() <= 2.0 {
		t.Fatalf("expected requests.cpu hard to grow above 2, got %v", newHard.String())
	}
}
