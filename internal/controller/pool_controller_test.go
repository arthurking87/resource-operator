// internal/controller/pool_controller_test.go
package controller

import (
	"context"
	"strings"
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

// testConfigNamespace stands in for the operator's own namespace. In a real
// deployment PoolReconciler.ConfigNamespace is resolved from the manager's
// own Pod (see ResolveConfigNamespace); tests set the field explicitly, which
// is exactly the point of the field replacing a package-level constant.
const testConfigNamespace = "resource-operator-system"

const (
	// testRequestsCPU is untyped so it converts implicitly both as a
	// corev1.ResourceName map key and as a string in concatenations (e.g.
	// minFloorAnnotationPrefix + testRequestsCPU in state_test.go).
	testRequestsCPU       = "requests.cpu"
	testManagedLabelKey   = "resource-operator/managed"
	testManagedLabelValue = "true"
	testComputeQuotaName  = "compute"
)

// eventBufferSize is deliberately generous. record.FakeRecorder sends on an
// unbuffered-beyond-its-size channel and BLOCKS once full, which would hang
// Reconcile rather than fail a test. Namespaces deleted by mustCreate's
// cleanup never finish terminating under this package's plain
// envtest.Environment{} (see mustCreate), so every derelict namespace from an
// earlier test contributes another UnexpectedQuotaCount warning to every
// later reconcile in the same binary run. The buffer is sized well beyond any
// plausible accumulation so no test can deadlock on a filling recorder.
const eventBufferSize = 512

func newFakeRecorder() *record.FakeRecorder {
	return record.NewFakeRecorder(eventBufferSize)
}

// drainEvents empties the recorder without blocking. FakeRecorder delivers
// synchronously inside Event/Eventf, so by the time Reconcile has returned
// every event it emitted is already queued and a non-blocking read loop sees
// all of them.
func drainEvents(t *testing.T, rec *record.FakeRecorder) []string {
	t.Helper()
	var events []string
	for {
		select {
		case msg := <-rec.Events:
			events = append(events, msg)
		default:
			return events
		}
	}
}

// hasEvent reports whether any drained event contains all the given
// substrings. FakeRecorder formats each event as "<type> <reason> <message>"
// and drops the involved object, so tests match on the message text.
func hasEvent(events []string, substrings ...string) bool {
	for _, e := range events {
		matched := true
		for _, s := range substrings {
			if !strings.Contains(e, s) {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

// newTestReconciler builds a PoolReconciler wired to the shared envtest
// client and the given recorder, with ConfigNamespace pointed at the
// fixtures every test in this package sets up.
func newTestReconciler(rec record.EventRecorder) *PoolReconciler {
	return &PoolReconciler{
		Client:          k8sClient,
		Recorder:        rec,
		ConfigNamespace: testConfigNamespace,
	}
}

// mustCreate creates a test-unique object and registers cleanup to delete it
// when the test ends. All tests in this package share ONE envtest API server
// (via TestMain), so without cleanup an object created by one test would
// still be visible to another test's label-selector-based Reconcile
// (Reconcile lists ALL managed namespaces cluster-wide, not scoped to one
// test), which could skew sumHard/buffer math and break order-independence
// under -shuffle=on.
//
// The cleanup Delete() completes immediately for namespaced objects like
// ResourceQuota — a subsequent Get returns NotFound. It does NOT complete
// for Namespace objects under this package's plain envtest.Environment{}
// (no kube-controller-manager, hence no namespace-lifecycle controller to
// clear the finalizer and finish the deletion): a deleted Namespace goes to
// Terminating and lingers there, still matching label-selector List calls,
// for the rest of the test binary's run. Namespaces created by this
// function therefore use GenerateName (see call sites) rather than a fixed
// Name, so a lingering derelict namespace from an earlier test can never
// collide with — or be mistaken for — one a later test creates. The tests
// in this package additionally tolerate a lingering derelict namespace
// because PoolReconciler.Reconcile skips any managed namespace that doesn't
// have exactly one ResourceQuota (which cleanup here does successfully
// remove), so a derelict namespace with no ResourceQuota never contributes
// to sumHard/buffer math even though it still appears in the namespace
// list.
func mustCreate(t *testing.T, obj client.Object) {
	t.Helper()
	if err := k8sClient.Create(context.Background(), obj); err != nil {
		t.Fatalf("creating %T %s: %v", obj, obj.GetName(), err)
	}
	t.Cleanup(func() {
		_ = k8sClient.Delete(context.Background(), obj)
	})
}

// mustCreateOrUpdate is used for the shared system-namespace fixtures
// (testConfigNamespace/ConfigMapName/pool ResourceQuota) that every test in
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

// standardConfigYAML is the pool config every setupBaseFixtures caller needs:
// a real, working pool ("cluster-pool"). Tests that need a broken pool
// reference (e.g. TestReconcile_MissingPoolQuotaReturnsError) build their own
// YAML inline instead of calling setupBaseFixtures.
const standardConfigYAML = `
managedLabelKey: "` + testManagedLabelKey + `"
poolNamespace: "` + testConfigNamespace + `"
poolQuotaName: "cluster-pool"
resources: ["requests.cpu"]
highThreshold: "0.9"
lowThreshold: "0.3"
defaultMinFloorRatio: "0.1"
`

func setupBaseFixtures(t *testing.T) {
	t.Helper()

	mustCreateOrUpdate(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: testConfigNamespace}}, func(client.Object) {})

	mustCreateOrUpdate(t,
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: ConfigMapName, Namespace: testConfigNamespace},
			Data:       map[string]string{poolconfig.ConfigMapKey: standardConfigYAML},
		},
		func(o client.Object) {
			o.(*corev1.ConfigMap).Data = map[string]string{poolconfig.ConfigMapKey: standardConfigYAML}
		},
	)

	mustCreateOrUpdate(t,
		&corev1.ResourceQuota{
			ObjectMeta: metav1.ObjectMeta{Name: "cluster-pool", Namespace: testConfigNamespace},
			Spec: corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{
				testRequestsCPU: resource.MustParse("10"),
			}},
		},
		func(o client.Object) {
			o.(*corev1.ResourceQuota).Spec.Hard = corev1.ResourceList{testRequestsCPU: resource.MustParse("10")}
		},
	)
}

func TestReconcile_GrowsFromBuffer(t *testing.T) {
	setupBaseFixtures(t)
	ctx := context.Background()

	teamA := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		GenerateName: "team-a-growth-",
		Labels:       map[string]string{testManagedLabelKey: testManagedLabelValue},
	}}
	mustCreate(t, teamA)

	rq := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: testComputeQuotaName, Namespace: teamA.Name},
		Spec:       corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{testRequestsCPU: resource.MustParse("2")}},
	}
	mustCreate(t, rq)
	rq.Status = corev1.ResourceQuotaStatus{
		Used: corev1.ResourceList{testRequestsCPU: resource.MustParse("1.9")},
		Hard: corev1.ResourceList{testRequestsCPU: resource.MustParse("2")},
	}
	if err := k8sClient.Status().Update(ctx, rq); err != nil {
		t.Fatalf("updating status: %v", err)
	}

	rec := newFakeRecorder()
	r := newTestReconciler(rec)
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: globalReconcileName}}); err != nil {
		t.Fatalf("reconcile error: %v", err)
	}
	events := drainEvents(t, rec)

	var updated corev1.ResourceQuota
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: testComputeQuotaName, Namespace: teamA.Name}, &updated); err != nil {
		t.Fatalf("getting updated RQ: %v", err)
	}
	newHard := updated.Spec.Hard[testRequestsCPU]
	if newHard.AsApproximateFloat64() <= 2.0 {
		t.Fatalf("expected requests.cpu hard to grow above 2, got %v", newHard.String())
	}

	// The spec's Testing Strategy asks for envtest coverage "asserting on
	// patched ResourceQuota values and emitted Events" — the patch is checked
	// above, the Event here.
	if !hasEvent(events, "Normal", "Reallocated", "requests.cpu usage crossed high threshold") {
		t.Fatalf("expected a Normal Reallocated event explaining the growth, got: %#v", events)
	}
}

// TestReconcile_SuppressesNoOpAdjustment pins the no-op churn fix.
//
// Float64ToQuantity rounds to whole milli-units, so a namespace can sit
// permanently above HighThreshold while its computed growth target rounds
// back onto its current hard limit. 2111m with 1900m used is exactly such a
// point: ratio 1.9/2.111 = 0.9000 clears the 0.9 threshold, the target
// 1.9/0.9 = 2.111111 rounds to 2111m, and the "adjustment" changes nothing.
// Before the fix this re-issued an identical Patch, Reallocated Event, and
// ReallocationsTotal increment on every single reconcile, forever.
func TestReconcile_SuppressesNoOpAdjustment(t *testing.T) {
	setupBaseFixtures(t)
	ctx := context.Background()

	parkedNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		GenerateName: "parked-ns-",
		Labels:       map[string]string{testManagedLabelKey: testManagedLabelValue},
	}}
	mustCreate(t, parkedNS)

	rq := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: testComputeQuotaName, Namespace: parkedNS.Name},
		Spec:       corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{testRequestsCPU: resource.MustParse("2111m")}},
	}
	mustCreate(t, rq)
	rq.Status = corev1.ResourceQuotaStatus{
		Used: corev1.ResourceList{testRequestsCPU: resource.MustParse("1900m")},
		Hard: corev1.ResourceList{testRequestsCPU: resource.MustParse("2111m")},
	}
	if err := k8sClient.Status().Update(ctx, rq); err != nil {
		t.Fatalf("updating status: %v", err)
	}

	var before corev1.ResourceQuota
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: testComputeQuotaName, Namespace: parkedNS.Name}, &before); err != nil {
		t.Fatalf("getting RQ before reconcile: %v", err)
	}

	rec := newFakeRecorder()
	r := newTestReconciler(rec)
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: globalReconcileName}}); err != nil {
		t.Fatalf("reconcile error: %v", err)
	}
	events := drainEvents(t, rec)

	var after corev1.ResourceQuota
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: testComputeQuotaName, Namespace: parkedNS.Name}, &after); err != nil {
		t.Fatalf("getting RQ after reconcile: %v", err)
	}

	// An unchanged resourceVersion is direct evidence no Patch was issued —
	// a stronger claim than merely observing the value is the same.
	if after.ResourceVersion != before.ResourceVersion {
		afterHard := after.Spec.Hard[testRequestsCPU]
		t.Fatalf("expected no Patch for a no-op adjustment, but resourceVersion moved %s -> %s (hard is now %v)",
			before.ResourceVersion, after.ResourceVersion, afterHard.String())
	}
	// Only this test's namespace has a ResourceQuota at this point (every
	// other test's quotas are removed by mustCreate's cleanup), so ANY
	// Reallocated event here would be the no-op churn.
	if hasEvent(events, "Reallocated") {
		t.Fatalf("expected no Reallocated event for a no-op adjustment, got: %#v", events)
	}
}

// TestReconcile_SkipsNamespacesWithUnexpectedQuotaCount covers one of the two
// named Global Constraints: a managed namespace must contain exactly one
// ResourceQuota, and anything else is skipped for the round with a Warning
// Event rather than failing the whole reconcile.
func TestReconcile_SkipsNamespacesWithUnexpectedQuotaCount(t *testing.T) {
	setupBaseFixtures(t)
	ctx := context.Background()

	// Zero ResourceQuotas.
	emptyNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		GenerateName: "no-quota-ns-",
		Labels:       map[string]string{testManagedLabelKey: testManagedLabelValue},
	}}
	mustCreate(t, emptyNS)

	// Two ResourceQuotas, both parked well above the high threshold so they
	// would certainly be grown if the namespace were not skipped.
	doubleNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		GenerateName: "two-quota-ns-",
		Labels:       map[string]string{testManagedLabelKey: testManagedLabelValue},
	}}
	mustCreate(t, doubleNS)

	for _, name := range []string{"compute-a", "compute-b"} {
		rq := &corev1.ResourceQuota{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: doubleNS.Name},
			Spec:       corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{testRequestsCPU: resource.MustParse("2")}},
		}
		mustCreate(t, rq)
		rq.Status = corev1.ResourceQuotaStatus{
			Used: corev1.ResourceList{testRequestsCPU: resource.MustParse("1.9")},
			Hard: corev1.ResourceList{testRequestsCPU: resource.MustParse("2")},
		}
		if err := k8sClient.Status().Update(ctx, rq); err != nil {
			t.Fatalf("updating status of %s: %v", name, err)
		}
	}

	rec := newFakeRecorder()
	r := newTestReconciler(rec)

	// (a) The skip must not fail the whole reconcile.
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: globalReconcileName}}); err != nil {
		t.Fatalf("a namespace with an unexpected ResourceQuota count must not error the reconcile, got: %v", err)
	}
	events := drainEvents(t, rec)

	// (b) Neither namespace was adjusted. The zero-quota namespace has no
	// object to check, so assert on the two-quota one: both quotas are
	// untouched at their original hard value.
	for _, name := range []string{"compute-a", "compute-b"} {
		var got corev1.ResourceQuota
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: doubleNS.Name}, &got); err != nil {
			t.Fatalf("getting %s: %v", name, err)
		}
		hard := got.Spec.Hard[testRequestsCPU]
		if hard.AsApproximateFloat64() != 2.0 {
			t.Fatalf("%s/%s should have been skipped, but its hard limit changed to %v",
				doubleNS.Name, name, hard.String())
		}
	}

	// (c) A Warning Event names each skipped namespace and the count found.
	if !hasEvent(events, "Warning", "UnexpectedQuotaCount", emptyNS.Name, "found 0") {
		t.Fatalf("expected an UnexpectedQuotaCount warning for %s reporting 0 quotas, got: %#v",
			emptyNS.Name, events)
	}
	if !hasEvent(events, "Warning", "UnexpectedQuotaCount", doubleNS.Name, "found 2") {
		t.Fatalf("expected an UnexpectedQuotaCount warning for %s reporting 2 quotas, got: %#v",
			doubleNS.Name, events)
	}
}

func TestReconcile_ReclaimsFromIdleRespectingFloor(t *testing.T) {
	setupBaseFixtures(t)
	ctx := context.Background()

	hungryNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		GenerateName: "hungry-ns-", Labels: map[string]string{testManagedLabelKey: testManagedLabelValue},
	}}
	idleNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		GenerateName: "idle-ns-", Labels: map[string]string{testManagedLabelKey: testManagedLabelValue},
		Annotations: map[string]string{"resource-operator/min-floor.requests.cpu": "1.9"},
	}}
	mustCreate(t, hungryNS)
	mustCreate(t, idleNS)

	hungryRQ := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: testComputeQuotaName, Namespace: hungryNS.Name},
		Spec:       corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{testRequestsCPU: resource.MustParse("3")}},
	}
	idleRQ := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: testComputeQuotaName, Namespace: idleNS.Name},
		Spec:       corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{testRequestsCPU: resource.MustParse("2")}},
	}
	mustCreate(t, hungryRQ)
	mustCreate(t, idleRQ)

	hungryRQ.Status = corev1.ResourceQuotaStatus{
		Used: corev1.ResourceList{testRequestsCPU: resource.MustParse("2.85")},
		Hard: corev1.ResourceList{testRequestsCPU: resource.MustParse("3")},
	}
	idleRQ.Status = corev1.ResourceQuotaStatus{
		Used: corev1.ResourceList{testRequestsCPU: resource.MustParse("0.1")},
		Hard: corev1.ResourceList{testRequestsCPU: resource.MustParse("2")},
	}
	if err := k8sClient.Status().Update(ctx, hungryRQ); err != nil {
		t.Fatalf("updating hungry status: %v", err)
	}
	if err := k8sClient.Status().Update(ctx, idleRQ); err != nil {
		t.Fatalf("updating idle status: %v", err)
	}

	// pool total 10 (from suite fixture), but this test's pool is scoped
	// by namespaces having only these two RQs contributing to sumHard, so
	// override the pool RQ to make the buffer tight enough to force reclaim.
	var poolRQ corev1.ResourceQuota
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "cluster-pool", Namespace: testConfigNamespace}, &poolRQ); err != nil {
		t.Fatalf("getting pool RQ: %v", err)
	}
	poolRQ.Spec.Hard[testRequestsCPU] = resource.MustParse("5")
	if err := k8sClient.Update(ctx, &poolRQ); err != nil {
		t.Fatalf("updating pool RQ: %v", err)
	}

	r := newTestReconciler(newFakeRecorder())
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: globalReconcileName}}); err != nil {
		t.Fatalf("reconcile error: %v", err)
	}

	var updatedIdle corev1.ResourceQuota
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: testComputeQuotaName, Namespace: idleNS.Name}, &updatedIdle); err != nil {
		t.Fatalf("getting idle RQ: %v", err)
	}
	newHard := updatedIdle.Spec.Hard[testRequestsCPU]
	if newHard.AsApproximateFloat64() < 1.899 {
		t.Fatalf("idle should not be reclaimed below its floor 1.9, got %v", newHard.String())
	}
	if newHard.AsApproximateFloat64() >= 2.0 {
		t.Fatalf("idle should have been reclaimed from (< 2), got %v", newHard.String())
	}
}

func TestReconcile_MissingPoolQuotaReturnsError(t *testing.T) {
	configYAML := `
managedLabelKey: "resource-operator/managed"
poolNamespace: "` + testConfigNamespace + `"
poolQuotaName: "does-not-exist"
resources: ["requests.cpu"]
highThreshold: "0.9"
lowThreshold: "0.3"
defaultMinFloorRatio: "0.1"
`
	// setupBaseFixtures is not used here: it creates a pool ResourceQuota
	// named "cluster-pool", but this test needs the well-known ConfigMap to
	// point at a pool name that does NOT exist. mustCreateOrUpdate against
	// the same fixed testConfigNamespace/ConfigMapName keeps this test
	// independent of whatever other tests in this package ran before it.
	mustCreateOrUpdate(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: testConfigNamespace}}, func(client.Object) {})
	mustCreateOrUpdate(t,
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: ConfigMapName, Namespace: testConfigNamespace},
			Data:       map[string]string{poolconfig.ConfigMapKey: configYAML},
		},
		func(o client.Object) {
			o.(*corev1.ConfigMap).Data = map[string]string{poolconfig.ConfigMapKey: configYAML}
		},
	)

	r := newTestReconciler(newFakeRecorder())
	_, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Name: globalReconcileName}})
	if err == nil {
		t.Fatalf("expected an error when the pool ResourceQuota is missing")
	}
}
