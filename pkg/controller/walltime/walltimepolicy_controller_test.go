/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package walltime

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	testingclock "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueuebeta "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
)

type recordingQueue struct {
	workqueue.TypedRateLimitingInterface[reconcile.Request]
	items []reconcile.Request
}

func (q *recordingQueue) Add(item reconcile.Request) {
	q.items = append(q.items, item)
}

func (q *recordingQueue) names() []string {
	var out []string
	for _, req := range q.items {
		out = append(out, req.Name)
	}
	slices.Sort(out)
	return out
}

func buildTestClient(t *testing.T, funcs interceptor.Funcs, objs ...client.Object) client.Client {
	t.Helper()
	ctx := context.Background()
	builder := utiltesting.NewClientBuilder().
		WithObjects(objs...).
		WithStatusSubresource(&kueuealpha.WalltimePolicy{}).
		WithInterceptorFuncs(funcs)
	if err := SetupIndexes(ctx, utiltesting.AsIndexer(builder)); err != nil {
		t.Fatalf("SetupIndexes() unexpected error: %v", err)
	}
	return builder.Build()
}

func makeRefPolicy(name string, kind kueuealpha.PolicyTargetKind, ns, targetName string, mode kueuealpha.EnforcementMode) *kueuealpha.WalltimePolicy {
	ref := &kueuealpha.PolicyTargetReference{
		Kind: kind,
		Name: targetName,
	}
	if ns != "" {
		ref.Namespace = ptr.To(ns)
	}
	p := &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:       name,
			Generation: 1,
		},
		Spec: kueuealpha.WalltimePolicySpec{
			TargetRef: ref,
		},
	}
	if mode != "" {
		p.Spec.EnforcementMode = ptr.To(mode)
	}
	return p
}

func makeSelectorPolicy(name string, kind kueuealpha.PolicyTargetKind, matchLabels map[string]string, mode kueuealpha.EnforcementMode) *kueuealpha.WalltimePolicy {
	p := &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:       name,
			Generation: 1,
		},
		Spec: kueuealpha.WalltimePolicySpec{
			TargetSelector: &kueuealpha.PolicyTargetSelector{
				Kind: kind,
				LabelSelector: metav1.LabelSelector{
					MatchLabels: matchLabels,
				},
			},
		},
	}
	if mode != "" {
		p.Spec.EnforcementMode = ptr.To(mode)
	}
	return p
}

func getPolicy(ctx context.Context, t *testing.T, cl client.Client, name string) *kueuealpha.WalltimePolicy {
	t.Helper()
	var wp kueuealpha.WalltimePolicy
	if err := cl.Get(ctx, client.ObjectKey{Name: name}, &wp); err != nil {
		t.Fatalf("Get WalltimePolicy %q failed: %v", name, err)
	}
	return &wp
}

func TestWalltimePolicyReconcileFeatureGateDisabled(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, false)
	ctx := context.Background()

	var patchCount atomic.Int32
	cl := buildTestClient(t, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			patchCount.Add(1)
			return c.Status().Patch(ctx, obj, patch, opts...)
		},
	},
		makeRefPolicy("policy-a", kueuealpha.PolicyTargetKindClusterQueue, "", "cq-1", kueuealpha.EnforcementModeEnforce),
		makeRefPolicy("policy-b", kueuealpha.PolicyTargetKindClusterQueue, "", "cq-1", kueuealpha.EnforcementModeEnforce),
		&kueuebeta.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "cq-1"}},
	)

	rec := NewReconciler(cl, &utiltesting.EventRecorder{})
	if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "policy-a"}}); err != nil {
		t.Fatalf("Reconcile() unexpected error when feature gate disabled: %v", err)
	}
	if got := patchCount.Load(); got != 0 {
		t.Errorf("status patch count = %d, want 0 when feature gate disabled", got)
	}

	got := getPolicy(ctx, t, cl, "policy-a")
	if len(got.Status.Conditions) != 0 {
		t.Errorf("status conditions = %v, want empty when feature gate disabled", got.Status.Conditions)
	}

	// SetupWithManager should cleanly return nil when feature gate is disabled.
	if err := rec.SetupWithManager(nil); err != nil {
		t.Errorf("SetupWithManager(nil) when feature gate disabled error = %v, want nil", err)
	}
}

func TestWalltimePolicyReconcileConflictDetection(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	ctx := context.Background()
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

	cases := map[string]struct {
		objects            []client.Object
		reconcilePolicies  []string
		wantConflictStatus map[string]metav1.ConditionStatus
		wantReason         map[string]string
		wantMatched        map[string]int32
		wantConflicting    map[string][]string
		wantMessageSubstrs map[string][]string
	}{
		"ClusterQueue targetRef + targetRef conflict": {
			objects: []client.Object{
				&kueuebeta.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "gpu-cq"}},
				makeRefPolicy("policy-a", kueuealpha.PolicyTargetKindClusterQueue, "", "gpu-cq", kueuealpha.EnforcementModeEnforce),
				makeRefPolicy("policy-b", kueuealpha.PolicyTargetKindClusterQueue, "", "gpu-cq", kueuealpha.EnforcementModeEnforce),
			},
			reconcilePolicies: []string{"policy-a", "policy-b"},
			wantConflictStatus: map[string]metav1.ConditionStatus{
				"policy-a": metav1.ConditionTrue,
				"policy-b": metav1.ConditionTrue,
			},
			wantReason: map[string]string{
				"policy-a": constants.PolicyConflictReasonOverlappingTarget,
				"policy-b": constants.PolicyConflictReasonOverlappingTarget,
			},
			wantMatched: map[string]int32{
				"policy-a": 1,
				"policy-b": 1,
			},
			wantConflicting: map[string][]string{
				"policy-a": {"gpu-cq"},
				"policy-b": {"gpu-cq"},
			},
			wantMessageSubstrs: map[string][]string{
				"policy-a": {"ClusterQueue", "gpu-cq", "policy-a", "policy-b"},
				"policy-b": {"ClusterQueue", "gpu-cq", "policy-a", "policy-b"},
			},
		},
		"ClusterQueue targetRef + matching targetSelector conflict": {
			objects: []client.Object{
				&kueuebeta.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "gpu-cq", Labels: map[string]string{"tier": "gpu"}}},
				&kueuebeta.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "cpu-cq", Labels: map[string]string{"tier": "cpu"}}},
				makeRefPolicy("policy-ref", kueuealpha.PolicyTargetKindClusterQueue, "", "gpu-cq", kueuealpha.EnforcementModeEnforce),
				makeSelectorPolicy("policy-sel", kueuealpha.PolicyTargetKindClusterQueue, map[string]string{"tier": "gpu"}, kueuealpha.EnforcementModeAudit),
			},
			reconcilePolicies: []string{"policy-ref", "policy-sel"},
			wantConflictStatus: map[string]metav1.ConditionStatus{
				"policy-ref": metav1.ConditionTrue,
				"policy-sel": metav1.ConditionTrue,
			},
			wantReason: map[string]string{
				"policy-ref": constants.PolicyConflictReasonOverlappingTarget,
				"policy-sel": constants.PolicyConflictReasonOverlappingTarget,
			},
			wantMatched: map[string]int32{
				"policy-ref": 1,
				"policy-sel": 1,
			},
			wantConflicting: map[string][]string{
				"policy-ref": {"gpu-cq"},
				"policy-sel": {"gpu-cq"},
			},
			wantMessageSubstrs: map[string][]string{
				"policy-ref": {"policy-ref", "policy-sel", "gpu-cq"},
				"policy-sel": {"policy-ref", "policy-sel", "gpu-cq"},
			},
		},
		"ClusterQueue overlapping targetSelectors conflict only on shared target": {
			objects: []client.Object{
				&kueuebeta.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "gpu-prod", Labels: map[string]string{"tier": "gpu", "env": "prod"}}},
				&kueuebeta.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "gpu-dev", Labels: map[string]string{"tier": "gpu", "env": "dev"}}},
				&kueuebeta.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "cpu-prod", Labels: map[string]string{"tier": "cpu", "env": "prod"}}},
				makeSelectorPolicy("by-tier", kueuealpha.PolicyTargetKindClusterQueue, map[string]string{"tier": "gpu"}, kueuealpha.EnforcementModeEnforce),
				makeSelectorPolicy("by-env", kueuealpha.PolicyTargetKindClusterQueue, map[string]string{"env": "prod"}, kueuealpha.EnforcementModeEnforce),
			},
			reconcilePolicies: []string{"by-tier", "by-env"},
			wantConflictStatus: map[string]metav1.ConditionStatus{
				"by-tier": metav1.ConditionTrue,
				"by-env":  metav1.ConditionTrue,
			},
			wantMatched: map[string]int32{
				"by-tier": 2,
				"by-env":  2,
			},
			wantConflicting: map[string][]string{
				"by-tier": {"gpu-prod"},
				"by-env":  {"gpu-prod"},
			},
			wantMessageSubstrs: map[string][]string{
				"by-tier": {"by-env", "by-tier", "gpu-prod"},
				"by-env":  {"by-env", "by-tier", "gpu-prod"},
			},
		},
		"LocalQueue namespace isolation prevents cross-namespace false conflict": {
			objects: []client.Object{
				&kueuebeta.LocalQueue{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "default", Labels: map[string]string{"tier": "std"}}},
				&kueuebeta.LocalQueue{ObjectMeta: metav1.ObjectMeta{Namespace: "team-b", Name: "default"}},
				makeRefPolicy("lq-team-a", kueuealpha.PolicyTargetKindLocalQueue, "team-a", "default", kueuealpha.EnforcementModeEnforce),
				makeRefPolicy("lq-team-b", kueuealpha.PolicyTargetKindLocalQueue, "team-b", "default", kueuealpha.EnforcementModeEnforce),
				makeSelectorPolicy("lq-std-sel", kueuealpha.PolicyTargetKindLocalQueue, map[string]string{"tier": "std"}, kueuealpha.EnforcementModeEnforce),
			},
			reconcilePolicies: []string{"lq-team-a", "lq-team-b", "lq-std-sel"},
			wantConflictStatus: map[string]metav1.ConditionStatus{
				"lq-team-a":  metav1.ConditionTrue,
				"lq-team-b":  metav1.ConditionFalse,
				"lq-std-sel": metav1.ConditionTrue,
			},
			wantReason: map[string]string{
				"lq-team-a":  constants.PolicyConflictReasonOverlappingTarget,
				"lq-team-b":  constants.PolicyConflictReasonNoConflict,
				"lq-std-sel": constants.PolicyConflictReasonOverlappingTarget,
			},
			wantMatched: map[string]int32{
				"lq-team-a":  1,
				"lq-team-b":  1,
				"lq-std-sel": 1,
			},
			wantConflicting: map[string][]string{
				"lq-team-a":  {"team-a/default"},
				"lq-team-b":  nil,
				"lq-std-sel": {"team-a/default"},
			},
		},
		"Cohort targetRef + targetSelector conflict": {
			objects: []client.Object{
				&kueuealpha.Cohort{ObjectMeta: metav1.ObjectMeta{Name: "research", Labels: map[string]string{"org": "ml"}}},
				makeRefPolicy("cohort-ref", kueuealpha.PolicyTargetKindCohort, "", "research", kueuealpha.EnforcementModeEnforce),
				makeSelectorPolicy("cohort-sel", kueuealpha.PolicyTargetKindCohort, map[string]string{"org": "ml"}, kueuealpha.EnforcementModeEnforce),
			},
			reconcilePolicies: []string{"cohort-ref", "cohort-sel"},
			wantConflictStatus: map[string]metav1.ConditionStatus{
				"cohort-ref": metav1.ConditionTrue,
				"cohort-sel": metav1.ConditionTrue,
			},
			wantMatched: map[string]int32{
				"cohort-ref": 1,
				"cohort-sel": 1,
			},
			wantConflicting: map[string][]string{
				"cohort-ref": {"research"},
				"cohort-sel": {"research"},
			},
		},
		"WorkloadPriorityClass targetRef + targetSelector conflict": {
			objects: []client.Object{
				&kueuebeta.WorkloadPriorityClass{ObjectMeta: metav1.ObjectMeta{Name: "qos-high", Labels: map[string]string{"class": "high"}}},
				makeRefPolicy("wpc-ref", kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", "qos-high", kueuealpha.EnforcementModeEnforce),
				makeSelectorPolicy("wpc-sel", kueuealpha.PolicyTargetKindWorkloadPriorityClass, map[string]string{"class": "high"}, kueuealpha.EnforcementModeEnforce),
			},
			reconcilePolicies: []string{"wpc-ref", "wpc-sel"},
			wantConflictStatus: map[string]metav1.ConditionStatus{
				"wpc-ref": metav1.ConditionTrue,
				"wpc-sel": metav1.ConditionTrue,
			},
			wantMatched: map[string]int32{
				"wpc-ref": 1,
				"wpc-sel": 1,
			},
			wantConflicting: map[string][]string{
				"wpc-ref": {"qos-high"},
				"wpc-sel": {"qos-high"},
			},
		},
		"non-existent targetRef + targetRef still reports conflict symmetrically": {
			objects: []client.Object{
				makeRefPolicy("implicit-a", kueuealpha.PolicyTargetKindCohort, "", "implicit-cohort", kueuealpha.EnforcementModeEnforce),
				makeRefPolicy("implicit-b", kueuealpha.PolicyTargetKindCohort, "", "implicit-cohort", kueuealpha.EnforcementModeEnforce),
			},
			reconcilePolicies: []string{"implicit-a", "implicit-b"},
			wantConflictStatus: map[string]metav1.ConditionStatus{
				"implicit-a": metav1.ConditionTrue,
				"implicit-b": metav1.ConditionTrue,
			},
			wantMatched: map[string]int32{
				"implicit-a": 0,
				"implicit-b": 0,
			},
			wantConflicting: map[string][]string{
				"implicit-a": {"implicit-cohort"},
				"implicit-b": {"implicit-cohort"},
			},
		},
		"non-existent targetRef + empty targetSelector does not conflict until target exists": {
			objects: []client.Object{
				makeRefPolicy("future-ref", kueuealpha.PolicyTargetKindClusterQueue, "", "future-cq", kueuealpha.EnforcementModeEnforce),
				makeSelectorPolicy("all-cq-sel", kueuealpha.PolicyTargetKindClusterQueue, nil, kueuealpha.EnforcementModeEnforce),
			},
			reconcilePolicies: []string{"future-ref", "all-cq-sel"},
			wantConflictStatus: map[string]metav1.ConditionStatus{
				"future-ref": metav1.ConditionFalse,
				"all-cq-sel": metav1.ConditionFalse,
			},
			wantMatched: map[string]int32{
				"future-ref": 0,
				"all-cq-sel": 0,
			},
			wantConflicting: map[string][]string{
				"future-ref": nil,
				"all-cq-sel": nil,
			},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cl := buildTestClient(t, interceptor.Funcs{}, tc.objects...)
			recorder := &utiltesting.EventRecorder{}
			rec := NewReconciler(cl, recorder, WithClock(testingclock.NewFakeClock(now)))

			for _, policyName := range tc.reconcilePolicies {
				if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: policyName}}); err != nil {
					t.Fatalf("Reconcile(%q) unexpected error: %v", policyName, err)
				}
			}

			for _, policyName := range tc.reconcilePolicies {
				got := getPolicy(ctx, t, cl, policyName)
				cond := apimeta.FindStatusCondition(got.Status.Conditions, constants.PolicyConflictCondition)
				if cond == nil {
					t.Fatalf("policy %q missing %s condition", policyName, constants.PolicyConflictCondition)
				}
				if want := tc.wantConflictStatus[policyName]; cond.Status != want {
					t.Errorf("policy %q PolicyConflict.Status = %q, want %q", policyName, cond.Status, want)
				}
				if wantReason, ok := tc.wantReason[policyName]; ok && cond.Reason != wantReason {
					t.Errorf("policy %q PolicyConflict.Reason = %q, want %q", policyName, cond.Reason, wantReason)
				}
				if got.Status.MatchedTargets == nil || *got.Status.MatchedTargets != tc.wantMatched[policyName] {
					t.Errorf("policy %q MatchedTargets = %v, want %d", policyName, got.Status.MatchedTargets, tc.wantMatched[policyName])
				}
				if diff := cmp.Diff(tc.wantConflicting[policyName], got.Status.ConflictingTargets); diff != "" {
					t.Errorf("policy %q ConflictingTargets mismatch (-want +got):\n%s", policyName, diff)
				}
				for _, substr := range tc.wantMessageSubstrs[policyName] {
					if !strings.Contains(cond.Message, substr) {
						t.Errorf("policy %q PolicyConflict.Message = %q, want substring %q", policyName, cond.Message, substr)
					}
				}
			}
		})
	}
}

func TestWalltimePolicyConflictResolutionOnDeleteAndLabelChange(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	ctx := context.Background()

	t.Run("deleting one conflicting policy clears conflict on remaining policy", func(t *testing.T) {
		cq := &kueuebeta.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "gpu-cq"}}
		policyA := makeRefPolicy("policy-a", kueuealpha.PolicyTargetKindClusterQueue, "", "gpu-cq", kueuealpha.EnforcementModeEnforce)
		policyB := makeRefPolicy("policy-b", kueuealpha.PolicyTargetKindClusterQueue, "", "gpu-cq", kueuealpha.EnforcementModeEnforce)

		cl := buildTestClient(t, interceptor.Funcs{}, cq, policyA, policyB)
		recorder := &utiltesting.EventRecorder{}
		fakeClock := testingclock.NewFakeClock(time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC))
		rec := NewReconciler(cl, recorder, WithClock(fakeClock))

		// Both policies reconcile into PolicyConflict=True.
		for _, name := range []string{"policy-a", "policy-b"} {
			if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: name}}); err != nil {
				t.Fatalf("Reconcile(%q) failed: %v", name, err)
			}
		}
		gotA := getPolicy(ctx, t, cl, "policy-a")
		if !apimeta.IsStatusConditionTrue(gotA.Status.Conditions, constants.PolicyConflictCondition) {
			t.Fatalf("policy-a should have PolicyConflict=True before delete, got %+v", gotA.Status.Conditions)
		}

		// Delete policy-b and verify siblingPolicyHandler enqueues policy-a.
		if err := cl.Delete(ctx, policyB); err != nil {
			t.Fatalf("Delete(policy-b) failed: %v", err)
		}
		h := &siblingPolicyHandler{client: cl, log: rec.log}
		q := &recordingQueue{}
		h.Delete(ctx, event.DeleteEvent{Object: policyB}, q)
		if diff := cmp.Diff([]string{"policy-a"}, q.names()); diff != "" {
			t.Fatalf("siblingPolicyHandler.Delete() enqueued mismatch (-want +got):\n%s", diff)
		}

		// Re-reconcile policy-a after policy-b deletion.
		fakeClock.Step(time.Minute)
		if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "policy-a"}}); err != nil {
			t.Fatalf("Reconcile(policy-a) after delete failed: %v", err)
		}
		gotA = getPolicy(ctx, t, cl, "policy-a")
		cond := apimeta.FindStatusCondition(gotA.Status.Conditions, constants.PolicyConflictCondition)
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != constants.PolicyConflictReasonNoConflict {
			t.Fatalf("policy-a condition after delete = %+v, want PolicyConflict=False (%s)", cond, constants.PolicyConflictReasonNoConflict)
		}
		if len(gotA.Status.ConflictingTargets) != 0 {
			t.Errorf("policy-a ConflictingTargets = %v, want empty", gotA.Status.ConflictingTargets)
		}
		if gotA.Status.MatchedTargets == nil || *gotA.Status.MatchedTargets != 1 {
			t.Errorf("policy-a MatchedTargets = %v, want 1", gotA.Status.MatchedTargets)
		}

		// Confirm a Warning event was emitted on conflict and a Normal event on resolution.
		var sawWarning, sawResolved bool
		for _, ev := range recorder.RecordedEvents {
			if ev.Key.Name == "policy-a" && ev.EventType == corev1.EventTypeWarning && ev.Reason == constants.PolicyConflictCondition {
				sawWarning = true
			}
			if ev.Key.Name == "policy-a" && ev.EventType == corev1.EventTypeNormal && ev.Reason == constants.PolicyConflictReasonNoConflict {
				sawResolved = true
			}
		}
		if !sawWarning || !sawResolved {
			t.Errorf("expected Warning and Normal resolution events for policy-a, got %+v", recorder.RecordedEvents)
		}
	})

	t.Run("changing target labels resolves conflict on both targetRef and targetSelector policies", func(t *testing.T) {
		cqOld := &kueuebeta.ClusterQueue{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "gpu-cq",
				Labels: map[string]string{"tier": "gpu"},
			},
		}
		policyRef := makeRefPolicy("policy-ref", kueuealpha.PolicyTargetKindClusterQueue, "", "gpu-cq", kueuealpha.EnforcementModeEnforce)
		policySel := makeSelectorPolicy("policy-sel", kueuealpha.PolicyTargetKindClusterQueue, map[string]string{"tier": "gpu"}, kueuealpha.EnforcementModeEnforce)

		cl := buildTestClient(t, interceptor.Funcs{}, cqOld, policyRef, policySel)
		rec := NewReconciler(cl, nil)

		for _, name := range []string{"policy-ref", "policy-sel"} {
			if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: name}}); err != nil {
				t.Fatalf("Reconcile(%q) failed: %v", name, err)
			}
		}
		if !apimeta.IsStatusConditionTrue(getPolicy(ctx, t, cl, "policy-ref").Status.Conditions, constants.PolicyConflictCondition) {
			t.Fatal("policy-ref should be in PolicyConflict=True before label update")
		}
		if !apimeta.IsStatusConditionTrue(getPolicy(ctx, t, cl, "policy-sel").Status.Conditions, constants.PolicyConflictCondition) {
			t.Fatal("policy-sel should be in PolicyConflict=True before label update")
		}

		// Update ClusterQueue labels so policy-sel no longer matches.
		cqNew := cqOld.DeepCopy()
		cqNew.Labels = map[string]string{"tier": "cpu"}
		if err := cl.Update(ctx, cqNew); err != nil {
			t.Fatalf("Update ClusterQueue failed: %v", err)
		}

		// Verify targetEventHandler enqueues BOTH policy-ref and policy-sel on label update.
		th := &targetEventHandler{client: cl, log: rec.log, kind: kueuealpha.PolicyTargetKindClusterQueue}
		q := &recordingQueue{}
		th.Update(ctx, event.UpdateEvent{ObjectOld: cqOld, ObjectNew: cqNew}, q)
		if diff := cmp.Diff([]string{"policy-ref", "policy-sel"}, q.names()); diff != "" {
			t.Fatalf("targetEventHandler.Update() enqueued mismatch (-want +got):\n%s", diff)
		}

		// Reconcile every enqueued policy.
		for _, req := range q.items {
			if _, err := rec.Reconcile(ctx, req); err != nil {
				t.Fatalf("Reconcile(%q) after label update failed: %v", req.Name, err)
			}
		}

		gotRef := getPolicy(ctx, t, cl, "policy-ref")
		if !apimeta.IsStatusConditionFalse(gotRef.Status.Conditions, constants.PolicyConflictCondition) {
			t.Errorf("policy-ref PolicyConflict condition = %+v, want False", gotRef.Status.Conditions)
		}
		if gotRef.Status.MatchedTargets == nil || *gotRef.Status.MatchedTargets != 1 {
			t.Errorf("policy-ref MatchedTargets = %v, want 1", gotRef.Status.MatchedTargets)
		}

		gotSel := getPolicy(ctx, t, cl, "policy-sel")
		if !apimeta.IsStatusConditionFalse(gotSel.Status.Conditions, constants.PolicyConflictCondition) {
			t.Errorf("policy-sel PolicyConflict condition = %+v, want False", gotSel.Status.Conditions)
		}
		if gotSel.Status.MatchedTargets == nil || *gotSel.Status.MatchedTargets != 0 {
			t.Errorf("policy-sel MatchedTargets = %v, want 0", gotSel.Status.MatchedTargets)
		}
	})
}

func TestWalltimePolicyReconcileNoSpuriousStatusPatches(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	ctx := context.Background()

	var patchCount atomic.Int32
	cq := &kueuebeta.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "gpu-cq"}}
	policy := makeRefPolicy("policy-solo", kueuealpha.PolicyTargetKindClusterQueue, "", "gpu-cq", kueuealpha.EnforcementModeEnforce)

	cl := buildTestClient(t, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			patchCount.Add(1)
			return c.Status().Patch(ctx, obj, patch, opts...)
		},
	}, cq, policy)

	fakeClock := testingclock.NewFakeClock(time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC))
	recorder := &utiltesting.EventRecorder{}
	rec := NewReconciler(cl, recorder, WithClock(fakeClock))

	// First reconcile writes initial PolicyConflict=False + MatchedTargets=1.
	if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "policy-solo"}}); err != nil {
		t.Fatalf("first Reconcile() failed: %v", err)
	}
	if got := patchCount.Load(); got != 1 {
		t.Fatalf("patchCount after first reconcile = %d, want 1", got)
	}
	if len(recorder.RecordedEvents) != 0 {
		t.Errorf("healthy initial reconcile emitted unexpected events: %+v", recorder.RecordedEvents)
	}

	// Advance clock and reconcile repeatedly: must emit zero additional patches.
	for i := range 5 {
		fakeClock.Step(5 * time.Minute)
		if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "policy-solo"}}); err != nil {
			t.Fatalf("repeat Reconcile #%d failed: %v", i+1, err)
		}
	}
	if got := patchCount.Load(); got != 1 {
		t.Errorf("patchCount after 5 repeat reconciles = %d, want 1 (no spurious status patches)", got)
	}

	// Conflicting policy must also emit exactly 1 status patch and 1 Warning event across repeated reconciles.
	var conflictPatchCount atomic.Int32
	clConflict := buildTestClient(t, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			conflictPatchCount.Add(1)
			return c.Status().Patch(ctx, obj, patch, opts...)
		},
	},
		&kueuebeta.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "gpu-cq"}},
		makeRefPolicy("policy-a", kueuealpha.PolicyTargetKindClusterQueue, "", "gpu-cq", kueuealpha.EnforcementModeEnforce),
		makeRefPolicy("policy-b", kueuealpha.PolicyTargetKindClusterQueue, "", "gpu-cq", kueuealpha.EnforcementModeEnforce),
	)
	conflictRecorder := &utiltesting.EventRecorder{}
	conflictRec := NewReconciler(clConflict, conflictRecorder, WithClock(fakeClock))

	for i := range 4 {
		fakeClock.Step(time.Minute)
		if _, err := conflictRec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "policy-a"}}); err != nil {
			t.Fatalf("conflicting Reconcile #%d failed: %v", i+1, err)
		}
	}
	if got := conflictPatchCount.Load(); got != 1 {
		t.Errorf("conflicting policy patchCount after 4 reconciles = %d, want 1", got)
	}
	if len(conflictRecorder.RecordedEvents) != 1 {
		t.Errorf("conflicting policy event count after 4 reconciles = %d, want 1", len(conflictRecorder.RecordedEvents))
	}
}

func TestWalltimePolicyReconcileBoundaryAndErrorPaths(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	ctx := context.Background()

	t.Run("not found policy returns nil without error", func(t *testing.T) {
		cl := buildTestClient(t, interceptor.Funcs{})
		rec := NewReconciler(cl, nil)
		if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "missing"}}); err != nil {
			t.Errorf("Reconcile(missing) error = %v, want nil", err)
		}
	})

	t.Run("nil client returns error", func(t *testing.T) {
		rec := NewReconciler(nil, nil)
		if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "any"}}); err == nil {
			t.Error("Reconcile() with nil client error = nil, want non-nil")
		}
	})

	t.Run("policy with empty spec sets PolicyConflict=False and MatchedTargets=0", func(t *testing.T) {
		empty := &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "empty-policy", Generation: 1},
		}
		cl := buildTestClient(t, interceptor.Funcs{}, empty)
		rec := NewReconciler(cl, nil)
		if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "empty-policy"}}); err != nil {
			t.Fatalf("Reconcile(empty-policy) unexpected error: %v", err)
		}
		got := getPolicy(ctx, t, cl, "empty-policy")
		if !apimeta.IsStatusConditionFalse(got.Status.Conditions, constants.PolicyConflictCondition) {
			t.Errorf("empty-policy PolicyConflict = %+v, want False", got.Status.Conditions)
		}
		if got.Status.MatchedTargets == nil || *got.Status.MatchedTargets != 0 {
			t.Errorf("empty-policy MatchedTargets = %v, want 0", got.Status.MatchedTargets)
		}
	})

	t.Run("policy with unsupported target kind fails closed", func(t *testing.T) {
		badKind := makeRefPolicy("bad-kind", kueuealpha.PolicyTargetKind("Unsupported"), "", "x", kueuealpha.EnforcementModeEnforce)
		cl := buildTestClient(t, interceptor.Funcs{}, badKind)
		rec := NewReconciler(cl, nil)
		if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "bad-kind"}}); err == nil {
			t.Fatal("Reconcile(bad-kind) error = nil, want error for unsupported target kind")
		}
	})

	t.Run("policy with both targetRef and targetSelector fails closed", func(t *testing.T) {
		bad := &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "bad-both"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetRef: &kueuealpha.PolicyTargetReference{
					Kind: kueuealpha.PolicyTargetKindClusterQueue,
					Name: "cq-1",
				},
				TargetSelector: &kueuealpha.PolicyTargetSelector{
					Kind: kueuealpha.PolicyTargetKindClusterQueue,
				},
			},
		}
		cl := buildTestClient(t, interceptor.Funcs{}, bad)
		rec := NewReconciler(cl, nil)
		if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "bad-both"}}); err == nil {
			t.Fatal("Reconcile(bad-both) error = nil, want error for mutually exclusive targetRef and targetSelector")
		}
	})

	t.Run("policy with malformed labelSelector fails closed even with zero targets", func(t *testing.T) {
		bad := &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "bad-sel"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetSelector: &kueuealpha.PolicyTargetSelector{
					Kind: kueuealpha.PolicyTargetKindClusterQueue,
					LabelSelector: metav1.LabelSelector{
						MatchExpressions: []metav1.LabelSelectorRequirement{
							{Key: "tier", Operator: metav1.LabelSelectorOperator("InvalidOp"), Values: []string{"gpu"}},
						},
					},
				},
			},
		}
		cl := buildTestClient(t, interceptor.Funcs{}, bad)
		rec := NewReconciler(cl, nil)
		if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "bad-sel"}}); err == nil {
			t.Fatal("Reconcile(bad-sel) error = nil, want error for invalid labelSelector")
		}
	})

	t.Run("terminating sibling policy is excluded from conflict detection", func(t *testing.T) {
		now := metav1.Now()
		cq := &kueuebeta.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "gpu-cq"}}
		active := makeRefPolicy("policy-active", kueuealpha.PolicyTargetKindClusterQueue, "", "gpu-cq", kueuealpha.EnforcementModeEnforce)
		terminating := makeRefPolicy("policy-terminating", kueuealpha.PolicyTargetKindClusterQueue, "", "gpu-cq", kueuealpha.EnforcementModeEnforce)
		terminating.DeletionTimestamp = &now
		terminating.Finalizers = []string{"test.kueue.x-k8s.io/hold"}

		cl := buildTestClient(t, interceptor.Funcs{}, cq, active, terminating)
		rec := NewReconciler(cl, nil)

		if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "policy-active"}}); err != nil {
			t.Fatalf("Reconcile(policy-active) failed: %v", err)
		}
		got := getPolicy(ctx, t, cl, "policy-active")
		if !apimeta.IsStatusConditionFalse(got.Status.Conditions, constants.PolicyConflictCondition) {
			t.Errorf("policy-active PolicyConflict = %+v, want False when sibling is terminating", got.Status.Conditions)
		}

		// Reconciling the terminating policy itself is a no-op.
		if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "policy-terminating"}}); err != nil {
			t.Fatalf("Reconcile(policy-terminating) failed: %v", err)
		}
	})

	t.Run("more than 256 conflicting targets caps ConflictingTargets and condition message length", func(t *testing.T) {
		const totalTargets = 300
		objs := make([]client.Object, 0, totalTargets+2)
		for i := range totalTargets {
			objs = append(objs, &kueuebeta.ClusterQueue{
				ObjectMeta: metav1.ObjectMeta{
					Name:   fmt.Sprintf("cq-%03d", i),
					Labels: map[string]string{"pool": "shared"},
				},
			})
		}
		objs = append(objs,
			makeSelectorPolicy("sel-a", kueuealpha.PolicyTargetKindClusterQueue, map[string]string{"pool": "shared"}, kueuealpha.EnforcementModeEnforce),
			makeSelectorPolicy("sel-b", kueuealpha.PolicyTargetKindClusterQueue, map[string]string{"pool": "shared"}, kueuealpha.EnforcementModeEnforce),
		)

		cl := buildTestClient(t, interceptor.Funcs{}, objs...)
		rec := NewReconciler(cl, nil)
		if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "sel-a"}}); err != nil {
			t.Fatalf("Reconcile(sel-a) failed: %v", err)
		}

		got := getPolicy(ctx, t, cl, "sel-a")
		if got.Status.MatchedTargets == nil || *got.Status.MatchedTargets != totalTargets {
			t.Errorf("MatchedTargets = %v, want %d", got.Status.MatchedTargets, totalTargets)
		}
		if len(got.Status.ConflictingTargets) != maxConflictingTargets {
			t.Errorf("len(ConflictingTargets) = %d, want %d", len(got.Status.ConflictingTargets), maxConflictingTargets)
		}
		if got.Status.ConflictingTargets[0] != "cq-000" {
			t.Errorf("ConflictingTargets[0] = %q, want %q", got.Status.ConflictingTargets[0], "cq-000")
		}
		cond := apimeta.FindStatusCondition(got.Status.Conditions, constants.PolicyConflictCondition)
		if cond == nil || cond.Status != metav1.ConditionTrue {
			t.Fatalf("PolicyConflict condition = %+v, want True", cond)
		}
		if len(cond.Message) > maxConditionMessageLength {
			t.Errorf("len(PolicyConflict.Message) = %d, exceeds max %d", len(cond.Message), maxConditionMessageLength)
		}
	})
}

func TestWalltimePolicyPredicatesAndHandlers(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	ctx := context.Background()

	t.Run("walltimePolicySpecPredicate ignores status-only updates", func(t *testing.T) {
		pred := walltimePolicySpecPredicate()
		oldWP := makeRefPolicy("p1", kueuealpha.PolicyTargetKindClusterQueue, "", "cq-1", kueuealpha.EnforcementModeEnforce)
		statusUpdatedWP := oldWP.DeepCopy()
		statusUpdatedWP.Status.MatchedTargets = ptr.To(int32(1))

		specUpdatedWP := oldWP.DeepCopy()
		specUpdatedWP.Spec.TargetRef.Name = "cq-2"

		if !pred.Create(event.CreateEvent{Object: oldWP}) {
			t.Error("Create should return true when feature gate enabled")
		}
		if pred.Update(event.UpdateEvent{ObjectOld: oldWP, ObjectNew: statusUpdatedWP}) {
			t.Error("Update should return false for status-only changes")
		}
		if !pred.Update(event.UpdateEvent{ObjectOld: oldWP, ObjectNew: specUpdatedWP}) {
			t.Error("Update should return true for spec changes")
		}
		if pred.Delete(event.DeleteEvent{Object: oldWP}) {
			t.Error("Delete should return false (siblings handled by siblingPolicyHandler)")
		}
	})

	t.Run("siblingPolicyHandler enqueues only same-kind siblings and both kinds on kind switch", func(t *testing.T) {
		cqP1 := makeRefPolicy("cq-p1", kueuealpha.PolicyTargetKindClusterQueue, "", "cq-1", kueuealpha.EnforcementModeEnforce)
		cqP2 := makeRefPolicy("cq-p2", kueuealpha.PolicyTargetKindClusterQueue, "", "cq-2", kueuealpha.EnforcementModeEnforce)
		lqP1 := makeRefPolicy("lq-p1", kueuealpha.PolicyTargetKindLocalQueue, "ns-a", "lq-1", kueuealpha.EnforcementModeEnforce)

		cl := buildTestClient(t, interceptor.Funcs{}, cqP1, cqP2, lqP1)
		h := &siblingPolicyHandler{client: cl, log: ctrl.Log.WithName("test")}

		// Create cq-p1 -> enqueues cq-p2 only (excludes self and lq-p1).
		q := &recordingQueue{}
		h.Create(ctx, event.CreateEvent{Object: cqP1}, q)
		if diff := cmp.Diff([]string{"cq-p2"}, q.names()); diff != "" {
			t.Errorf("Create() enqueued mismatch (-want +got):\n%s", diff)
		}

		// Status-only update -> enqueues nothing.
		q = &recordingQueue{}
		cqP1Status := cqP1.DeepCopy()
		cqP1Status.Status.MatchedTargets = ptr.To(int32(1))
		h.Update(ctx, event.UpdateEvent{ObjectOld: cqP1, ObjectNew: cqP1Status}, q)
		if len(q.items) != 0 {
			t.Errorf("Update() on status-only change enqueued %v, want empty", q.names())
		}

		// Spec update switching target kind from ClusterQueue to LocalQueue -> enqueues both cq-p2 and lq-p1.
		q = &recordingQueue{}
		cqP1Switched := makeRefPolicy("cq-p1", kueuealpha.PolicyTargetKindLocalQueue, "ns-a", "lq-1", kueuealpha.EnforcementModeEnforce)
		h.Update(ctx, event.UpdateEvent{ObjectOld: cqP1, ObjectNew: cqP1Switched}, q)
		if diff := cmp.Diff([]string{"cq-p2", "lq-p1"}, q.names()); diff != "" {
			t.Errorf("Update() on kind switch enqueued mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("targetEventHandler ignores non-label updates and enqueues matching policies across all target kinds", func(t *testing.T) {
		cqRef := makeRefPolicy("cq-ref", kueuealpha.PolicyTargetKindClusterQueue, "", "cq-1", kueuealpha.EnforcementModeEnforce)
		cqSel := makeSelectorPolicy("cq-sel", kueuealpha.PolicyTargetKindClusterQueue, map[string]string{"tier": "gpu"}, kueuealpha.EnforcementModeEnforce)
		cqOther := makeRefPolicy("cq-other", kueuealpha.PolicyTargetKindClusterQueue, "", "cq-2", kueuealpha.EnforcementModeEnforce)
		cohortSel := makeSelectorPolicy("cohort-sel", kueuealpha.PolicyTargetKindCohort, map[string]string{"org": "ml"}, kueuealpha.EnforcementModeEnforce)
		lqSel := makeSelectorPolicy("lq-sel", kueuealpha.PolicyTargetKindLocalQueue, map[string]string{"team": "a"}, kueuealpha.EnforcementModeEnforce)
		wpcSel := makeSelectorPolicy("wpc-sel", kueuealpha.PolicyTargetKindWorkloadPriorityClass, map[string]string{"qos": "high"}, kueuealpha.EnforcementModeEnforce)

		cl := buildTestClient(t, interceptor.Funcs{}, cqRef, cqSel, cqOther, cohortSel, lqSel, wpcSel)
		cqHandler := &targetEventHandler{client: cl, log: ctrl.Log.WithName("test"), kind: kueuealpha.PolicyTargetKindClusterQueue}

		cq := &kueuebeta.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "cq-1", Labels: map[string]string{"tier": "gpu"}}}

		// Create -> enqueues cq-ref and cq-sel, not cq-other.
		q := &recordingQueue{}
		cqHandler.Create(ctx, event.CreateEvent{Object: cq}, q)
		if diff := cmp.Diff([]string{"cq-ref", "cq-sel"}, q.names()); diff != "" {
			t.Errorf("ClusterQueue Create() enqueued mismatch (-want +got):\n%s", diff)
		}

		// Update with unchanged labels (e.g., status change) -> enqueues nothing.
		q = &recordingQueue{}
		cqSameLabels := cq.DeepCopy()
		cqSameLabels.Status.AdmittedWorkloads = 5
		cqHandler.Update(ctx, event.UpdateEvent{ObjectOld: cq, ObjectNew: cqSameLabels}, q)
		if len(q.items) != 0 {
			t.Errorf("ClusterQueue Update() with unchanged labels enqueued %v, want empty", q.names())
		}

		// Delete -> enqueues cq-ref and cq-sel.
		q = &recordingQueue{}
		cqHandler.Delete(ctx, event.DeleteEvent{Object: cq}, q)
		if diff := cmp.Diff([]string{"cq-ref", "cq-sel"}, q.names()); diff != "" {
			t.Errorf("ClusterQueue Delete() enqueued mismatch (-want +got):\n%s", diff)
		}

		// Verify Cohort, LocalQueue, and WorkloadPriorityClass handlers map cleanly.
		cohortHandler := &targetEventHandler{client: cl, log: ctrl.Log.WithName("test"), kind: kueuealpha.PolicyTargetKindCohort}
		q = &recordingQueue{}
		cohortHandler.Create(ctx, event.CreateEvent{Object: &kueuealpha.Cohort{ObjectMeta: metav1.ObjectMeta{Name: "c1", Labels: map[string]string{"org": "ml"}}}}, q)
		if diff := cmp.Diff([]string{"cohort-sel"}, q.names()); diff != "" {
			t.Errorf("Cohort Create() enqueued mismatch (-want +got):\n%s", diff)
		}

		lqHandler := &targetEventHandler{client: cl, log: ctrl.Log.WithName("test"), kind: kueuealpha.PolicyTargetKindLocalQueue}
		q = &recordingQueue{}
		lqHandler.Create(ctx, event.CreateEvent{Object: &kueuebeta.LocalQueue{ObjectMeta: metav1.ObjectMeta{Namespace: "ns-a", Name: "lq1", Labels: map[string]string{"team": "a"}}}}, q)
		if diff := cmp.Diff([]string{"lq-sel"}, q.names()); diff != "" {
			t.Errorf("LocalQueue Create() enqueued mismatch (-want +got):\n%s", diff)
		}

		wpcHandler := &targetEventHandler{client: cl, log: ctrl.Log.WithName("test"), kind: kueuealpha.PolicyTargetKindWorkloadPriorityClass}
		q = &recordingQueue{}
		wpcHandler.Create(ctx, event.CreateEvent{Object: &kueuebeta.WorkloadPriorityClass{ObjectMeta: metav1.ObjectMeta{Name: "high", Labels: map[string]string{"qos": "high"}}}}, q)
		if diff := cmp.Diff([]string{"wpc-sel"}, q.names()); diff != "" {
			t.Errorf("WorkloadPriorityClass Create() enqueued mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestSetupWithManagerValidation(t *testing.T) {
	var _ func(*WalltimePolicyReconciler, ctrl.Manager) error = (*WalltimePolicyReconciler).SetupWithManager

	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	rec := NewReconciler(nil, nil, WithControllerName("custom-walltimepolicy"), WithLogger(ctrl.Log.WithName("test")))
	if rec.controllerName != "custom-walltimepolicy" {
		t.Errorf("controllerName = %q, want %q", rec.controllerName, "custom-walltimepolicy")
	}
	if err := rec.SetupWithManager(nil); err == nil {
		t.Fatal("SetupWithManager(nil) error = nil, want error when feature gate enabled")
	}
}

func TestHandlersAndPredicatesDisabledFeatureGate(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, false)
	ctx := context.Background()

	cq := &kueuebeta.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "cq-1", Labels: map[string]string{"tier": "gpu"}}}
	cqUpdated := cq.DeepCopy()
	cqUpdated.Labels = map[string]string{"tier": "cpu"}
	p1 := makeRefPolicy("p1", kueuealpha.PolicyTargetKindClusterQueue, "", "cq-1", kueuealpha.EnforcementModeEnforce)
	p2 := makeRefPolicy("p2", kueuealpha.PolicyTargetKindClusterQueue, "", "cq-1", kueuealpha.EnforcementModeEnforce)
	p1Updated := p1.DeepCopy()
	p1Updated.Spec.TargetRef.Name = "cq-2"

	cl := buildTestClient(t, interceptor.Funcs{}, cq, p1, p2)

	pred := walltimePolicySpecPredicate()
	if pred.Create(event.CreateEvent{Object: p1}) {
		t.Error("predicate.Create() = true when feature gate disabled, want false")
	}
	if pred.Update(event.UpdateEvent{ObjectOld: p1, ObjectNew: p1Updated}) {
		t.Error("predicate.Update() = true when feature gate disabled, want false")
	}
	if pred.Generic(event.GenericEvent{Object: p1}) {
		t.Error("predicate.Generic() = true when feature gate disabled, want false")
	}

	sh := &siblingPolicyHandler{client: cl, log: ctrl.Log.WithName("test")}
	q := &recordingQueue{}
	sh.Create(ctx, event.CreateEvent{Object: p1}, q)
	sh.Update(ctx, event.UpdateEvent{ObjectOld: p1, ObjectNew: p1Updated}, q)
	sh.Delete(ctx, event.DeleteEvent{Object: p1}, q)
	if len(q.items) != 0 {
		t.Errorf("siblingPolicyHandler enqueued %v when feature gate disabled, want empty", q.names())
	}

	th := &targetEventHandler{client: cl, log: ctrl.Log.WithName("test"), kind: kueuealpha.PolicyTargetKindClusterQueue}
	th.Create(ctx, event.CreateEvent{Object: cq}, q)
	th.Update(ctx, event.UpdateEvent{ObjectOld: cq, ObjectNew: cqUpdated}, q)
	th.Delete(ctx, event.DeleteEvent{Object: cq}, q)
	if len(q.items) != 0 {
		t.Errorf("targetEventHandler enqueued %v when feature gate disabled, want empty", q.names())
	}
}
