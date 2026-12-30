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
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueuebeta "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/constants"
)

func TestInFlightScopeKey(t *testing.T) {
	tests := map[string]struct {
		key           InFlightScopeKey
		wantValid     bool
		wantScopeName string
		wantString    string
	}{
		"localqueue valid": {
			key:           NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "team-ml", "h100"),
			wantValid:     true,
			wantScopeName: "team-ml/h100",
			wantString:    "LocalQueue:team-ml/h100",
		},
		"localqueue missing namespace invalid": {
			key:           NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "", "h100"),
			wantValid:     false,
			wantScopeName: "h100",
			wantString:    "LocalQueue:h100",
		},
		"clusterqueue normalizes namespace": {
			key:           NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "ignored-ns", "shared"),
			wantValid:     true,
			wantScopeName: "shared",
			wantString:    "ClusterQueue:shared",
		},
		"cohort valid": {
			key:           NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", "shared"),
			wantValid:     true,
			wantScopeName: "shared",
			wantString:    "Cohort:shared",
		},
		"workloadpriorityclass valid": {
			key:           NewInFlightScopeKey(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", "shared"),
			wantValid:     true,
			wantScopeName: "shared",
			wantString:    "WorkloadPriorityClass:shared",
		},
		"empty name invalid": {
			key:           NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", ""),
			wantValid:     false,
			wantScopeName: "",
			wantString:    "ClusterQueue:",
		},
		"unknown kind invalid": {
			key:           InFlightScopeKey{Kind: "Unknown", Name: "foo"},
			wantValid:     false,
			wantScopeName: "foo",
			wantString:    "Unknown:foo",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			if got := tc.key.Valid(); got != tc.wantValid {
				t.Errorf("Valid() = %v, want %v", got, tc.wantValid)
			}
			if got := tc.key.ScopeName(); got != tc.wantScopeName {
				t.Errorf("ScopeName() = %q, want %q", got, tc.wantScopeName)
			}
			if got := tc.key.String(); got != tc.wantString {
				t.Errorf("String() = %q, want %q", got, tc.wantString)
			}
		})
	}

	// Ensure identical names across distinct kinds never collide in String() keys.
	cqKey := NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", "shared")
	cohortKey := NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", "shared")
	wpcKey := NewInFlightScopeKey(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", "shared")
	if cqKey.String() == cohortKey.String() || cqKey.String() == wpcKey.String() || cohortKey.String() == wpcKey.String() {
		t.Fatalf("scope String() collided across kinds: cq=%q cohort=%q wpc=%q", cqKey, cohortKey, wpcKey)
	}
}

func TestTargetSelectorIndependentPerObjectScoping(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

	selectorPolicy := &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "standard-tenant-queues"},
		Spec: kueuealpha.WalltimePolicySpec{
			TargetSelector: &kueuealpha.PolicyTargetSelector{
				Kind:          kueuealpha.PolicyTargetKindLocalQueue,
				LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"tier": "standard"}},
			},
			Duration: &kueuealpha.DurationLimits{
				DefaultSeconds: ptr.To[int32](3600),
			},
			InFlightLimit: []kueuealpha.ResourceTimeLimit{
				{Name: testGPUResource, LimitSeconds: 36000}, // 10 GPU-hours per matched LocalQueue
			},
		},
	}

	cq := &kueuebeta.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "shared-cq"}}
	lqA := &kueuebeta.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "lq-a", Namespace: "team-a", Labels: map[string]string{"tier": "standard"}},
		Spec:       kueuebeta.LocalQueueSpec{ClusterQueue: "shared-cq"},
	}
	lqB := &kueuebeta.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "lq-b", Namespace: "team-b", Labels: map[string]string{"tier": "standard"}},
		Spec:       kueuebeta.LocalQueueSpec{ClusterQueue: "shared-cq"},
	}

	resolver := newFakeResolver(t, selectorPolicy, cq, lqA, lqB)

	policiesA, conflictsA, err := resolver.ResolveInFlightPolicies(context.Background(), "team-a", "lq-a", "")
	if err != nil || len(conflictsA) != 0 || len(policiesA) != 1 {
		t.Fatalf("ResolveInFlightPolicies(team-a/lq-a) = (%+v, %+v, %v), want 1 policy", policiesA, conflictsA, err)
	}
	policiesB, conflictsB, err := resolver.ResolveInFlightPolicies(context.Background(), "team-b", "lq-b", "")
	if err != nil || len(conflictsB) != 0 || len(policiesB) != 1 {
		t.Fatalf("ResolveInFlightPolicies(team-b/lq-b) = (%+v, %+v, %v), want 1 policy", policiesB, conflictsB, err)
	}

	wantScopeA := NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "team-a", "lq-a")
	wantScopeB := NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "team-b", "lq-b")
	if policiesA[0].Scope != wantScopeA || policiesB[0].Scope != wantScopeB {
		t.Fatalf("targetSelector scopes = (%v, %v), want (%v, %v)", policiesA[0].Scope, policiesB[0].Scope, wantScopeA, wantScopeB)
	}

	// Verify pure ResolveScopedInFlightPolicies matches Resolver output identically.
	pureA, pureConfA, err := ResolveScopedInFlightPolicies([]kueuealpha.WalltimePolicy{*selectorPolicy}, []PolicyTarget{
		{Scope: wantScopeA, Labels: lqA.Labels},
	})
	if err != nil || len(pureConfA) != 0 || len(pureA) != 1 || pureA[0].Scope != wantScopeA {
		t.Fatalf("ResolveScopedInFlightPolicies(A) = (%+v, %+v, %v), want scope %v", pureA, pureConfA, err, wantScopeA)
	}

	// Saturate team-a/lq-a with 36000 GPU-s (10 GPUs * 3600s).
	acc := NewInFlightAccounting()
	wlA := makeTestWorkload("team-a", "wl-a-running", "uid-a1", "lq-a", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("10")},
		1, ptr.To[int32](3600), nil, &now)
	acc.AddWorkload(wlA, []InFlightScopeKey{wantScopeA})

	// New workload in team-a/lq-a must be blocked.
	candA := makeTestWorkload("team-a", "wl-a-next", "uid-a2", "lq-a", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("1")},
		1, ptr.To[int32](600), nil, nil)
	resA := acc.Evaluate(candA, policiesA, now)
	if resA.Allowed || resA.Reason != constants.InFlightWalltimeLimitExceeded {
		t.Fatalf("Evaluate(team-a/lq-a saturated) = %+v, want blocked", resA)
	}

	// Sibling LocalQueue team-b/lq-b matching the SAME targetSelector policy has an independent budget -> ALLOWED!
	candB := makeTestWorkload("team-b", "wl-b-next", "uid-b1", "lq-b", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("10")},
		1, ptr.To[int32](3600), nil, nil)
	resB := acc.Evaluate(candB, policiesB, now)
	if !resB.Allowed {
		t.Fatalf("Evaluate(team-b/lq-b independent budget) = %+v, want Allowed=true", resB)
	}
}

func TestMultiScopeConjunctiveEvaluationAndResolver(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

	objs := []client.Object{
		&kueuealpha.Cohort{ObjectMeta: metav1.ObjectMeta{Name: "root-cohort"}},
		&kueuealpha.Cohort{
			ObjectMeta: metav1.ObjectMeta{Name: "child-cohort", Labels: map[string]string{"org": "ai"}},
			Spec:       kueuealpha.CohortSpec{Parent: "root-cohort"},
		},
		&kueuebeta.ClusterQueue{
			ObjectMeta: metav1.ObjectMeta{Name: "cq-h100"},
			Spec:       kueuebeta.ClusterQueueSpec{Cohort: "child-cohort"},
		},
		&kueuebeta.LocalQueue{
			ObjectMeta: metav1.ObjectMeta{Name: "lq-train", Namespace: "team-ml"},
			Spec:       kueuebeta.LocalQueueSpec{ClusterQueue: "cq-h100"},
		},
		&kueuebeta.WorkloadPriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: "qos-batch"},
			Value:      100,
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "pol-lq"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetRef:     &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindLocalQueue, Namespace: ptr.To("team-ml"), Name: "lq-train"},
				InFlightLimit: []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 10000}},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "pol-cq"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetRef:     &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindClusterQueue, Name: "cq-h100"},
				InFlightLimit: []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 20000}},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "pol-child-cohort"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetSelector: &kueuealpha.PolicyTargetSelector{
					Kind:          kueuealpha.PolicyTargetKindCohort,
					LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"org": "ai"}},
				},
				InFlightLimit: []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 30000}},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "pol-root-cohort"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetRef:     &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindCohort, Name: "root-cohort"},
				InFlightLimit: []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 40000}},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "pol-wpc"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetRef:     &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindWorkloadPriorityClass, Name: "qos-batch"},
				InFlightLimit: []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 15000}},
			},
		},
	}

	resolver := newFakeResolver(t, objs...)
	eff, err := resolver.Resolve(context.Background(), "team-ml", "lq-train", "qos-batch")
	if err != nil {
		t.Fatalf("Resolve() error: %v", err)
	}
	if !eff.HasEnforcedInFlightLimit() {
		t.Fatal("EffectivePolicy.HasEnforcedInFlightLimit() = false, want true")
	}

	hasEnforced, err := resolver.HasEnforcedInFlightLimit(context.Background(), "team-ml", "lq-train", "qos-batch")
	if err != nil || !hasEnforced {
		t.Fatalf("Resolver.HasEnforcedInFlightLimit() = (%v, %v), want (true, nil)", hasEnforced, err)
	}

	// Verify exact hierarchy order: LQ -> CQ -> child Cohort -> root Cohort -> WPC.
	wantOrder := []string{
		"LocalQueue:team-ml/lq-train",
		"ClusterQueue:cq-h100",
		"Cohort:child-cohort",
		"Cohort:root-cohort",
		"WorkloadPriorityClass:qos-batch",
	}
	if len(eff.InFlightPolicies) != len(wantOrder) {
		t.Fatalf("len(InFlightPolicies) = %d, want %d (%+v)", len(eff.InFlightPolicies), len(wantOrder), eff.InFlightPolicies)
	}
	for i, want := range wantOrder {
		if got := eff.InFlightPolicies[i].Scope.String(); got != want {
			t.Errorf("InFlightPolicies[%d].Scope = %q, want %q", i, got, want)
		}
	}

	// Saturate ONLY root-cohort (e.g. from another sibling CQ in root-cohort) and WPC.
	acc := NewInFlightAccounting()
	rootScope := NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", "root-cohort")
	wpcScope := NewInFlightScopeKey(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", "qos-batch")

	// Other CQ's workload consumes 39000 GPU-s in root-cohort and 14000 GPU-s in qos-batch.
	otherWL := makeTestWorkload("other-ns", "other-wl", "uid-other", "other-lq", "qos-batch",
		corev1.ResourceList{testGPUResource: resource.MustParse("39")},
		1, ptr.To[int32](1000), nil, &now)
	acc.AddWorkload(otherWL, []InFlightScopeKey{rootScope})

	wpcWL := makeTestWorkload("other-ns", "wpc-wl", "uid-wpc", "other-lq", "qos-batch",
		corev1.ResourceList{testGPUResource: resource.MustParse("14")},
		1, ptr.To[int32](1000), nil, &now)
	acc.AddWorkload(wpcWL, []InFlightScopeKey{wpcScope})

	// Candidate requests 2000 GPU-s (2 GPUs * 1000s): fits LQ, CQ, child-cohort,
	// but exceeds BOTH root-cohort (39000 + 2000 > 40000) AND WPC (14000 + 2000 > 15000).
	cand := makeTestWorkload("team-ml", "cand", "uid-cand", "lq-train", "qos-batch",
		corev1.ResourceList{testGPUResource: resource.MustParse("2")},
		1, ptr.To[int32](1000), nil, nil)

	res := acc.Evaluate(cand, eff.InFlightPolicies, now)
	if res.Allowed {
		t.Fatalf("Evaluate(conjunctive multi-scope) = Allowed, want denied")
	}
	if len(res.EnforceViolations) != 2 {
		t.Fatalf("len(EnforceViolations) = %d, want 2 (root-cohort + qos-batch): %+v", len(res.EnforceViolations), res.EnforceViolations)
	}
	if res.EnforceViolations[0].Scope != rootScope || res.EnforceViolations[1].Scope != wpcScope {
		t.Fatalf("unexpected violation scopes: %+v", res.EnforceViolations)
	}

	// Smaller candidate (1 GPU * 1000s = 1000 GPU-s) fits ALL 5 scopes conjunctively -> ALLOWED!
	candSmall := makeTestWorkload("team-ml", "cand-small", "uid-small", "lq-train", "qos-batch",
		corev1.ResourceList{testGPUResource: resource.MustParse("1")},
		1, ptr.To[int32](1000), nil, nil)
	resSmall := acc.Evaluate(candSmall, eff.InFlightPolicies, now)
	if !resSmall.Allowed {
		t.Fatalf("Evaluate(fits all 5 scopes) = %+v, want Allowed=true", resSmall)
	}
}

func TestHasEnforcedInFlightLimitAuditAndConflict(t *testing.T) {
	audit := kueuealpha.EnforcementModeAudit
	enforce := kueuealpha.EnforcementModeEnforce

	// Audit-only inFlightLimit -> HasEnforcedInFlightLimit == false.
	auditResolver := newFakeResolver(t,
		&kueuebeta.LocalQueue{ObjectMeta: metav1.ObjectMeta{Name: "lq-1", Namespace: "ns"}},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "p-audit"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: &audit,
				TargetRef:       &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindLocalQueue, Namespace: ptr.To("ns"), Name: "lq-1"},
				InFlightLimit:   []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 1000}},
			},
		},
	)
	has, err := auditResolver.HasEnforcedInFlightLimit(context.Background(), "ns", "lq-1", "")
	if err != nil || has {
		t.Fatalf("HasEnforcedInFlightLimit(Audit only) = (%v, %v), want (false, nil)", has, err)
	}

	// Enforce PolicyConflict -> fails closed with *PolicyConflictError.
	conflictResolver := newFakeResolver(t,
		&kueuebeta.LocalQueue{ObjectMeta: metav1.ObjectMeta{Name: "lq-1", Namespace: "ns"}},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "p-a"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: &enforce,
				TargetRef:       &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindLocalQueue, Namespace: ptr.To("ns"), Name: "lq-1"},
				InFlightLimit:   []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 1000}},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "p-b"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: &enforce,
				TargetRef:       &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindLocalQueue, Namespace: ptr.To("ns"), Name: "lq-1"},
				InFlightLimit:   []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 2000}},
			},
		},
	)
	has, err = conflictResolver.HasEnforcedInFlightLimit(context.Background(), "ns", "lq-1", "")
	if has || !errors.Is(err, ErrPolicyConflict) {
		t.Fatalf("HasEnforcedInFlightLimit(conflict) = (%v, %v), want (false, ErrPolicyConflict)", has, err)
	}
}

func TestEffectivePolicyInFlightImmutability(t *testing.T) {
	durMax := int32(7200)
	pol := &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "p-lq"},
		Spec: kueuealpha.WalltimePolicySpec{
			TargetRef: &kueuealpha.PolicyTargetReference{
				Kind:      kueuealpha.PolicyTargetKindLocalQueue,
				Namespace: ptr.To("ns"),
				Name:      "lq-1",
			},
			Duration: &kueuealpha.DurationLimits{MaxSeconds: &durMax},
			InFlightLimit: []kueuealpha.ResourceTimeLimit{
				{Name: testGPUResource, LimitSeconds: 36000},
				{Name: corev1.ResourceCPU, LimitSeconds: 72000},
			},
		},
	}

	eff := ResolveEffectivePolicy(PolicyHierarchy{LocalQueue: pol})
	// Mutate source policy after composition.
	durMax = 1
	pol.Spec.InFlightLimit[0].LimitSeconds = 1

	if len(eff.InFlightPolicies) != 1 {
		t.Fatalf("len(InFlightPolicies) = %d, want 1", len(eff.InFlightPolicies))
	}
	got := eff.InFlightPolicies[0]
	if got.DurationMaxSeconds == nil || *got.DurationMaxSeconds != 7200 {
		t.Fatalf("DurationMaxSeconds mutated to %v, want 7200", got.DurationMaxSeconds)
	}
	// Limits must be sorted deterministically by ResourceName: cpu < nvidia.com/gpu.
	if len(got.Limits) != 2 || got.Limits[0].Name != corev1.ResourceCPU || got.Limits[1].LimitSeconds != 36000 {
		t.Fatalf("unexpected/mutated Limits: %+v", got.Limits)
	}
}
