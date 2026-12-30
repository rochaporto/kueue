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

package webhooks

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	kueueconstants "sigs.k8s.io/kueue/pkg/constants"
	controllerconsts "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	hierarchywalltime "sigs.k8s.io/kueue/pkg/hierarchy/walltime"
	"sigs.k8s.io/kueue/pkg/metrics"
	testingutil "sigs.k8s.io/kueue/pkg/util/testing"
)

func newTestWalltimeResolver(t *testing.T, objs ...client.Object) *hierarchywalltime.Resolver {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := kueue.AddToScheme(scheme); err != nil {
		t.Fatalf("kueue.AddToScheme: %v", err)
	}
	if err := kueuealpha.AddToScheme(scheme); err != nil {
		t.Fatalf("kueuealpha.AddToScheme: %v", err)
	}
	cli := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	return hierarchywalltime.NewResolver(cli)
}

func TestWorkloadWebhookInFlightLimitValidation(t *testing.T) {
	inFlightLimits := []kueuealpha.ResourceTimeLimit{
		{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 7372800},
	}

	lq := &kueue.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "h100-queue",
			Namespace: testWorkloadNamespace,
			Labels:    map[string]string{"tier": "standard"},
		},
		Spec: kueue.LocalQueueSpec{ClusterQueue: "gpu-cq"},
	}
	otherLQ := &kueue.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "ungoverned-queue",
			Namespace: testWorkloadNamespace,
			Labels:    map[string]string{"tier": "exempt"},
		},
		Spec: kueue.LocalQueueSpec{ClusterQueue: "other-cq"},
	}
	cq := &kueue.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "gpu-cq",
			Labels: map[string]string{"pool": "h100"},
		},
		Spec: kueue.ClusterQueueSpec{Cohort: "org-cohort"},
	}
	otherCQ := &kueue.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "other-cq"},
	}
	cohort := &kueuealpha.Cohort{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "org-cohort",
			Labels: map[string]string{"org": "ml"},
		},
	}
	wpc := &kueue.WorkloadPriorityClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "qos-standard",
			Labels: map[string]string{"qos": "standard"},
		},
		Value: 100,
	}

	enforceTargetRefPolicy := func(name string, ref *kueuealpha.PolicyTargetReference) *kueuealpha.WalltimePolicy {
		return &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
				TargetRef:       ref,
				Duration: &kueuealpha.DurationLimits{
					DefaultSeconds: ptr.To[int32](14400),
					MaxSeconds:     ptr.To[int32](172800),
				},
				InFlightLimit: inFlightLimits,
			},
		}
	}

	t.Run("rejects nil maximumExecutionTimeSeconds under Enforce targetRef across all target kinds", func(t *testing.T) {
		cases := []struct {
			name       string
			policyName string
			targetRef  *kueuealpha.PolicyTargetReference
			workload   func() *kueue.Workload
		}{
			{
				name:       "LocalQueue targetRef",
				policyName: "lq-inflight-policy",
				targetRef: &kueuealpha.PolicyTargetReference{
					Kind:      kueuealpha.PolicyTargetKindLocalQueue,
					Namespace: ptr.To(testWorkloadNamespace),
					Name:      "h100-queue",
				},
				workload: func() *kueue.Workload { return makeQueueWorkload().Obj() },
			},
			{
				name:       "ClusterQueue targetRef",
				policyName: "cq-inflight-policy",
				targetRef: &kueuealpha.PolicyTargetReference{
					Kind: kueuealpha.PolicyTargetKindClusterQueue,
					Name: "gpu-cq",
				},
				workload: func() *kueue.Workload { return makeQueueWorkload().Obj() },
			},
			{
				name:       "Cohort targetRef",
				policyName: "cohort-inflight-policy",
				targetRef: &kueuealpha.PolicyTargetReference{
					Kind: kueuealpha.PolicyTargetKindCohort,
					Name: "org-cohort",
				},
				workload: func() *kueue.Workload { return makeQueueWorkload().Obj() },
			},
			{
				name:       "WorkloadPriorityClass targetRef",
				policyName: "wpc-inflight-policy",
				targetRef: &kueuealpha.PolicyTargetReference{
					Kind: kueuealpha.PolicyTargetKindWorkloadPriorityClass,
					Name: "qos-standard",
				},
				workload: func() *kueue.Workload {
					return testingutil.MakeWorkload(testWorkloadName, testWorkloadNamespace).
						PriorityClass("qos-standard").
						PriorityClassSource(kueueconstants.WorkloadPriorityClassSource).
						Obj()
				},
			},
			{
				name:       "LocalQueue resolved from queue-name label",
				policyName: "lq-label-inflight-policy",
				targetRef: &kueuealpha.PolicyTargetReference{
					Kind:      kueuealpha.PolicyTargetKindLocalQueue,
					Namespace: ptr.To(testWorkloadNamespace),
					Name:      "h100-queue",
				},
				workload: func() *kueue.Workload {
					return testingutil.MakeWorkload(testWorkloadName, testWorkloadNamespace).
						Label(controllerconsts.QueueLabel, "h100-queue").
						Obj()
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
				features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
				resetWalltimeDecisionMetrics(t)

				policy := enforceTargetRefPolicy(tc.policyName, tc.targetRef)
				resolver := newTestWalltimeResolver(t, lq, cq, cohort, wpc, policy)
				wh := NewWorkloadWebhook(WithWalltimeEvaluator(resolver))

				wl := tc.workload()
				_, err := wh.ValidateCreate(context.Background(), wl)
				if err == nil {
					t.Fatalf("ValidateCreate() error = nil; want rejection for nil maximumExecutionTimeSeconds under %s", tc.policyName)
				}
				for _, wantSubstr := range []string{"spec.maximumExecutionTimeSeconds", tc.policyName, "inFlightLimit"} {
					if !strings.Contains(err.Error(), wantSubstr) {
						t.Errorf("ValidateCreate() error = %q; want substring %q", err.Error(), wantSubstr)
					}
				}
				if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues(tc.policyName, "Enforce", "reject", "InFlightLimit")); got != 1 {
					t.Errorf("InFlightLimit reject metric = %v; want 1", got)
				}
				if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("unknown", "Enforce", "default", "DefaultTime")); got != 0 {
					t.Errorf("DefaultTime metric on rejected nil workload = %v; want 0", got)
				}
			})
		}
	})

	t.Run("rejects nil maximumExecutionTimeSeconds under Enforce targetSelector and allows non-matching queue", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
		resetWalltimeDecisionMetrics(t)

		selectorPolicy := &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "standard-tenant-queues"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
				TargetSelector: &kueuealpha.PolicyTargetSelector{
					Kind: kueuealpha.PolicyTargetKindLocalQueue,
					LabelSelector: metav1.LabelSelector{
						MatchLabels: map[string]string{"tier": "standard"},
					},
				},
				Duration: &kueuealpha.DurationLimits{
					DefaultSeconds: ptr.To[int32](14400),
				},
				InFlightLimit: inFlightLimits,
			},
		}
		resolver := newTestWalltimeResolver(t, lq, otherLQ, cq, otherCQ, selectorPolicy)
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(resolver))

		// Matching LocalQueue with nil maximumExecutionTimeSeconds -> rejected.
		if _, err := wh.ValidateCreate(context.Background(), makeQueueWorkload().Obj()); err == nil {
			t.Fatal("ValidateCreate() error = nil; want rejection for targetSelector-matched Enforce inFlightLimit")
		} else if !strings.Contains(err.Error(), "standard-tenant-queues") || !strings.Contains(err.Error(), "spec.maximumExecutionTimeSeconds") {
			t.Errorf("ValidateCreate() error = %q; want policy name and field path", err.Error())
		}

		// Matching LocalQueue with explicit maximumExecutionTimeSeconds -> allowed.
		bounded := makeQueueWorkload().MaximumExecutionTimeSeconds(7200).Obj()
		if warnings, err := wh.ValidateCreate(context.Background(), bounded); err != nil || len(warnings) != 0 {
			t.Errorf("ValidateCreate() bounded workload = (%v, %v); want (nil, nil)", warnings, err)
		}

		// Non-matching LocalQueue with nil maximumExecutionTimeSeconds -> allowed.
		exempt := testingutil.MakeWorkload(testWorkloadName, testWorkloadNamespace).Queue("ungoverned-queue").Obj()
		if warnings, err := wh.ValidateCreate(context.Background(), exempt); err != nil || len(warnings) != 0 {
			t.Errorf("ValidateCreate() ungoverned workload = (%v, %v); want (nil, nil)", warnings, err)
		}
	})

	t.Run("multiple governing Enforce inFlightLimit policies are all named in error and recorded in metrics", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
		resetWalltimeDecisionMetrics(t)

		lqPolicy := enforceTargetRefPolicy("lq-inflight", &kueuealpha.PolicyTargetReference{
			Kind:      kueuealpha.PolicyTargetKindLocalQueue,
			Namespace: ptr.To(testWorkloadNamespace),
			Name:      "h100-queue",
		})
		cqPolicy := enforceTargetRefPolicy("cq-inflight", &kueuealpha.PolicyTargetReference{
			Kind: kueuealpha.PolicyTargetKindClusterQueue,
			Name: "gpu-cq",
		})
		resolver := newTestWalltimeResolver(t, lq, cq, lqPolicy, cqPolicy)
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(resolver))

		_, err := wh.ValidateCreate(context.Background(), makeQueueWorkload().Obj())
		if err == nil {
			t.Fatal("ValidateCreate() error = nil; want rejection")
		}
		if !strings.Contains(err.Error(), "lq-inflight") || !strings.Contains(err.Error(), "cq-inflight") {
			t.Errorf("ValidateCreate() error = %q; want both governing policy names", err.Error())
		}
		if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("lq-inflight", "Enforce", "reject", "InFlightLimit")); got != 1 {
			t.Errorf("lq-inflight reject metric = %v; want 1", got)
		}
		if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("cq-inflight", "Enforce", "reject", "InFlightLimit")); got != 1 {
			t.Errorf("cq-inflight reject metric = %v; want 1", got)
		}
	})

	t.Run("chained Default then ValidateCreate injects duration.defaultSeconds and admits workload under Enforce inFlightLimit", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
		resetWalltimeDecisionMetrics(t)

		policy := enforceTargetRefPolicy("lq-inflight-default", &kueuealpha.PolicyTargetReference{
			Kind:      kueuealpha.PolicyTargetKindLocalQueue,
			Namespace: ptr.To(testWorkloadNamespace),
			Name:      "h100-queue",
		})
		resolver := newTestWalltimeResolver(t, lq, cq, policy)
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(resolver))

		wl := makeQueueWorkload().Obj()
		if err := wh.Default(context.Background(), wl); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if !ptr.Equal(wl.Spec.MaximumExecutionTimeSeconds, ptr.To[int32](14400)) {
			t.Fatalf("after Default(), spec.maximumExecutionTimeSeconds = %v; want 14400", ptrVal(wl.Spec.MaximumExecutionTimeSeconds))
		}
		warnings, err := wh.ValidateCreate(context.Background(), wl)
		if err != nil {
			t.Fatalf("ValidateCreate() unexpected error after Default(): %v", err)
		}
		if len(warnings) != 1 || !strings.Contains(warnings[0], "applied default") {
			t.Errorf("ValidateCreate() warnings = %v; want applied default warning", warnings)
		}
		if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("lq-inflight-default", "Enforce", "reject", "InFlightLimit")); got != 0 {
			t.Errorf("InFlightLimit reject metric = %v; want 0", got)
		}
	})

	t.Run("ValidateUpdate rejects clearing maximumExecutionTimeSeconds to nil or moving nil workload into Enforce inFlightLimit queue", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
		resetWalltimeDecisionMetrics(t)

		policy := enforceTargetRefPolicy("lq-inflight-update", &kueuealpha.PolicyTargetReference{
			Kind:      kueuealpha.PolicyTargetKindLocalQueue,
			Namespace: ptr.To(testWorkloadNamespace),
			Name:      "h100-queue",
		})
		resolver := newTestWalltimeResolver(t, lq, otherLQ, cq, otherCQ, policy)
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(resolver))

		// Clearing spec.maximumExecutionTimeSeconds to nil on pending workload -> rejected.
		oldBounded := makeQueueWorkload().MaximumExecutionTimeSeconds(7200).Obj()
		newNil := oldBounded.DeepCopy()
		newNil.Spec.MaximumExecutionTimeSeconds = nil
		if _, err := wh.ValidateUpdate(context.Background(), oldBounded, newNil); err == nil || !strings.Contains(err.Error(), "lq-inflight-update") {
			t.Errorf("ValidateUpdate() clearing max exec time err = %v; want rejection naming lq-inflight-update", err)
		}

		// Moving nil workload into Enforce inFlightLimit queue -> rejected.
		oldExempt := testingutil.MakeWorkload(testWorkloadName, testWorkloadNamespace).Queue("ungoverned-queue").Obj()
		newMoved := oldExempt.DeepCopy()
		newMoved.Spec.QueueName = "h100-queue"
		if _, err := wh.ValidateUpdate(context.Background(), oldExempt, newMoved); err == nil || !strings.Contains(err.Error(), "lq-inflight-update") {
			t.Errorf("ValidateUpdate() moving nil workload into governed queue err = %v; want rejection naming lq-inflight-update", err)
		}

		// Status-only update on already-admitted legacy nil workload -> allowed.
		legacyAdmittedOld := makeQueueWorkload().Obj()
		legacyAdmittedOld.Status.Conditions = []metav1.Condition{{
			Type:               kueue.WorkloadAdmitted,
			Status:             metav1.ConditionTrue,
			LastTransitionTime: metav1.Now(),
			Reason:             "Admitted",
		}}
		legacyAdmittedNew := legacyAdmittedOld.DeepCopy()
		legacyAdmittedNew.Status.Conditions = append(legacyAdmittedNew.Status.Conditions, metav1.Condition{
			Type:               kueue.WorkloadFinished,
			Status:             metav1.ConditionTrue,
			LastTransitionTime: metav1.Now(),
			Reason:             "Succeeded",
		})
		if warnings, err := wh.ValidateUpdate(context.Background(), legacyAdmittedOld, legacyAdmittedNew); err != nil || len(warnings) != 0 {
			t.Errorf("ValidateUpdate() status-only update on legacy admitted nil workload = (%v, %v); want (nil, nil)", warnings, err)
		}
	})

	t.Run("Audit inFlightLimit policy does not reject nil maximumExecutionTimeSeconds and emits audit warning and metric", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
		resetWalltimeDecisionMetrics(t)

		auditPolicy := &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "audit-inflight-policy"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeAudit),
				TargetRef: &kueuealpha.PolicyTargetReference{
					Kind:      kueuealpha.PolicyTargetKindLocalQueue,
					Namespace: ptr.To(testWorkloadNamespace),
					Name:      "h100-queue",
				},
				Duration: &kueuealpha.DurationLimits{
					DefaultSeconds: ptr.To[int32](14400),
				},
				InFlightLimit: inFlightLimits,
			},
		}
		resolver := newTestWalltimeResolver(t, lq, cq, auditPolicy)
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(resolver))

		warnings, err := wh.ValidateCreate(context.Background(), makeQueueWorkload().Obj())
		if err != nil {
			t.Fatalf("ValidateCreate() under Audit inFlightLimit unexpected error: %v", err)
		}
		foundInFlightAudit := false
		for _, w := range warnings {
			if strings.Contains(w, "[Audit]") && strings.Contains(w, "audit-inflight-policy") && strings.Contains(w, "inFlightLimit") {
				foundInFlightAudit = true
			}
		}
		if !foundInFlightAudit {
			t.Errorf("ValidateCreate() warnings = %v; want [Audit] warning mentioning audit-inflight-policy and inFlightLimit", warnings)
		}
		if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("audit-inflight-policy", "Audit", "reject", "InFlightLimit")); got != 1 {
			t.Errorf("Audit InFlightLimit metric = %v; want 1", got)
		}
	})

	t.Run("mixed Enforce non-inFlightLimit policy with Audit inFlightLimit policy does not reject nil maximumExecutionTimeSeconds", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
		resetWalltimeDecisionMetrics(t)

		enforceMaxOnly := &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "lq-enforce-max-only"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
				TargetRef: &kueuealpha.PolicyTargetReference{
					Kind:      kueuealpha.PolicyTargetKindLocalQueue,
					Namespace: ptr.To(testWorkloadNamespace),
					Name:      "h100-queue",
				},
				Duration: &kueuealpha.DurationLimits{
					MaxSeconds: ptr.To[int32](172800),
				},
			},
		}
		auditInFlight := &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "cq-audit-inflight"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeAudit),
				TargetRef: &kueuealpha.PolicyTargetReference{
					Kind: kueuealpha.PolicyTargetKindClusterQueue,
					Name: "gpu-cq",
				},
				Duration: &kueuealpha.DurationLimits{
					DefaultSeconds: ptr.To[int32](14400),
				},
				InFlightLimit: inFlightLimits,
			},
		}
		resolver := newTestWalltimeResolver(t, lq, cq, enforceMaxOnly, auditInFlight)
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(resolver))

		warnings, err := wh.ValidateCreate(context.Background(), makeQueueWorkload().Obj())
		if err != nil {
			t.Fatalf("ValidateCreate() unexpected error when only Audit policy sets inFlightLimit: %v", err)
		}
		foundAudit := false
		for _, w := range warnings {
			if strings.Contains(w, "[Audit]") && strings.Contains(w, "cq-audit-inflight") && strings.Contains(w, "inFlightLimit") {
				foundAudit = true
			}
		}
		if !foundAudit {
			t.Errorf("ValidateCreate() warnings = %v; want [Audit] warning for cq-audit-inflight", warnings)
		}
		if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("cq-audit-inflight", "Audit", "reject", "InFlightLimit")); got != 1 {
			t.Errorf("Audit InFlightLimit metric = %v; want 1", got)
		}
	})

	t.Run("disabled InFlightResourceTimeQuotas gate does not reject nil maximumExecutionTimeSeconds", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, false)
		resetWalltimeDecisionMetrics(t)

		policy := enforceTargetRefPolicy("lq-inflight-disabled", &kueuealpha.PolicyTargetReference{
			Kind:      kueuealpha.PolicyTargetKindLocalQueue,
			Namespace: ptr.To(testWorkloadNamespace),
			Name:      "h100-queue",
		})
		resolver := newTestWalltimeResolver(t, lq, cq, policy)
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(resolver))

		if _, err := wh.ValidateCreate(context.Background(), makeQueueWorkload().Obj()); err != nil {
			t.Fatalf("ValidateCreate() unexpected error when InFlightResourceTimeQuotas gate is disabled: %v", err)
		}
		if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("lq-inflight-disabled", "Enforce", "reject", "InFlightLimit")); got != 0 {
			t.Errorf("InFlightLimit reject metric when gate disabled = %v; want 0", got)
		}
	})

	t.Run("disabled WalltimePolicy prerequisite gate does not reject even if InFlightResourceTimeQuotas is true", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, false)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
		resetWalltimeDecisionMetrics(t)

		policy := enforceTargetRefPolicy("lq-inflight-prereq-off", &kueuealpha.PolicyTargetReference{
			Kind:      kueuealpha.PolicyTargetKindLocalQueue,
			Namespace: ptr.To(testWorkloadNamespace),
			Name:      "h100-queue",
		})
		resolver := newTestWalltimeResolver(t, lq, cq, policy)
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(resolver))

		if warnings, err := wh.ValidateCreate(context.Background(), makeQueueWorkload().Obj()); err != nil || len(warnings) != 0 {
			t.Fatalf("ValidateCreate() = (%v, %v); want (nil, nil) when WalltimePolicy is disabled", warnings, err)
		}
		if got := testutil.CollectAndCount(metrics.WalltimePolicyDecisionsTotal); got != 0 {
			t.Errorf("WalltimePolicyDecisionsTotal series count = %d; want 0", got)
		}
	})

	t.Run("cancelled context fails closed when resolving inFlightLimit policies", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
		resetWalltimeDecisionMetrics(t)

		policy := enforceTargetRefPolicy("lq-inflight-ctx", &kueuealpha.PolicyTargetReference{
			Kind:      kueuealpha.PolicyTargetKindLocalQueue,
			Namespace: ptr.To(testWorkloadNamespace),
			Name:      "h100-queue",
		})
		resolver := newTestWalltimeResolver(t, lq, cq, policy)
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(resolver))

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := wh.ValidateCreate(ctx, makeQueueWorkload().Obj()); !errors.Is(err, context.Canceled) {
			t.Errorf("ValidateCreate() with cancelled ctx err = %v; want context.Canceled", err)
		}
	})

	t.Run("unset enforcementMode defaults fail-closed to Enforce and walltime label alone without spec.maximumExecutionTimeSeconds is still rejected", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
		resetWalltimeDecisionMetrics(t)

		unsetModePolicy := &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "unset-mode-inflight"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetRef: &kueuealpha.PolicyTargetReference{
					Kind:      kueuealpha.PolicyTargetKindLocalQueue,
					Namespace: ptr.To(testWorkloadNamespace),
					Name:      "h100-queue",
				},
				Duration: &kueuealpha.DurationLimits{
					DefaultSeconds: ptr.To[int32](14400),
				},
				InFlightLimit: inFlightLimits,
			},
		}
		resolver := newTestWalltimeResolver(t, lq, cq, unsetModePolicy)
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(resolver))

		// Label present but spec.maximumExecutionTimeSeconds is nil (e.g. mutating webhook bypassed):
		// ValidateCreate must still reject because scheduler reads spec.maximumExecutionTimeSeconds.
		wlWithLabelOnly := makeQueueWorkload().Label(controllerconsts.WalltimeLabel, "2h").Obj()
		if _, err := wh.ValidateCreate(context.Background(), wlWithLabelOnly); err == nil || !strings.Contains(err.Error(), "unset-mode-inflight") {
			t.Errorf("ValidateCreate() with label only and nil spec.maximumExecutionTimeSeconds err = %v; want rejection naming unset-mode-inflight", err)
		}
		if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("unset-mode-inflight", "Enforce", "reject", "InFlightLimit")); got != 1 {
			t.Errorf("unset-mode-inflight Enforce reject metric = %v; want 1", got)
		}
	})

	t.Run("Audit-only inFlightLimit policy without duration emits only specific inFlightLimit audit warning and metric", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
		resetWalltimeDecisionMetrics(t)

		auditOnlyInFlight := &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "audit-inflight-only"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeAudit),
				TargetRef: &kueuealpha.PolicyTargetReference{
					Kind:      kueuealpha.PolicyTargetKindLocalQueue,
					Namespace: ptr.To(testWorkloadNamespace),
					Name:      "h100-queue",
				},
				InFlightLimit: inFlightLimits,
			},
		}
		resolver := newTestWalltimeResolver(t, lq, cq, auditOnlyInFlight)
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(resolver))

		warnings, err := wh.ValidateCreate(context.Background(), makeQueueWorkload().Obj())
		if err != nil {
			t.Fatalf("ValidateCreate() unexpected error: %v", err)
		}
		if len(warnings) != 1 || !strings.Contains(warnings[0], "audit-inflight-only") || !strings.Contains(warnings[0], "inFlightLimit") {
			t.Errorf("ValidateCreate() warnings = %v; want single specific [Audit] inFlightLimit warning", warnings)
		}
		if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("audit-inflight-only", "Audit", "reject", "InFlightLimit")); got != 1 {
			t.Errorf("Audit InFlightLimit metric = %v; want 1", got)
		}
		if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("unknown", "Audit", "audit", "AuditFinding")); got != 0 {
			t.Errorf("generic fallback AuditFinding metric = %v; want 0", got)
		}
	})

	t.Run("mixed Audit non-inFlightLimit policy with Enforce inFlightLimit policy still rejects nil maximumExecutionTimeSeconds", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
		resetWalltimeDecisionMetrics(t)

		auditMaxOnly := &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "lq-audit-max-only"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeAudit),
				TargetRef: &kueuealpha.PolicyTargetReference{
					Kind:      kueuealpha.PolicyTargetKindLocalQueue,
					Namespace: ptr.To(testWorkloadNamespace),
					Name:      "h100-queue",
				},
				Duration: &kueuealpha.DurationLimits{
					MaxSeconds: ptr.To[int32](172800),
				},
			},
		}
		enforceInFlight := enforceTargetRefPolicy("cq-enforce-inflight", &kueuealpha.PolicyTargetReference{
			Kind: kueuealpha.PolicyTargetKindClusterQueue,
			Name: "gpu-cq",
		})
		resolver := newTestWalltimeResolver(t, lq, cq, auditMaxOnly, enforceInFlight)
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(resolver))

		if _, err := wh.ValidateCreate(context.Background(), makeQueueWorkload().Obj()); err == nil || !strings.Contains(err.Error(), "cq-enforce-inflight") {
			t.Errorf("ValidateCreate() err = %v; want rejection naming cq-enforce-inflight", err)
		}
	})
}
