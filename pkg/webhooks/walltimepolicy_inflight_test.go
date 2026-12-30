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
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	controllerconsts "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/metrics"
	walltimeutil "sigs.k8s.io/kueue/pkg/util/walltime"
)

func TestWalltimePolicyWebhookInFlightLimit(t *testing.T) {
	ctx := context.Background()
	wh := &WalltimePolicyWebhook{}

	t.Run("disabled InFlightResourceTimeQuotas gate rejects create and update adding inFlightLimit", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, false)

		wp := makeValidWalltimePolicy("inflight-disabled")
		wp.Spec.InFlightLimit = []kueuealpha.ResourceTimeLimit{
			{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 7372800},
		}

		if _, err := wh.ValidateCreate(ctx, wp); err == nil {
			t.Fatal("ValidateCreate() error = nil, want forbidden error when InFlightResourceTimeQuotas is disabled")
		} else if !strings.Contains(err.Error(), string(features.InFlightResourceTimeQuotas)) {
			t.Errorf("ValidateCreate() error = %q, want mention of %q", err.Error(), features.InFlightResourceTimeQuotas)
		}

		base := makeValidWalltimePolicy("inflight-disabled")
		if _, err := wh.ValidateUpdate(ctx, base, wp); err == nil {
			t.Fatal("ValidateUpdate() error = nil, want forbidden error when adding inFlightLimit with gate disabled")
		}

		// Rollback safety: updating enforcementMode while preserving unchanged existing inFlightLimit succeeds.
		rollback := wp.DeepCopy()
		rollback.Spec.EnforcementMode = ptr.To(kueuealpha.EnforcementModeAudit)
		if _, err := wh.ValidateUpdate(ctx, wp, rollback); err != nil {
			t.Errorf("ValidateUpdate() rollback with unchanged inFlightLimit failed: %v", err)
		}

		// Clearing inFlightLimit while gate is disabled succeeds.
		cleared := wp.DeepCopy()
		cleared.Spec.InFlightLimit = nil
		if _, err := wh.ValidateUpdate(ctx, wp, cleared); err != nil {
			t.Errorf("ValidateUpdate() clearing inFlightLimit failed: %v", err)
		}
	})

	t.Run("enabled gate validates inFlightLimit invariants", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)

		base := makeValidWalltimePolicy("inflight-valid")
		cases := []struct {
			name            string
			mutate          func(*kueuealpha.WalltimePolicy)
			wantErrContains string
		}{
			{
				name: "valid inFlightLimit with duration.defaultSeconds",
				mutate: func(wp *kueuealpha.WalltimePolicy) {
					wp.Spec.InFlightLimit = []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 7372800},
						{Name: corev1.ResourceCPU, LimitSeconds: 86400},
					}
				},
			},
			{
				name: "valid 64 entries boundary",
				mutate: func(wp *kueuealpha.WalltimePolicy) {
					wp.Spec.InFlightLimit = makeMaxPerJobEntries(64)
				},
			},
			{
				name: "reject missing duration when inFlightLimit is set",
				mutate: func(wp *kueuealpha.WalltimePolicy) {
					wp.Spec.Duration = nil
					wp.Spec.InFlightLimit = []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 7372800},
					}
				},
				wantErrContains: "duration.defaultSeconds must be set when inFlightLimit is configured",
			},
			{
				name: "reject missing duration.defaultSeconds when inFlightLimit is set",
				mutate: func(wp *kueuealpha.WalltimePolicy) {
					wp.Spec.Duration.DefaultSeconds = nil
					wp.Spec.InFlightLimit = []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 7372800},
					}
				},
				wantErrContains: "defaultSeconds must be set when inFlightLimit is configured",
			},
			{
				name: "reject 65 entries exceeding MaxItems",
				mutate: func(wp *kueuealpha.WalltimePolicy) {
					wp.Spec.InFlightLimit = makeMaxPerJobEntries(65)
				},
				wantErrContains: "must have at most 64 items",
			},
			{
				name: "reject duplicate resource name",
				mutate: func(wp *kueuealpha.WalltimePolicy) {
					wp.Spec.InFlightLimit = []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceCPU, LimitSeconds: 3600},
						{Name: corev1.ResourceCPU, LimitSeconds: 7200},
					}
				},
				wantErrContains: "Duplicate value",
			},
			{
				name: "reject zero limitSeconds",
				mutate: func(wp *kueuealpha.WalltimePolicy) {
					wp.Spec.InFlightLimit = []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceCPU, LimitSeconds: 0},
					}
				},
				wantErrContains: "must be greater than 0",
			},
			{
				name: "reject negative limitSeconds",
				mutate: func(wp *kueuealpha.WalltimePolicy) {
					wp.Spec.InFlightLimit = []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceCPU, LimitSeconds: -10},
					}
				},
				wantErrContains: "must be greater than 0",
			},
			{
				name: "reject empty resource name",
				mutate: func(wp *kueuealpha.WalltimePolicy) {
					wp.Spec.InFlightLimit = []kueuealpha.ResourceTimeLimit{
						{Name: "", LimitSeconds: 3600},
					}
				},
				wantErrContains: "resource name must be specified",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				wp := makeValidWalltimePolicy("inflight-case")
				tc.mutate(wp)

				_, createErr := wh.ValidateCreate(ctx, wp)
				_, updateErr := wh.ValidateUpdate(ctx, base, wp)
				if tc.wantErrContains == "" {
					if createErr != nil {
						t.Errorf("ValidateCreate() unexpected error: %v", createErr)
					}
					if updateErr != nil {
						t.Errorf("ValidateUpdate() unexpected error: %v", updateErr)
					}
					return
				}
				if createErr == nil || !strings.Contains(createErr.Error(), tc.wantErrContains) {
					t.Errorf("ValidateCreate() error = %v, want substring %q", createErr, tc.wantErrContains)
				}
				if updateErr == nil || !strings.Contains(updateErr.Error(), tc.wantErrContains) {
					t.Errorf("ValidateUpdate() error = %v, want substring %q", updateErr, tc.wantErrContains)
				}
			})
		}
	})
}

func TestWorkloadWebhookInFlightLimitNonNilEnforcement(t *testing.T) {
	ctx := context.Background()

	t.Run("rejects nil maximumExecutionTimeSeconds when Enforce inFlightLimit applies and gate enabled", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
		resetWalltimeDecisionMetrics(t)

		eval := &fakeWalltimeEvaluator{
			result: walltimeutil.EvaluationResult{
				EnforcementMode:          walltimeutil.EnforcementModeEnforce,
				DecisionOutcome:          walltimeutil.DecisionOutcomeDefaulted,
				DefaultedWalltimeSeconds: ptr.To[int32](14400),
				InFlightLimitEnforced:    true,
				InFlightLimitPolicyNames: []string{"tenant-inflight"},
			},
		}
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(eval))

		wl := makeQueueWorkload().Obj()
		if _, err := wh.ValidateCreate(ctx, wl); err == nil {
			t.Fatal("ValidateCreate() error = nil, want rejection for nil maximumExecutionTimeSeconds")
		} else if !strings.Contains(err.Error(), "maximumExecutionTimeSeconds") {
			t.Errorf("ValidateCreate() error = %q, want mention of maximumExecutionTimeSeconds", err.Error())
		}

		// Clearing maximumExecutionTimeSeconds on update must also be rejected.
		oldWL := makeQueueWorkload().MaximumExecutionTimeSeconds(3600).Obj()
		newWL := oldWL.DeepCopy()
		newWL.Spec.MaximumExecutionTimeSeconds = nil
		if _, err := wh.ValidateUpdate(ctx, oldWL, newWL); err == nil {
			t.Fatal("ValidateUpdate() error = nil, want rejection when clearing maximumExecutionTimeSeconds")
		}

		if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues(
			"tenant-inflight",
			walltimeutil.EnforcementModeEnforce,
			walltimeMetricActionReject,
			controllerconsts.InFlightWalltimeLimitExceeded,
		)); got != 2 {
			t.Errorf("reject decision metric = %v, want 2", got)
		}
	})

	t.Run("allows non-nil maximumExecutionTimeSeconds under Enforce inFlightLimit", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
		resetWalltimeDecisionMetrics(t)

		eval := &fakeWalltimeEvaluator{
			result: walltimeutil.EvaluationResult{
				EnforcementMode:          walltimeutil.EnforcementModeEnforce,
				DecisionOutcome:          walltimeutil.DecisionOutcomeAllow,
				EffectiveWalltimeSeconds: ptr.To[int32](3600),
				InFlightLimitEnforced:    true,
				InFlightLimitPolicyNames: []string{"tenant-inflight"},
			},
		}
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(eval))

		wl := makeQueueWorkload().MaximumExecutionTimeSeconds(3600).Obj()
		if _, err := wh.ValidateCreate(ctx, wl); err != nil {
			t.Errorf("ValidateCreate() unexpected error: %v", err)
		}
	})

	t.Run("does not reject nil maximumExecutionTimeSeconds when InFlightResourceTimeQuotas gate is disabled", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, false)
		resetWalltimeDecisionMetrics(t)

		eval := &fakeWalltimeEvaluator{
			result: walltimeutil.EvaluationResult{
				EnforcementMode:          walltimeutil.EnforcementModeEnforce,
				DecisionOutcome:          walltimeutil.DecisionOutcomeAllow,
				InFlightLimitEnforced:    true,
				InFlightLimitPolicyNames: []string{"tenant-inflight"},
			},
		}
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(eval))

		wl := makeQueueWorkload().Obj()
		if _, err := wh.ValidateCreate(ctx, wl); err != nil {
			t.Errorf("ValidateCreate() unexpected error with gate disabled: %v", err)
		}
	})

	t.Run("allows nil maximumExecutionTimeSeconds under Audit-only inFlightLimit", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
		resetWalltimeDecisionMetrics(t)

		eval := &fakeWalltimeEvaluator{
			result: walltimeutil.EvaluationResult{
				EnforcementMode:       walltimeutil.EnforcementModeAudit,
				DecisionOutcome:       walltimeutil.DecisionOutcomeAudit,
				InFlightLimitEnforced: false,
			},
		}
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(eval))

		wl := makeQueueWorkload().Obj()
		if _, err := wh.ValidateCreate(ctx, wl); err != nil {
			t.Errorf("ValidateCreate() unexpected error in Audit mode: %v", err)
		}
	})
}
