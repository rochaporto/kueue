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
	"math"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	"sigs.k8s.io/kueue/pkg/features"
)

func TestValidateWalltimePolicyInFlightLimit(t *testing.T) {
	specPath := field.NewPath("spec")
	durationPath := specPath.Child("duration")
	inFlightLimitPath := specPath.Child("inFlightLimit")

	testcases := []struct {
		name               string
		walltimeGate       bool
		inFlightGate       bool
		policy             *kueuealpha.WalltimePolicy
		wantErr            field.ErrorList
		wantDetailContains []string
	}{
		{
			name:         "valid inFlightLimit with duration.defaultSeconds via targetRef",
			walltimeGate: true,
			inFlightGate: true,
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "inflight-valid-ref"},
				Spec: kueuealpha.WalltimePolicySpec{
					EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind:      kueuealpha.PolicyTargetKindLocalQueue,
						Namespace: ptr.To("team-a"),
						Name:      "team-lq",
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds: ptr.To[int32](14400),
						MaxSeconds:     ptr.To[int32](172800),
					},
					InFlightLimit: []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 7372800},
						{Name: corev1.ResourceCPU, LimitSeconds: 1},
						{Name: corev1.ResourceMemory, LimitSeconds: math.MaxInt64},
					},
				},
			},
		},
		{
			name:         "valid inFlightLimit with targetSelector and Audit mode",
			walltimeGate: true,
			inFlightGate: true,
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "inflight-valid-sel-audit"},
				Spec: kueuealpha.WalltimePolicySpec{
					EnforcementMode: ptr.To(kueuealpha.EnforcementModeAudit),
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKindLocalQueue,
						LabelSelector: metav1.LabelSelector{
							MatchLabels: map[string]string{"tier": "standard"},
						},
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds: ptr.To[int32](3600),
					},
					InFlightLimit: []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 7372800},
					},
				},
			},
		},
		{
			name:         "valid inFlightLimit with exactly 64 entries and maxPerJob",
			walltimeGate: true,
			inFlightGate: true,
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "inflight-64"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "gpu-cq",
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds: ptr.To[int32](3600),
					},
					MaxPerJob: []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 1382400},
					},
					InFlightLimit: makeMaxPerJobEntries(64),
				},
			},
		},
		{
			name:         "inFlightLimit without duration block rejected at spec.duration",
			walltimeGate: true,
			inFlightGate: true,
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "inflight-no-duration"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "gpu-cq",
					},
					InFlightLimit: []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 7372800},
					},
				},
			},
			wantErr: field.ErrorList{
				field.Required(durationPath, ""),
			},
			wantDetailContains: []string{"duration.defaultSeconds", "inFlightLimit"},
		},
		{
			name:         "inFlightLimit with duration block but without defaultSeconds rejected at spec.duration.defaultSeconds",
			walltimeGate: true,
			inFlightGate: true,
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "inflight-no-default"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "gpu-cq",
					},
					Duration: &kueuealpha.DurationLimits{
						MaxSeconds: ptr.To[int32](172800),
					},
					InFlightLimit: []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 7372800},
					},
				},
			},
			wantErr: field.ErrorList{
				field.Required(durationPath.Child("defaultSeconds"), ""),
			},
			wantDetailContains: []string{"defaultSeconds", "inFlightLimit"},
		},
		{
			name:         "both maxPerJob and inFlightLimit without defaultSeconds emits a single spec.duration.defaultSeconds error",
			walltimeGate: true,
			inFlightGate: true,
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "both-no-default"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "gpu-cq",
					},
					Duration: &kueuealpha.DurationLimits{
						MaxSeconds: ptr.To[int32](172800),
					},
					MaxPerJob: []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 1382400},
					},
					InFlightLimit: []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 7372800},
					},
				},
			},
			wantErr: field.ErrorList{
				field.Required(durationPath.Child("defaultSeconds"), ""),
			},
			wantDetailContains: []string{"defaultSeconds", "maxPerJob", "inFlightLimit"},
		},
		{
			name:         "inFlightLimit empty name, invalid name, duplicate name, and non-positive limitSeconds",
			walltimeGate: true,
			inFlightGate: true,
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "inflight-bad-entries"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "gpu-cq",
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds: ptr.To[int32](3600),
					},
					InFlightLimit: []kueuealpha.ResourceTimeLimit{
						{Name: "", LimitSeconds: 0},
						{Name: "@gpu", LimitSeconds: -1},
						{Name: "nvidia.com/gpu", LimitSeconds: 100},
						{Name: "nvidia.com/gpu", LimitSeconds: math.MinInt64},
					},
				},
			},
			wantErr: field.ErrorList{
				field.Required(inFlightLimitPath.Index(0).Child("name"), ""),
				field.Invalid(inFlightLimitPath.Index(0).Child("limitSeconds"), int64(0), ""),
				field.Invalid(inFlightLimitPath.Index(1).Child("name"), "@gpu", ""),
				field.Invalid(inFlightLimitPath.Index(1).Child("limitSeconds"), int64(-1), ""),
				field.Duplicate(inFlightLimitPath.Index(3).Child("name"), "nvidia.com/gpu"),
				field.Invalid(inFlightLimitPath.Index(3).Child("limitSeconds"), int64(math.MinInt64), ""),
			},
		},
		{
			name:         "inFlightLimit exceeding 64 entries rejected",
			walltimeGate: true,
			inFlightGate: true,
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "inflight-too-many"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "gpu-cq",
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds: ptr.To[int32](3600),
					},
					InFlightLimit: makeMaxPerJobEntries(65),
				},
			},
			wantErr: field.ErrorList{
				field.TooMany(inFlightLimitPath, 65, 64),
			},
		},
		{
			name:         "inFlightLimit forbidden when InFlightResourceTimeQuotas gate is disabled",
			walltimeGate: true,
			inFlightGate: false,
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "inflight-gate-disabled"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "gpu-cq",
					},
					InFlightLimit: []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 7372800},
					},
				},
			},
			wantErr: field.ErrorList{
				field.Forbidden(inFlightLimitPath, ""),
			},
			wantDetailContains: []string{string(features.InFlightResourceTimeQuotas)},
		},
		{
			name:         "empty inFlightLimit allowed when InFlightResourceTimeQuotas gate is disabled",
			walltimeGate: true,
			inFlightGate: false,
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "inflight-empty-gate-disabled"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "gpu-cq",
					},
					InFlightLimit: []kueuealpha.ResourceTimeLimit{},
				},
			},
		},
		{
			name:         "WalltimePolicy prerequisite gate disabled rejects even if InFlightResourceTimeQuotas flag is true",
			walltimeGate: false,
			inFlightGate: true,
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "walltime-prereq-disabled"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "gpu-cq",
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds: ptr.To[int32](3600),
					},
					InFlightLimit: []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 7372800},
					},
				},
			},
			wantErr: field.ErrorList{
				field.Forbidden(specPath, ""),
			},
			wantDetailContains: []string{string(features.WalltimePolicy)},
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.WalltimePolicy, tc.walltimeGate)
			features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, tc.inFlightGate)

			gotErr := ValidateWalltimePolicy(tc.policy)
			if diff := cmp.Diff(tc.wantErr, gotErr, cmpopts.IgnoreFields(field.Error{}, "Detail", "BadValue")); diff != "" {
				t.Errorf("ValidateWalltimePolicy() mismatch (-want +got):\n%s", diff)
			}
			if len(tc.wantDetailContains) > 0 && len(gotErr) > 0 {
				agg := gotErr.ToAggregate().Error()
				for _, substr := range tc.wantDetailContains {
					if !strings.Contains(agg, substr) {
						t.Errorf("ValidateWalltimePolicy() error = %q, want substring %q", agg, substr)
					}
				}
			}
		})
	}
}

func TestWalltimePolicyWebhookInFlightLimitCreateAndUpdate(t *testing.T) {
	ctx := context.Background()
	wh := &WalltimePolicyWebhook{}

	makeInFlightPolicy := func(name string) *kueuealpha.WalltimePolicy {
		p := makeValidWalltimePolicy(name)
		p.Spec.InFlightLimit = []kueuealpha.ResourceTimeLimit{
			{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 7372800},
		}
		return p
	}

	t.Run("gate enabled admits valid create and update and rejects missing duration.defaultSeconds", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)

		valid := makeInFlightPolicy("valid-inflight")
		if warnings, err := wh.ValidateCreate(ctx, valid); err != nil || len(warnings) != 0 {
			t.Fatalf("ValidateCreate() = (%v, %v), want (nil, nil)", warnings, err)
		}

		base := makeValidWalltimePolicy("existing-policy")
		if warnings, err := wh.ValidateUpdate(ctx, base, valid); err != nil || len(warnings) != 0 {
			t.Fatalf("ValidateUpdate() adding valid inFlightLimit = (%v, %v), want (nil, nil)", warnings, err)
		}

		noDefault := valid.DeepCopy()
		noDefault.Spec.Duration.DefaultSeconds = nil
		if _, err := wh.ValidateCreate(ctx, noDefault); err == nil || !strings.Contains(err.Error(), "spec.duration.defaultSeconds") {
			t.Errorf("ValidateCreate() without defaultSeconds err = %v, want spec.duration.defaultSeconds error", err)
		}
		if _, err := wh.ValidateUpdate(ctx, valid, noDefault); err == nil || !strings.Contains(err.Error(), "spec.duration.defaultSeconds") {
			t.Errorf("ValidateUpdate() removing defaultSeconds while keeping inFlightLimit err = %v, want spec.duration.defaultSeconds error", err)
		}

		noDuration := valid.DeepCopy()
		noDuration.Spec.Duration = nil
		if _, err := wh.ValidateCreate(ctx, noDuration); err == nil || !strings.Contains(err.Error(), "spec.duration") {
			t.Errorf("ValidateCreate() without duration err = %v, want spec.duration error", err)
		}
		if _, err := wh.ValidateUpdate(ctx, valid, noDuration); err == nil || !strings.Contains(err.Error(), "spec.duration") {
			t.Errorf("ValidateUpdate() removing duration while keeping inFlightLimit err = %v, want spec.duration error", err)
		}

		// Removing both inFlightLimit and duration.defaultSeconds on Update is valid.
		clearedBoth := valid.DeepCopy()
		clearedBoth.Spec.InFlightLimit = nil
		clearedBoth.Spec.Duration = nil
		if warnings, err := wh.ValidateUpdate(ctx, valid, clearedBoth); err != nil || len(warnings) != 0 {
			t.Errorf("ValidateUpdate() clearing both inFlightLimit and duration = (%v, %v), want (nil, nil)", warnings, err)
		}
	})

	t.Run("gate disabled forbids setting inFlightLimit on create and update but allows rollback removal and delete", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, false)

		withInFlight := makeInFlightPolicy("existing-inflight")
		withoutInFlight := makeValidWalltimePolicy("existing-inflight")

		if _, err := wh.ValidateCreate(ctx, withInFlight); err == nil || !strings.Contains(err.Error(), string(features.InFlightResourceTimeQuotas)) {
			t.Errorf("ValidateCreate() with inFlightLimit when gate disabled err = %v, want feature gate error", err)
		}

		if _, err := wh.ValidateUpdate(ctx, withoutInFlight, withInFlight); err == nil || !strings.Contains(err.Error(), string(features.InFlightResourceTimeQuotas)) {
			t.Errorf("ValidateUpdate() adding inFlightLimit when gate disabled err = %v, want feature gate error", err)
		}

		modifiedInFlight := withInFlight.DeepCopy()
		modifiedInFlight.Spec.InFlightLimit[0].LimitSeconds = 3600
		if _, err := wh.ValidateUpdate(ctx, withInFlight, modifiedInFlight); err == nil || !strings.Contains(err.Error(), string(features.InFlightResourceTimeQuotas)) {
			t.Errorf("ValidateUpdate() modifying inFlightLimit when gate disabled err = %v, want feature gate error", err)
		}

		// Safe rollback: removing spec.inFlightLimit (nil or empty slice) on Update succeeds.
		rolledBackNil := withInFlight.DeepCopy()
		rolledBackNil.Spec.InFlightLimit = nil
		if warnings, err := wh.ValidateUpdate(ctx, withInFlight, rolledBackNil); err != nil || len(warnings) != 0 {
			t.Errorf("ValidateUpdate() rollback clearing inFlightLimit to nil = (%v, %v), want (nil, nil)", warnings, err)
		}

		rolledBackEmpty := withInFlight.DeepCopy()
		rolledBackEmpty.Spec.InFlightLimit = []kueuealpha.ResourceTimeLimit{}
		if warnings, err := wh.ValidateUpdate(ctx, withInFlight, rolledBackEmpty); err != nil || len(warnings) != 0 {
			t.Errorf("ValidateUpdate() rollback clearing inFlightLimit to empty slice = (%v, %v), want (nil, nil)", warnings, err)
		}

		if warnings, err := wh.ValidateDelete(ctx, withInFlight); err != nil || len(warnings) != 0 {
			t.Errorf("ValidateDelete() with inFlightLimit when gate disabled = (%v, %v), want (nil, nil)", warnings, err)
		}
	})
}
