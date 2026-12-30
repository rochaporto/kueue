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
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	"sigs.k8s.io/kueue/pkg/features"
)

var _ func(ctrl.Manager) error = SetupWalltimePolicyWebhook

func makeValidWalltimePolicy(name string) *kueuealpha.WalltimePolicy {
	return &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
		},
		Spec: kueuealpha.WalltimePolicySpec{
			EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
			TargetRef: &kueuealpha.PolicyTargetReference{
				Kind: kueuealpha.PolicyTargetKindClusterQueue,
				Name: "gpu-cluster-queue",
			},
			Duration: &kueuealpha.DurationLimits{
				DefaultSeconds:         ptr.To[int32](3600),
				MaxSeconds:             ptr.To[int32](86400),
				GracePeriodSeconds:     ptr.To[int32](300),
				WarningLeadTimeSeconds: ptr.To[int32](600),
			},
		},
	}
}

func makeMaxPerJobEntries(count int) []kueuealpha.ResourceTimeLimit {
	entries := make([]kueuealpha.ResourceTimeLimit, count)
	for i := range count {
		entries[i] = kueuealpha.ResourceTimeLimit{
			Name:         corev1.ResourceName(fmt.Sprintf("example.com/res-%d", i)),
			LimitSeconds: int64(i + 1),
		}
	}
	return entries
}

func TestWalltimePolicyWebhookFeatureGate(t *testing.T) {
	ctx := context.Background()
	wh := &WalltimePolicyWebhook{}
	valid := makeValidWalltimePolicy("valid-policy")

	t.Run("disabled feature gate rejects create and update but allows delete", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, false)

		if _, err := wh.ValidateCreate(ctx, valid); err == nil {
			t.Fatal("ValidateCreate() error = nil, want forbidden error when WalltimePolicy feature gate is disabled")
		} else if !strings.Contains(err.Error(), string(features.WalltimePolicy)) {
			t.Errorf("ValidateCreate() error = %q, want mention of feature gate %q", err.Error(), features.WalltimePolicy)
		}

		updated := valid.DeepCopy()
		updated.Spec.EnforcementMode = ptr.To(kueuealpha.EnforcementModeAudit)
		if _, err := wh.ValidateUpdate(ctx, valid, updated); err == nil {
			t.Fatal("ValidateUpdate() error = nil, want forbidden error when WalltimePolicy feature gate is disabled")
		} else if !strings.Contains(err.Error(), string(features.WalltimePolicy)) {
			t.Errorf("ValidateUpdate() error = %q, want mention of feature gate %q", err.Error(), features.WalltimePolicy)
		}

		if warnings, err := wh.ValidateDelete(ctx, valid); err != nil || len(warnings) != 0 {
			t.Errorf("ValidateDelete() = (%v, %v), want (nil, nil)", warnings, err)
		}
	})

	t.Run("enabled feature gate allows valid create, update, and delete", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

		if warnings, err := wh.ValidateCreate(ctx, valid); err != nil || len(warnings) != 0 {
			t.Errorf("ValidateCreate() = (%v, %v), want (nil, nil)", warnings, err)
		}

		updated := valid.DeepCopy()
		updated.Spec.EnforcementMode = ptr.To(kueuealpha.EnforcementModeAudit)
		if warnings, err := wh.ValidateUpdate(ctx, valid, updated); err != nil || len(warnings) != 0 {
			t.Errorf("ValidateUpdate() = (%v, %v), want (nil, nil)", warnings, err)
		}

		if warnings, err := wh.ValidateDelete(ctx, valid); err != nil || len(warnings) != 0 {
			t.Errorf("ValidateDelete() = (%v, %v), want (nil, nil)", warnings, err)
		}
	})
}

func TestWalltimePolicyWebhookInvalidObjectType(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	ctx := context.Background()
	wh := &WalltimePolicyWebhook{}
	valid := makeValidWalltimePolicy("valid-policy")

	cases := []struct {
		name string
		obj  runtime.Object
	}{
		{name: "wrong object type", obj: &corev1.Pod{}},
		{name: "nil object", obj: nil},
		{name: "typed nil WalltimePolicy", obj: (*kueuealpha.WalltimePolicy)(nil)},
	}

	for _, tc := range cases {
		t.Run("create/"+tc.name, func(t *testing.T) {
			if _, err := wh.ValidateCreate(ctx, tc.obj); err == nil {
				t.Errorf("ValidateCreate(%T) error = nil, want non-nil error", tc.obj)
			}
		})
		t.Run("update/"+tc.name, func(t *testing.T) {
			if _, err := wh.ValidateUpdate(ctx, valid, tc.obj); err == nil {
				t.Errorf("ValidateUpdate(%T) error = nil, want non-nil error", tc.obj)
			}
		})
	}
}

func TestValidateWalltimePolicy(t *testing.T) {
	specPath := field.NewPath("spec")
	targetRefPath := specPath.Child("targetRef")
	targetSelectorPath := specPath.Child("targetSelector")
	durationPath := specPath.Child("duration")
	maxPerJobPath := specPath.Child("maxPerJob")

	testcases := []struct {
		name        string
		disableGate bool
		policy      *kueuealpha.WalltimePolicy
		wantErr     field.ErrorList
	}{
		{
			name:        "feature gate disabled rejects valid policy",
			disableGate: true,
			policy:      makeValidWalltimePolicy("gate-disabled"),
			wantErr: field.ErrorList{
				field.Forbidden(specPath, ""),
			},
		},
		{
			name:   "nil policy is rejected",
			policy: nil,
			wantErr: field.ErrorList{
				field.Required(field.NewPath(""), ""),
			},
		},
		{
			name: "valid minimal ClusterQueue targetRef policy",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "cq-minimal"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "h100-cq",
					},
				},
			},
		},
		{
			name: "valid Cohort targetRef policy with Audit mode",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "cohort-audit"},
				Spec: kueuealpha.WalltimePolicySpec{
					EnforcementMode: ptr.To(kueuealpha.EnforcementModeAudit),
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindCohort,
						Name: "root-cohort",
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds:         ptr.To[int32](3600),
						MaxSeconds:             ptr.To[int32](3600),
						GracePeriodSeconds:     ptr.To[int32](1),
						WarningLeadTimeSeconds: ptr.To[int32](3600),
						OverridePartitionMax:   ptr.To(kueuealpha.PartitionMaxOverrideNever),
					},
				},
			},
		},
		{
			name: "valid LocalQueue targetRef policy with namespace",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-ref"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind:      kueuealpha.PolicyTargetKindLocalQueue,
						Name:      "team-queue",
						Namespace: ptr.To("team-ml"),
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds:       ptr.To[int32](1),
						MaxSeconds:           ptr.To[int32](1),
						OverridePartitionMax: ptr.To(kueuealpha.PartitionMaxOverrideNever),
					},
				},
			},
		},
		{
			name: "valid WorkloadPriorityClass targetRef with overridePartitionMax Allow",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "qos-override-ref"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindWorkloadPriorityClass,
						Name: "qos-high-priority",
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds:       ptr.To[int32](14400),
						MaxSeconds:           ptr.To[int32](259200),
						OverridePartitionMax: ptr.To(kueuealpha.PartitionMaxOverrideAllow),
					},
					MaxPerJob: []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 2764800},
						{Name: corev1.ResourceCPU, LimitSeconds: math.MaxInt64},
					},
				},
			},
		},
		{
			name: "valid WorkloadPriorityClass targetSelector with overridePartitionMax Allow",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "qos-override-sel"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKindWorkloadPriorityClass,
						LabelSelector: metav1.LabelSelector{
							MatchLabels: map[string]string{"tier": "priority"},
							MatchExpressions: []metav1.LabelSelectorRequirement{
								{
									Key:      "env",
									Operator: metav1.LabelSelectorOpIn,
									Values:   []string{"prod", "staging"},
								},
							},
						},
					},
					Duration: &kueuealpha.DurationLimits{
						OverridePartitionMax: ptr.To(kueuealpha.PartitionMaxOverrideAllow),
					},
				},
			},
		},
		{
			name: "valid LocalQueue targetSelector with empty labelSelector",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-sel-all"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind:          kueuealpha.PolicyTargetKindLocalQueue,
						LabelSelector: metav1.LabelSelector{},
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds:         ptr.To[int32](600),
						WarningLeadTimeSeconds: ptr.To[int32](1800),
					},
				},
			},
		},
		{
			name: "valid LocalQueue targetRef at max name (253) and namespace (63) length boundaries",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-max-lengths"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind:      kueuealpha.PolicyTargetKindLocalQueue,
						Name:      strings.Repeat("a", 63) + "." + strings.Repeat("b", 63) + "." + strings.Repeat("c", 63) + "." + strings.Repeat("d", 61),
						Namespace: ptr.To(strings.Repeat("n", 63)),
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds:       ptr.To[int32](1),
						MaxSeconds:           ptr.To[int32](1),
						OverridePartitionMax: ptr.To(kueuealpha.PartitionMaxOverrideNever),
					},
				},
			},
		},
		{
			name: "targetRef LocalQueue exceeding max name (254) and namespace (64) lengths rejected",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-over-max-lengths"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind:      kueuealpha.PolicyTargetKindLocalQueue,
						Name:      strings.Repeat("a", 63) + "." + strings.Repeat("b", 63) + "." + strings.Repeat("c", 63) + "." + strings.Repeat("d", 62),
						Namespace: ptr.To(strings.Repeat("n", 64)),
					},
				},
			},
			wantErr: field.ErrorList{
				field.Invalid(targetRefPath.Child("name"), "", ""),
				field.Invalid(targetRefPath.Child("namespace"), "", ""),
			},
		},
		{
			name: "valid ClusterQueue with explicit overridePartitionMax Never",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "cq-override-never"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "gpu-cq",
					},
					Duration: &kueuealpha.DurationLimits{
						OverridePartitionMax: ptr.To(kueuealpha.PartitionMaxOverrideNever),
					},
				},
			},
		},
		{
			name: "valid maxPerJob at 64-entry boundary with defaultSeconds",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "max-entries-boundary"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "cq-64",
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds: ptr.To[int32](3600),
					},
					MaxPerJob: makeMaxPerJobEntries(64),
				},
			},
		},
		{
			name: "invalid enforcementMode empty string",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-mode-empty"},
				Spec: kueuealpha.WalltimePolicySpec{
					EnforcementMode: ptr.To(kueuealpha.EnforcementMode("")),
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "cq",
					},
				},
			},
			wantErr: field.ErrorList{
				field.NotSupported(specPath.Child("enforcementMode"), "", []string(nil)),
			},
		},
		{
			name: "invalid enforcementMode unknown value",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-mode-unknown"},
				Spec: kueuealpha.WalltimePolicySpec{
					EnforcementMode: ptr.To(kueuealpha.EnforcementMode("DryRun")),
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "cq",
					},
				},
			},
			wantErr: field.ErrorList{
				field.NotSupported(specPath.Child("enforcementMode"), "DryRun", []string(nil)),
			},
		},
		{
			name: "neither targetRef nor targetSelector set",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "missing-target"},
				Spec:       kueuealpha.WalltimePolicySpec{},
			},
			wantErr: field.ErrorList{
				field.Required(specPath, ""),
			},
		},
		{
			name: "both targetRef and targetSelector set",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "both-targets"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "cq",
					},
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						LabelSelector: metav1.LabelSelector{
							MatchLabels: map[string]string{"tier": "gpu"},
						},
					},
				},
			},
			wantErr: field.ErrorList{
				field.Invalid(specPath, "", ""),
			},
		},
		{
			name: "targetRef empty kind and empty name",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "ref-empty"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{},
				},
			},
			wantErr: field.ErrorList{
				field.Required(targetRefPath.Child("kind"), ""),
				field.Required(targetRefPath.Child("name"), ""),
			},
		},
		{
			name: "targetRef unsupported kind",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "ref-bad-kind"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKind("Pod"),
						Name: "my-pod",
					},
				},
			},
			wantErr: field.ErrorList{
				field.NotSupported(targetRefPath.Child("kind"), "Pod", []string(nil)),
			},
		},
		{
			name: "targetRef invalid DNS1123 subdomain name",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "ref-bad-name"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "Invalid_Name",
					},
				},
			},
			wantErr: field.ErrorList{
				field.Invalid(targetRefPath.Child("name"), "Invalid_Name", ""),
			},
		},
		{
			name: "targetRef LocalQueue missing namespace",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-no-ns"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindLocalQueue,
						Name: "team-queue",
					},
				},
			},
			wantErr: field.ErrorList{
				field.Required(targetRefPath.Child("namespace"), ""),
			},
		},
		{
			name: "targetRef LocalQueue empty namespace string",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-empty-ns"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind:      kueuealpha.PolicyTargetKindLocalQueue,
						Name:      "team-queue",
						Namespace: ptr.To(""),
					},
				},
			},
			wantErr: field.ErrorList{
				field.Required(targetRefPath.Child("namespace"), ""),
			},
		},
		{
			name: "targetRef LocalQueue invalid namespace",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-bad-ns"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind:      kueuealpha.PolicyTargetKindLocalQueue,
						Name:      "team-queue",
						Namespace: ptr.To("Bad.Namespace"),
					},
				},
			},
			wantErr: field.ErrorList{
				field.Invalid(targetRefPath.Child("namespace"), "Bad.Namespace", ""),
			},
		},
		{
			name: "targetRef ClusterQueue with namespace rejected",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "cq-with-ns"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind:      kueuealpha.PolicyTargetKindClusterQueue,
						Name:      "gpu-cq",
						Namespace: ptr.To("default"),
					},
				},
			},
			wantErr: field.ErrorList{
				field.Forbidden(targetRefPath.Child("namespace"), ""),
			},
		},
		{
			name: "targetRef Cohort with empty non-nil namespace rejected",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "cohort-with-empty-ns"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind:      kueuealpha.PolicyTargetKindCohort,
						Name:      "root-cohort",
						Namespace: ptr.To(""),
					},
				},
			},
			wantErr: field.ErrorList{
				field.Forbidden(targetRefPath.Child("namespace"), ""),
			},
		},
		{
			name: "targetRef WorkloadPriorityClass with namespace rejected",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "wpc-with-ns"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind:      kueuealpha.PolicyTargetKindWorkloadPriorityClass,
						Name:      "high-priority",
						Namespace: ptr.To("default"),
					},
				},
			},
			wantErr: field.ErrorList{
				field.Forbidden(targetRefPath.Child("namespace"), ""),
			},
		},
		{
			name: "targetSelector empty kind",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "sel-empty-kind"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{},
				},
			},
			wantErr: field.ErrorList{
				field.Required(targetSelectorPath.Child("kind"), ""),
			},
		},
		{
			name: "targetSelector unsupported kind",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "sel-bad-kind"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKind("Namespace"),
					},
				},
			},
			wantErr: field.ErrorList{
				field.NotSupported(targetSelectorPath.Child("kind"), "Namespace", []string(nil)),
			},
		},
		{
			name: "targetSelector invalid matchLabels",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "sel-bad-labels"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKindLocalQueue,
						LabelSelector: metav1.LabelSelector{
							MatchLabels: map[string]string{"nospecialchars^=@": "bar"},
						},
					},
				},
			},
			wantErr: field.ErrorList{
				field.Invalid(targetSelectorPath.Child("labelSelector", "matchLabels"), "nospecialchars^=@", ""),
			},
		},
		{
			name: "targetSelector invalid matchExpressions missing values for In",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "sel-bad-expr"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKindLocalQueue,
						LabelSelector: metav1.LabelSelector{
							MatchExpressions: []metav1.LabelSelectorRequirement{
								{
									Key:      "tier",
									Operator: metav1.LabelSelectorOpIn,
								},
							},
						},
					},
				},
			},
			wantErr: field.ErrorList{
				field.Required(targetSelectorPath.Child("labelSelector", "matchExpressions").Index(0).Child("values"), ""),
			},
		},
		{
			name: "duration zero values rejected",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "duration-zeros"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "cq",
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds:         ptr.To[int32](0),
						MaxSeconds:             ptr.To[int32](0),
						GracePeriodSeconds:     ptr.To[int32](0),
						WarningLeadTimeSeconds: ptr.To[int32](0),
					},
				},
			},
			wantErr: field.ErrorList{
				field.Invalid(durationPath.Child("defaultSeconds"), int32(0), ""),
				field.Invalid(durationPath.Child("maxSeconds"), int32(0), ""),
				field.Invalid(durationPath.Child("gracePeriodSeconds"), int32(0), ""),
				field.Invalid(durationPath.Child("warningLeadTimeSeconds"), int32(0), ""),
			},
		},
		{
			name: "duration negative values rejected",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "duration-negatives"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "cq",
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds:         ptr.To[int32](-1),
						MaxSeconds:             ptr.To[int32](-10),
						GracePeriodSeconds:     ptr.To[int32](-5),
						WarningLeadTimeSeconds: ptr.To[int32](-60),
					},
				},
			},
			wantErr: field.ErrorList{
				field.Invalid(durationPath.Child("defaultSeconds"), int32(-1), ""),
				field.Invalid(durationPath.Child("maxSeconds"), int32(-10), ""),
				field.Invalid(durationPath.Child("gracePeriodSeconds"), int32(-5), ""),
				field.Invalid(durationPath.Child("warningLeadTimeSeconds"), int32(-60), ""),
			},
		},
		{
			name: "duration defaultSeconds greater than maxSeconds rejected",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "default-gt-max"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "cq",
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds: ptr.To[int32](3601),
						MaxSeconds:     ptr.To[int32](3600),
					},
				},
			},
			wantErr: field.ErrorList{
				field.Invalid(durationPath.Child("defaultSeconds"), int32(3601), ""),
			},
		},
		{
			name: "duration warningLeadTimeSeconds greater than maxSeconds rejected",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "warn-gt-max"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "cq",
					},
					Duration: &kueuealpha.DurationLimits{
						MaxSeconds:             ptr.To[int32](3600),
						WarningLeadTimeSeconds: ptr.To[int32](3601),
					},
				},
			},
			wantErr: field.ErrorList{
				field.Invalid(durationPath.Child("warningLeadTimeSeconds"), int32(3601), ""),
			},
		},
		{
			name: "duration overridePartitionMax unsupported value rejected",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-override-enum"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindWorkloadPriorityClass,
						Name: "qos-high",
					},
					Duration: &kueuealpha.DurationLimits{
						OverridePartitionMax: ptr.To(kueuealpha.PartitionMaxOverridePolicy("Always")),
					},
				},
			},
			wantErr: field.ErrorList{
				field.NotSupported(durationPath.Child("overridePartitionMax"), "Always", []string(nil)),
			},
		},
		{
			name: "duration overridePartitionMax Allow on ClusterQueue rejected",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "override-on-cq"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "gpu-cq",
					},
					Duration: &kueuealpha.DurationLimits{
						OverridePartitionMax: ptr.To(kueuealpha.PartitionMaxOverrideAllow),
					},
				},
			},
			wantErr: field.ErrorList{
				field.Forbidden(durationPath.Child("overridePartitionMax"), ""),
			},
		},
		{
			name: "duration overridePartitionMax Allow on LocalQueue via targetRef rejected",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "override-on-lq-ref"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind:      kueuealpha.PolicyTargetKindLocalQueue,
						Name:      "team-lq",
						Namespace: ptr.To("team-a"),
					},
					Duration: &kueuealpha.DurationLimits{
						OverridePartitionMax: ptr.To(kueuealpha.PartitionMaxOverrideAllow),
					},
				},
			},
			wantErr: field.ErrorList{
				field.Forbidden(durationPath.Child("overridePartitionMax"), ""),
			},
		},
		{
			name: "duration overridePartitionMax Allow on LocalQueue via targetSelector rejected",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "override-on-lq-sel"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKindLocalQueue,
						LabelSelector: metav1.LabelSelector{
							MatchLabels: map[string]string{"tier": "standard"},
						},
					},
					Duration: &kueuealpha.DurationLimits{
						OverridePartitionMax: ptr.To(kueuealpha.PartitionMaxOverrideAllow),
					},
				},
			},
			wantErr: field.ErrorList{
				field.Forbidden(durationPath.Child("overridePartitionMax"), ""),
			},
		},
		{
			name: "duration overridePartitionMax Allow on Cohort rejected",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "override-on-cohort"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindCohort,
						Name: "root-cohort",
					},
					Duration: &kueuealpha.DurationLimits{
						OverridePartitionMax: ptr.To(kueuealpha.PartitionMaxOverrideAllow),
					},
				},
			},
			wantErr: field.ErrorList{
				field.Forbidden(durationPath.Child("overridePartitionMax"), ""),
			},
		},
		{
			name: "maxPerJob without duration block rejected at spec.duration",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "maxperjob-no-duration"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "gpu-cq",
					},
					MaxPerJob: []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 1382400},
					},
				},
			},
			wantErr: field.ErrorList{
				field.Required(durationPath, ""),
			},
		},
		{
			name: "maxPerJob with duration block but without defaultSeconds rejected at spec.duration.defaultSeconds",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "maxperjob-no-default"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindWorkloadPriorityClass,
						Name: "qos-high",
					},
					Duration: &kueuealpha.DurationLimits{
						MaxSeconds:           ptr.To[int32](259200),
						OverridePartitionMax: ptr.To(kueuealpha.PartitionMaxOverrideAllow),
					},
					MaxPerJob: []kueuealpha.ResourceTimeLimit{
						{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 2764800},
					},
				},
			},
			wantErr: field.ErrorList{
				field.Required(durationPath.Child("defaultSeconds"), ""),
			},
		},
		{
			name: "maxPerJob empty name, invalid name, duplicate name, and non-positive limitSeconds",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "maxperjob-bad-entries"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "gpu-cq",
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds: ptr.To[int32](3600),
					},
					MaxPerJob: []kueuealpha.ResourceTimeLimit{
						{Name: "", LimitSeconds: 0},
						{Name: "@gpu", LimitSeconds: -1},
						{Name: "nvidia.com/gpu", LimitSeconds: 100},
						{Name: "nvidia.com/gpu", LimitSeconds: 200},
					},
				},
			},
			wantErr: field.ErrorList{
				field.Required(maxPerJobPath.Index(0).Child("name"), ""),
				field.Invalid(maxPerJobPath.Index(0).Child("limitSeconds"), int64(0), ""),
				field.Invalid(maxPerJobPath.Index(1).Child("name"), "@gpu", ""),
				field.Invalid(maxPerJobPath.Index(1).Child("limitSeconds"), int64(-1), ""),
				field.Duplicate(maxPerJobPath.Index(3).Child("name"), "nvidia.com/gpu"),
			},
		},
		{
			name: "maxPerJob exceeding 64 entries rejected",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "maxperjob-too-many"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "gpu-cq",
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds: ptr.To[int32](3600),
					},
					MaxPerJob: makeMaxPerJobEntries(65),
				},
			},
			wantErr: field.ErrorList{
				field.TooMany(maxPerJobPath, 65, 64),
			},
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.WalltimePolicy, !tc.disableGate)
			gotErr := ValidateWalltimePolicy(tc.policy)
			if diff := cmp.Diff(tc.wantErr, gotErr, cmpopts.IgnoreFields(field.Error{}, "Detail", "BadValue")); diff != "" {
				t.Errorf("ValidateWalltimePolicy() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestWalltimePolicyWebhookCreateAndUpdate(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	ctx := context.Background()
	wh := &WalltimePolicyWebhook{}
	base := makeValidWalltimePolicy("existing-policy")

	testcases := []struct {
		name            string
		policy          *kueuealpha.WalltimePolicy
		wantErrContains string
	}{
		{
			name:   "valid policy passes create and update",
			policy: makeValidWalltimePolicy("valid"),
		},
		{
			name: "maxPerJob without duration block fails create and update with spec.duration",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "no-dur"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "cq",
					},
					MaxPerJob: []kueuealpha.ResourceTimeLimit{
						{Name: "nvidia.com/gpu", LimitSeconds: 3600},
					},
				},
			},
			wantErrContains: "spec.duration",
		},
		{
			name: "maxPerJob without duration.defaultSeconds fails create and update with spec.duration",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "no-default"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "cq",
					},
					Duration: &kueuealpha.DurationLimits{
						MaxSeconds: ptr.To[int32](86400),
					},
					MaxPerJob: []kueuealpha.ResourceTimeLimit{
						{Name: "nvidia.com/gpu", LimitSeconds: 3600},
					},
				},
			},
			wantErrContains: "spec.duration.defaultSeconds",
		},
		{
			name: "overridePartitionMax Allow on ClusterQueue fails create and update",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "override-cq"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "cq",
					},
					Duration: &kueuealpha.DurationLimits{
						OverridePartitionMax: ptr.To(kueuealpha.PartitionMaxOverrideAllow),
					},
				},
			},
			wantErrContains: "spec.duration.overridePartitionMax",
		},
		{
			name: "defaultSeconds greater than maxSeconds fails create and update",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "default-gt-max"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "cq",
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds: ptr.To[int32](7200),
						MaxSeconds:     ptr.To[int32](3600),
					},
				},
			},
			wantErrContains: "spec.duration.defaultSeconds",
		},
		{
			name: "both targetRef and targetSelector fails create and update",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "both-targets"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "cq",
					},
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
					},
				},
			},
			wantErrContains: "spec",
		},
		{
			name: "omitting both targetRef and targetSelector fails create and update",
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "no-targets"},
				Spec:       kueuealpha.WalltimePolicySpec{},
			},
			wantErrContains: "spec",
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			_, createErr := wh.ValidateCreate(ctx, tc.policy)
			_, updateErr := wh.ValidateUpdate(ctx, base, tc.policy)

			if tc.wantErrContains == "" {
				if createErr != nil {
					t.Errorf("ValidateCreate() unexpected error: %v", createErr)
				}
				if updateErr != nil {
					t.Errorf("ValidateUpdate() unexpected error: %v", updateErr)
				}
				return
			}

			if createErr == nil {
				t.Errorf("ValidateCreate() error = nil, want error containing %q", tc.wantErrContains)
			} else if !strings.Contains(createErr.Error(), tc.wantErrContains) {
				t.Errorf("ValidateCreate() error = %q, want substring %q", createErr.Error(), tc.wantErrContains)
			}

			if updateErr == nil {
				t.Errorf("ValidateUpdate() error = nil, want error containing %q", tc.wantErrContains)
			} else if !strings.Contains(updateErr.Error(), tc.wantErrContains) {
				t.Errorf("ValidateUpdate() error = %q, want substring %q", updateErr.Error(), tc.wantErrContains)
			}
		})
	}
}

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

	t.Run("gate disabled forbids setting inFlightLimit on create/update but allows rollback removal and delete", func(t *testing.T) {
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
