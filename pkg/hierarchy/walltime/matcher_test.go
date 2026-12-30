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
	"errors"
	"testing"

	"github.com/google/go-cmp/cmp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
)

func TestMatchesTarget(t *testing.T) {
	tests := map[string]struct {
		policy          *kueuealpha.WalltimePolicy
		targetKind      kueuealpha.PolicyTargetKind
		targetNamespace string
		targetName      string
		targetLabels    map[string]string
		wantMatch       bool
		wantErr         bool
	}{
		"nil policy returns error": {
			policy:     nil,
			targetKind: kueuealpha.PolicyTargetKindClusterQueue,
			targetName: "cq-a",
			wantErr:    true,
		},
		"both targetRef and targetSelector returns error": {
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "invalid-both"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "cq-a",
					},
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind:          kueuealpha.PolicyTargetKindClusterQueue,
						LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"tier": "gpu"}},
					},
				},
			},
			targetKind: kueuealpha.PolicyTargetKindClusterQueue,
			targetName: "cq-a",
			wantErr:    true,
		},
		"neither targetRef nor targetSelector matches nothing": {
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "empty-target"},
			},
			targetKind: kueuealpha.PolicyTargetKindClusterQueue,
			targetName: "cq-a",
			wantMatch:  false,
		},
		"targetRef matches ClusterQueue": {
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "cq-policy"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "h100-cq",
					},
				},
			},
			targetKind: kueuealpha.PolicyTargetKindClusterQueue,
			targetName: "h100-cq",
			wantMatch:  true,
		},
		"targetRef rejects ClusterQueue with namespace set": {
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "cq-policy-with-ns"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind:      kueuealpha.PolicyTargetKindClusterQueue,
						Name:      "h100-cq",
						Namespace: ptr.To("team-ml"),
					},
				},
			},
			targetKind: kueuealpha.PolicyTargetKindClusterQueue,
			targetName: "h100-cq",
			wantMatch:  false,
		},
		"targetRef matches LocalQueue in matching namespace": {
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-policy"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind:      kueuealpha.PolicyTargetKindLocalQueue,
						Name:      "training",
						Namespace: ptr.To("team-ml"),
					},
				},
			},
			targetKind:      kueuealpha.PolicyTargetKindLocalQueue,
			targetNamespace: "team-ml",
			targetName:      "training",
			wantMatch:       true,
		},
		"targetRef does not match LocalQueue in different namespace": {
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-policy"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind:      kueuealpha.PolicyTargetKindLocalQueue,
						Name:      "training",
						Namespace: ptr.To("team-ml"),
					},
				},
			},
			targetKind:      kueuealpha.PolicyTargetKindLocalQueue,
			targetNamespace: "team-other",
			targetName:      "training",
			wantMatch:       false,
		},
		"targetRef does not match LocalQueue when ref namespace omitted": {
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-policy-no-ns"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindLocalQueue,
						Name: "training",
					},
				},
			},
			targetKind:      kueuealpha.PolicyTargetKindLocalQueue,
			targetNamespace: "team-ml",
			targetName:      "training",
			wantMatch:       false,
		},
		"targetRef kind mismatch returns false": {
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "cohort-policy"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindCohort,
						Name: "shared",
					},
				},
			},
			targetKind: kueuealpha.PolicyTargetKindClusterQueue,
			targetName: "shared",
			wantMatch:  false,
		},
		"targetRef matches WorkloadPriorityClass": {
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "qos-policy"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindWorkloadPriorityClass,
						Name: "qos-high",
					},
				},
			},
			targetKind: kueuealpha.PolicyTargetKindWorkloadPriorityClass,
			targetName: "qos-high",
			wantMatch:  true,
		},
		"targetSelector matchLabels matches": {
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-selector"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKindLocalQueue,
						LabelSelector: metav1.LabelSelector{
							MatchLabels: map[string]string{"tier": "standard", "env": "prod"},
						},
					},
				},
			},
			targetKind:      kueuealpha.PolicyTargetKindLocalQueue,
			targetNamespace: "team-a",
			targetName:      "q1",
			targetLabels:    map[string]string{"tier": "standard", "env": "prod", "extra": "ok"},
			wantMatch:       true,
		},
		"targetSelector matchLabels partial miss returns false": {
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-selector"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKindLocalQueue,
						LabelSelector: metav1.LabelSelector{
							MatchLabels: map[string]string{"tier": "standard", "env": "prod"},
						},
					},
				},
			},
			targetKind:      kueuealpha.PolicyTargetKindLocalQueue,
			targetNamespace: "team-a",
			targetName:      "q1",
			targetLabels:    map[string]string{"tier": "standard"},
			wantMatch:       false,
		},
		"targetSelector matchExpressions matches": {
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "cq-expr"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						LabelSelector: metav1.LabelSelector{
							MatchExpressions: []metav1.LabelSelectorRequirement{
								{Key: "accelerator", Operator: metav1.LabelSelectorOpIn, Values: []string{"h100", "b200"}},
							},
						},
					},
				},
			},
			targetKind:   kueuealpha.PolicyTargetKindClusterQueue,
			targetName:   "cq-h100",
			targetLabels: map[string]string{"accelerator": "h100"},
			wantMatch:    true,
		},
		"targetSelector empty selector matches all objects of kind": {
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "cohort-all"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind:          kueuealpha.PolicyTargetKindCohort,
						LabelSelector: metav1.LabelSelector{},
					},
				},
			},
			targetKind: kueuealpha.PolicyTargetKindCohort,
			targetName: "root",
			wantMatch:  true,
		},
		"targetSelector kind mismatch ignores invalid selector on other kind": {
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-other-kind"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKindCohort,
						LabelSelector: metav1.LabelSelector{
							MatchExpressions: []metav1.LabelSelectorRequirement{
								{Key: "k", Operator: "InvalidOp"},
							},
						},
					},
				},
			},
			targetKind: kueuealpha.PolicyTargetKindClusterQueue,
			targetName: "cq-a",
			wantMatch:  false,
		},
		"targetSelector invalid operator returns error": {
			policy: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-selector"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						LabelSelector: metav1.LabelSelector{
							MatchExpressions: []metav1.LabelSelectorRequirement{
								{Key: "k", Operator: "InvalidOp"},
							},
						},
					},
				},
			},
			targetKind: kueuealpha.PolicyTargetKindClusterQueue,
			targetName: "cq-a",
			wantErr:    true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := MatchesTarget(tc.policy, tc.targetKind, tc.targetNamespace, tc.targetName, tc.targetLabels)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("MatchesTarget() = (%v, nil); want error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("MatchesTarget() unexpected error: %v", err)
			}
			if got != tc.wantMatch {
				t.Errorf("MatchesTarget() = %v; want %v", got, tc.wantMatch)
			}
		})
	}
}

func TestDetectTargetConflicts(t *testing.T) {
	auditMode := kueuealpha.EnforcementModeAudit
	enforceMode := kueuealpha.EnforcementModeEnforce

	tests := map[string]struct {
		policies        []kueuealpha.WalltimePolicy
		targetKind      kueuealpha.PolicyTargetKind
		targetNamespace string
		targetName      string
		targetLabels    map[string]string
		wantConflict    *PolicyConflict
		wantErr         bool
	}{
		"zero matches returns nil": {
			policies:   nil,
			targetKind: kueuealpha.PolicyTargetKindClusterQueue,
			targetName: "cq-1",
		},
		"single match returns nil": {
			policies: []kueuealpha.WalltimePolicy{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "p1"},
					Spec: kueuealpha.WalltimePolicySpec{
						TargetRef: &kueuealpha.PolicyTargetReference{
							Kind: kueuealpha.PolicyTargetKindClusterQueue,
							Name: "cq-1",
						},
					},
				},
			},
			targetKind: kueuealpha.PolicyTargetKindClusterQueue,
			targetName: "cq-1",
		},
		"two targetRef policies conflict with sorted names": {
			policies: []kueuealpha.WalltimePolicy{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "z-policy"},
					Spec: kueuealpha.WalltimePolicySpec{
						TargetRef: &kueuealpha.PolicyTargetReference{
							Kind: kueuealpha.PolicyTargetKindClusterQueue,
							Name: "cq-1",
						},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "a-policy"},
					Spec: kueuealpha.WalltimePolicySpec{
						TargetRef: &kueuealpha.PolicyTargetReference{
							Kind: kueuealpha.PolicyTargetKindClusterQueue,
							Name: "cq-1",
						},
					},
				},
			},
			targetKind: kueuealpha.PolicyTargetKindClusterQueue,
			targetName: "cq-1",
			wantConflict: &PolicyConflict{
				TargetKind:      kueuealpha.PolicyTargetKindClusterQueue,
				TargetName:      "cq-1",
				PolicyNames:     []string{"a-policy", "z-policy"},
				EnforcementMode: kueuealpha.EnforcementModeEnforce,
			},
		},
		"targetRef and targetSelector overlap on LocalQueue": {
			policies: []kueuealpha.WalltimePolicy{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "ref-policy"},
					Spec: kueuealpha.WalltimePolicySpec{
						EnforcementMode: &auditMode,
						TargetRef: &kueuealpha.PolicyTargetReference{
							Kind:      kueuealpha.PolicyTargetKindLocalQueue,
							Namespace: ptr.To("team-ml"),
							Name:      "h100",
						},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "sel-policy"},
					Spec: kueuealpha.WalltimePolicySpec{
						EnforcementMode: &enforceMode,
						TargetSelector: &kueuealpha.PolicyTargetSelector{
							Kind:          kueuealpha.PolicyTargetKindLocalQueue,
							LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"tier": "standard"}},
						},
					},
				},
			},
			targetKind:      kueuealpha.PolicyTargetKindLocalQueue,
			targetNamespace: "team-ml",
			targetName:      "h100",
			targetLabels:    map[string]string{"tier": "standard"},
			wantConflict: &PolicyConflict{
				TargetKind:      kueuealpha.PolicyTargetKindLocalQueue,
				TargetNamespace: "team-ml",
				TargetName:      "h100",
				PolicyNames:     []string{"ref-policy", "sel-policy"},
				EnforcementMode: kueuealpha.EnforcementModeEnforce,
			},
		},
		"two overlapping Audit targetSelectors produce Audit conflict": {
			policies: []kueuealpha.WalltimePolicy{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "audit-b"},
					Spec: kueuealpha.WalltimePolicySpec{
						EnforcementMode: &auditMode,
						TargetSelector: &kueuealpha.PolicyTargetSelector{
							Kind:          kueuealpha.PolicyTargetKindCohort,
							LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"org": "ai"}},
						},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "audit-a"},
					Spec: kueuealpha.WalltimePolicySpec{
						EnforcementMode: &auditMode,
						TargetSelector: &kueuealpha.PolicyTargetSelector{
							Kind:          kueuealpha.PolicyTargetKindCohort,
							LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"region": "us"}},
						},
					},
				},
			},
			targetKind:   kueuealpha.PolicyTargetKindCohort,
			targetName:   "ai-us",
			targetLabels: map[string]string{"org": "ai", "region": "us"},
			wantConflict: &PolicyConflict{
				TargetKind:      kueuealpha.PolicyTargetKindCohort,
				TargetName:      "ai-us",
				PolicyNames:     []string{"audit-a", "audit-b"},
				EnforcementMode: kueuealpha.EnforcementModeAudit,
			},
		},
		"two policies on WorkloadPriorityClass conflict": {
			policies: []kueuealpha.WalltimePolicy{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "wpc-1"},
					Spec: kueuealpha.WalltimePolicySpec{
						TargetRef: &kueuealpha.PolicyTargetReference{
							Kind: kueuealpha.PolicyTargetKindWorkloadPriorityClass,
							Name: "qos-high",
						},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "wpc-2"},
					Spec: kueuealpha.WalltimePolicySpec{
						TargetSelector: &kueuealpha.PolicyTargetSelector{
							Kind:          kueuealpha.PolicyTargetKindWorkloadPriorityClass,
							LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"qos": "high"}},
						},
					},
				},
			},
			targetKind:   kueuealpha.PolicyTargetKindWorkloadPriorityClass,
			targetName:   "qos-high",
			targetLabels: map[string]string{"qos": "high"},
			wantConflict: &PolicyConflict{
				TargetKind:      kueuealpha.PolicyTargetKindWorkloadPriorityClass,
				TargetName:      "qos-high",
				PolicyNames:     []string{"wpc-1", "wpc-2"},
				EnforcementMode: kueuealpha.EnforcementModeEnforce,
			},
		},
		"malformed policy propagates error": {
			policies: []kueuealpha.WalltimePolicy{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "broken"},
					Spec: kueuealpha.WalltimePolicySpec{
						TargetRef: &kueuealpha.PolicyTargetReference{
							Kind: kueuealpha.PolicyTargetKindClusterQueue,
							Name: "cq-1",
						},
						TargetSelector: &kueuealpha.PolicyTargetSelector{
							Kind: kueuealpha.PolicyTargetKindClusterQueue,
						},
					},
				},
			},
			targetKind: kueuealpha.PolicyTargetKindClusterQueue,
			targetName: "cq-1",
			wantErr:    true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := DetectTargetConflicts(tc.policies, tc.targetKind, tc.targetNamespace, tc.targetName, tc.targetLabels)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("DetectTargetConflicts() = (%+v, nil); want error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("DetectTargetConflicts() unexpected error: %v", err)
			}
			if diff := cmp.Diff(tc.wantConflict, got); diff != "" {
				t.Errorf("DetectTargetConflicts() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPolicyConflictHelpers(t *testing.T) {
	c := PolicyConflict{
		TargetKind:      kueuealpha.PolicyTargetKindLocalQueue,
		TargetNamespace: "team-ml",
		TargetName:      "h100",
		PolicyNames:     []string{"p1", "p2"},
	}
	if got := c.TargetKey(); got != "team-ml/h100" {
		t.Errorf("TargetKey() = %q; want %q", got, "team-ml/h100")
	}
	if got := c.EffectiveEnforcementMode(); got != kueuealpha.EnforcementModeEnforce {
		t.Errorf("EffectiveEnforcementMode() = %q; want %q", got, kueuealpha.EnforcementModeEnforce)
	}

	err := &PolicyConflictError{Conflicts: []PolicyConflict{c}}
	if !errors.Is(err, ErrPolicyConflict) {
		t.Errorf("errors.Is(PolicyConflictError, ErrPolicyConflict) = false; want true")
	}
	if err.Error() == "" {
		t.Errorf("PolicyConflictError.Error() is empty")
	}
}
