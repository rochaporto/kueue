/*
Copyright The Kubernetes Authors.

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

package v1alpha1

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
)

func TestWalltimePolicySchemeRegistration(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme failed: %v", err)
	}

	cases := []struct {
		name string
		gvk  schema.GroupVersionKind
	}{
		{
			name: "WalltimePolicy",
			gvk:  GroupVersion.WithKind("WalltimePolicy"),
		},
		{
			name: "WalltimePolicyList",
			gvk:  GroupVersion.WithKind("WalltimePolicyList"),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if !scheme.Recognizes(tc.gvk) {
				t.Fatalf("scheme does not recognize %v", tc.gvk)
			}
			obj, err := scheme.New(tc.gvk)
			if err != nil {
				t.Fatalf("scheme.New(%v) failed: %v", tc.gvk, err)
			}
			if obj == nil {
				t.Fatalf("scheme.New(%v) returned nil", tc.gvk)
			}
		})
	}
}

func TestWalltimePolicyDeepCopyObject(t *testing.T) {
	transitionTime := metav1.NewTime(time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC))

	orig := &WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name: "standard-tenant-queues",
			Labels: map[string]string{
				"env": "prod",
			},
		},
		Spec: WalltimePolicySpec{
			EnforcementMode: ptr.To(EnforcementModeEnforce),
			TargetRef: &PolicyTargetReference{
				Kind:      PolicyTargetKindLocalQueue,
				Name:      "h100-training",
				Namespace: ptr.To("team-ml"),
			},
			TargetSelector: &PolicyTargetSelector{
				Kind: PolicyTargetKindLocalQueue,
				LabelSelector: metav1.LabelSelector{
					MatchLabels: map[string]string{"tier": "standard"},
					MatchExpressions: []metav1.LabelSelectorRequirement{
						{
							Key:      "env",
							Operator: metav1.LabelSelectorOpIn,
							Values:   []string{"prod", "staging"},
						},
					},
				},
			},
			Duration: &DurationLimits{
				DefaultSeconds:         ptr.To[int32](14400),
				MaxSeconds:             ptr.To[int32](172800),
				GracePeriodSeconds:     ptr.To[int32](300),
				WarningLeadTimeSeconds: ptr.To[int32](1800),
				OverridePartitionMax:   ptr.To(PartitionMaxOverrideAllow),
			},
			MaxPerJob: []ResourceTimeLimit{
				{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 1382400},
				{Name: corev1.ResourceCPU, LimitSeconds: 8640000},
			},
			InFlightLimit: []ResourceTimeLimit{
				{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 7372800},
			},
		},
		Status: WalltimePolicyStatus{
			Conditions: []metav1.Condition{
				{
					Type:               WalltimePolicyConditionPolicyConflict,
					Status:             metav1.ConditionTrue,
					Reason:             WalltimePolicyReasonOverlappingTarget,
					Message:            "overlaps with policy other-policy",
					LastTransitionTime: transitionTime,
				},
			},
			MatchedTargets:     ptr.To[int32](3),
			ConflictingTargets: []string{"team-ml/h100-training", "team-ml/t4-interactive"},
		},
	}

	copiedObj := orig.DeepCopyObject()
	copied, ok := copiedObj.(*WalltimePolicy)
	if !ok {
		t.Fatalf("DeepCopyObject returned %T, want *WalltimePolicy", copiedObj)
	}
	if diff := cmp.Diff(orig, copied); diff != "" {
		t.Fatalf("DeepCopyObject mismatch (-orig +copied):\n%s", diff)
	}

	// Mutate every nested pointer, slice, and map in the copy to verify deep independence.
	*copied.Spec.EnforcementMode = EnforcementModeAudit
	*copied.Spec.TargetRef.Namespace = "mutated-ns"
	copied.Spec.TargetSelector.LabelSelector.MatchLabels["tier"] = "mutated"
	copied.Spec.TargetSelector.LabelSelector.MatchExpressions[0].Values[0] = "dev"
	*copied.Spec.Duration.DefaultSeconds = 1
	*copied.Spec.Duration.MaxSeconds = 2
	*copied.Spec.Duration.GracePeriodSeconds = 3
	*copied.Spec.Duration.WarningLeadTimeSeconds = 4
	*copied.Spec.Duration.OverridePartitionMax = PartitionMaxOverrideNever
	copied.Spec.MaxPerJob[0].LimitSeconds = 99
	copied.Spec.InFlightLimit[0].LimitSeconds = 42
	copied.Status.Conditions[0].Reason = WalltimePolicyReasonNoConflict
	*copied.Status.MatchedTargets = 0
	copied.Status.ConflictingTargets[0] = "mutated/target"

	if got := *orig.Spec.EnforcementMode; got != EnforcementModeEnforce {
		t.Errorf("orig.Spec.EnforcementMode mutated: got %q, want %q", got, EnforcementModeEnforce)
	}
	if got := *orig.Spec.TargetRef.Namespace; got != "team-ml" {
		t.Errorf("orig.Spec.TargetRef.Namespace mutated: got %q, want %q", got, "team-ml")
	}
	if got := orig.Spec.TargetSelector.LabelSelector.MatchLabels["tier"]; got != "standard" {
		t.Errorf("orig.Spec.TargetSelector.LabelSelector.MatchLabels mutated: got %q, want %q", got, "standard")
	}
	if got := orig.Spec.TargetSelector.LabelSelector.MatchExpressions[0].Values[0]; got != "prod" {
		t.Errorf("orig.Spec.TargetSelector.LabelSelector.MatchExpressions mutated: got %q, want %q", got, "prod")
	}
	if got := *orig.Spec.Duration.DefaultSeconds; got != 14400 {
		t.Errorf("orig.Spec.Duration.DefaultSeconds mutated: got %d, want 14400", got)
	}
	if got := *orig.Spec.Duration.MaxSeconds; got != 172800 {
		t.Errorf("orig.Spec.Duration.MaxSeconds mutated: got %d, want 172800", got)
	}
	if got := *orig.Spec.Duration.GracePeriodSeconds; got != 300 {
		t.Errorf("orig.Spec.Duration.GracePeriodSeconds mutated: got %d, want 300", got)
	}
	if got := *orig.Spec.Duration.WarningLeadTimeSeconds; got != 1800 {
		t.Errorf("orig.Spec.Duration.WarningLeadTimeSeconds mutated: got %d, want 1800", got)
	}
	if got := *orig.Spec.Duration.OverridePartitionMax; got != PartitionMaxOverrideAllow {
		t.Errorf("orig.Spec.Duration.OverridePartitionMax mutated: got %q, want %q", got, PartitionMaxOverrideAllow)
	}
	if got := orig.Spec.MaxPerJob[0].LimitSeconds; got != 1382400 {
		t.Errorf("orig.Spec.MaxPerJob[0].LimitSeconds mutated: got %d, want 1382400", got)
	}
	if got := orig.Spec.InFlightLimit[0].LimitSeconds; got != 7372800 {
		t.Errorf("orig.Spec.InFlightLimit[0].LimitSeconds mutated: got %d, want 7372800", got)
	}
	if got := orig.Status.Conditions[0].Reason; got != WalltimePolicyReasonOverlappingTarget {
		t.Errorf("orig.Status.Conditions[0].Reason mutated: got %q, want %q", got, WalltimePolicyReasonOverlappingTarget)
	}
	if got := *orig.Status.MatchedTargets; got != 3 {
		t.Errorf("orig.Status.MatchedTargets mutated: got %d, want 3", got)
	}
	if got := orig.Status.ConflictingTargets[0]; got != "team-ml/h100-training" {
		t.Errorf("orig.Status.ConflictingTargets[0] mutated: got %q, want %q", got, "team-ml/h100-training")
	}

	// Verify WalltimePolicyList DeepCopyObject independence.
	origList := &WalltimePolicyList{Items: []WalltimePolicy{*orig}}
	copiedListObj := origList.DeepCopyObject()
	copiedList, ok := copiedListObj.(*WalltimePolicyList)
	if !ok {
		t.Fatalf("DeepCopyObject on list returned %T, want *WalltimePolicyList", copiedListObj)
	}
	if diff := cmp.Diff(origList, copiedList); diff != "" {
		t.Fatalf("list DeepCopyObject mismatch (-orig +copied):\n%s", diff)
	}
	*copiedList.Items[0].Status.MatchedTargets = 42
	if got := *origList.Items[0].Status.MatchedTargets; got != 3 {
		t.Errorf("origList item mutated: got %d, want 3", got)
	}

	// Verify nil receivers do not panic.
	var nilPolicy *WalltimePolicy
	if nilPolicy.DeepCopy() != nil {
		t.Error("nil WalltimePolicy.DeepCopy() should return nil")
	}
	var nilList *WalltimePolicyList
	if nilList.DeepCopy() != nil {
		t.Error("nil WalltimePolicyList.DeepCopy() should return nil")
	}
}

func TestWalltimePolicyJSONRoundTrip(t *testing.T) {
	cases := map[string]struct {
		raw  string
		want WalltimePolicy
	}{
		"targetSelector with full duration and maxPerJob": {
			raw: `{
				"metadata": {"name": "standard-tenant-queues"},
				"spec": {
					"enforcementMode": "Enforce",
					"targetSelector": {
						"kind": "LocalQueue",
						"labelSelector": {"matchLabels": {"tier": "standard"}}
					},
					"duration": {
						"defaultSeconds": 14400,
						"maxSeconds": 172800,
						"gracePeriodSeconds": 300,
						"warningLeadTimeSeconds": 1800
					},
					"maxPerJob": [
						{"name": "nvidia.com/gpu", "limitSeconds": 1382400}
					]
				},
				"status": {
					"matchedTargets": 2,
					"conflictingTargets": ["team-a/lq1"]
				}
			}`,
			want: WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "standard-tenant-queues"},
				Spec: WalltimePolicySpec{
					EnforcementMode: ptr.To(EnforcementModeEnforce),
					TargetSelector: &PolicyTargetSelector{
						Kind: PolicyTargetKindLocalQueue,
						LabelSelector: metav1.LabelSelector{
							MatchLabels: map[string]string{"tier": "standard"},
						},
					},
					Duration: &DurationLimits{
						DefaultSeconds:         ptr.To[int32](14400),
						MaxSeconds:             ptr.To[int32](172800),
						GracePeriodSeconds:     ptr.To[int32](300),
						WarningLeadTimeSeconds: ptr.To[int32](1800),
					},
					MaxPerJob: []ResourceTimeLimit{
						{Name: "nvidia.com/gpu", LimitSeconds: 1382400},
					},
				},
				Status: WalltimePolicyStatus{
					MatchedTargets:     ptr.To[int32](2),
					ConflictingTargets: []string{"team-a/lq1"},
				},
			},
		},
		"targetRef WorkloadPriorityClass with overridePartitionMax Allow": {
			raw: `{
				"metadata": {"name": "qos-high-priority-policy"},
				"spec": {
					"enforcementMode": "Audit",
					"targetRef": {
						"kind": "WorkloadPriorityClass",
						"name": "qos-high-priority"
					},
					"duration": {
						"maxSeconds": 259200,
						"overridePartitionMax": "Allow"
					}
				}
			}`,
			want: WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "qos-high-priority-policy"},
				Spec: WalltimePolicySpec{
					EnforcementMode: ptr.To(EnforcementModeAudit),
					TargetRef: &PolicyTargetReference{
						Kind: PolicyTargetKindWorkloadPriorityClass,
						Name: "qos-high-priority",
					},
					Duration: &DurationLimits{
						MaxSeconds:           ptr.To[int32](259200),
						OverridePartitionMax: ptr.To(PartitionMaxOverrideAllow),
					},
				},
			},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			var decoded WalltimePolicy
			dec := json.NewDecoder(bytes.NewBufferString(tc.raw))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&decoded); err != nil {
				t.Fatalf("strict JSON decode failed: %v", err)
			}
			if diff := cmp.Diff(tc.want, decoded); diff != "" {
				t.Fatalf("decoded policy mismatch (-want +got):\n%s", diff)
			}

			marshaled, err := json.Marshal(&decoded)
			if err != nil {
				t.Fatalf("JSON marshal failed: %v", err)
			}
			var roundTripped WalltimePolicy
			rtDec := json.NewDecoder(bytes.NewReader(marshaled))
			rtDec.DisallowUnknownFields()
			if err := rtDec.Decode(&roundTripped); err != nil {
				t.Fatalf("round-trip strict JSON decode failed: %v", err)
			}
			if diff := cmp.Diff(tc.want, roundTripped); diff != "" {
				t.Fatalf("round-trip mismatch (-want +got):\n%s", diff)
			}
		})
	}

	t.Run("unknown field rejected by strict decoder", func(t *testing.T) {
		var decoded WalltimePolicy
		dec := json.NewDecoder(bytes.NewBufferString(`{"spec":{"unknownField":123}}`))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&decoded); err == nil {
			t.Fatal("expected error decoding unknown field, got nil")
		}
	})
}

func TestWalltimePolicyEnumsAndConditions(t *testing.T) {
	if EnforcementModeAudit != "Audit" || EnforcementModeEnforce != "Enforce" {
		t.Errorf("unexpected EnforcementMode values: Audit=%q, Enforce=%q", EnforcementModeAudit, EnforcementModeEnforce)
	}
	if PartitionMaxOverrideNever != "Never" || PartitionMaxOverrideAllow != "Allow" {
		t.Errorf("unexpected PartitionMaxOverridePolicy values: Never=%q, Allow=%q", PartitionMaxOverrideNever, PartitionMaxOverrideAllow)
	}
	if PolicyTargetKindCohort != "Cohort" ||
		PolicyTargetKindClusterQueue != "ClusterQueue" ||
		PolicyTargetKindLocalQueue != "LocalQueue" ||
		PolicyTargetKindWorkloadPriorityClass != "WorkloadPriorityClass" {
		t.Errorf("unexpected PolicyTargetKind values: %q, %q, %q, %q",
			PolicyTargetKindCohort, PolicyTargetKindClusterQueue, PolicyTargetKindLocalQueue, PolicyTargetKindWorkloadPriorityClass)
	}
	if WalltimePolicyConditionPolicyConflict != "PolicyConflict" {
		t.Errorf("WalltimePolicyConditionPolicyConflict = %q, want %q", WalltimePolicyConditionPolicyConflict, "PolicyConflict")
	}
	if WalltimePolicyReasonOverlappingTarget != "OverlappingTarget" {
		t.Errorf("WalltimePolicyReasonOverlappingTarget = %q, want %q", WalltimePolicyReasonOverlappingTarget, "OverlappingTarget")
	}
	if WalltimePolicyReasonNoConflict != "NoConflict" {
		t.Errorf("WalltimePolicyReasonNoConflict = %q, want %q", WalltimePolicyReasonNoConflict, "NoConflict")
	}
}
