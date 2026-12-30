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

package util

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/webhooks"
)

func TestMakeWalltimePolicyBuilder(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	t.Run("targetRef cluster-scoped policy with full duration and maxPerJob", func(t *testing.T) {
		inputLabels := map[string]string{"tier": "qos"}
		inputAnnotations := map[string]string{"owner": "platform"}

		wrapper := MakeWalltimePolicy("qos-high-priority").
			Generation(3).
			Labels(inputLabels).
			Label("env", "prod").
			Annotations(inputAnnotations).
			Annotation("note", "v1").
			EnforcementMode(kueuealpha.EnforcementModeEnforce).
			TargetRef(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "high-priority").
			DefaultSeconds(14400).
			MaxSeconds(172800).
			GracePeriodSeconds(300).
			WarningLeadTimeSeconds(1800).
			OverridePartitionMax(kueuealpha.PartitionMaxOverrideAllow).
			MaxPerJob("nvidia.com/gpu", 2764800).
			MaxPerJob(corev1.ResourceCPU, 86400).
			InFlightLimit("nvidia.com/gpu", 7372800).
			InFlightLimit(corev1.ResourceCPU, 17280000).
			MatchedTargets(1).
			ConflictingTargets("WorkloadPriorityClass/high-priority").
			Condition(metav1.Condition{
				Type:   kueuealpha.WalltimePolicyConditionPolicyConflict,
				Status: metav1.ConditionFalse,
				Reason: kueuealpha.WalltimePolicyReasonNoConflict,
			})

		// Mutate caller maps to ensure wrapper cloned defensively.
		inputLabels["tier"] = "mutated"
		inputAnnotations["owner"] = "mutated"

		got := wrapper.Obj()
		if got.Name != "qos-high-priority" {
			t.Errorf("Name = %q, want %q", got.Name, "qos-high-priority")
		}
		if got.Generation != 3 {
			t.Errorf("Generation = %d, want 3", got.Generation)
		}
		if diff := cmp.Diff(map[string]string{"tier": "qos", "env": "prod"}, got.Labels); diff != "" {
			t.Errorf("Labels mismatch (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff(map[string]string{"owner": "platform", "note": "v1"}, got.Annotations); diff != "" {
			t.Errorf("Annotations mismatch (-want +got):\n%s", diff)
		}
		if errs := webhooks.ValidateWalltimePolicy(got); len(errs) != 0 {
			t.Errorf("ValidateWalltimePolicy() unexpected errors: %v", errs)
		}
		if got.Spec.TargetRef == nil || got.Spec.TargetRef.Namespace != nil {
			t.Errorf("TargetRef = %+v, want non-nil with nil Namespace", got.Spec.TargetRef)
		}
		if len(got.Spec.MaxPerJob) != 2 {
			t.Fatalf("len(MaxPerJob) = %d, want 2", len(got.Spec.MaxPerJob))
		}
		wantInFlight := []kueuealpha.ResourceTimeLimit{
			{Name: "nvidia.com/gpu", LimitSeconds: 7372800},
			{Name: corev1.ResourceCPU, LimitSeconds: 17280000},
		}
		if diff := cmp.Diff(wantInFlight, got.Spec.InFlightLimit); diff != "" {
			t.Errorf("InFlightLimit mismatch (-want +got):\n%s", diff)
		}
		if got.Status.MatchedTargets == nil || *got.Status.MatchedTargets != 1 {
			t.Errorf("MatchedTargets = %v, want 1", got.Status.MatchedTargets)
		}
		if diff := cmp.Diff([]string{"WorkloadPriorityClass/high-priority"}, got.Status.ConflictingTargets); diff != "" {
			t.Errorf("ConflictingTargets mismatch (-want +got):\n%s", diff)
		}
		if len(got.Status.Conditions) != 1 || got.Status.Conditions[0].Type != kueuealpha.WalltimePolicyConditionPolicyConflict {
			t.Errorf("Conditions = %+v, want PolicyConflict condition", got.Status.Conditions)
		}
	})

	t.Run("namespaced LocalQueue targetRef and Clone independence", func(t *testing.T) {
		orig := MakeWalltimePolicy("lq-policy").
			EnforcementMode(kueuealpha.EnforcementModeAudit).
			TargetRefWithNamespace(kueuealpha.PolicyTargetKindLocalQueue, "team-ml", "h100-training").
			DefaultSeconds(3600).
			MaxSeconds(7200)

		cloned := orig.Clone().
			EnforcementMode(kueuealpha.EnforcementModeEnforce).
			DefaultSeconds(1800).
			MaxPerJobLimits(kueuealpha.ResourceTimeLimit{Name: "nvidia.com/gpu", LimitSeconds: 36000}).
			InFlightLimit("nvidia.com/gpu", 7372800)

		if *orig.Obj().Spec.EnforcementMode != kueuealpha.EnforcementModeAudit {
			t.Errorf("orig EnforcementMode mutated to %q, want Audit", *orig.Obj().Spec.EnforcementMode)
		}
		if *orig.Obj().Spec.Duration.DefaultSeconds != 3600 {
			t.Errorf("orig DefaultSeconds mutated to %d, want 3600", *orig.Obj().Spec.Duration.DefaultSeconds)
		}
		if len(orig.Obj().Spec.MaxPerJob) != 0 {
			t.Errorf("orig MaxPerJob mutated to %+v, want empty", orig.Obj().Spec.MaxPerJob)
		}
		if len(orig.Obj().Spec.InFlightLimit) != 0 {
			t.Errorf("orig InFlightLimit mutated to %+v, want empty", orig.Obj().Spec.InFlightLimit)
		}
		if diff := cmp.Diff([]kueuealpha.ResourceTimeLimit{{Name: "nvidia.com/gpu", LimitSeconds: 7372800}}, cloned.Obj().Spec.InFlightLimit); diff != "" {
			t.Errorf("cloned InFlightLimit mismatch (-want +got):\n%s", diff)
		}
		if errs := webhooks.ValidateWalltimePolicy(orig.Obj()); len(errs) != 0 {
			t.Errorf("ValidateWalltimePolicy(orig) unexpected errors: %v", errs)
		}
		if errs := webhooks.ValidateWalltimePolicy(cloned.Obj()); len(errs) != 0 {
			t.Errorf("ValidateWalltimePolicy(cloned) unexpected errors: %v", errs)
		}
	})

	t.Run("targetSelector policy validates cleanly and clones selector", func(t *testing.T) {
		matchLabels := map[string]string{"tenant-tier": "standard"}
		wp := MakeWalltimePolicy("selector-policy").
			TargetSelectorMatchLabels(kueuealpha.PolicyTargetKindLocalQueue, matchLabels).
			Duration(&kueuealpha.DurationLimits{
				DefaultSeconds: ptr.To[int32](14400),
				MaxSeconds:     ptr.To[int32](172800),
			}).
			Obj()

		matchLabels["tenant-tier"] = "changed"
		if got := wp.Spec.TargetSelector.LabelSelector.MatchLabels["tenant-tier"]; got != "standard" {
			t.Errorf("TargetSelector matchLabels mutated to %q, want standard", got)
		}
		if errs := webhooks.ValidateWalltimePolicy(wp); len(errs) != 0 {
			t.Errorf("ValidateWalltimePolicy(selector) unexpected errors: %v", errs)
		}
	})

	t.Run("InFlightLimits replaces defensively and clears on empty call", func(t *testing.T) {
		input := []kueuealpha.ResourceTimeLimit{
			{Name: "nvidia.com/gpu", LimitSeconds: 7372800},
		}
		wrapper := MakeWalltimePolicy("inflight-limits").
			TargetRef(kueuealpha.PolicyTargetKindClusterQueue, "cq-a").
			DefaultSeconds(14400).
			InFlightLimit(corev1.ResourceCPU, 3600).
			InFlightLimits(input...)

		input[0].LimitSeconds = 1

		got := wrapper.Obj().Spec.InFlightLimit
		want := []kueuealpha.ResourceTimeLimit{
			{Name: "nvidia.com/gpu", LimitSeconds: 7372800},
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("InFlightLimits mismatch (-want +got):\n%s", diff)
		}

		// Calling InFlightLimits with no arguments clears the slice to nil.
		wrapper.InFlightLimits()
		if wrapper.Obj().Spec.InFlightLimit != nil {
			t.Errorf("InFlightLimit after empty InFlightLimits() = %+v, want nil", wrapper.Obj().Spec.InFlightLimit)
		}
	})
}
