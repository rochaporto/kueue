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

package webhooks

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/features"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
)

func TestValidateWalltimePolicy(t *testing.T) {
	tests := []struct {
		name    string
		policy  *kueue.WalltimePolicy
		wantErr bool
	}{
		{
			name: "valid LocalQueue policy with maxPerJob and inFlightLimit",
			policy: &kueue.WalltimePolicy{
				Spec: kueue.WalltimePolicySpec{
					EnforcementMode: ptr.To(kueue.EnforcementModeEnforce),
					TargetRef: &kueue.PolicyTargetReference{
						Kind:      kueue.PolicyTargetKindLocalQueue,
						Namespace: ptr.To("team-a"),
						Name:      "h100",
					},
					Duration: &kueue.DurationLimits{
						DefaultSeconds:         ptr.To[int32](4 * 3600),
						MaxSeconds:             ptr.To[int32](48 * 3600),
						GracePeriodSeconds:     ptr.To[int32](5 * 60),
						WarningLeadTimeSeconds: ptr.To[int32](30 * 60),
					},
					MaxPerJob: []kueue.ResourceTimeLimit{
						{Name: "nvidia.com/gpu", LimitSeconds: 384 * 3600},
					},
					InFlightLimit: []kueue.ResourceTimeLimit{
						{Name: "nvidia.com/gpu", LimitSeconds: 2048 * 3600},
					},
				},
			},
			wantErr: false,
		},
		{
			name: "rejects both targetRef and targetSelector",
			policy: &kueue.WalltimePolicy{
				Spec: kueue.WalltimePolicySpec{
					TargetRef: &kueue.PolicyTargetReference{Kind: kueue.PolicyTargetKindClusterQueue, Name: "cq"},
					TargetSelector: &kueue.PolicyTargetSelector{
						Kind:          kueue.PolicyTargetKindClusterQueue,
						LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"tier": "a"}},
					},
				},
			},
			wantErr: true,
		},
		{
			name: "rejects LocalQueue without namespace",
			policy: &kueue.WalltimePolicy{
				Spec: kueue.WalltimePolicySpec{
					TargetRef: &kueue.PolicyTargetReference{Kind: kueue.PolicyTargetKindLocalQueue, Name: "lq"},
				},
			},
			wantErr: true,
		},
		{
			name: "rejects ClusterQueue with namespace",
			policy: &kueue.WalltimePolicy{
				Spec: kueue.WalltimePolicySpec{
					TargetRef: &kueue.PolicyTargetReference{Kind: kueue.PolicyTargetKindClusterQueue, Namespace: ptr.To("ns"), Name: "cq"},
				},
			},
			wantErr: true,
		},
		{
			name: "rejects overridePartitionMax Allow on non-QoS target",
			policy: &kueue.WalltimePolicy{
				Spec: kueue.WalltimePolicySpec{
					TargetRef: &kueue.PolicyTargetReference{Kind: kueue.PolicyTargetKindClusterQueue, Name: "cq"},
					Duration: &kueue.DurationLimits{
						OverridePartitionMax: ptr.To(kueue.PartitionMaxOverrideAllow),
					},
				},
			},
			wantErr: true,
		},
		{
			name: "rejects maxPerJob without duration.defaultSeconds",
			policy: &kueue.WalltimePolicy{
				Spec: kueue.WalltimePolicySpec{
					TargetRef: &kueue.PolicyTargetReference{Kind: kueue.PolicyTargetKindClusterQueue, Name: "cq"},
					MaxPerJob: []kueue.ResourceTimeLimit{
						{Name: "nvidia.com/gpu", LimitSeconds: 100 * 3600},
					},
				},
			},
			wantErr: true,
		},
		{
			name: "rejects defaultSeconds exceeding maxSeconds",
			policy: &kueue.WalltimePolicy{
				Spec: kueue.WalltimePolicySpec{
					TargetRef: &kueue.PolicyTargetReference{Kind: kueue.PolicyTargetKindClusterQueue, Name: "cq"},
					Duration: &kueue.DurationLimits{
						DefaultSeconds: ptr.To[int32](48 * 3600),
						MaxSeconds:     ptr.To[int32](24 * 3600),
					},
				},
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			errs := ValidateWalltimePolicy(tc.policy)
			if tc.wantErr && len(errs) == 0 {
				t.Fatalf("expected validation error, got none")
			}
			if !tc.wantErr && len(errs) > 0 {
				t.Fatalf("expected no validation errors, got: %v", errs)
			}
		})
	}
}

func TestWorkloadMaxExecutionTimePostAdmissionImmutability(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	admittedOld := &kueue.Workload{
		ObjectMeta: metav1.ObjectMeta{Name: "wl", Namespace: "default"},
		Spec: kueue.WorkloadSpec{
			MaximumExecutionTimeSeconds: ptr.To[int32](3600),
		},
		Status: kueue.WorkloadStatus{
			Conditions: []metav1.Condition{{
				Type:   kueue.WorkloadAdmitted,
				Status: metav1.ConditionTrue,
			}},
		},
	}

	t.Run("rejects post-admission increase", func(t *testing.T) {
		newWL := admittedOld.DeepCopy()
		newWL.Spec.MaximumExecutionTimeSeconds = ptr.To[int32](7200)
		if errs := validateMaxExecutionTimeUpdate(newWL, admittedOld, nil); len(errs) == 0 {
			t.Fatal("expected error when increasing maximumExecutionTimeSeconds after admission")
		}
	})

	t.Run("rejects post-admission removal", func(t *testing.T) {
		newWL := admittedOld.DeepCopy()
		newWL.Spec.MaximumExecutionTimeSeconds = nil
		if errs := validateMaxExecutionTimeUpdate(newWL, admittedOld, nil); len(errs) == 0 {
			t.Fatal("expected error when removing maximumExecutionTimeSeconds after admission")
		}
	})

	t.Run("allows pre-admission increase", func(t *testing.T) {
		pendingOld := admittedOld.DeepCopy()
		pendingOld.Status.Conditions = nil
		newWL := pendingOld.DeepCopy()
		newWL.Spec.MaximumExecutionTimeSeconds = ptr.To[int32](7200)
		if errs := validateMaxExecutionTimeUpdate(newWL, pendingOld, nil); len(errs) != 0 {
			t.Fatalf("expected no error before admission, got: %v", errs)
		}
	})
}

func TestWorkloadWebhookValidateUpdateWalltimePolicy(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	lq := utiltestingapi.MakeLocalQueue("h100", "default").ClusterQueue("cq-h100").Obj()
	cq := utiltestingapi.MakeClusterQueue("cq-h100").Obj()
	policy := &kueue.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "lq-h100-policy"},
		Spec: kueue.WalltimePolicySpec{
			EnforcementMode: ptr.To(kueue.EnforcementModeEnforce),
			TargetRef: &kueue.PolicyTargetReference{
				Kind:      kueue.PolicyTargetKindLocalQueue,
				Namespace: ptr.To("default"),
				Name:      "h100",
			},
			Duration: &kueue.DurationLimits{
				DefaultSeconds: ptr.To[int32](4 * 3600),
				MaxSeconds:     ptr.To[int32](24 * 3600),
			},
		},
	}

	cl := utiltesting.NewClientBuilder().WithObjects(lq, cq, policy).Build()
	wh := &WorkloadWebhook{client: cl}

	oldWL := utiltestingapi.MakeWorkload("wl", "default").
		Queue("h100").
		MaximumExecutionTimeSeconds(12 * 3600).
		Obj()
	newWL := oldWL.DeepCopy()
	newWL.Spec.MaximumExecutionTimeSeconds = ptr.To[int32](48 * 3600)

	if _, err := wh.ValidateUpdate(context.Background(), oldWL, newWL); err == nil {
		t.Fatal("expected WorkloadWebhook.ValidateUpdate to reject 48h > 24h duration.maxSeconds, got nil")
	}
}
