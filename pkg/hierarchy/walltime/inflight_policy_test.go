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
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	utilwalltime "sigs.k8s.io/kueue/pkg/util/walltime"
)

func TestEvaluateWorkloadInFlightLimitFlags(t *testing.T) {
	enforcePolicy := &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "lq-inflight-enforce"},
		Spec: kueuealpha.WalltimePolicySpec{
			EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
			Duration:        &kueuealpha.DurationLimits{DefaultSeconds: ptr.To[int32](14400)},
			InFlightLimit: []kueuealpha.ResourceTimeLimit{
				{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 7372800},
			},
		},
	}
	auditPolicy := &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "cq-inflight-audit"},
		Spec: kueuealpha.WalltimePolicySpec{
			EnforcementMode: ptr.To(kueuealpha.EnforcementModeAudit),
			Duration:        &kueuealpha.DurationLimits{DefaultSeconds: ptr.To[int32](7200)},
			InFlightLimit: []kueuealpha.ResourceTimeLimit{
				{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 3600000},
			},
		},
	}

	t.Run("Enforce policy sets InFlightLimitEnforced and records policy name", func(t *testing.T) {
		eff := ResolveEffectivePolicy(PolicyHierarchy{
			LocalQueue:   enforcePolicy,
			ClusterQueue: auditPolicy,
		})
		res := EvaluateWorkload(eff, utilwalltime.WorkloadInput{
			RequestedWalltimeSeconds: ptr.To[int32](3600),
		})
		if !res.InFlightLimitEnforced {
			t.Fatal("InFlightLimitEnforced = false, want true")
		}
		if diff := cmp.Diff([]string{"lq-inflight-enforce"}, res.InFlightLimitPolicyNames); diff != "" {
			t.Errorf("InFlightLimitPolicyNames mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("Audit-only inFlightLimit policy does not set InFlightLimitEnforced", func(t *testing.T) {
		eff := ResolveEffectivePolicy(PolicyHierarchy{
			ClusterQueue: auditPolicy,
		})
		res := EvaluateWorkload(eff, utilwalltime.WorkloadInput{
			RequestedWalltimeSeconds: ptr.To[int32](3600),
		})
		if res.InFlightLimitEnforced {
			t.Fatalf("InFlightLimitEnforced = true, want false for Audit-only policy")
		}
		if len(res.InFlightLimitPolicyNames) != 0 {
			t.Errorf("InFlightLimitPolicyNames = %v, want empty", res.InFlightLimitPolicyNames)
		}
	})
}
