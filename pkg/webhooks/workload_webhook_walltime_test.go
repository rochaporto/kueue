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
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/features"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
)

func TestWorkloadWebhookWalltimeDefaultAndNilEnforcement(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	scheme := runtime.NewScheme()
	if err := kueue.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add kueue scheme: %v", err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add corev1 scheme: %v", err)
	}

	lq := utiltestingapi.MakeLocalQueue("lq-a", "team-a").ClusterQueue("cq-a").Obj()
	cq := utiltestingapi.MakeClusterQueue("cq-a").Obj()

	t.Run("Enforce policy defaults nil maximumExecutionTimeSeconds and emits warning", func(t *testing.T) {
		policy := &kueue.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "lq-a-enforce"},
			Spec: kueue.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueue.EnforcementModeEnforce),
				TargetRef: &kueue.PolicyTargetReference{
					Kind:      kueue.PolicyTargetKindLocalQueue,
					Namespace: ptr.To("team-a"),
					Name:      "lq-a",
				},
				Duration: &kueue.DurationLimits{
					DefaultSeconds: ptr.To(int32(14400)),
					MaxSeconds:     ptr.To(int32(172800)),
				},
			},
		}
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(lq, cq, policy).Build()
		wh := &WorkloadWebhook{client: fakeClient}
		ctx, _ := utiltesting.ContextWithLog(t)

		wl := utiltestingapi.MakeWorkload("wl-1", "team-a").Queue("lq-a").Obj()
		if err := wh.Default(ctx, wl); err != nil {
			t.Fatalf("Default returned unexpected error: %v", err)
		}
		if wl.Spec.MaximumExecutionTimeSeconds == nil || *wl.Spec.MaximumExecutionTimeSeconds != 14400 {
			t.Fatalf("expected maximumExecutionTimeSeconds=14400, got %v", wl.Spec.MaximumExecutionTimeSeconds)
		}

		warnings, err := wh.ValidateCreate(ctx, wl)
		if err != nil {
			t.Fatalf("ValidateCreate returned unexpected error: %v", err)
		}
		foundDefaultWarn := false
		for _, w := range warnings {
			if strings.Contains(w, "applied default 4h (14400s)") {
				foundDefaultWarn = true
			}
		}
		if !foundDefaultWarn {
			t.Fatalf("expected AdmissionResponse default warning, got %v", warnings)
		}
	})

	t.Run("ValidateCreate rejects nil maximumExecutionTimeSeconds when Enforce policy requires bounded walltime", func(t *testing.T) {
		policy := &kueue.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "lq-a-inflight"},
			Spec: kueue.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueue.EnforcementModeEnforce),
				TargetRef: &kueue.PolicyTargetReference{
					Kind:      kueue.PolicyTargetKindLocalQueue,
					Namespace: ptr.To("team-a"),
					Name:      "lq-a",
				},
				Duration: &kueue.DurationLimits{
					DefaultSeconds: ptr.To(int32(14400)),
				},
				InFlightLimit: []kueue.ResourceTimeLimit{
					{Name: "nvidia.com/gpu", LimitSeconds: 7372800},
				},
			},
		}
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(lq, cq, policy).Build()
		wh := &WorkloadWebhook{client: fakeClient}
		ctx, _ := utiltesting.ContextWithLog(t)

		// Skip Default (e.g., direct Workload bypassing mutation) and verify ValidateCreate fails closed.
		wl := utiltestingapi.MakeWorkload("wl-bypass", "team-a").Queue("lq-a").Obj()
		_, err := wh.ValidateCreate(ctx, wl)
		if err == nil || !strings.Contains(err.Error(), "maximumExecutionTimeSeconds is required") {
			t.Fatalf("expected ValidateCreate rejection for nil maximumExecutionTimeSeconds, got: %v", err)
		}
	})

	t.Run("Audit policy never mutates nil maximumExecutionTimeSeconds and allows create", func(t *testing.T) {
		policy := &kueue.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "lq-a-audit"},
			Spec: kueue.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueue.EnforcementModeAudit),
				TargetRef: &kueue.PolicyTargetReference{
					Kind:      kueue.PolicyTargetKindLocalQueue,
					Namespace: ptr.To("team-a"),
					Name:      "lq-a",
				},
				Duration: &kueue.DurationLimits{
					DefaultSeconds: ptr.To(int32(14400)),
				},
			},
		}
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(lq, cq, policy).Build()
		wh := &WorkloadWebhook{client: fakeClient}
		ctx, _ := utiltesting.ContextWithLog(t)

		wl := utiltestingapi.MakeWorkload("wl-audit", "team-a").Queue("lq-a").Obj()
		if err := wh.Default(ctx, wl); err != nil {
			t.Fatalf("Default returned unexpected error: %v", err)
		}
		if wl.Spec.MaximumExecutionTimeSeconds != nil {
			t.Fatalf("Audit policy must not mutate maximumExecutionTimeSeconds, got %v", *wl.Spec.MaximumExecutionTimeSeconds)
		}
		if _, err := wh.ValidateCreate(ctx, wl); err != nil {
			t.Fatalf("Audit policy must allow nil maximumExecutionTimeSeconds, got: %v", err)
		}
	})
}
