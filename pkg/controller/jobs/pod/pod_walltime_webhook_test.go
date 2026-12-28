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

package pod

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	qcache "sigs.k8s.io/kueue/pkg/cache/queue"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	ctrlconstants "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/features"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
)

func TestPodWebhookWalltimePolicy(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	ctx, _ := utiltesting.ContextWithLog(t)

	lq := utiltestingapi.MakeLocalQueue("interactive", "default").ClusterQueue("cq-t4").Obj()
	cq := utiltestingapi.MakeClusterQueue("cq-t4").Obj()
	policy := &kueue.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "interactive-policy"},
		Spec: kueue.WalltimePolicySpec{
			EnforcementMode: ptr.To(kueue.EnforcementModeEnforce),
			TargetRef: &kueue.PolicyTargetReference{
				Kind:      kueue.PolicyTargetKindLocalQueue,
				Namespace: ptr.To("default"),
				Name:      "interactive",
			},
			Duration: &kueue.DurationLimits{
				DefaultSeconds: ptr.To[int32](2 * 3600),
				MaxSeconds:     ptr.To[int32](8 * 3600),
			},
		},
	}

	cl := utiltesting.NewClientBuilder().
		WithObjects(utiltesting.MakeNamespaceWrapper("default").Obj(), lq, cq, policy).
		Build()
	cCache := schdcache.New(cl)
	qMgr := qcache.NewManagerForUnitTests(cl, cCache)

	wh := &PodWebhook{
		integrationManager: jobframework.NewIntegrationManager(),
		client:             cl,
		queues:             qMgr,
	}

	makePod := func(walltimeLabel string) *corev1.Pod {
		lbls := map[string]string{ctrlconstants.QueueLabel: "interactive"}
		if walltimeLabel != "" {
			lbls[ctrlconstants.WalltimeLabel] = walltimeLabel
		}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "notebook-pod", Namespace: "default", Labels: lbls},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name: "notebook",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							"nvidia.com/gpu": resource.MustParse("1"),
						},
					},
				}},
			},
		}
	}

	t.Run("Default injects 2h and ValidateCreate emits warning", func(t *testing.T) {
		p := makePod("")
		if err := wh.Default(ctx, p); err != nil {
			t.Fatalf("Default failed: %v", err)
		}
		if got := p.Labels[ctrlconstants.MaxExecTimeSecondsLabel]; got != "7200" {
			t.Fatalf("expected defaulted max-exec-time-seconds=7200, got %q", got)
		}
		warnings, err := wh.ValidateCreate(ctx, p)
		if err != nil {
			t.Fatalf("ValidateCreate failed: %v", err)
		}
		if len(warnings) == 0 || !strings.Contains(warnings[0], "applied default 2h") {
			t.Fatalf("expected default-applied warning, got %v", warnings)
		}
	})

	t.Run("ValidateCreate rejects pod exceeding 8h max", func(t *testing.T) {
		p := makePod("12h")
		if _, err := wh.ValidateCreate(ctx, p); err == nil {
			t.Fatal("expected ValidateCreate error for 12h > 8h max, got nil")
		}
	})

	t.Run("ValidateUpdate rejects suspended pod raising walltime past 8h max", func(t *testing.T) {
		oldPod := makePod("4h")
		if err := wh.Default(ctx, oldPod); err != nil {
			t.Fatalf("Default failed: %v", err)
		}
		newPod := oldPod.DeepCopy()
		newPod.Labels[ctrlconstants.WalltimeLabel] = "12h"
		if _, err := wh.ValidateUpdate(ctx, oldPod, newPod); err == nil {
			t.Fatal("expected ValidateUpdate error when suspended pod raises walltime to 12h, got nil")
		}
	})
}
