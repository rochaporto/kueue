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

package statefulset

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/features"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
)

func TestStatefulSetWalltimeImmutabilityAndSync(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	ctx, _ := utiltesting.ContextWithLog(t)

	cl := utiltesting.NewClientBuilder().
		WithObjects(utiltesting.MakeNamespaceWrapper("default").Obj()).
		Build()

	wh := &Webhook{
		integrationManager: jobframework.NewIntegrationManager(),
		client:             cl,
	}

	makeSTS := func(wt string, readyReplicas int32) *appsv1.StatefulSet {
		return &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sts-train",
				Namespace: "default",
				Labels: map[string]string{
					constants.QueueLabel:    "lq-1",
					constants.WalltimeLabel: wt,
				},
			},
			Spec: appsv1.StatefulSetSpec{
				Replicas: ptr.To[int32](1),
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "c", Image: "busybox"}},
					},
				},
			},
			Status: appsv1.StatefulSetStatus{
				ReadyReplicas: readyReplicas,
			},
		}
	}

	t.Run("running StatefulSet rejects walltime update as immutable", func(t *testing.T) {
		oldSTS := makeSTS("1h", 1)
		newSTS := makeSTS("4h", 1)
		if _, err := wh.ValidateUpdate(ctx, oldSTS, newSTS); err == nil {
			t.Fatal("expected ValidateUpdate to reject walltime edit on running StatefulSet, got nil")
		}
	})

	t.Run("suspended StatefulSet allows walltime update and syncs Workload pre-admission", func(t *testing.T) {
		oldSTS := makeSTS("1h", 0)
		newSTS := makeSTS("4h", 0)
		if _, err := wh.ValidateUpdate(ctx, oldSTS, newSTS); err != nil {
			t.Fatalf("expected ValidateUpdate to allow walltime edit on suspended StatefulSet, got: %v", err)
		}

		wl := utiltestingapi.MakeWorkload("wl", "default").
			Queue("lq-1").
			MaximumExecutionTimeSeconds(3600).
			Obj()
		if changed := jobframework.SyncMaximumExecutionTimeSeconds(newSTS, wl); !changed {
			t.Fatal("expected SyncMaximumExecutionTimeSeconds to report changed=true")
		}
		if wl.Spec.MaximumExecutionTimeSeconds == nil || *wl.Spec.MaximumExecutionTimeSeconds != 14400 {
			t.Fatalf("expected synced MaximumExecutionTimeSeconds=14400, got %v", wl.Spec.MaximumExecutionTimeSeconds)
		}

		// Once quota is reserved, sync must be a no-op.
		wl.Status.Admission = &kueue.Admission{ClusterQueue: "cq-1"}
		wl.Status.Conditions = []metav1.Condition{{
			Type:   kueue.WorkloadQuotaReserved,
			Status: metav1.ConditionTrue,
		}}
		laterSTS := makeSTS("8h", 0)
		if changed := jobframework.SyncMaximumExecutionTimeSeconds(laterSTS, wl); changed {
			t.Fatal("expected SyncMaximumExecutionTimeSeconds to be a no-op once quota is reserved")
		}
	})
}
