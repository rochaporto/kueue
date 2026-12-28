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

package job

import (
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	qcache "sigs.k8s.io/kueue/pkg/cache/queue"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/features"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
)

func TestJobWebhookWalltimePolicy(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	ctx, _ := utiltesting.ContextWithLog(t)

	lq := utiltestingapi.MakeLocalQueue("h100", "default").ClusterQueue("cq-h100").Obj()
	cq := utiltestingapi.MakeClusterQueue("cq-h100").Obj()
	policy := &kueue.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "lq-h100-policy"},
		Spec: kueue.WalltimePolicySpec{
			EnforcementMode: kueue.EnforcementModeEnforce,
			TargetRef: &kueue.PolicyTargetReference{
				Kind:      kueue.PolicyTargetKindLocalQueue,
				Namespace: "default",
				Name:      "h100",
			},
			Duration: &kueue.DurationLimits{
				Default: &metav1.Duration{Duration: 4 * time.Hour},
				Max:     &metav1.Duration{Duration: 24 * time.Hour},
			},
			MaxPerJob: map[corev1.ResourceName]metav1.Duration{
				"nvidia.com/gpu": {Duration: 64 * time.Hour},
			},
		},
	}

	cl := utiltesting.NewClientBuilder().
		WithObjects(utiltesting.MakeNamespaceWrapper("default").Obj(), lq, cq, policy).
		Build()
	cCache := schdcache.New(cl)
	qMgr := qcache.NewManagerForUnitTests(cl, cCache)

	wh := &JobWebhook{
		integrationManager: jobframework.NewIntegrationManager(),
		client:             cl,
		queues:             qMgr,
		cache:              cCache,
	}

	makeJob := func(walltimeLabel string, gpus string) *batchv1.Job {
		lbls := map[string]string{constants.QueueLabel: "h100"}
		if walltimeLabel != "" {
			lbls[constants.WalltimeLabel] = walltimeLabel
		}
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "train", Namespace: "default", Labels: lbls},
			Spec: batchv1.JobSpec{
				Suspend:     ptr.To(true),
				Parallelism: ptr.To[int32](1),
				Completions: ptr.To[int32](1),
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{
							Name: "trainer",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									"nvidia.com/gpu": resource.MustParse(gpus),
								},
							},
						}},
					},
				},
			},
		}
	}

	t.Run("Default injects duration.default and ValidateCreate emits admission warning", func(t *testing.T) {
		job := makeJob("", "4")
		if err := wh.Default(ctx, job); err != nil {
			t.Fatalf("Default failed: %v", err)
		}
		if got := job.Labels[constants.MaxExecTimeSecondsLabel]; got != "14400" {
			t.Fatalf("expected defaulted max-exec-time-seconds=14400, got %q", got)
		}
		warnings, err := wh.ValidateCreate(ctx, job)
		if err != nil {
			t.Fatalf("ValidateCreate failed: %v", err)
		}
		if len(warnings) == 0 || !strings.Contains(warnings[0], "applied default 4h") {
			t.Fatalf("expected default-applied warning, got %v", warnings)
		}
	})

	t.Run("ValidateCreate rejects walltime exceeding duration.max", func(t *testing.T) {
		job := makeJob("48h", "1")
		if _, err := wh.ValidateCreate(ctx, job); err == nil {
			t.Fatal("expected ValidateCreate error for 48h > 24h max, got nil")
		}
	})

	t.Run("ValidateUpdate rejects suspended job raising walltime past maxPerJob", func(t *testing.T) {
		oldJob := makeJob("8h", "4")  // 32 GPU-hours <= 64
		newJob := makeJob("20h", "4") // 80 GPU-hours > 64
		if _, err := wh.ValidateUpdate(ctx, oldJob, newJob); err == nil {
			t.Fatal("expected ValidateUpdate error for 80 GPU-hours > 64 GPU-hours maxPerJob, got nil")
		}
	})
}
