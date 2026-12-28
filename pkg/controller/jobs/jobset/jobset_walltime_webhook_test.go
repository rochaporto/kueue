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

package jobset

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	jobsetapi "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	qcache "sigs.k8s.io/kueue/pkg/cache/queue"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/features"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
	testingutil "sigs.k8s.io/kueue/pkg/util/testingjobs/jobset"
)

func TestJobSetWebhookWalltimePolicy(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	ctx, _ := utiltesting.ContextWithLog(t)

	lq := utiltestingapi.MakeLocalQueue("h100-training", "team-ml-research").ClusterQueue("cq-h100").Obj()
	cq := utiltestingapi.MakeClusterQueue("cq-h100").Obj()
	policy := &kueue.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "team-ml-research-h100"},
		Spec: kueue.WalltimePolicySpec{
			EnforcementMode: kueue.EnforcementModeEnforce,
			TargetRef: &kueue.PolicyTargetReference{
				Kind:      kueue.PolicyTargetKindLocalQueue,
				Namespace: "team-ml-research",
				Name:      "h100-training",
			},
			Duration: &kueue.DurationLimits{
				Default: &metav1.Duration{Duration: 4 * time.Hour},
				Max:     &metav1.Duration{Duration: 48 * time.Hour},
			},
			MaxPerJob: map[corev1.ResourceName]metav1.Duration{
				"nvidia.com/gpu": {Duration: 384 * time.Hour},
			},
		},
	}

	cl := utiltesting.NewClientBuilder().
		WithObjects(utiltesting.MakeNamespaceWrapper("team-ml-research").Obj(), lq, cq, policy).
		Build()
	cCache := schdcache.New(cl)
	qMgr := qcache.NewManagerForUnitTests(cl, cCache)

	wh := &JobSetWebhook{
		integrationManager: jobframework.NewIntegrationManager(),
		client:             cl,
		queues:             qMgr,
		cache:              cCache,
	}

	makeJobSet := func(walltimeLabel string) *jobsetapi.JobSet {
		js := testingutil.MakeJobSet("llama-pretrain", "team-ml-research").
			Queue("h100-training").
			Suspend(true).
			ReplicatedJobs(testingutil.ReplicatedJobRequirements{
				Name:        "workers",
				Replicas:    1,
				Parallelism: 1,
				Completions: 1,
			}).
			Obj()
		js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers = []corev1.Container{{
			Name: "trainer",
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					"nvidia.com/gpu": resource.MustParse("8"),
				},
			},
		}}
		if walltimeLabel != "" {
			js.Labels[constants.WalltimeLabel] = walltimeLabel
		}
		return js
	}

	t.Run("Default injects 4h and ValidateCreate returns warning", func(t *testing.T) {
		js := makeJobSet("")
		if err := wh.Default(ctx, js); err != nil {
			t.Fatalf("Default failed: %v", err)
		}
		if got := js.Labels[constants.MaxExecTimeSecondsLabel]; got != "14400" {
			t.Fatalf("expected defaulted max-exec-time-seconds=14400, got %q", got)
		}
		warnings, err := wh.ValidateCreate(ctx, js)
		if err != nil {
			t.Fatalf("ValidateCreate failed: %v", err)
		}
		if len(warnings) == 0 || !strings.Contains(warnings[0], "applied default 4h") {
			t.Fatalf("expected default-applied warning, got %v", warnings)
		}
	})

	t.Run("ValidateCreate rejects 72h exceeding 48h max", func(t *testing.T) {
		js := makeJobSet("72h")
		if _, err := wh.ValidateCreate(ctx, js); err == nil {
			t.Fatal("expected ValidateCreate error for 72h > 48h max, got nil")
		}
	})

	t.Run("ValidateUpdate rejects suspended JobSet raising walltime past duration.max", func(t *testing.T) {
		oldJS := makeJobSet("12h")
		newJS := makeJobSet("72h")
		newJS.Spec.Suspend = ptr.To(true)
		if _, err := wh.ValidateUpdate(ctx, oldJS, newJS); err == nil {
			t.Fatal("expected ValidateUpdate error when suspended JobSet raises walltime to 72h, got nil")
		}
	})
}
