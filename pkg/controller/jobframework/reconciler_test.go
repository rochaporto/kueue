/*
Copyright 2023 The Kubernetes Authors.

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

package jobframework_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	kfmpi "github.com/kubeflow/mpi-operator/pkg/apis/kubeflow/v2beta1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/clock"
	testingclock "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	configapi "sigs.k8s.io/kueue/apis/config/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/util/kubeversion"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	testingjob "sigs.k8s.io/kueue/pkg/util/testingjobs/job"
	testingmpijob "sigs.k8s.io/kueue/pkg/util/testingjobs/mpijob"
	walltimeutil "sigs.k8s.io/kueue/pkg/util/walltime"

	_ "sigs.k8s.io/kueue/pkg/controller/jobs"

	. "sigs.k8s.io/kueue/pkg/controller/jobframework"
)

func TestIsParentJobManaged(t *testing.T) {
	parentJobName := "test-job-parent"
	childJobName := "test-job-child"
	jobNamespace := "default"
	cases := map[string]struct {
		parentJob   client.Object
		job         client.Object
		wantManaged bool
		wantErr     error
	}{
		"child job has ownerReference with unknown workload owner": {
			parentJob: testingjob.MakeJob(parentJobName, jobNamespace).
				UID(parentJobName).
				Obj(),
			job: testingjob.MakeJob(childJobName, jobNamespace).
				OwnerReference(parentJobName, batchv1.SchemeGroupVersion.WithKind("CronJob")).
				Obj(),
			wantErr: ErrUnknownWorkloadOwner,
		},
		"child job has ownerReference with known non-existing workload owner": {
			job: testingjob.MakeJob(childJobName, jobNamespace).
				OwnerReference(parentJobName, kfmpi.SchemeGroupVersionKind).
				Obj(),
			wantErr: ErrWorkloadOwnerNotFound,
		},
		"child job has ownerReference with known existing workload owner, and the parent job has queue-name label": {
			parentJob: testingmpijob.MakeMPIJob(parentJobName, jobNamespace).
				UID(parentJobName).
				Queue("test-q").
				Obj(),
			job: testingjob.MakeJob(childJobName, jobNamespace).
				OwnerReference(parentJobName, kfmpi.SchemeGroupVersionKind).
				Obj(),
			wantManaged: true,
		},
		"child job has ownerReference with known existing workload owner, and the parent job doesn't has queue-name label": {
			parentJob: testingmpijob.MakeMPIJob(parentJobName, jobNamespace).
				UID(parentJobName).
				Obj(),
			job: testingjob.MakeJob(childJobName, jobNamespace).
				OwnerReference(parentJobName, kfmpi.SchemeGroupVersionKind).
				Obj(),
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Cleanup(EnableIntegrationsForTest(t, "kubeflow.org/mpijob"))
			builder := utiltesting.NewClientBuilder(kfmpi.AddToScheme)
			if tc.parentJob != nil {
				builder = builder.WithObjects(tc.parentJob)
			}
			cl := builder.Build()
			r := NewReconciler(cl, nil)
			got, gotErr := r.IsParentJobManaged(context.Background(), tc.job, jobNamespace)
			if tc.wantManaged != got {
				t.Errorf("Unexpected response from isParentManaged want: %v,got: %v", tc.wantManaged, got)
			}
			if diff := cmp.Diff(tc.wantErr, gotErr, cmpopts.EquateErrors()); len(diff) != 0 {
				t.Errorf("Unexpected error (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestProcessOptions(t *testing.T) {
	fakeClock := testingclock.NewFakeClock(time.Now())
	cases := map[string]struct {
		inputOpts []Option
		wantOpts  Options
	}{
		"all options are passed": {
			inputOpts: []Option{
				WithManageJobsWithoutQueueName(true),
				WithWaitForPodsReady(&configapi.WaitForPodsReady{Enable: true}),
				WithKubeServerVersion(&kubeversion.ServerVersionFetcher{}),
				WithIntegrationOptions(corev1.SchemeGroupVersion.WithKind("Pod").String(), &configapi.PodIntegrationOptions{
					PodSelector: &metav1.LabelSelector{},
				}),
				WithLabelKeysToCopy([]string{"toCopyKey"}),
				WithClock(t, fakeClock),
				WithWalltimeEvaluator(walltimeutil.NoopEvaluator{}),
			},
			wantOpts: Options{
				ManageJobsWithoutQueueName: true,
				WaitForPodsReady:           true,
				KubeServerVersion:          &kubeversion.ServerVersionFetcher{},
				IntegrationOptions: map[string]any{
					corev1.SchemeGroupVersion.WithKind("Pod").String(): &configapi.PodIntegrationOptions{
						PodSelector: &metav1.LabelSelector{},
					},
				},
				LabelKeysToCopy:   []string{"toCopyKey"},
				Clock:             fakeClock,
				WalltimeEvaluator: walltimeutil.NoopEvaluator{},
			},
		},
		"a single option is passed": {
			inputOpts: []Option{
				WithManageJobsWithoutQueueName(true),
			},
			wantOpts: Options{
				ManageJobsWithoutQueueName: true,
				WaitForPodsReady:           false,
				KubeServerVersion:          nil,
				IntegrationOptions:         nil,
				Clock:                      clock.RealClock{},
			},
		},
		"no options are passed": {
			wantOpts: Options{
				ManageJobsWithoutQueueName: false,
				WaitForPodsReady:           false,
				KubeServerVersion:          nil,
				IntegrationOptions:         nil,
				LabelKeysToCopy:            nil,
				Clock:                      clock.RealClock{},
			},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			gotOpts := ProcessOptions(tc.inputOpts...)
			if diff := cmp.Diff(tc.wantOpts, gotOpts,
				cmpopts.IgnoreUnexported(kubeversion.ServerVersionFetcher{}, testingclock.FakePassiveClock{}, testingclock.FakeClock{})); len(diff) != 0 {
				t.Errorf("Unexpected error from ProcessOptions (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestMaximumExecutionTimeSecondsAndReconcilerPropagation(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	// Job with only kueue.x-k8s.io/walltime (e.g. created under Audit mode without mutating max-exec-time-seconds).
	rawJob := makeBasicJob(map[string]string{
		constants.QueueLabel:    "h100-training",
		constants.WalltimeLabel: "3d",
	})
	rawJob.UID = types.UID("job-uid-1")
	gj := newWalltimeFakeJob(rawJob)

	gotSec := MaximumExecutionTimeSeconds(gj)
	if gotSec == nil || *gotSec != 259200 {
		t.Fatalf("MaximumExecutionTimeSeconds() = %v; want 259200", gotSec)
	}

	// Verify JobReconciler propagates MaximumExecutionTimeSeconds onto the created Workload.
	ownerKey := GetOwnerKey(gj.GVK())
	cl := utiltesting.NewClientBuilder().
		WithObjects(rawJob).
		WithIndex(&kueue.Workload{}, ownerKey, func(o client.Object) []string {
			owner := metav1.GetControllerOf(o)
			if owner == nil {
				return nil
			}
			return []string{owner.Name}
		}).
		Build()

	reconciler := NewReconciler(cl, record.NewFakeRecorder(10))
	_, err := reconciler.ReconcileGenericJob(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: rawJob.Name, Namespace: rawJob.Namespace},
	}, newWalltimeFakeJob(&batchv1.Job{}))
	if err != nil {
		t.Fatalf("ReconcileGenericJob() unexpected error: %v", err)
	}

	var wlList kueue.WorkloadList
	if err := cl.List(context.Background(), &wlList, client.InNamespace(rawJob.Namespace)); err != nil {
		t.Fatalf("List workloads: %v", err)
	}
	if len(wlList.Items) != 1 {
		t.Fatalf("created workloads count = %d; want 1", len(wlList.Items))
	}
	gotWlMaxExec := wlList.Items[0].Spec.MaximumExecutionTimeSeconds
	if gotWlMaxExec == nil || *gotWlMaxExec != 259200 {
		t.Errorf("Workload.Spec.MaximumExecutionTimeSeconds = %v; want 259200", gotWlMaxExec)
	}

	// Verify a suspended job originally translated by Default (walltime=1h -> max-exec=3600)
	// and later patched to walltime=2h derives 7200s from walltime rather than the stale max-exec.
	translatedJob := makeBasicJob(map[string]string{
		constants.QueueLabel:    "h100-training",
		constants.WalltimeLabel: "1h",
	})
	translatedGJ := newWalltimeFakeJob(translatedJob)
	if err := ApplyDefaultWalltime(context.Background(), translatedGJ, nil); err != nil {
		t.Fatalf("ApplyDefaultWalltime() unexpected error: %v", err)
	}
	translatedJob.Labels[constants.WalltimeLabel] = "2h"
	if gotUpdated := MaximumExecutionTimeSeconds(translatedGJ); gotUpdated == nil || *gotUpdated != 7200 {
		t.Errorf("MaximumExecutionTimeSeconds() after walltime-only update = %v; want 7200", gotUpdated)
	}
}
