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

package e2e

import (
	"fmt"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/constants"
	controllerconsts "sigs.k8s.io/kueue/pkg/controller/constants"
	workloadjob "sigs.k8s.io/kueue/pkg/controller/jobs/job"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	testingjob "sigs.k8s.io/kueue/pkg/util/testingjobs/job"
	"sigs.k8s.io/kueue/pkg/workload"
	"sigs.k8s.io/kueue/test/util"
)

var _ = ginkgo.Describe("WalltimePolicy InFlightResourceTimeQuotas", ginkgo.Label("feature:inflight-resource-time-quotas"), ginkgo.Ordered, ginkgo.ContinueOnFailure, func() {
	var (
		ns   *corev1.Namespace
		rf   *kueue.ResourceFlavor
		cq   *kueue.ClusterQueue
		lqA  *kueue.LocalQueue
		lqB  *kueue.LocalQueue
		wp   *kueuealpha.WalltimePolicy
		tier string
	)

	ginkgo.BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "e2e-walltime-inflight-"}}
		gomega.Expect(k8sClient.Create(ctx, ns)).To(gomega.Succeed())
		tier = fmt.Sprintf("std-%s", ns.Name)

		rf = utiltesting.MakeResourceFlavor("rf-" + ns.Name).Obj()
		gomega.Expect(k8sClient.Create(ctx, rf)).To(gomega.Succeed())

		cq = utiltesting.MakeClusterQueue("cq-" + ns.Name).
			QueueingStrategy(kueue.BestEffortFIFO).
			ResourceGroup(*utiltesting.MakeFlavorQuotas(rf.Name).
				Resource(corev1.ResourceCPU, "2").
				Resource(corev1.ResourceMemory, "2Gi").
				Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, cq)).To(gomega.Succeed())

		lqA = utiltesting.MakeLocalQueue("lq-a", ns.Name).
			ClusterQueue(cq.Name).
			Label("tier", tier).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, lqA)).To(gomega.Succeed())

		lqB = utiltesting.MakeLocalQueue("lq-b", ns.Name).
			ClusterQueue(cq.Name).
			Label("tier", tier).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, lqB)).To(gomega.Succeed())

		// 15 cpu-s per matched LocalQueue:
		// - 100m CPU * 100s = 10 cpu-s (fits)
		// - two 100m CPU * 100s jobs = 20 cpu-s > 15 cpu-s (second job held)
		// - short 100m CPU * 30s job = 3 cpu-s (10 + 3 = 13 <= 15 cpu-s -> bypasses)
		wp = &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "wp-inflight-" + ns.Name},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
				TargetSelector: &kueuealpha.PolicyTargetSelector{
					Kind: kueuealpha.PolicyTargetKindLocalQueue,
					LabelSelector: metav1.LabelSelector{
						MatchLabels: map[string]string{"tier": tier},
					},
				},
				Duration: &kueuealpha.DurationLimits{
					DefaultSeconds: ptr.To[int32](100),
				},
				InFlightLimit: []kueuealpha.ResourceTimeLimit{
					{
						Name:         corev1.ResourceCPU,
						LimitSeconds: 15,
					},
				},
			},
		}
		gomega.Expect(k8sClient.Create(ctx, wp)).To(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			var got kueuealpha.WalltimePolicy
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wp), &got)).To(gomega.Succeed())
			g.Expect(apimeta.FindStatusCondition(got.Status.Conditions, controllerconsts.PolicyConflictCondition)).NotTo(gomega.BeNil())
		}, util.Timeout, util.Interval).Should(gomega.Succeed())
	})

	ginkgo.AfterEach(func() {
		if wp != nil {
			if err := k8sClient.Delete(ctx, wp); err != nil && !apierrors.IsNotFound(err) {
				gomega.Expect(err).To(gomega.Succeed())
			}
			util.ExpectObjectToBeDeleted(ctx, k8sClient, wp, false)
		}
		gomega.Expect(util.DeleteNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
		util.ExpectObjectToBeDeleted(ctx, k8sClient, cq, true)
		util.ExpectObjectToBeDeleted(ctx, k8sClient, rf, true)
	})

	ginkgo.It("holds over-limit jobs pre-QuotaReserved, permits short-job bypass and sibling LocalQueues, and admits once committed time clears", func() {
		ginkgo.By("creating an initial long job in lq-a that fits within the 15 cpu-s inFlightLimit")
		jobRun := testingjob.MakeJob("job-run", ns.Name).
			Queue(lqA.Name).
			Label(controllerconsts.MaxExecTimeSecondsLabel, "100").
			Image(util.E2eTestSleepImage, []string{"15s"}).
			Request(corev1.ResourceCPU, "100m").
			Request(corev1.ResourceMemory, "20Mi").
			Obj()
		gomega.Expect(k8sClient.Create(ctx, jobRun)).To(gomega.Succeed())

		wlRunKey := types.NamespacedName{Name: workloadjob.GetWorkloadNameForJob(jobRun.Name, jobRun.UID), Namespace: ns.Name}
		gomega.Eventually(func(g gomega.Gomega) {
			var wl kueue.Workload
			g.Expect(k8sClient.Get(ctx, wlRunKey, &wl)).To(gomega.Succeed())
			g.Expect(workload.IsAdmitted(&wl)).To(gomega.BeTrue())
		}, util.LongTimeout, util.Interval).Should(gomega.Succeed())

		ginkgo.By("creating a second long job in lq-a that exceeds the inFlightLimit and verifying it is held with InFlightWalltimeLimitExceeded")
		jobHeld := testingjob.MakeJob("job-held", ns.Name).
			Queue(lqA.Name).
			Label(controllerconsts.MaxExecTimeSecondsLabel, "100").
			Image(util.E2eTestSleepImage, []string{"1ns"}).
			Request(corev1.ResourceCPU, "100m").
			Request(corev1.ResourceMemory, "20Mi").
			Obj()
		gomega.Expect(k8sClient.Create(ctx, jobHeld)).To(gomega.Succeed())

		wlHeldKey := types.NamespacedName{Name: workloadjob.GetWorkloadNameForJob(jobHeld.Name, jobHeld.UID), Namespace: ns.Name}
		gomega.Eventually(func(g gomega.Gomega) {
			var wl kueue.Workload
			g.Expect(k8sClient.Get(ctx, wlHeldKey, &wl)).To(gomega.Succeed())
			g.Expect(wl.Status.Admission).To(gomega.BeNil())
			qr := apimeta.FindStatusCondition(wl.Status.Conditions, kueue.WorkloadQuotaReserved)
			g.Expect(qr).NotTo(gomega.BeNil())
			g.Expect(qr.Status).To(gomega.Equal(metav1.ConditionFalse))
			g.Expect(qr.Reason).To(gomega.Equal(constants.InFlightWalltimeLimitExceeded))
		}, util.Timeout, util.Interval).Should(gomega.Succeed())

		ginkgo.By("verifying BestEffortFIFO short-job bypass in lq-a and independent targetSelector scoping in lq-b")
		jobShort := testingjob.MakeJob("job-short", ns.Name).
			Queue(lqA.Name).
			Label(controllerconsts.MaxExecTimeSecondsLabel, "30").
			Image(util.E2eTestSleepImage, []string{"1ns"}).
			Request(corev1.ResourceCPU, "100m").
			Request(corev1.ResourceMemory, "20Mi").
			Obj()
		gomega.Expect(k8sClient.Create(ctx, jobShort)).To(gomega.Succeed())

		jobSibling := testingjob.MakeJob("job-sibling", ns.Name).
			Queue(lqB.Name).
			Label(controllerconsts.MaxExecTimeSecondsLabel, "100").
			Image(util.E2eTestSleepImage, []string{"1ns"}).
			Request(corev1.ResourceCPU, "100m").
			Request(corev1.ResourceMemory, "20Mi").
			Obj()
		gomega.Expect(k8sClient.Create(ctx, jobSibling)).To(gomega.Succeed())

		for _, j := range []*batchv1.Job{jobShort, jobSibling} {
			wlKey := types.NamespacedName{Name: workloadjob.GetWorkloadNameForJob(j.Name, j.UID), Namespace: ns.Name}
			gomega.Eventually(func(g gomega.Gomega) {
				var wl kueue.Workload
				g.Expect(k8sClient.Get(ctx, wlKey, &wl)).To(gomega.Succeed())
				g.Expect(workload.IsAdmitted(&wl)).To(gomega.BeTrue())
			}, util.LongTimeout, util.Interval).Should(gomega.Succeed())
		}

		ginkgo.By("verifying job-held is automatically admitted and finishes once job-run completes and committed resource-time clears")
		gomega.Eventually(func(g gomega.Gomega) {
			var wl kueue.Workload
			g.Expect(k8sClient.Get(ctx, wlHeldKey, &wl)).To(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadFinished)).To(gomega.BeTrue())
		}, util.LongTimeout, util.Interval).Should(gomega.Succeed())
	})
})
