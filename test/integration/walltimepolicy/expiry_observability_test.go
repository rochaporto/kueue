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

package walltimepolicy

import (
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/constants"
	controllerconstants "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/util/testing"
	testingmetrics "sigs.k8s.io/kueue/pkg/util/testing/metrics"
	"sigs.k8s.io/kueue/pkg/workload"
	"sigs.k8s.io/kueue/test/util"
)

const walltimeWarningEpochAnnotation = "kueue.x-k8s.io/walltime-warning-emitted-epoch"

var _ = ginkgo.Describe("Walltime Pre-Expiry Observability", ginkgo.Ordered, ginkgo.ContinueOnFailure, func() {
	var (
		ns *corev1.Namespace
		rf *kueue.ResourceFlavor
		cq *kueue.ClusterQueue
		lq *kueue.LocalQueue
	)

	ginkgo.BeforeAll(func() {
		fwk.StartManager(ctx, cfg, managerSetup)
	})

	ginkgo.AfterAll(func() {
		fwk.StopManager(ctx)
	})

	ginkgo.BeforeEach(func() {
		workloadEventSpy.reset()
		ns = &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "wp-expiry-",
			},
		}
		gomega.Expect(k8sClient.Create(ctx, ns)).To(gomega.Succeed())

		rf = testing.MakeResourceFlavor("rf-" + ns.Name).Obj()
		gomega.Expect(k8sClient.Create(ctx, rf)).To(gomega.Succeed())

		cq = testing.MakeClusterQueue("cq-" + ns.Name).
			ResourceGroup(*testing.MakeFlavorQuotas(rf.Name).Resource(corev1.ResourceCPU, "10").Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, cq)).To(gomega.Succeed())
		util.ExpectClusterQueuesToBeActive(ctx, k8sClient, cq)

		lq = testing.MakeLocalQueue("lq-main", ns.Name).
			ClusterQueue(cq.Name).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, lq)).To(gomega.Succeed())
	})

	ginkgo.AfterEach(func() {
		deleteAllWalltimePolicies(ctx, k8sClient)
		gomega.Expect(util.DeleteNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
		util.ExpectObjectToBeDeleted(ctx, k8sClient, cq, true)
		util.ExpectObjectToBeDeleted(ctx, k8sClient, rf, true)
	})

	ginkgo.It("should stamp static Workload.status.expiresAt once upon Admitted transition with zero resourceVersion churn", func() {
		const maxExecSec int32 = 3600
		wl := testing.MakeWorkload("wl-static-expiry", ns.Name).
			Queue(lq.Name).
			MaximumExecutionTimeSeconds(maxExecSec).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())
		key := client.ObjectKeyFromObject(wl)

		ginkgo.By("reserving quota and waiting for Admitted transition and status.expiresAt")
		reserveQuota(key, cq.Name)
		admittedWl := expectAdmittedWithExpiresAt(key)

		admittedCond := apimeta.FindStatusCondition(admittedWl.Status.Conditions, kueue.WorkloadAdmitted)
		gomega.Expect(admittedCond).NotTo(gomega.BeNil())
		wantExpiresAt := admittedCond.LastTransitionTime.Time.UTC().Truncate(time.Second).
			Add(time.Duration(maxExecSec) * time.Second)
		gomega.Expect(admittedWl.Status.ExpiresAt.Time.UTC()).To(gomega.BeTemporally("==", wantExpiresAt))

		stableRV := admittedWl.ResourceVersion

		ginkgo.By("verifying no resourceVersion churn while idle")
		gomega.Consistently(func(g gomega.Gomega) {
			var current kueue.Workload
			g.Expect(k8sClient.Get(ctx, key, &current)).To(gomega.Succeed())
			g.Expect(current.ResourceVersion).To(gomega.Equal(stableRV))
			g.Expect(current.Status.ExpiresAt).NotTo(gomega.BeNil())
			g.Expect(current.Status.ExpiresAt.Time.UTC()).To(gomega.BeTemporally("==", wantExpiresAt))
		}, util.ConsistentDuration, util.Interval).Should(gomega.Succeed())

		ginkgo.By("verifying repeated explicit reconciliations do not churn status or resourceVersion")
		for range 3 {
			res, err := workloadReconciler.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(res.RequeueAfter).To(gomega.BeNumerically(">", time.Duration(0)))
		}
		var afterReconciles kueue.Workload
		gomega.Expect(k8sClient.Get(ctx, key, &afterReconciles)).To(gomega.Succeed())
		gomega.Expect(afterReconciles.ResourceVersion).To(gomega.Equal(stableRV))
		gomega.Expect(afterReconciles.Status.ExpiresAt.Time.UTC()).To(gomega.BeTemporally("==", wantExpiresAt))
	})

	ginkgo.It("should recompute status.expiresAt on re-admission after eviction accounting for accumulatedPastExexcutionTimeSeconds", func() {
		const (
			maxExecSec     int32 = 3600
			accumulatedSec int32 = 600
		)
		wl := testing.MakeWorkload("wl-readmit", ns.Name).
			Queue(lq.Name).
			MaximumExecutionTimeSeconds(maxExecSec).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())
		key := client.ObjectKeyFromObject(wl)

		ginkgo.By("admitting workload for first epoch")
		reserveQuota(key, cq.Name)
		firstAdmitted := expectAdmittedWithExpiresAt(key)
		firstCond := apimeta.FindStatusCondition(firstAdmitted.Status.Conditions, kueue.WorkloadAdmitted)
		gomega.Expect(firstAdmitted.Status.ExpiresAt.Time.UTC()).To(gomega.BeTemporally(
			"==",
			firstCond.LastTransitionTime.Time.UTC().Truncate(time.Second).Add(time.Duration(maxExecSec)*time.Second),
		))

		ginkgo.By("evicting workload and recording accumulatedPastExexcutionTimeSeconds")
		evictByUnsettingQuotaReservation(key)
		gomega.Eventually(func(g gomega.Gomega) {
			var current kueue.Workload
			g.Expect(k8sClient.Get(ctx, key, &current)).To(gomega.Succeed())
			g.Expect(workload.IsAdmitted(&current)).To(gomega.BeFalse())
			g.Expect(current.Status.ExpiresAt).To(gomega.BeNil())
		}, util.Timeout, util.Interval).Should(gomega.Succeed())
		expectRemainingMetricAbsent(ns.Name, wl.Name)

		gomega.Eventually(func(g gomega.Gomega) {
			var current kueue.Workload
			g.Expect(k8sClient.Get(ctx, key, &current)).To(gomega.Succeed())
			current.Status.AccumulatedPastExexcutionTimeSeconds = ptr.To(accumulatedSec)
			g.Expect(k8sClient.Status().Update(ctx, &current)).To(gomega.Succeed())
		}, util.Timeout, util.Interval).Should(gomega.Succeed())

		ginkgo.By("re-admitting workload and verifying recomputed expiresAt subtracts accumulated execution time")
		reserveQuota(key, cq.Name)
		secondAdmitted := expectAdmittedWithExpiresAt(key)
		secondCond := apimeta.FindStatusCondition(secondAdmitted.Status.Conditions, kueue.WorkloadAdmitted)
		gomega.Expect(secondCond).NotTo(gomega.BeNil())

		expectedRemainingBudget := time.Duration(maxExecSec-accumulatedSec) * time.Second
		wantSecondExpiresAt := secondCond.LastTransitionTime.Time.UTC().Truncate(time.Second).Add(expectedRemainingBudget)
		gomega.Expect(secondAdmitted.Status.ExpiresAt.Time.UTC()).To(gomega.BeTemporally("==", wantSecondExpiresAt))

		ginkgo.By("verifying remaining metric reflects the reduced post-eviction walltime budget")
		expectRemainingMetricInRange(ns.Name, lq.Name, cq.Name, wl.Name, float64(maxExecSec-accumulatedSec-60), float64(maxExecSec-accumulatedSec))
	})

	ginkgo.It("should emit deduplicated WalltimeExpiringSoon Warning Events at warningLeadTime on Workload and owner", func() {
		const (
			maxExecSec         int32 = 3600
			lqWarningLeadSec   int32 = 600
			wpcWarningLeadSec  int32 = 900
			elapsedIntoWarning       = 46 * time.Minute // 14m remaining <= 15m (900s) WPC lead time, > 10m LQ lead time
		)

		wpc := testing.MakeWorkloadPriorityClass("qos-warn-" + ns.Name).PriorityValue(100).Obj()
		gomega.Expect(k8sClient.Create(ctx, wpc)).To(gomega.Succeed())
		defer util.ExpectObjectToBeDeleted(ctx, k8sClient, wpc, true)

		wpLQ := makeWalltimePolicy("wp-warn-lq-"+ns.Name).
			targetRef(kueuealpha.PolicyTargetKindLocalQueue, lq.Name, ptr.To(ns.Name)).
			warningLeadTimeSeconds(lqWarningLeadSec).
			obj()
		wpWPC := makeWalltimePolicy("wp-warn-wpc-"+ns.Name).
			targetRef(kueuealpha.PolicyTargetKindWorkloadPriorityClass, wpc.Name, nil).
			warningLeadTimeSeconds(wpcWarningLeadSec).
			obj()
		gomega.Expect(k8sClient.Create(ctx, wpLQ)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, wpWPC)).To(gomega.Succeed())
		expectPolicyStatus(wpLQ.Name, 1, metav1.ConditionFalse, controllerconstants.PolicyConflictReasonNoConflict, nil)
		expectPolicyStatus(wpWPC.Name, 1, metav1.ConditionFalse, controllerconstants.PolicyConflictReasonNoConflict, nil)

		ownerJobName := "owner-job-" + ns.Name
		wl := testing.MakeWorkload("wl-warn", ns.Name).
			Queue(lq.Name).
			PriorityClass(wpc.Name).
			PriorityClassSource(constants.WorkloadPriorityClassSource).
			Priority(100).
			ControllerReference(batchv1.SchemeGroupVersion.WithKind("Job"), ownerJobName, "job-uid-12345").
			MaximumExecutionTimeSeconds(maxExecSec).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())
		key := client.ObjectKeyFromObject(wl)

		ginkgo.By("admitting workload outside warning window and verifying no premature WalltimeExpiringSoon event")
		reserveQuota(key, cq.Name)
		expectAdmittedWithExpiresAt(key)

		gomega.Consistently(func(g gomega.Gomega) {
			g.Expect(workloadEventSpy.eventsFor(ns.Name, wl.Name, controllerconstants.WalltimeExpiringSoon)).To(gomega.BeEmpty())
			g.Expect(workloadEventSpy.eventsFor(ns.Name, ownerJobName, controllerconstants.WalltimeExpiringSoon)).To(gomega.BeEmpty())
		}, util.ConsistentDuration, util.Interval).Should(gomega.Succeed())

		ginkgo.By("advancing admission epoch deterministically into WPC warningLeadTime window (14m remaining <= 15m)")
		backdatedAdmittedAt := time.Now().UTC().Truncate(time.Second).Add(-elapsedIntoWarning)
		gomega.Eventually(func(g gomega.Gomega) {
			var current kueue.Workload
			g.Expect(k8sClient.Get(ctx, key, &current)).To(gomega.Succeed())
			cond := apimeta.FindStatusCondition(current.Status.Conditions, kueue.WorkloadAdmitted)
			g.Expect(cond).NotTo(gomega.BeNil())
			cond.LastTransitionTime = metav1.NewTime(backdatedAdmittedAt)
			g.Expect(k8sClient.Status().Update(ctx, &current)).To(gomega.Succeed())
		}, util.Timeout, util.Interval).Should(gomega.Succeed())

		ginkgo.By("verifying WalltimeExpiringSoon Warning Event is emitted on both Workload and owner Job and epoch is persisted")
		gomega.Eventually(func(g gomega.Gomega) {
			wlEvents := workloadEventSpy.eventsFor(ns.Name, wl.Name, controllerconstants.WalltimeExpiringSoon)
			ownerEvents := workloadEventSpy.eventsFor(ns.Name, ownerJobName, controllerconstants.WalltimeExpiringSoon)
			g.Expect(wlEvents).To(gomega.HaveLen(1))
			g.Expect(ownerEvents).To(gomega.HaveLen(1))
			g.Expect(wlEvents[0].eventType).To(gomega.Equal(corev1.EventTypeWarning))
			g.Expect(wlEvents[0].message).To(gomega.ContainSubstring("expiresAt="))
			g.Expect(ownerEvents[0].eventType).To(gomega.Equal(corev1.EventTypeWarning))

			var current kueue.Workload
			g.Expect(k8sClient.Get(ctx, key, &current)).To(gomega.Succeed())
			g.Expect(current.Annotations).To(gomega.HaveKeyWithValue(
				walltimeWarningEpochAnnotation,
				backdatedAdmittedAt.Format(time.RFC3339),
			))
		}, util.Timeout, util.Interval).Should(gomega.Succeed())

		ginkgo.By("verifying real Kubernetes Warning Events exist on the apiserver for both Workload and owner Job")
		gomega.Eventually(func(g gomega.Gomega) {
			var evList corev1.EventList
			g.Expect(k8sClient.List(ctx, &evList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			var foundWorkload, foundOwner bool
			for i := range evList.Items {
				ev := &evList.Items[i]
				if ev.Reason != controllerconstants.WalltimeExpiringSoon || ev.Type != corev1.EventTypeWarning {
					continue
				}
				if ev.InvolvedObject.Kind == "Workload" && ev.InvolvedObject.Name == wl.Name {
					foundWorkload = true
				}
				if ev.InvolvedObject.Kind == "Job" && ev.InvolvedObject.Name == ownerJobName {
					foundOwner = true
				}
			}
			g.Expect(foundWorkload).To(gomega.BeTrue(), "expected Warning WalltimeExpiringSoon event on Workload in apiserver")
			g.Expect(foundOwner).To(gomega.BeTrue(), "expected Warning WalltimeExpiringSoon event on owner Job in apiserver")
		}, util.Timeout, util.Interval).Should(gomega.Succeed())

		ginkgo.By("verifying repeated reconciles do not cause duplicate event storm")
		for range 5 {
			_, err := workloadReconciler.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
		}
		gomega.Eventually(func(g gomega.Gomega) {
			var current kueue.Workload
			g.Expect(k8sClient.Get(ctx, key, &current)).To(gomega.Succeed())
			if current.Labels == nil {
				current.Labels = map[string]string{}
			}
			current.Labels["reconcile-trigger"] = "1"
			g.Expect(k8sClient.Update(ctx, &current)).To(gomega.Succeed())
		}, util.Timeout, util.Interval).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			g.Expect(workloadEventSpy.eventsFor(ns.Name, wl.Name, controllerconstants.WalltimeExpiringSoon)).To(gomega.HaveLen(1))
			g.Expect(workloadEventSpy.eventsFor(ns.Name, ownerJobName, controllerconstants.WalltimeExpiringSoon)).To(gomega.HaveLen(1))
		}, util.ConsistentDuration, util.Interval).Should(gomega.Succeed())

		ginkgo.By("evicting workload, clearing warning-epoch annotation, and verifying new admission epoch emits once")
		evictByUnsettingQuotaReservation(key)
		gomega.Eventually(func(g gomega.Gomega) {
			var current kueue.Workload
			g.Expect(k8sClient.Get(ctx, key, &current)).To(gomega.Succeed())
			g.Expect(workload.IsAdmitted(&current)).To(gomega.BeFalse())
			g.Expect(current.Annotations).NotTo(gomega.HaveKey(walltimeWarningEpochAnnotation))
			g.Expect(ptr.Deref(current.Status.AccumulatedPastExexcutionTimeSeconds, 0)).To(gomega.BeNumerically(">=", int32(2700)))
		}, util.Timeout, util.Interval).Should(gomega.Succeed())

		// With ~46m already accumulated from epoch 1, re-admission immediately enters the
		// 15m WPC warningLeadTime window (~14m remaining) without exceeding maxExecSec.
		reserveQuota(key, cq.Name)
		secondAdmitted := expectAdmittedWithExpiresAt(key)
		secondCond := apimeta.FindStatusCondition(secondAdmitted.Status.Conditions, kueue.WorkloadAdmitted)
		gomega.Expect(secondCond).NotTo(gomega.BeNil())
		secondEpoch := secondCond.LastTransitionTime.Time.UTC().Truncate(time.Second).Format(time.RFC3339)

		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(workloadEventSpy.eventsFor(ns.Name, wl.Name, controllerconstants.WalltimeExpiringSoon)).To(gomega.HaveLen(2))
			g.Expect(workloadEventSpy.eventsFor(ns.Name, ownerJobName, controllerconstants.WalltimeExpiringSoon)).To(gomega.HaveLen(2))
			var current kueue.Workload
			g.Expect(k8sClient.Get(ctx, key, &current)).To(gomega.Succeed())
			g.Expect(current.Annotations).To(gomega.HaveKeyWithValue(walltimeWarningEpochAnnotation, secondEpoch))
		}, util.Timeout, util.Interval).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			g.Expect(workloadEventSpy.eventsFor(ns.Name, wl.Name, controllerconstants.WalltimeExpiringSoon)).To(gomega.HaveLen(2))
			g.Expect(workloadEventSpy.eventsFor(ns.Name, ownerJobName, controllerconstants.WalltimeExpiringSoon)).To(gomega.HaveLen(2))
		}, util.ConsistentDuration, util.Interval).Should(gomega.Succeed())
	})

	ginkgo.It("should automatically requeue and emit WalltimeExpiringSoon once via NextExpiryRequeueDelay", func() {
		wp := makeWalltimePolicy("wp-requeue-"+ns.Name).
			targetRef(kueuealpha.PolicyTargetKindLocalQueue, lq.Name, ptr.To(ns.Name)).
			warningLeadTimeSeconds(29).
			obj()
		gomega.Expect(k8sClient.Create(ctx, wp)).To(gomega.Succeed())
		expectPolicyStatus(wp.Name, 1, metav1.ConditionFalse, controllerconstants.PolicyConflictReasonNoConflict, nil)

		wl := testing.MakeWorkload("wl-auto-requeue", ns.Name).
			Queue(lq.Name).
			MaximumExecutionTimeSeconds(30).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())
		key := client.ObjectKeyFromObject(wl)

		reserveQuota(key, cq.Name)
		expectAdmittedWithExpiresAt(key)

		ginkgo.By("waiting for controller RequeueAfter to emit WalltimeExpiringSoon once")
		gomega.Eventually(func(g gomega.Gomega) {
			events := workloadEventSpy.eventsFor(ns.Name, wl.Name, controllerconstants.WalltimeExpiringSoon)
			g.Expect(events).To(gomega.HaveLen(1))
			g.Expect(events[0].eventType).To(gomega.Equal(corev1.EventTypeWarning))
		}, util.Timeout, util.Interval).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			g.Expect(workloadEventSpy.eventsFor(ns.Name, wl.Name, controllerconstants.WalltimeExpiringSoon)).To(gomega.HaveLen(1))
		}, util.ConsistentDuration, util.Interval).Should(gomega.Succeed())
	})

	ginkgo.Context("Prometheus gauge kueue_workload_walltime_remaining_seconds lifecycle", func() {
		ginkgo.It("should populate while admitted and delete on eviction", func() {
			wl := testing.MakeWorkload("wl-metric-evict", ns.Name).
				Queue(lq.Name).
				MaximumExecutionTimeSeconds(3600).
				Obj()
			gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())
			key := client.ObjectKeyFromObject(wl)

			reserveQuota(key, cq.Name)
			expectAdmittedWithExpiresAt(key)
			expectRemainingMetricInRange(ns.Name, lq.Name, cq.Name, wl.Name, 3540, 3600)

			ginkgo.By("deactivating/evicting workload and verifying metric series is deleted")
			gomega.Eventually(func(g gomega.Gomega) {
				var current kueue.Workload
				g.Expect(k8sClient.Get(ctx, key, &current)).To(gomega.Succeed())
				current.Spec.Active = ptr.To(false)
				g.Expect(k8sClient.Update(ctx, &current)).To(gomega.Succeed())
			}, util.Timeout, util.Interval).Should(gomega.Succeed())

			expectRemainingMetricAbsent(ns.Name, wl.Name)
		})

		ginkgo.It("should populate while admitted and delete on completion", func() {
			wl := testing.MakeWorkload("wl-metric-finish", ns.Name).
				Queue(lq.Name).
				MaximumExecutionTimeSeconds(3600).
				Obj()
			gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())
			key := client.ObjectKeyFromObject(wl)

			reserveQuota(key, cq.Name)
			expectAdmittedWithExpiresAt(key)
			expectRemainingMetricInRange(ns.Name, lq.Name, cq.Name, wl.Name, 3540, 3600)

			ginkgo.By("marking workload Finished and verifying metric series is deleted")
			util.FinishWorkloads(ctx, k8sClient, wl)
			expectRemainingMetricAbsent(ns.Name, wl.Name)
		})

		ginkgo.It("should populate while admitted and delete on workload deletion", func() {
			wl := testing.MakeWorkload("wl-metric-delete", ns.Name).
				Queue(lq.Name).
				MaximumExecutionTimeSeconds(3600).
				Obj()
			gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())
			key := client.ObjectKeyFromObject(wl)

			reserveQuota(key, cq.Name)
			expectAdmittedWithExpiresAt(key)
			expectRemainingMetricInRange(ns.Name, lq.Name, cq.Name, wl.Name, 3540, 3600)

			ginkgo.By("deleting workload and verifying metric series is deleted")
			gomega.Expect(k8sClient.Delete(ctx, wl)).To(gomega.Succeed())
			expectRemainingMetricAbsent(ns.Name, wl.Name)
		})
	})
})

func reserveQuota(key client.ObjectKey, cqName string) {
	admission := testing.MakeAdmission(cqName).Obj()
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		var wl kueue.Workload
		g.Expect(k8sClient.Get(ctx, key, &wl)).To(gomega.Succeed())
		g.Expect(util.SetQuotaReservation(ctx, k8sClient, &wl, admission)).To(gomega.Succeed())
	}, util.Timeout, util.Interval).Should(gomega.Succeed())
}

func evictByUnsettingQuotaReservation(key client.ObjectKey) {
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		var wl kueue.Workload
		g.Expect(k8sClient.Get(ctx, key, &wl)).To(gomega.Succeed())
		g.Expect(util.SetQuotaReservation(ctx, k8sClient, &wl, nil)).To(gomega.Succeed())
	}, util.Timeout, util.Interval).Should(gomega.Succeed())
}

func expectAdmittedWithExpiresAt(key client.ObjectKey) *kueue.Workload {
	var wl kueue.Workload
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		g.Expect(k8sClient.Get(ctx, key, &wl)).To(gomega.Succeed())
		g.Expect(workload.IsAdmitted(&wl)).To(gomega.BeTrue())
		g.Expect(wl.Status.ExpiresAt).NotTo(gomega.BeNil())
	}, util.Timeout, util.Interval).Should(gomega.Succeed())
	return &wl
}

func expectRemainingMetricInRange(ns, lqName, cqName, wlName string, minSec, maxSec float64) {
	labels := map[string]string{
		"namespace":    ns,
		"localqueue":   lqName,
		"clusterqueue": cqName,
		"workload":     wlName,
	}
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		dps := testingmetrics.CollectFilteredGaugeVec(metrics.WorkloadWalltimeRemainingSeconds, labels)
		g.Expect(dps).To(gomega.HaveLen(1))
		g.Expect(dps[0].Value).To(gomega.BeNumerically(">=", minSec))
		g.Expect(dps[0].Value).To(gomega.BeNumerically("<=", maxSec))
	}, util.Timeout, util.Interval).Should(gomega.Succeed())
}

func expectRemainingMetricAbsent(ns, wlName string) {
	labels := map[string]string{
		"namespace": ns,
		"workload":  wlName,
	}
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		dps := testingmetrics.CollectFilteredGaugeVec(metrics.WorkloadWalltimeRemainingSeconds, labels)
		g.Expect(dps).To(gomega.BeEmpty())
	}, util.Timeout, util.Interval).Should(gomega.Succeed())
}
