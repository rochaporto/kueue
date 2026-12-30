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

package walltimeinflight

import (
	"fmt"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/constants"
	"sigs.k8s.io/kueue/pkg/metrics"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	"sigs.k8s.io/kueue/pkg/workload"
	"sigs.k8s.io/kueue/test/util"
)

var _ = ginkgo.Describe("WalltimePolicy In-Flight Resource-Time Quotas", func() {
	var (
		ns       *corev1.Namespace
		rf       *kueue.ResourceFlavor
		cleanWPs []*kueuealpha.WalltimePolicy
		cleanCQs []*kueue.ClusterQueue
		cleanChs []*kueuealpha.Cohort
	)

	registerPolicy := func(wp *kueuealpha.WalltimePolicy) {
		createPolicyAndSync(ctx, wp)
		cleanWPs = append(cleanWPs, wp)
	}

	registerCQ := func(cq *kueue.ClusterQueue) {
		createAndSync(ctx, cq)
		cleanCQs = append(cleanCQs, cq)
	}

	registerCohort := func(cohort *kueuealpha.Cohort) {
		createAndSync(ctx, cohort)
		cleanChs = append(cleanChs, cohort)
	}

	ginkgo.BeforeEach(func() {
		warnRecorder.Reset()
		metrics.WalltimePolicyDecisionsTotal.Reset()
		metrics.WalltimeInFlightCommittedResourceSeconds.Reset()
		cleanWPs = nil
		cleanCQs = nil
		cleanChs = nil

		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "inflight-"}}
		createAndSync(ctx, ns)

		rf = utiltesting.MakeResourceFlavor("rf-" + ns.Name).Obj()
		createAndSync(ctx, rf)
	})

	ginkgo.AfterEach(func() {
		for _, wp := range cleanWPs {
			deletePolicyAndSync(ctx, wp)
		}
		gomega.Expect(util.DeleteNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
		for _, cq := range cleanCQs {
			util.ExpectObjectToBeDeleted(ctx, k8sClient, cq, true)
		}
		for _, ch := range cleanChs {
			util.ExpectObjectToBeDeleted(ctx, k8sClient, ch, true)
		}
		util.ExpectObjectToBeDeleted(ctx, k8sClient, rf, true)
	})

	ginkgo.It("validates WalltimePolicy inFlightLimit requires duration.defaultSeconds and accepts valid configs", func() {
		cqName := "cq-wh-" + ns.Name

		missingDuration := makeWalltimePolicy("wp-missing-duration-"+ns.Name).
			enforcementMode(kueuealpha.EnforcementModeEnforce).
			targetRef(kueuealpha.PolicyTargetKindClusterQueue, cqName, nil).
			inFlightLimit(corev1.ResourceCPU, 100).
			obj()
		err := k8sClient.Create(ctx, missingDuration)
		gomega.Expect(err).To(gomega.HaveOccurred())
		gomega.Expect(err.Error()).To(gomega.ContainSubstring("defaultSeconds"))

		missingDefault := makeWalltimePolicy("wp-missing-default-"+ns.Name).
			enforcementMode(kueuealpha.EnforcementModeEnforce).
			targetRef(kueuealpha.PolicyTargetKindClusterQueue, cqName, nil).
			inFlightLimit(corev1.ResourceCPU, 100).
			obj()
		missingDefault.Spec.Duration = &kueuealpha.DurationLimits{
			MaxSeconds: ptr.To[int32](3600),
		}
		err = k8sClient.Create(ctx, missingDefault)
		gomega.Expect(err).To(gomega.HaveOccurred())
		gomega.Expect(err.Error()).To(gomega.ContainSubstring("defaultSeconds"))

		valid := makeWalltimePolicy("wp-valid-"+ns.Name).
			enforcementMode(kueuealpha.EnforcementModeEnforce).
			targetRef(kueuealpha.PolicyTargetKindClusterQueue, cqName, nil).
			defaultSeconds(60).
			inFlightLimit(corev1.ResourceCPU, 100).
			obj()
		registerPolicy(valid)
	})

	ginkgo.It("enforces non-nil maximumExecutionTimeSeconds in WorkloadWebhook under Enforce and permits under Audit", func() {
		cqEnforce := utiltesting.MakeClusterQueue("cq-wh-enforce-" + ns.Name).
			ResourceGroup(*utiltesting.MakeFlavorQuotas(rf.Name).Resource(corev1.ResourceCPU, "10").Obj()).
			Obj()
		registerCQ(cqEnforce)
		lqEnforce := utiltesting.MakeLocalQueue("lq-enforce", ns.Name).ClusterQueue(cqEnforce.Name).Obj()
		createAndSync(ctx, lqEnforce)

		wpEnforce := makeWalltimePolicy("wp-wh-enforce-"+ns.Name).
			enforcementMode(kueuealpha.EnforcementModeEnforce).
			targetRef(kueuealpha.PolicyTargetKindLocalQueue, lqEnforce.Name, ptr.To(ns.Name)).
			defaultSeconds(120).
			inFlightLimit(corev1.ResourceCPU, 500).
			obj()
		registerPolicy(wpEnforce)

		// Create without maximumExecutionTimeSeconds: mutating webhook defaults it to 120s.
		wlEnforce := utiltesting.MakeWorkload("wl-enforce", ns.Name).
			Queue(lqEnforce.Name).
			Active(false).
			Request(corev1.ResourceCPU, "1").
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlEnforce)).To(gomega.Succeed())
		gomega.Expect(wlEnforce.Spec.MaximumExecutionTimeSeconds).To(gomega.Equal(ptr.To[int32](120)))

		// Clearing maximumExecutionTimeSeconds to nil on Update must be rejected by WorkloadWebhook.
		wlUpdate := wlEnforce.DeepCopy()
		wlUpdate.Spec.MaximumExecutionTimeSeconds = nil
		err := k8sClient.Update(ctx, wlUpdate)
		gomega.Expect(err).To(gomega.HaveOccurred())
		gomega.Expect(err.Error()).To(gomega.ContainSubstring("maximumExecutionTimeSeconds"))
		gomega.Expect(err.Error()).To(gomega.ContainSubstring(wpEnforce.Name))

		// Under Audit mode, creating a Workload without maximumExecutionTimeSeconds is permitted with an [Audit] warning.
		cqAudit := utiltesting.MakeClusterQueue("cq-wh-audit-" + ns.Name).
			ResourceGroup(*utiltesting.MakeFlavorQuotas(rf.Name).Resource(corev1.ResourceCPU, "10").Obj()).
			Obj()
		registerCQ(cqAudit)
		lqAudit := utiltesting.MakeLocalQueue("lq-audit", ns.Name).ClusterQueue(cqAudit.Name).Obj()
		createAndSync(ctx, lqAudit)

		wpAudit := makeWalltimePolicy("wp-wh-audit-"+ns.Name).
			enforcementMode(kueuealpha.EnforcementModeAudit).
			targetRef(kueuealpha.PolicyTargetKindLocalQueue, lqAudit.Name, ptr.To(ns.Name)).
			defaultSeconds(120).
			inFlightLimit(corev1.ResourceCPU, 500).
			obj()
		registerPolicy(wpAudit)

		warnRecorder.Reset()
		wlAudit := utiltesting.MakeWorkload("wl-audit", ns.Name).
			Queue(lqAudit.Name).
			Active(false).
			Request(corev1.ResourceCPU, "1").
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlAudit)).To(gomega.Succeed())
		gomega.Expect(wlAudit.Spec.MaximumExecutionTimeSeconds).To(gomega.BeNil())
		gomega.Expect(warnRecorder.Get()).To(gomega.ContainElement(gomega.ContainSubstring("[Audit]")))
		gomega.Expect(readPolicyDecisionCounter(wpAudit.Name, "Audit", "reject", "InFlightLimit")).To(gomega.BeNumerically(">=", 1))
	})

	ginkgo.It("holds excess workload pre-QuotaReserved without preempting running lower-priority workloads", func() {
		cq := utiltesting.MakeClusterQueue("cq-hold-" + ns.Name).
			QueueingStrategy(kueue.BestEffortFIFO).
			Preemption(kueue.ClusterQueuePreemption{
				WithinClusterQueue: kueue.PreemptionPolicyLowerPriority,
			}).
			ResourceGroup(*utiltesting.MakeFlavorQuotas(rf.Name).Resource(corev1.ResourceCPU, "10").Obj()).
			Obj()
		registerCQ(cq)

		lq := utiltesting.MakeLocalQueue("lq-hold", ns.Name).ClusterQueue(cq.Name).Obj()
		createAndSync(ctx, lq)

		wp := makeWalltimePolicy("wp-hold-"+ns.Name).
			enforcementMode(kueuealpha.EnforcementModeEnforce).
			targetRef(kueuealpha.PolicyTargetKindClusterQueue, cq.Name, nil).
			defaultSeconds(60).
			inFlightLimit(corev1.ResourceCPU, 150).
			obj()
		registerPolicy(wp)

		wlLow := utiltesting.MakeWorkload("wl-low", ns.Name).
			Queue(lq.Name).
			Priority(10).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlLow)).To(gomega.Succeed())
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wlLow)

		// High-priority workload exceeds inFlightLimit (100 + 100 > 150): must stay
		// unreserved with InFlightWalltimeLimitExceeded and must NOT preempt wlLow.
		wlHigh := utiltesting.MakeWorkload("wl-high", ns.Name).
			Queue(lq.Name).
			Priority(1000).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlHigh)).To(gomega.Succeed())
		expectWorkloadHeldForInFlightLimit(ctx, wlHigh)

		gomega.Consistently(func(g gomega.Gomega) {
			var gotLow, gotHigh kueue.Workload
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wlLow), &gotLow)).To(gomega.Succeed())
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wlHigh), &gotHigh)).To(gomega.Succeed())
			g.Expect(workload.IsAdmitted(&gotLow)).To(gomega.BeTrue())
			g.Expect(workload.IsEvicted(&gotLow)).To(gomega.BeFalse())
			g.Expect(gotHigh.Status.Admission).To(gomega.BeNil())
		}, util.ConsistentDuration, util.Interval).Should(gomega.Succeed())
	})

	ginkgo.It("allows shorter BestEffortFIFO workload to bypass an inFlightLimit-held head workload", func() {
		cq := utiltesting.MakeClusterQueue("cq-bypass-" + ns.Name).
			QueueingStrategy(kueue.BestEffortFIFO).
			ResourceGroup(*utiltesting.MakeFlavorQuotas(rf.Name).Resource(corev1.ResourceCPU, "10").Obj()).
			Obj()
		registerCQ(cq)

		lq := utiltesting.MakeLocalQueue("lq-bypass", ns.Name).ClusterQueue(cq.Name).Obj()
		createAndSync(ctx, lq)

		wp := makeWalltimePolicy("wp-bypass-"+ns.Name).
			enforcementMode(kueuealpha.EnforcementModeEnforce).
			targetRef(kueuealpha.PolicyTargetKindClusterQueue, cq.Name, nil).
			defaultSeconds(60).
			inFlightLimit(corev1.ResourceCPU, 150).
			obj()
		registerPolicy(wp)

		wlRun := utiltesting.MakeWorkload("wl-run", ns.Name).
			Queue(lq.Name).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlRun)).To(gomega.Succeed())
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wlRun)

		wlLong := utiltesting.MakeWorkload("wl-long-held", ns.Name).
			Queue(lq.Name).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlLong)).To(gomega.Succeed())
		expectWorkloadHeldForInFlightLimit(ctx, wlLong)

		// Shorter job (30 cpu-s) fits inside remaining ~50 cpu-s headroom and bypasses wlLong.
		wlShort := utiltesting.MakeWorkload("wl-short-bypass", ns.Name).
			Queue(lq.Name).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(30).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlShort)).To(gomega.Succeed())
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wlShort)

		// wlLong remains unreserved until committed time clears.
		var gotLong kueue.Workload
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wlLong), &gotLong)).To(gomega.Succeed())
		gomega.Expect(gotLong.Status.Admission).To(gomega.BeNil())
	})

	ginkgo.It("admits held workloads automatically via burn-down timer and early on completion or eviction", func() {
		// Part A: Pure burn-down wake-up without any API events on the running workload.
		cqBurn := utiltesting.MakeClusterQueue("cq-burndown-" + ns.Name).
			QueueingStrategy(kueue.BestEffortFIFO).
			ResourceGroup(*utiltesting.MakeFlavorQuotas(rf.Name).Resource(corev1.ResourceCPU, "10").Obj()).
			Obj()
		registerCQ(cqBurn)
		lqBurn := utiltesting.MakeLocalQueue("lq-burndown", ns.Name).ClusterQueue(cqBurn.Name).Obj()
		createAndSync(ctx, lqBurn)

		wpBurn := makeWalltimePolicy("wp-burndown-"+ns.Name).
			enforcementMode(kueuealpha.EnforcementModeEnforce).
			targetRef(kueuealpha.PolicyTargetKindClusterQueue, cqBurn.Name, nil).
			defaultSeconds(10).
			inFlightLimit(corev1.ResourceCPU, 40).
			obj()
		registerPolicy(wpBurn)

		// wlBurnRun: 4 CPU * 10s = 40 cpu-s <= 40, burning down at 4 cpu/s.
		wlBurnRun := utiltesting.MakeWorkload("wl-burn-run", ns.Name).
			Queue(lqBurn.Name).
			Request(corev1.ResourceCPU, "4").
			MaximumExecutionTimeSeconds(10).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlBurnRun)).To(gomega.Succeed())
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wlBurnRun)

		// wlBurnWait: 2 CPU * 10s = 20 cpu-s -> 40 + 20 = 60 > 40; excess 20 cpu-s clears in ~5s
		// at burn rate 4 cpu/s via the 500ms minRequeueInterval burn-down timer (before wlBurnRun expires at 10s).
		wlBurnWait := utiltesting.MakeWorkload("wl-burn-wait", ns.Name).
			Queue(lqBurn.Name).
			Request(corev1.ResourceCPU, "2").
			MaximumExecutionTimeSeconds(10).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlBurnWait)).To(gomega.Succeed())
		expectWorkloadHeldForInFlightLimit(ctx, wlBurnWait)

		gomega.Eventually(func(g gomega.Gomega) {
			var got kueue.Workload
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wlBurnWait), &got)).To(gomega.Succeed())
			g.Expect(workload.IsAdmitted(&got)).To(gomega.BeTrue())
		}, util.LongTimeout, util.Interval).Should(gomega.Succeed())

		// Part B: Early unblock on workload completion (burn-down would otherwise take 50s).
		cqEarly := utiltesting.MakeClusterQueue("cq-early-" + ns.Name).
			QueueingStrategy(kueue.BestEffortFIFO).
			ResourceGroup(*utiltesting.MakeFlavorQuotas(rf.Name).Resource(corev1.ResourceCPU, "10").Obj()).
			Obj()
		registerCQ(cqEarly)
		lqEarly := utiltesting.MakeLocalQueue("lq-early", ns.Name).ClusterQueue(cqEarly.Name).Obj()
		createAndSync(ctx, lqEarly)

		wpEarly := makeWalltimePolicy("wp-early-"+ns.Name).
			enforcementMode(kueuealpha.EnforcementModeEnforce).
			targetRef(kueuealpha.PolicyTargetKindClusterQueue, cqEarly.Name, nil).
			defaultSeconds(100).
			inFlightLimit(corev1.ResourceCPU, 150).
			obj()
		registerPolicy(wpEarly)

		wlCompRun := utiltesting.MakeWorkload("wl-comp-run", ns.Name).
			Queue(lqEarly.Name).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlCompRun)).To(gomega.Succeed())
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wlCompRun)

		wlCompWait := utiltesting.MakeWorkload("wl-comp-wait", ns.Name).
			Queue(lqEarly.Name).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlCompWait)).To(gomega.Succeed())
		expectWorkloadHeldForInFlightLimit(ctx, wlCompWait)

		util.FinishWorkloads(ctx, k8sClient, wlCompRun)
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wlCompWait)

		// Part C: Early unblock on workload eviction (Evicted=True before QuotaReserved clears).
		wlEvictWait := utiltesting.MakeWorkload("wl-evict-wait", ns.Name).
			Queue(lqEarly.Name).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlEvictWait)).To(gomega.Succeed())
		expectWorkloadHeldForInFlightLimit(ctx, wlEvictWait)

		evictWorkloadWithoutClearingAdmission(ctx, wlCompWait)
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wlEvictWait)
	})

	ginkgo.It("unblocks held workloads immediately when WalltimePolicy relaxes or deletes inFlightLimit", func() {
		cq := utiltesting.MakeClusterQueue("cq-policy-crud-" + ns.Name).
			ResourceGroup(*utiltesting.MakeFlavorQuotas(rf.Name).Resource(corev1.ResourceCPU, "10").Obj()).
			Obj()
		registerCQ(cq)
		lq := utiltesting.MakeLocalQueue("lq-crud", ns.Name).ClusterQueue(cq.Name).Obj()
		createAndSync(ctx, lq)

		wp := makeWalltimePolicy("wp-crud-"+ns.Name).
			enforcementMode(kueuealpha.EnforcementModeEnforce).
			targetRef(kueuealpha.PolicyTargetKindClusterQueue, cq.Name, nil).
			defaultSeconds(100).
			inFlightLimit(corev1.ResourceCPU, 150).
			obj()
		registerPolicy(wp)

		wl1 := utiltesting.MakeWorkload("wl-crud-1", ns.Name).
			Queue(lq.Name).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl1)).To(gomega.Succeed())
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wl1)

		wl2 := utiltesting.MakeWorkload("wl-crud-2", ns.Name).
			Queue(lq.Name).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl2)).To(gomega.Succeed())
		expectWorkloadHeldForInFlightLimit(ctx, wl2)

		// Relax limit to 250 -> wl2 unblocks immediately.
		gomega.Eventually(func(g gomega.Gomega) {
			var latest kueuealpha.WalltimePolicy
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wp), &latest)).To(gomega.Succeed())
			latest.Spec.InFlightLimit[0].LimitSeconds = 250
			g.Expect(k8sClient.Update(ctx, &latest)).To(gomega.Succeed())
		}, util.Timeout, util.Interval).Should(gomega.Succeed())
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wl2)

		// wl3 exceeds 250 -> held until WalltimePolicy is deleted.
		wl3 := utiltesting.MakeWorkload("wl-crud-3", ns.Name).
			Queue(lq.Name).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl3)).To(gomega.Succeed())
		expectWorkloadHeldForInFlightLimit(ctx, wl3)

		deletePolicyAndSync(ctx, wp)
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wl3)
	})

	ginkgo.It("enforces Cohort-level inFlightLimit conjunctively with Cohort borrowing and FairSharing", func() {
		cohort := utiltesting.MakeCohort("cohort-" + ns.Name).Obj()
		registerCohort(cohort)

		cqA := utiltesting.MakeClusterQueue("cq-cohort-a-" + ns.Name).
			Cohort(cohort.Name).
			ResourceGroup(*utiltesting.MakeFlavorQuotas(rf.Name).Resource(corev1.ResourceCPU, "2").Obj()).
			Obj()
		registerCQ(cqA)

		cqB := utiltesting.MakeClusterQueue("cq-cohort-b-" + ns.Name).
			Cohort(cohort.Name).
			ResourceGroup(*utiltesting.MakeFlavorQuotas(rf.Name).Resource(corev1.ResourceCPU, "2").Obj()).
			Obj()
		registerCQ(cqB)

		lqA := utiltesting.MakeLocalQueue("lq-cohort-a", ns.Name).ClusterQueue(cqA.Name).Obj()
		createAndSync(ctx, lqA)
		lqB := utiltesting.MakeLocalQueue("lq-cohort-b", ns.Name).ClusterQueue(cqB.Name).Obj()
		createAndSync(ctx, lqB)

		wpCohort := makeWalltimePolicy("wp-cohort-"+ns.Name).
			enforcementMode(kueuealpha.EnforcementModeEnforce).
			targetRef(kueuealpha.PolicyTargetKindCohort, cohort.Name, nil).
			defaultSeconds(100).
			inFlightLimit(corev1.ResourceCPU, 350).
			obj()
		registerPolicy(wpCohort)

		// wlA borrows 1 CPU from cqB (3 CPU total * 100s = 300 cpu-s <= 350).
		wlA := utiltesting.MakeWorkload("wl-cohort-a", ns.Name).
			Queue(lqA.Name).
			Request(corev1.ResourceCPU, "3").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlA)).To(gomega.Succeed())
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wlA)

		// cqB still has 1 CPU spatially free, but 300 + 100 = 400 > 350 cohort limit -> held.
		wlB := utiltesting.MakeWorkload("wl-cohort-b", ns.Name).
			Queue(lqB.Name).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlB)).To(gomega.Succeed())
		expectWorkloadHeldForInFlightLimit(ctx, wlB)

		// Finishing wlA frees cohort committed resource-time and immediately admits wlB.
		util.FinishWorkloads(ctx, k8sClient, wlA)
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wlB)
	})

	ginkgo.It("scopes targetSelector independently per matched LocalQueue", func() {
		cq := utiltesting.MakeClusterQueue("cq-sel-" + ns.Name).
			QueueingStrategy(kueue.BestEffortFIFO).
			ResourceGroup(*utiltesting.MakeFlavorQuotas(rf.Name).Resource(corev1.ResourceCPU, "10").Obj()).
			Obj()
		registerCQ(cq)

		tierLabel := fmt.Sprintf("std-%s", ns.Name)
		lqA := utiltesting.MakeLocalQueue("lq-sel-a", ns.Name).
			ClusterQueue(cq.Name).
			Label("tier", tierLabel).
			Obj()
		createAndSync(ctx, lqA)

		lqB := utiltesting.MakeLocalQueue("lq-sel-b", ns.Name).
			ClusterQueue(cq.Name).
			Label("tier", tierLabel).
			Obj()
		createAndSync(ctx, lqB)

		wpSel := makeWalltimePolicy("wp-sel-"+ns.Name).
			enforcementMode(kueuealpha.EnforcementModeEnforce).
			targetSelector(kueuealpha.PolicyTargetKindLocalQueue, map[string]string{"tier": tierLabel}).
			defaultSeconds(100).
			inFlightLimit(corev1.ResourceCPU, 150).
			obj()
		registerPolicy(wpSel)

		wlA1 := utiltesting.MakeWorkload("wl-sel-a1", ns.Name).
			Queue(lqA.Name).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlA1)).To(gomega.Succeed())
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wlA1)

		wlA2 := utiltesting.MakeWorkload("wl-sel-a2", ns.Name).
			Queue(lqA.Name).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlA2)).To(gomega.Succeed())
		expectWorkloadHeldForInFlightLimit(ctx, wlA2)

		// Sibling LocalQueue lqB has its own independent 150 cpu-s budget and admits immediately.
		wlB1 := utiltesting.MakeWorkload("wl-sel-b1", ns.Name).
			Queue(lqB.Name).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlB1)).To(gomega.Succeed())
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wlB1)

		// Detaching tier label from lqA removes it from wpSel and unblocks wlA2 immediately.
		gomega.Eventually(func(g gomega.Gomega) {
			var latest kueue.LocalQueue
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(lqA), &latest)).To(gomega.Succeed())
			delete(latest.Labels, "tier")
			g.Expect(k8sClient.Update(ctx, &latest)).To(gomega.Succeed())
		}, util.Timeout, util.Interval).Should(gomega.Succeed())
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wlA2)
	})

	ginkgo.It("accounts for accumulatedPastExecutionTimeSeconds when re-admitting a preempted workload", func() {
		cq := utiltesting.MakeClusterQueue("cq-readmit-" + ns.Name).
			ResourceGroup(*utiltesting.MakeFlavorQuotas(rf.Name).Resource(corev1.ResourceCPU, "10").Obj()).
			Obj()
		registerCQ(cq)
		lq := utiltesting.MakeLocalQueue("lq-readmit", ns.Name).ClusterQueue(cq.Name).Obj()
		createAndSync(ctx, lq)

		wp := makeWalltimePolicy("wp-readmit-"+ns.Name).
			enforcementMode(kueuealpha.EnforcementModeEnforce).
			targetRef(kueuealpha.PolicyTargetKindClusterQueue, cq.Name, nil).
			defaultSeconds(100).
			inFlightLimit(corev1.ResourceCPU, 150).
			obj()
		registerPolicy(wp)

		wlRun := utiltesting.MakeWorkload("wl-readmit-run", ns.Name).
			Queue(lq.Name).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlRun)).To(gomega.Succeed())
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wlRun)

		// Create re-admitted candidate inactive first, stamp accumulatedPastExexcutionTimeSeconds=60
		// so remaining budget is 100 - 60 = 40s (100 + 40 = 140 <= 150), then activate it.
		wlReadmit := utiltesting.MakeWorkload("wl-readmit-cand", ns.Name).
			Queue(lq.Name).
			Active(false).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wlReadmit)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			var latest kueue.Workload
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wlReadmit), &latest)).To(gomega.Succeed())
			latest.Status.AccumulatedPastExexcutionTimeSeconds = ptr.To[int32](60)
			g.Expect(k8sClient.Status().Update(ctx, &latest)).To(gomega.Succeed())
		}, util.Timeout, util.Interval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			var latest kueue.Workload
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wlReadmit), &latest)).To(gomega.Succeed())
			latest.Spec.Active = ptr.To(true)
			g.Expect(k8sClient.Update(ctx, &latest)).To(gomega.Succeed())
		}, util.Timeout, util.Interval).Should(gomega.Succeed())

		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wlReadmit)
	})

	ginkgo.It("admits in Audit mode while recording decision counters and cleaning up committed gauges on policy delete", func() {
		cq := utiltesting.MakeClusterQueue("cq-audit-" + ns.Name).
			ResourceGroup(*utiltesting.MakeFlavorQuotas(rf.Name).Resource(corev1.ResourceCPU, "10").Obj()).
			Obj()
		registerCQ(cq)
		lq := utiltesting.MakeLocalQueue("lq-audit-sched", ns.Name).ClusterQueue(cq.Name).Obj()
		createAndSync(ctx, lq)

		wpAudit := makeWalltimePolicy("wp-audit-sched-"+ns.Name).
			enforcementMode(kueuealpha.EnforcementModeAudit).
			targetRef(kueuealpha.PolicyTargetKindClusterQueue, cq.Name, nil).
			defaultSeconds(100).
			inFlightLimit(corev1.ResourceCPU, 150).
			obj()
		registerPolicy(wpAudit)

		wl1 := utiltesting.MakeWorkload("wl-audit-1", ns.Name).
			Queue(lq.Name).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl1)).To(gomega.Succeed())
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wl1)

		// wl2 exceeds the Audit inFlightLimit (100 + 100 > 150): must STILL admit while
		// incrementing kueue_walltime_policy_decisions_total{mode="Audit", action="in_flight_hold"}.
		wl2 := utiltesting.MakeWorkload("wl-audit-2", ns.Name).
			Queue(lq.Name).
			Request(corev1.ResourceCPU, "1").
			MaximumExecutionTimeSeconds(100).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl2)).To(gomega.Succeed())
		util.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wl2)

		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(readPolicyDecisionCounter(
				wpAudit.Name,
				string(kueuealpha.EnforcementModeAudit),
				metrics.WalltimePolicyDecisionActionInFlightHold,
				constants.InFlightWalltimeLimitExceeded,
			)).To(gomega.BeNumerically(">=", 1))
		}, util.Timeout, util.Interval).Should(gomega.Succeed())

		// Live committed resource-seconds gauge must reflect active workloads under this scope.
		gomega.Eventually(func(g gomega.Gomega) {
			val, ok := hasInFlightCommittedSeries(string(kueuealpha.PolicyTargetKindClusterQueue), cq.Name, string(corev1.ResourceCPU))
			g.Expect(ok).To(gomega.BeTrue())
			g.Expect(val).To(gomega.BeNumerically(">", 0))
		}, util.Timeout, util.Interval).Should(gomega.Succeed())

		// Deleting the WalltimePolicy cleans up the stale gauge series for that scope.
		deletePolicyAndSync(ctx, wpAudit)
		gomega.Eventually(func(g gomega.Gomega) {
			_, ok := hasInFlightCommittedSeries(string(kueuealpha.PolicyTargetKindClusterQueue), cq.Name, string(corev1.ResourceCPU))
			g.Expect(ok).To(gomega.BeFalse())
		}, 10*time.Second, util.Interval).Should(gomega.Succeed())
	})
})
