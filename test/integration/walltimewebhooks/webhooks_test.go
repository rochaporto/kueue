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

package walltimewebhooks

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	controllerconsts "sigs.k8s.io/kueue/pkg/controller/constants"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
)

var _ = ginkgo.Describe("Walltime Webhooks", func() {
	var f *walltimeFixture

	ginkgo.BeforeEach(func() {
		f = setupWalltimeFixture(ctx)
	})

	ginkgo.AfterEach(func() {
		f.teardown(ctx)
	})

	ginkgo.Context("Human-readable walltime translation", func() {
		ginkgo.It("translates 10h, 3d, and 1h30m across Job, Pod, StatefulSet, and Workload", func() {
			cases := []struct {
				suffix     string
				walltime   string
				wantSecStr string
				wantSecInt int32
			}{
				{suffix: "10h", walltime: "10h", wantSecStr: "36000", wantSecInt: 36000},
				{suffix: "3d", walltime: "3d", wantSecStr: "259200", wantSecInt: 259200},
				{suffix: "1h30m", walltime: "1h30m", wantSecStr: "5400", wantSecInt: 5400},
			}

			for _, tc := range cases {
				opts := workloadOpts{queue: f.lq.Name, walltime: tc.walltime}

				// batch/v1 Job
				j := makeTestJob("job-"+tc.suffix, f.ns.Name, opts)
				gomega.Expect(k8sClient.Create(ctx, j)).To(gomega.Succeed())
				gotJob := &batchv1.Job{}
				gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(j), gotJob)).To(gomega.Succeed())
				gomega.Expect(gotJob.Labels).To(gomega.HaveKeyWithValue(controllerconsts.MaxExecTimeSecondsLabel, tc.wantSecStr))
				gomega.Expect(gotJob.Labels).To(gomega.HaveKeyWithValue(controllerconsts.WalltimeLabel, tc.walltime))

				// core/v1 Pod
				p := makeTestPod("pod-"+tc.suffix, f.ns.Name, opts)
				gomega.Expect(k8sClient.Create(ctx, p)).To(gomega.Succeed())
				gotPod := &corev1.Pod{}
				gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(p), gotPod)).To(gomega.Succeed())
				gomega.Expect(gotPod.Labels).To(gomega.HaveKeyWithValue(controllerconsts.MaxExecTimeSecondsLabel, tc.wantSecStr))
				gomega.Expect(gotPod.Labels).To(gomega.HaveKeyWithValue(controllerconsts.WalltimeLabel, tc.walltime))

				// apps/v1 StatefulSet (both top-level and pod template labels)
				ss := makeTestStatefulSet("sts-"+tc.suffix, f.ns.Name, opts)
				gomega.Expect(k8sClient.Create(ctx, ss)).To(gomega.Succeed())
				gotSS := &appsv1.StatefulSet{}
				gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ss), gotSS)).To(gomega.Succeed())
				gomega.Expect(gotSS.Labels).To(gomega.HaveKeyWithValue(controllerconsts.MaxExecTimeSecondsLabel, tc.wantSecStr))
				gomega.Expect(gotSS.Spec.Template.Labels).To(gomega.HaveKeyWithValue(controllerconsts.MaxExecTimeSecondsLabel, tc.wantSecStr))

				// kueue/v1beta1 Workload
				wl := makeTestWorkload("wl-"+tc.suffix, f.ns.Name, opts)
				gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())
				gotWL := &kueue.Workload{}
				gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
				gomega.Expect(gotWL.Spec.MaximumExecutionTimeSeconds).To(gomega.Equal(ptr.To(tc.wantSecInt)))
			}
		})

		ginkgo.It("rejects invalid walltime syntax across Job, Pod, StatefulSet, and Workload", func() {
			opts := workloadOpts{queue: f.lq.Name, walltime: "0h"}

			for _, obj := range []client.Object{
				makeTestJob("bad-job", f.ns.Name, opts),
				makeTestPod("bad-pod", f.ns.Name, opts),
				makeTestStatefulSet("bad-sts", f.ns.Name, opts),
				makeTestWorkload("bad-wl", f.ns.Name, opts),
			} {
				err := k8sClient.Create(ctx, obj)
				gomega.Expect(err).To(gomega.HaveOccurred())
				gomega.Expect(apierrors.IsForbidden(err) || apierrors.IsInvalid(err)).To(gomega.BeTrue(), "err: %v", err)
			}
		})

		ginkgo.It("enforces WalltimePolicy CRD validating webhook rules", func() {
			// defaultSeconds > maxSeconds must be rejected.
			err := k8sClient.Create(ctx, makePolicyForRef(
				"invalid-bounds-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindClusterQueue,
				nil,
				f.cq.Name,
				&kueuealpha.DurationLimits{
					DefaultSeconds: ptr.To[int32](7200),
					MaxSeconds:     ptr.To[int32](3600),
				},
			))
			gomega.Expect(err).To(gomega.HaveOccurred())

			// overridePartitionMax=Allow on ClusterQueue (non-WorkloadPriorityClass) must be rejected.
			err = k8sClient.Create(ctx, makePolicyForRef(
				"invalid-override-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindClusterQueue,
				nil,
				f.cq.Name,
				&kueuealpha.DurationLimits{
					MaxSeconds:           ptr.To[int32](7200),
					OverridePartitionMax: ptr.To(kueuealpha.PartitionMaxOverrideAllow),
				},
			))
			gomega.Expect(err).To(gomega.HaveOccurred())

			// maxPerJob without duration.defaultSeconds must be rejected.
			err = k8sClient.Create(ctx, makePolicyForRef(
				"invalid-mpj-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindLocalQueue,
				ptr.To(f.ns.Name),
				f.lq.Name,
				nil,
				kueuealpha.ResourceTimeLimit{
					Name:         gpuResourceName,
					LimitSeconds: 3600,
				},
			))
			gomega.Expect(err).To(gomega.HaveOccurred())
		})
	})

	ginkgo.Context("Dual-label conflict rejection", func() {
		ginkgo.It("rejects setting both kueue.x-k8s.io/walltime and kueue.x-k8s.io/max-exec-time-seconds across Job, Pod, StatefulSet, and Workload", func() {
			opts := workloadOpts{
				queue:        f.lq.Name,
				walltime:     "2h",
				maxExecLabel: "7200",
			}

			for _, obj := range []client.Object{
				makeTestJob("dual-job", f.ns.Name, opts),
				makeTestPod("dual-pod", f.ns.Name, opts),
				makeTestStatefulSet("dual-sts", f.ns.Name, opts),
				makeTestWorkload("dual-wl", f.ns.Name, opts),
			} {
				err := k8sClient.Create(ctx, obj)
				gomega.Expect(err).To(gomega.HaveOccurred())
				gomega.Expect(err.Error()).To(gomega.ContainSubstring("cannot specify both"))
			}
		})

		ginkgo.It("rejects dual labels with a mismatched walltime-translated annotation", func() {
			opts := workloadOpts{
				queue:        f.lq.Name,
				walltime:     "2h",
				maxExecLabel: "7200",
				annotations: map[string]string{
					"kueue.x-k8s.io/walltime-translated": "3600",
				},
			}
			err := k8sClient.Create(ctx, makeTestJob("spoof-dual-job", f.ns.Name, opts))
			gomega.Expect(err).To(gomega.HaveOccurred())
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("cannot specify both"))
		})
	})

	ginkgo.Context("DefaultTime injection and AdmissionResponse warnings", func() {
		var policyName string

		ginkgo.BeforeEach(func() {
			policyName = "default-policy-" + f.ns.Name
			f.registerPolicy(ctx, makePolicyForRef(
				policyName,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindLocalQueue,
				ptr.To(f.ns.Name),
				f.lq.Name,
				&kueuealpha.DurationLimits{
					DefaultSeconds: ptr.To[int32](14400), // 4h
					MaxSeconds:     ptr.To[int32](86400), // 24h
				},
			))
		})

		ginkgo.It("injects DefaultTime and returns AdmissionResponse.Warnings for Job, Pod, StatefulSet, and Workload", func() {
			opts := workloadOpts{queue: f.lq.Name}

			// Job
			warnRecorder.Reset()
			j := makeTestJob("def-job", f.ns.Name, opts)
			gomega.Expect(k8sClient.Create(ctx, j)).To(gomega.Succeed())
			gotJob := &batchv1.Job{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(j), gotJob)).To(gomega.Succeed())
			gomega.Expect(gotJob.Labels).To(gomega.HaveKeyWithValue(controllerconsts.MaxExecTimeSecondsLabel, "14400"))
			gomega.Expect(warnRecorder.Get()).To(gomega.ContainElement(gomega.And(
				gomega.ContainSubstring(policyName),
				gomega.ContainSubstring("4h"),
				gomega.ContainSubstring("14400s"),
			)))

			// Pod
			warnRecorder.Reset()
			p := makeTestPod("def-pod", f.ns.Name, opts)
			gomega.Expect(k8sClient.Create(ctx, p)).To(gomega.Succeed())
			gotPod := &corev1.Pod{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(p), gotPod)).To(gomega.Succeed())
			gomega.Expect(gotPod.Labels).To(gomega.HaveKeyWithValue(controllerconsts.MaxExecTimeSecondsLabel, "14400"))
			gomega.Expect(warnRecorder.Get()).To(gomega.ContainElement(gomega.And(
				gomega.ContainSubstring(policyName),
				gomega.ContainSubstring("14400s"),
			)))

			// StatefulSet
			warnRecorder.Reset()
			ss := makeTestStatefulSet("def-sts", f.ns.Name, opts)
			gomega.Expect(k8sClient.Create(ctx, ss)).To(gomega.Succeed())
			gotSS := &appsv1.StatefulSet{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ss), gotSS)).To(gomega.Succeed())
			gomega.Expect(gotSS.Labels).To(gomega.HaveKeyWithValue(controllerconsts.MaxExecTimeSecondsLabel, "14400"))
			gomega.Expect(gotSS.Spec.Template.Labels).To(gomega.HaveKeyWithValue(controllerconsts.MaxExecTimeSecondsLabel, "14400"))
			gomega.Expect(warnRecorder.Get()).To(gomega.ContainElement(gomega.And(
				gomega.ContainSubstring(policyName),
				gomega.ContainSubstring("14400s"),
			)))

			// Workload
			warnRecorder.Reset()
			wl := makeTestWorkload("def-wl", f.ns.Name, opts)
			gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())
			gotWL := &kueue.Workload{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			gomega.Expect(gotWL.Spec.MaximumExecutionTimeSeconds).To(gomega.Equal(ptr.To[int32](14400)))
			gomega.Expect(warnRecorder.Get()).To(gomega.ContainElement(gomega.And(
				gomega.ContainSubstring(policyName),
				gomega.ContainSubstring("14400s"),
			)))
		})

		ginkgo.It("does not emit a DefaultTime warning when the user explicitly specifies walltime equal to default", func() {
			warnRecorder.Reset()
			gomega.Expect(k8sClient.Create(ctx, makeTestJob("explicit-job", f.ns.Name, workloadOpts{
				queue:    f.lq.Name,
				walltime: "4h",
			}))).To(gomega.Succeed())
			gomega.Expect(warnRecorder.Get()).To(gomega.BeEmpty())

			warnRecorder.Reset()
			gomega.Expect(k8sClient.Create(ctx, makeTestWorkload("explicit-wl", f.ns.Name, workloadOpts{
				queue:    f.lq.Name,
				walltime: "4h",
			}))).To(gomega.Succeed())
			gomega.Expect(warnRecorder.GetWalltime()).To(gomega.BeEmpty())
		})
	})

	ginkgo.Context("Hierarchical MaxWall and OverPartQOS", func() {
		ginkgo.It("enforces tightest MaxWall across Cohort -> ClusterQueue -> LocalQueue", func() {
			// Cohort: 48h, ClusterQueue: 24h, LocalQueue: 6h.
			f.registerPolicy(ctx, makePolicyForRef(
				"cohort-max-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindCohort,
				nil,
				f.cohort.Name,
				&kueuealpha.DurationLimits{MaxSeconds: ptr.To[int32](172800)},
			))
			f.registerPolicy(ctx, makePolicyForRef(
				"cq-max-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindClusterQueue,
				nil,
				f.cq.Name,
				&kueuealpha.DurationLimits{MaxSeconds: ptr.To[int32](86400)},
			))
			f.registerPolicy(ctx, makePolicyForRef(
				"lq-max-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindLocalQueue,
				ptr.To(f.ns.Name),
				f.lq.Name,
				&kueuealpha.DurationLimits{MaxSeconds: ptr.To[int32](21600)},
			))

			// 6h is accepted across all four kinds; 7h is rejected by the LocalQueue cap.
			allowOpts := workloadOpts{queue: f.lq.Name, walltime: "6h"}
			denyOpts := workloadOpts{queue: f.lq.Name, walltime: "7h"}

			for idx, obj := range []client.Object{
				makeTestJob("hier-allow-job", f.ns.Name, allowOpts),
				makeTestPod("hier-allow-pod", f.ns.Name, allowOpts),
				makeTestStatefulSet("hier-allow-sts", f.ns.Name, allowOpts),
				makeTestWorkload("hier-allow-wl", f.ns.Name, allowOpts),
			} {
				gomega.Expect(k8sClient.Create(ctx, obj)).To(gomega.Succeed(), "case %d should be allowed", idx)
			}

			for idx, obj := range []client.Object{
				makeTestJob("hier-deny-job", f.ns.Name, denyOpts),
				makeTestPod("hier-deny-pod", f.ns.Name, denyOpts),
				makeTestStatefulSet("hier-deny-sts", f.ns.Name, denyOpts),
				makeTestWorkload("hier-deny-wl", f.ns.Name, denyOpts),
			} {
				err := k8sClient.Create(ctx, obj)
				gomega.Expect(err).To(gomega.HaveOccurred(), "case %d should be denied", idx)
				gomega.Expect(err.Error()).To(gomega.ContainSubstring("lq-max-" + f.ns.Name))
			}

			// A second LocalQueue without its own maxSeconds inherits the 24h ClusterQueue cap.
			lqInherited := utiltesting.MakeLocalQueue("lq-inherited", f.ns.Name).ClusterQueue(f.cq.Name).Obj()
			createAndSync(ctx, lqInherited)

			gomega.Expect(k8sClient.Create(ctx, makeTestJob("cq-allow-job", f.ns.Name, workloadOpts{
				queue:    lqInherited.Name,
				walltime: "24h",
			}))).To(gomega.Succeed())
			err := k8sClient.Create(ctx, makeTestJob("cq-deny-job", f.ns.Name, workloadOpts{
				queue:    lqInherited.Name,
				walltime: "25h",
			}))
			gomega.Expect(err).To(gomega.HaveOccurred())
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("cq-max-" + f.ns.Name))

			// Verify Cohort ceiling wins when Cohort (12h) is tighter than ClusterQueue (24h).
			cohortTight := utiltesting.MakeCohort("cohort-tight-" + f.ns.Name).Obj()
			createAndSync(ctx, cohortTight)
			ginkgo.DeferCleanup(func() { deleteAndSync(ctx, cohortTight) })

			cqTight := utiltesting.MakeClusterQueue("cq-tight-" + f.ns.Name).Cohort(cohortTight.Name).Obj()
			createAndSync(ctx, cqTight)
			ginkgo.DeferCleanup(func() { deleteClusterQueueAndSync(ctx, cqTight) })

			lqTight := utiltesting.MakeLocalQueue("lq-tight", f.ns.Name).ClusterQueue(cqTight.Name).Obj()
			createAndSync(ctx, lqTight)

			f.registerPolicy(ctx, makePolicyForRef(
				"cohort-tight-max-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindCohort,
				nil,
				cohortTight.Name,
				&kueuealpha.DurationLimits{MaxSeconds: ptr.To[int32](43200)}, // 12h
			))
			f.registerPolicy(ctx, makePolicyForRef(
				"cq-loose-max-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindClusterQueue,
				nil,
				cqTight.Name,
				&kueuealpha.DurationLimits{MaxSeconds: ptr.To[int32](86400)}, // 24h
			))

			gomega.Expect(k8sClient.Create(ctx, makeTestJob("cohort-ok-job", f.ns.Name, workloadOpts{
				queue:    lqTight.Name,
				walltime: "12h",
			}))).To(gomega.Succeed())
			err = k8sClient.Create(ctx, makeTestJob("cohort-deny-job", f.ns.Name, workloadOpts{
				queue:    lqTight.Name,
				walltime: "13h",
			}))
			gomega.Expect(err).To(gomega.HaveOccurred())
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("cohort-tight-max-" + f.ns.Name))
		})

		ginkgo.It("allows OverPartQOS WorkloadPriorityClass to exceed ClusterQueue maxSeconds up to QoS and Cohort caps", func() {
			// Cohort: 72h, ClusterQueue: 24h, LocalQueue: no LQ max.
			f.registerPolicy(ctx, makePolicyForRef(
				"cohort-op-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindCohort,
				nil,
				f.cohort.Name,
				&kueuealpha.DurationLimits{MaxSeconds: ptr.To[int32](259200)},
			))
			f.registerPolicy(ctx, makePolicyForRef(
				"cq-op-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindClusterQueue,
				nil,
				f.cq.Name,
				&kueuealpha.DurationLimits{MaxSeconds: ptr.To[int32](86400)},
			))

			allowPC := utiltesting.MakeWorkloadPriorityClass("qos-allow-" + f.ns.Name).PriorityValue(1000).Obj()
			f.registerPriorityClass(ctx, allowPC)
			f.registerPolicy(ctx, makePolicyForRef(
				"wpc-allow-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindWorkloadPriorityClass,
				nil,
				allowPC.Name,
				&kueuealpha.DurationLimits{
					MaxSeconds:           ptr.To[int32](172800), // 48h
					OverridePartitionMax: ptr.To(kueuealpha.PartitionMaxOverrideAllow),
				},
			))

			neverPC := utiltesting.MakeWorkloadPriorityClass("qos-never-" + f.ns.Name).PriorityValue(500).Obj()
			f.registerPriorityClass(ctx, neverPC)
			f.registerPolicy(ctx, makePolicyForRef(
				"wpc-never-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindWorkloadPriorityClass,
				nil,
				neverPC.Name,
				&kueuealpha.DurationLimits{
					MaxSeconds:           ptr.To[int32](172800),
					OverridePartitionMax: ptr.To(kueuealpha.PartitionMaxOverrideNever),
				},
			))

			// Without OverPartQOS (or with overridePartitionMax=Never), 36h is rejected by the 24h ClusterQueue cap.
			for _, opts := range []workloadOpts{
				{queue: f.lq.Name, walltime: "36h"},
				{queue: f.lq.Name, walltime: "36h", priorityClass: neverPC.Name},
			} {
				err := k8sClient.Create(ctx, makeTestJob("no-op-job", f.ns.Name, opts))
				gomega.Expect(err).To(gomega.HaveOccurred())
				gomega.Expect(err.Error()).To(gomega.ContainSubstring("cq-op-" + f.ns.Name))
			}

			// With OverPartQOS=Allow, 36h succeeds across Job, Pod, StatefulSet, and Workload.
			opAllowOpts := workloadOpts{queue: f.lq.Name, walltime: "36h", priorityClass: allowPC.Name}
			for _, obj := range []client.Object{
				makeTestJob("op-allow-job", f.ns.Name, opAllowOpts),
				makeTestPod("op-allow-pod", f.ns.Name, opAllowOpts),
				makeTestStatefulSet("op-allow-sts", f.ns.Name, opAllowOpts),
				makeTestWorkload("op-allow-wl", f.ns.Name, opAllowOpts),
			} {
				gomega.Expect(k8sClient.Create(ctx, obj)).To(gomega.Succeed())
			}

			// 49h still exceeds the WPC 48h ceiling and is rejected across all four kinds.
			opDenyOpts := workloadOpts{queue: f.lq.Name, walltime: "49h", priorityClass: allowPC.Name}
			for _, obj := range []client.Object{
				makeTestJob("op-deny-job", f.ns.Name, opDenyOpts),
				makeTestPod("op-deny-pod", f.ns.Name, opDenyOpts),
				makeTestStatefulSet("op-deny-sts", f.ns.Name, opDenyOpts),
				makeTestWorkload("op-deny-wl", f.ns.Name, opDenyOpts),
			} {
				err := k8sClient.Create(ctx, obj)
				gomega.Expect(err).To(gomega.HaveOccurred())
				gomega.Expect(err.Error()).To(gomega.ContainSubstring("wpc-allow-" + f.ns.Name))
			}
		})
	})

	ginkgo.Context("Validating gracePeriod ceiling (never mutates PodSpec)", func() {
		ginkgo.BeforeEach(func() {
			f.registerPolicy(ctx, makePolicyForRef(
				"grace-policy-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindLocalQueue,
				ptr.To(f.ns.Name),
				f.lq.Name,
				&kueuealpha.DurationLimits{
					GracePeriodSeconds: ptr.To[int32](300),
				},
			))
		})

		ginkgo.It("rejects oversized terminationGracePeriodSeconds and never mutates accepted PodSpecs across Job, Pod, StatefulSet, and Workload", func() {
			oversized := workloadOpts{queue: f.lq.Name, walltime: "1h", gracePeriod: ptr.To[int64](600)}
			for _, obj := range []client.Object{
				makeTestJob("grace-deny-job", f.ns.Name, oversized),
				makeTestPod("grace-deny-pod", f.ns.Name, oversized),
				makeTestStatefulSet("grace-deny-sts", f.ns.Name, oversized),
				makeTestWorkload("grace-deny-wl", f.ns.Name, oversized),
			} {
				err := k8sClient.Create(ctx, obj)
				gomega.Expect(err).To(gomega.HaveOccurred())
				gomega.Expect(err.Error()).To(gomega.ContainSubstring("terminationGracePeriodSeconds"))
			}

			// Exact-boundary value (300 == gracePeriodSeconds) must be accepted and preserved.
			exact := workloadOpts{queue: f.lq.Name, walltime: "1h", gracePeriod: ptr.To[int64](300)}
			pExact := makeTestPod("grace-exact-pod", f.ns.Name, exact)
			gomega.Expect(k8sClient.Create(ctx, pExact)).To(gomega.Succeed())
			gotPodExact := &corev1.Pod{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pExact), gotPodExact)).To(gomega.Succeed())
			gomega.Expect(gotPodExact.Spec.TerminationGracePeriodSeconds).To(gomega.Equal(ptr.To[int64](300)))

			// Within-ceiling values must be accepted and preserved verbatim (never rewritten to 300).
			within := workloadOpts{queue: f.lq.Name, walltime: "1h", gracePeriod: ptr.To[int64](120)}

			j := makeTestJob("grace-ok-job", f.ns.Name, within)
			gomega.Expect(k8sClient.Create(ctx, j)).To(gomega.Succeed())
			gotJob := &batchv1.Job{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(j), gotJob)).To(gomega.Succeed())
			gomega.Expect(gotJob.Spec.Template.Spec.TerminationGracePeriodSeconds).To(gomega.Equal(ptr.To[int64](120)))

			p := makeTestPod("grace-ok-pod", f.ns.Name, within)
			gomega.Expect(k8sClient.Create(ctx, p)).To(gomega.Succeed())
			gotPod := &corev1.Pod{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(p), gotPod)).To(gomega.Succeed())
			gomega.Expect(gotPod.Spec.TerminationGracePeriodSeconds).To(gomega.Equal(ptr.To[int64](120)))

			ss := makeTestStatefulSet("grace-ok-sts", f.ns.Name, within)
			gomega.Expect(k8sClient.Create(ctx, ss)).To(gomega.Succeed())
			gotSS := &appsv1.StatefulSet{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ss), gotSS)).To(gomega.Succeed())
			gomega.Expect(gotSS.Spec.Template.Spec.TerminationGracePeriodSeconds).To(gomega.Equal(ptr.To[int64](120)))

			wl := makeTestWorkload("grace-ok-wl", f.ns.Name, within)
			gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())
			gotWL := &kueue.Workload{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			gomega.Expect(gotWL.Spec.PodSets[0].Template.Spec.TerminationGracePeriodSeconds).To(gomega.Equal(ptr.To[int64](120)))

			// Omitted terminationGracePeriodSeconds must NOT be mutated to policy gracePeriodSeconds (300).
			omitted := workloadOpts{queue: f.lq.Name, walltime: "1h"}
			wlOmitted := makeTestWorkload("grace-nil-wl", f.ns.Name, omitted)
			gomega.Expect(k8sClient.Create(ctx, wlOmitted)).To(gomega.Succeed())
			gotWLOmitted := &kueue.Workload{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wlOmitted), gotWLOmitted)).To(gomega.Succeed())
			gomega.Expect(gotWLOmitted.Spec.PodSets[0].Template.Spec.TerminationGracePeriodSeconds).To(gomega.BeNil())

			jOmitted := makeTestJob("grace-nil-job", f.ns.Name, omitted)
			gomega.Expect(k8sClient.Create(ctx, jOmitted)).To(gomega.Succeed())
			gotJOmitted := &batchv1.Job{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(jOmitted), gotJOmitted)).To(gomega.Succeed())
			gomega.Expect(gotJOmitted.Spec.Template.Spec.TerminationGracePeriodSeconds).NotTo(gomega.Equal(ptr.To[int64](300)))
		})
	})

	ginkgo.Context("MaxTRESMinsPerJob (maxPerJob) across multi-PodSet and replicated workloads", func() {
		ginkgo.BeforeEach(func() {
			// Budget: 8 GPU-hours = 28800 GPU-seconds.
			f.registerPolicy(ctx, makePolicyForRef(
				"maxperjob-policy-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindLocalQueue,
				ptr.To(f.ns.Name),
				f.lq.Name,
				&kueuealpha.DurationLimits{
					DefaultSeconds: ptr.To[int32](3600),
					MaxSeconds:     ptr.To[int32](86400),
				},
				kueuealpha.ResourceTimeLimit{
					Name:         gpuResourceName,
					LimitSeconds: 28800,
				},
			))
		})

		ginkgo.It("accepts exact-budget and rejects over-budget multi-PodSet Workload, Job, StatefulSet, and Pod", func() {
			// Multi-PodSet Workload: leader (1 * 2 GPUs) + worker (3 * 2 GPUs) = 8 GPUs.
			// 1h = 8 * 3600 = 28800s (allowed); 1h1m = 8 * 3660 = 29280s (rejected).
			gomega.Expect(k8sClient.Create(ctx, makeMultiPodSetWorkload("mpj-ok-wl", f.ns.Name, f.lq.Name, "1h", 1, 3, "2"))).To(gomega.Succeed())
			err := k8sClient.Create(ctx, makeMultiPodSetWorkload("mpj-deny-wl", f.ns.Name, f.lq.Name, "1h1m", 1, 3, "2"))
			gomega.Expect(err).To(gomega.HaveOccurred())
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("maxPerJob"))

			// Parallel Job: parallelism=4 * 1 GPU = 4 GPUs; 2h = 28800s (allowed), 3h = 43200s (rejected).
			gomega.Expect(k8sClient.Create(ctx, makeTestJob("mpj-ok-job", f.ns.Name, workloadOpts{
				queue: f.lq.Name, walltime: "2h", parallelism: 4, gpuPerPod: "1",
			}))).To(gomega.Succeed())
			err = k8sClient.Create(ctx, makeTestJob("mpj-deny-job", f.ns.Name, workloadOpts{
				queue: f.lq.Name, walltime: "3h", parallelism: 4, gpuPerPod: "1",
			}))
			gomega.Expect(err).To(gomega.HaveOccurred())
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("maxPerJob"))

			// Replicated StatefulSet: replicas=2 * 2 GPUs = 4 GPUs; 2h = 28800s (allowed), 3h = 43200s (rejected).
			gomega.Expect(k8sClient.Create(ctx, makeTestStatefulSet("mpj-ok-sts", f.ns.Name, workloadOpts{
				queue: f.lq.Name, walltime: "2h", replicas: 2, gpuPerPod: "2",
			}))).To(gomega.Succeed())
			err = k8sClient.Create(ctx, makeTestStatefulSet("mpj-deny-sts", f.ns.Name, workloadOpts{
				queue: f.lq.Name, walltime: "3h", replicas: 2, gpuPerPod: "2",
			}))
			gomega.Expect(err).To(gomega.HaveOccurred())
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("maxPerJob"))

			// Single Pod: 8 GPUs; 1h = 28800s (allowed), 2h = 57600s (rejected).
			gomega.Expect(k8sClient.Create(ctx, makeTestPod("mpj-ok-pod", f.ns.Name, workloadOpts{
				queue: f.lq.Name, walltime: "1h", gpuPerPod: "8",
			}))).To(gomega.Succeed())
			err = k8sClient.Create(ctx, makeTestPod("mpj-deny-pod", f.ns.Name, workloadOpts{
				queue: f.lq.Name, walltime: "2h", gpuPerPod: "8",
			}))
			gomega.Expect(err).To(gomega.HaveOccurred())
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("maxPerJob"))
		})
	})
})
