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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	controllerconsts "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
)

var _ = ginkgo.Describe("Walltime Webhook Modes and Safety Guards", func() {
	var f *walltimeFixture

	ginkgo.BeforeEach(func() {
		f = setupWalltimeFixture(ctx)
	})

	ginkgo.AfterEach(func() {
		f.teardown(ctx)
	})

	ginkgo.Context("Strictly non-destructive Audit rollout mode", func() {
		var auditPolicyName string

		ginkgo.BeforeEach(func() {
			auditPolicyName = "audit-policy-" + f.ns.Name
			f.registerPolicy(ctx, makePolicyForRef(
				auditPolicyName,
				kueuealpha.EnforcementModeAudit,
				kueuealpha.PolicyTargetKindLocalQueue,
				ptr.To(f.ns.Name),
				f.lq.Name,
				&kueuealpha.DurationLimits{
					DefaultSeconds:     ptr.To[int32](3600), // 1h
					MaxSeconds:         ptr.To[int32](7200), // 2h
					GracePeriodSeconds: ptr.To[int32](120),
				},
				kueuealpha.ResourceTimeLimit{
					Name:         gpuResourceName,
					LimitSeconds: 7200,
				},
			))
		})

		ginkgo.It("performs zero mutation on omitted walltime, captures Audit warnings, and increments decision metrics", func() {
			before := decisionCounterValue(auditPolicyName, "Audit", "default", "DefaultTime")
			opts := workloadOpts{queue: f.lq.Name}

			// Job
			warnRecorder.Reset()
			j := makeTestJob("audit-def-job", f.ns.Name, opts)
			gomega.Expect(k8sClient.Create(ctx, j)).To(gomega.Succeed())
			gotJob := &batchv1.Job{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(j), gotJob)).To(gomega.Succeed())
			gomega.Expect(gotJob.Labels).NotTo(gomega.HaveKey(controllerconsts.MaxExecTimeSecondsLabel))
			gomega.Expect(gotJob.Annotations).NotTo(gomega.HaveKey("kueue.x-k8s.io/walltime-defaulted"))
			gomega.Expect(warnRecorder.Get()).To(gomega.ContainElement(gomega.And(
				gomega.ContainSubstring("[Audit]"),
				gomega.ContainSubstring(auditPolicyName),
			)))

			// Pod
			warnRecorder.Reset()
			p := makeTestPod("audit-def-pod", f.ns.Name, opts)
			gomega.Expect(k8sClient.Create(ctx, p)).To(gomega.Succeed())
			gotPod := &corev1.Pod{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(p), gotPod)).To(gomega.Succeed())
			gomega.Expect(gotPod.Labels).NotTo(gomega.HaveKey(controllerconsts.MaxExecTimeSecondsLabel))
			gomega.Expect(warnRecorder.Get()).To(gomega.ContainElement(gomega.ContainSubstring("[Audit]")))

			// StatefulSet
			warnRecorder.Reset()
			ss := makeTestStatefulSet("audit-def-sts", f.ns.Name, opts)
			gomega.Expect(k8sClient.Create(ctx, ss)).To(gomega.Succeed())
			gotSS := &appsv1.StatefulSet{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ss), gotSS)).To(gomega.Succeed())
			gomega.Expect(gotSS.Labels).NotTo(gomega.HaveKey(controllerconsts.MaxExecTimeSecondsLabel))
			gomega.Expect(gotSS.Spec.Template.Labels).NotTo(gomega.HaveKey(controllerconsts.MaxExecTimeSecondsLabel))
			gomega.Expect(warnRecorder.Get()).To(gomega.ContainElement(gomega.ContainSubstring("[Audit]")))

			// Workload
			warnRecorder.Reset()
			wl := makeTestWorkload("audit-def-wl", f.ns.Name, opts)
			gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())
			gotWL := &kueue.Workload{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			gomega.Expect(gotWL.Spec.MaximumExecutionTimeSeconds).To(gomega.BeNil())
			gomega.Expect(gotWL.Annotations).NotTo(gomega.HaveKey("kueue.x-k8s.io/walltime-defaulted"))
			gomega.Expect(warnRecorder.Get()).To(gomega.ContainElement(gomega.ContainSubstring("[Audit]")))

			after := decisionCounterValue(auditPolicyName, "Audit", "default", "DefaultTime")
			gomega.Expect(after - before).To(gomega.BeNumerically("==", 4))
		})

		ginkgo.It("never rejects MaxWall, gracePeriod, or maxPerJob violations in Audit mode while recording warnings and metrics", func() {
			beforeMaxWall := decisionCounterValue(auditPolicyName, "Audit", "reject", "MaxWall")
			beforeGrace := decisionCounterValue(auditPolicyName, "Audit", "reject", "GracePeriod")
			beforeMaxPerJob := decisionCounterValue(auditPolicyName, "Audit", "reject", "MaxTRESMinsPerJob")

			violating := workloadOpts{
				queue:       f.lq.Name,
				walltime:    "4h", // exceeds 2h MaxWall
				gracePeriod: ptr.To[int64](600),
				gpuPerPod:   "4", // 4 * 14400 = 57600s > 7200s
			}

			checkAuditWarnings := func(warns []string) {
				gomega.Expect(warns).To(gomega.ContainElement(gomega.And(
					gomega.ContainSubstring("[Audit]"),
					gomega.ContainSubstring("exceeds effective max"),
				)))
				gomega.Expect(warns).To(gomega.ContainElement(gomega.And(
					gomega.ContainSubstring("[Audit]"),
					gomega.ContainSubstring("terminationGracePeriodSeconds"),
				)))
				gomega.Expect(warns).To(gomega.ContainElement(gomega.And(
					gomega.ContainSubstring("[Audit]"),
					gomega.ContainSubstring("maxPerJob"),
				)))
			}

			// Job
			warnRecorder.Reset()
			j := makeTestJob("audit-viol-job", f.ns.Name, violating)
			gomega.Expect(k8sClient.Create(ctx, j)).To(gomega.Succeed())
			gotJob := &batchv1.Job{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(j), gotJob)).To(gomega.Succeed())
			gomega.Expect(gotJob.Labels).NotTo(gomega.HaveKey(controllerconsts.MaxExecTimeSecondsLabel))
			gomega.Expect(gotJob.Spec.Template.Spec.TerminationGracePeriodSeconds).To(gomega.Equal(ptr.To[int64](600)))
			checkAuditWarnings(warnRecorder.Get())

			// Pod
			warnRecorder.Reset()
			p := makeTestPod("audit-viol-pod", f.ns.Name, violating)
			gomega.Expect(k8sClient.Create(ctx, p)).To(gomega.Succeed())
			gotPod := &corev1.Pod{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(p), gotPod)).To(gomega.Succeed())
			gomega.Expect(gotPod.Labels).NotTo(gomega.HaveKey(controllerconsts.MaxExecTimeSecondsLabel))
			gomega.Expect(gotPod.Spec.TerminationGracePeriodSeconds).To(gomega.Equal(ptr.To[int64](600)))
			checkAuditWarnings(warnRecorder.Get())

			// StatefulSet
			warnRecorder.Reset()
			ss := makeTestStatefulSet("audit-viol-sts", f.ns.Name, violating)
			gomega.Expect(k8sClient.Create(ctx, ss)).To(gomega.Succeed())
			gotSS := &appsv1.StatefulSet{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ss), gotSS)).To(gomega.Succeed())
			gomega.Expect(gotSS.Labels).NotTo(gomega.HaveKey(controllerconsts.MaxExecTimeSecondsLabel))
			gomega.Expect(gotSS.Spec.Template.Labels).NotTo(gomega.HaveKey(controllerconsts.MaxExecTimeSecondsLabel))
			gomega.Expect(gotSS.Spec.Template.Spec.TerminationGracePeriodSeconds).To(gomega.Equal(ptr.To[int64](600)))
			checkAuditWarnings(warnRecorder.Get())

			// Workload
			warnRecorder.Reset()
			wl := makeTestWorkload("audit-viol-wl", f.ns.Name, violating)
			gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())
			gotWL := &kueue.Workload{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			gomega.Expect(gotWL.Spec.MaximumExecutionTimeSeconds).To(gomega.BeNil())
			gomega.Expect(gotWL.Spec.PodSets[0].Template.Spec.TerminationGracePeriodSeconds).To(gomega.Equal(ptr.To[int64](600)))
			checkAuditWarnings(warnRecorder.Get())

			gomega.Expect(decisionCounterValue(auditPolicyName, "Audit", "reject", "MaxWall") - beforeMaxWall).To(gomega.BeNumerically("==", 4))
			gomega.Expect(decisionCounterValue(auditPolicyName, "Audit", "reject", "GracePeriod") - beforeGrace).To(gomega.BeNumerically("==", 4))
			gomega.Expect(decisionCounterValue(auditPolicyName, "Audit", "reject", "MaxTRESMinsPerJob") - beforeMaxPerJob).To(gomega.BeNumerically("==", 4))
		})
	})

	ginkgo.Context("PolicyConflict fail-closed admission behavior", func() {
		ginkgo.It("fails closed across Job, Pod, StatefulSet, and Workload when overlapping policies target the same LocalQueue, and recovers once resolved", func() {
			p1 := makePolicyForRef(
				"conflict-ref-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindLocalQueue,
				ptr.To(f.ns.Name),
				f.lq.Name,
				&kueuealpha.DurationLimits{MaxSeconds: ptr.To[int32](86400)},
			)
			p2 := makePolicyForSelector(
				"conflict-sel-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindLocalQueue,
				map[string]string{"env": f.ns.Name},
				&kueuealpha.DurationLimits{MaxSeconds: ptr.To[int32](43200)},
			)
			f.registerPolicy(ctx, p1)
			f.registerPolicy(ctx, p2)

			waitForPolicyConflictCondition(ctx, p1.Name, metav1.ConditionTrue)
			waitForPolicyConflictCondition(ctx, p2.Name, metav1.ConditionTrue)

			opts := workloadOpts{queue: f.lq.Name, walltime: "1h"}
			for _, obj := range []client.Object{
				makeTestJob("conflict-job", f.ns.Name, opts),
				makeTestPod("conflict-pod", f.ns.Name, opts),
				makeTestStatefulSet("conflict-sts", f.ns.Name, opts),
				makeTestWorkload("conflict-wl", f.ns.Name, opts),
			} {
				err := k8sClient.Create(ctx, obj)
				gomega.Expect(err).To(gomega.HaveOccurred())
				gomega.Expect(err.Error()).To(gomega.And(
					gomega.ContainSubstring(p1.Name),
					gomega.ContainSubstring(p2.Name),
				))
			}

			// Resolve the conflict by removing the selector policy and verify admission recovers.
			deleteAndSync(ctx, p2)
			waitForPolicyConflictCondition(ctx, p1.Name, metav1.ConditionFalse)

			gomega.Expect(k8sClient.Create(ctx, makeTestJob("resolved-job", f.ns.Name, opts))).To(gomega.Succeed())
			gomega.Expect(k8sClient.Create(ctx, makeTestWorkload("resolved-wl", f.ns.Name, opts))).To(gomega.Succeed())
		})
	})

	ginkgo.Context("Post-admission immutability enforcement", func() {
		ginkgo.It("rejects walltime mutations on unsuspended Jobs and admitted Workloads", func() {
			f.registerPolicy(ctx, makePolicyForRef(
				"immut-policy-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindLocalQueue,
				ptr.To(f.ns.Name),
				f.lq.Name,
				&kueuealpha.DurationLimits{MaxSeconds: ptr.To[int32](86400)},
			))

			// Suspended Job may update walltime within MaxWall, but an unsuspended Job cannot.
			j := makeTestJob("immut-job", f.ns.Name, workloadOpts{queue: f.lq.Name, walltime: "1h"})
			gomega.Expect(k8sClient.Create(ctx, j)).To(gomega.Succeed())

			gotJob := &batchv1.Job{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(j), gotJob)).To(gomega.Succeed())
			gotJob.Labels[controllerconsts.WalltimeLabel] = "2h"
			gomega.Expect(k8sClient.Update(ctx, gotJob)).To(gomega.Succeed())

			// Unsuspend the Job, then verify walltime updates are rejected.
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(j), gotJob)).To(gomega.Succeed())
			gotJob.Spec.Suspend = ptr.To(false)
			gomega.Expect(k8sClient.Update(ctx, gotJob)).To(gomega.Succeed())

			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(j), gotJob)).To(gomega.Succeed())
			gotJob.Labels[controllerconsts.WalltimeLabel] = "3h"
			err := k8sClient.Update(ctx, gotJob)
			gomega.Expect(err).To(gomega.HaveOccurred())
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("immutable"))

			// Admitted Workload rejects changes to spec.maximumExecutionTimeSeconds.
			wl := makeTestWorkload("immut-wl", f.ns.Name, workloadOpts{queue: f.lq.Name, walltime: "1h"})
			gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

			gotWL := &kueue.Workload{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			gotWL.Status.Admission = &kueue.Admission{
				ClusterQueue: kueue.ClusterQueueReference(f.cq.Name),
				PodSetAssignments: []kueue.PodSetAssignment{
					{
						Name:  kueue.DefaultPodSetName,
						Count: ptr.To[int32](1),
					},
				},
			}
			now := metav1.Now()
			gotWL.Status.Conditions = []metav1.Condition{
				{
					Type:               kueue.WorkloadQuotaReserved,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: now,
					Reason:             "AdmittedByTest",
					Message:            "Quota reserved",
				},
				{
					Type:               kueue.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: now,
					Reason:             "AdmittedByTest",
					Message:            "Admitted",
				},
			}
			gomega.Expect(k8sClient.Status().Update(ctx, gotWL)).To(gomega.Succeed())

			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			gotWL.Spec.MaximumExecutionTimeSeconds = ptr.To[int32](7200)
			err = k8sClient.Update(ctx, gotWL)
			gomega.Expect(err).To(gomega.HaveOccurred())
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("immutable"))
		})
	})

	ginkgo.Context("Feature gate default-off behavior", ginkgo.Serial, func() {
		ginkgo.It("performs zero walltime mutation or policy enforcement and blocks new WalltimePolicies when WalltimePolicy feature gate is false", func() {
			// Create a strict Enforce policy while the gate is still enabled to simulate
			// a pre-existing policy when the feature gate is switched off.
			f.registerPolicy(ctx, makePolicyForRef(
				"strict-policy-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindLocalQueue,
				ptr.To(f.ns.Name),
				f.lq.Name,
				&kueuealpha.DurationLimits{
					DefaultSeconds:     ptr.To[int32](3600),
					MaxSeconds:         ptr.To[int32](7200),
					GracePeriodSeconds: ptr.To[int32](60),
				},
			))

			ginkgo.DeferCleanup(func() {
				gomega.Expect(features.SetEnable(features.WalltimePolicy, true)).To(gomega.Succeed())
			})
			gomega.Expect(features.SetEnable(features.WalltimePolicy, false)).To(gomega.Succeed())

			// Creating a new WalltimePolicy must be rejected when the gate is disabled.
			newWP := makePolicyForRef(
				"blocked-wp-"+f.ns.Name,
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.PolicyTargetKindClusterQueue,
				nil,
				f.cq.Name,
				&kueuealpha.DurationLimits{MaxSeconds: ptr.To[int32](3600)},
			)
			err := k8sClient.Create(ctx, newWP)
			gomega.Expect(err).To(gomega.HaveOccurred())
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("WalltimePolicy"))

			// Omitting walltime produces zero DefaultTime injection and zero warnings.
			warnRecorder.Reset()
			omitted := workloadOpts{queue: f.lq.Name}

			jOmit := makeTestJob("gateoff-omit-job", f.ns.Name, omitted)
			gomega.Expect(k8sClient.Create(ctx, jOmit)).To(gomega.Succeed())
			gotJOmit := &batchv1.Job{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(jOmit), gotJOmit)).To(gomega.Succeed())
			gomega.Expect(gotJOmit.Labels).NotTo(gomega.HaveKey(controllerconsts.MaxExecTimeSecondsLabel))

			pOmit := makeTestPod("gateoff-omit-pod", f.ns.Name, omitted)
			gomega.Expect(k8sClient.Create(ctx, pOmit)).To(gomega.Succeed())
			gotPOmit := &corev1.Pod{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pOmit), gotPOmit)).To(gomega.Succeed())
			gomega.Expect(gotPOmit.Labels).NotTo(gomega.HaveKey(controllerconsts.MaxExecTimeSecondsLabel))

			ssOmit := makeTestStatefulSet("gateoff-omit-sts", f.ns.Name, omitted)
			gomega.Expect(k8sClient.Create(ctx, ssOmit)).To(gomega.Succeed())
			gotSSOmit := &appsv1.StatefulSet{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ssOmit), gotSSOmit)).To(gomega.Succeed())
			gomega.Expect(gotSSOmit.Labels).NotTo(gomega.HaveKey(controllerconsts.MaxExecTimeSecondsLabel))
			gomega.Expect(gotSSOmit.Spec.Template.Labels).NotTo(gomega.HaveKey(controllerconsts.MaxExecTimeSecondsLabel))

			wlOmit := makeTestWorkload("gateoff-omit-wl", f.ns.Name, omitted)
			gomega.Expect(k8sClient.Create(ctx, wlOmit)).To(gomega.Succeed())
			gotWLOmit := &kueue.Workload{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wlOmit), gotWLOmit)).To(gomega.Succeed())
			gomega.Expect(gotWLOmit.Spec.MaximumExecutionTimeSeconds).To(gomega.BeNil())
			gomega.Expect(warnRecorder.GetWalltime()).To(gomega.BeEmpty())

			// Human-readable walltime is not translated and oversized maxExec / gracePeriod are not rejected.
			oversized := workloadOpts{
				queue:       f.lq.Name,
				walltime:    "10h",
				gracePeriod: ptr.To[int64](600),
			}

			jWT := makeTestJob("gateoff-wt-job", f.ns.Name, oversized)
			gomega.Expect(k8sClient.Create(ctx, jWT)).To(gomega.Succeed())
			gotJWT := &batchv1.Job{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(jWT), gotJWT)).To(gomega.Succeed())
			gomega.Expect(gotJWT.Labels).NotTo(gomega.HaveKey(controllerconsts.MaxExecTimeSecondsLabel))

			pWT := makeTestPod("gateoff-wt-pod", f.ns.Name, oversized)
			gomega.Expect(k8sClient.Create(ctx, pWT)).To(gomega.Succeed())
			gotPWT := &corev1.Pod{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pWT), gotPWT)).To(gomega.Succeed())
			gomega.Expect(gotPWT.Labels).NotTo(gomega.HaveKey(controllerconsts.MaxExecTimeSecondsLabel))

			ssWT := makeTestStatefulSet("gateoff-wt-sts", f.ns.Name, oversized)
			gomega.Expect(k8sClient.Create(ctx, ssWT)).To(gomega.Succeed())
			gotSSWT := &appsv1.StatefulSet{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ssWT), gotSSWT)).To(gomega.Succeed())
			gomega.Expect(gotSSWT.Labels).NotTo(gomega.HaveKey(controllerconsts.MaxExecTimeSecondsLabel))

			wlExceed := makeTestWorkload("gateoff-exceed-wl", f.ns.Name, workloadOpts{
				queue:       f.lq.Name,
				maxExecSpec: ptr.To[int32](86400),
				gracePeriod: ptr.To[int64](600),
			})
			gomega.Expect(k8sClient.Create(ctx, wlExceed)).To(gomega.Succeed())
			gotWLExceed := &kueue.Workload{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wlExceed), gotWLExceed)).To(gomega.Succeed())
			gomega.Expect(gotWLExceed.Spec.MaximumExecutionTimeSeconds).To(gomega.Equal(ptr.To[int32](86400)))

			// Verify WalltimePolicy deletion remains allowed while gate is off (clean teardown).
			gomega.Expect(k8sClient.Delete(ctx, f.cleanWP[0])).To(gomega.Succeed())
			f.cleanWP = nil
		})
	})
})
