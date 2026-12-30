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
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	controllerconstants "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/util/testing"
	"sigs.k8s.io/kueue/test/util"
)

var _ = ginkgo.Describe("WalltimePolicy CRD, Webhook, and Controller", ginkgo.Ordered, ginkgo.ContinueOnFailure, func() {
	var ns *corev1.Namespace

	ginkgo.BeforeAll(func() {
		fwk.StartManager(ctx, cfg, managerSetup)
	})

	ginkgo.AfterAll(func() {
		fwk.StopManager(ctx)
	})

	ginkgo.BeforeEach(func() {
		policyEventSpy.reset()
		ns = &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "wp-policy-",
			},
		}
		gomega.Expect(k8sClient.Create(ctx, ns)).To(gomega.Succeed())
	})

	ginkgo.AfterEach(func() {
		deleteAllWalltimePolicies(ctx, k8sClient)
		gomega.Expect(util.DeleteNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
	})

	ginkgo.Context("CRD CEL target exclusivity enforcement on real apiserver", func() {
		ginkgo.It("should reject creation with neither targetRef nor targetSelector via CRD CEL", func() {
			wp := makeWalltimePolicy("cel-neither").
				defaultSeconds(3600).
				obj()

			err := k8sClient.Create(ctx, wp)
			gomega.Expect(err).To(gomega.HaveOccurred())
			gomega.Expect(apierrors.IsInvalid(err)).To(gomega.BeTrue(), "expected Invalid error, got: %v", err)
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("exactly one of targetRef or targetSelector must be set"))
		})

		ginkgo.It("should reject creation with both targetRef and targetSelector via CRD CEL", func() {
			wp := makeWalltimePolicy("cel-both").
				targetRef(kueuealpha.PolicyTargetKindClusterQueue, "cq-a", nil).
				targetSelector(kueuealpha.PolicyTargetKindClusterQueue, metav1.LabelSelector{
					MatchLabels: map[string]string{"tier": "gpu"},
				}).
				defaultSeconds(3600).
				obj()

			err := k8sClient.Create(ctx, wp)
			gomega.Expect(err).To(gomega.HaveOccurred())
			gomega.Expect(apierrors.IsInvalid(err)).To(gomega.BeTrue(), "expected Invalid error, got: %v", err)
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("exactly one of targetRef or targetSelector must be set"))
		})

		ginkgo.It("should enforce CRD CEL before the validating webhook even when WalltimePolicy feature gate is disabled", func() {
			features.SetFeatureGateDuringTest(ginkgo.GinkgoTB(), features.WalltimePolicy, false)

			ginkgo.By("verifying a structurally valid policy is rejected with Forbidden by the validating webhook")
			validWP := makeWalltimePolicy("gate-disabled-valid").
				targetRef(kueuealpha.PolicyTargetKindClusterQueue, "cq-a", nil).
				defaultSeconds(3600).
				obj()
			err := k8sClient.Create(ctx, validWP)
			gomega.Expect(err).To(gomega.HaveOccurred())
			gomega.Expect(apierrors.IsForbidden(err)).To(gomega.BeTrue(), "expected Forbidden from webhook, got: %v", err)
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("WalltimePolicy"))

			ginkgo.By("verifying CRD CEL still rejects targetRef+targetSelector with Invalid before webhook runs")
			celBoth := makeWalltimePolicy("gate-disabled-cel-both").
				targetRef(kueuealpha.PolicyTargetKindClusterQueue, "cq-a", nil).
				targetSelector(kueuealpha.PolicyTargetKindClusterQueue, metav1.LabelSelector{
					MatchLabels: map[string]string{"tier": "gpu"},
				}).
				obj()
			err = k8sClient.Create(ctx, celBoth)
			gomega.Expect(err).To(gomega.HaveOccurred())
			gomega.Expect(apierrors.IsInvalid(err)).To(gomega.BeTrue(), "expected CRD CEL Invalid error before webhook, got: %v", err)
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("exactly one of targetRef or targetSelector must be set"))

			ginkgo.By("verifying CRD CEL still rejects empty target with Invalid before webhook runs")
			celNeither := makeWalltimePolicy("gate-disabled-cel-neither").obj()
			err = k8sClient.Create(ctx, celNeither)
			gomega.Expect(err).To(gomega.HaveOccurred())
			gomega.Expect(apierrors.IsInvalid(err)).To(gomega.BeTrue(), "expected CRD CEL Invalid error before webhook, got: %v", err)
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("exactly one of targetRef or targetSelector must be set"))
		})

		ginkgo.It("should reject updates that violate CRD CEL target exclusivity", func() {
			wp := makeWalltimePolicy("cel-update").
				targetRef(kueuealpha.PolicyTargetKindClusterQueue, "cq-a", nil).
				defaultSeconds(3600).
				obj()
			gomega.Expect(k8sClient.Create(ctx, wp)).To(gomega.Succeed())

			err := updateWalltimePolicyExpectError(wp.Name, func(curr *kueuealpha.WalltimePolicy) {
				curr.Spec.TargetSelector = &kueuealpha.PolicyTargetSelector{
					Kind: kueuealpha.PolicyTargetKindClusterQueue,
					LabelSelector: metav1.LabelSelector{
						MatchLabels: map[string]string{"tier": "gpu"},
					},
				}
			})
			gomega.Expect(apierrors.IsInvalid(err)).To(gomega.BeTrue(), "expected Invalid error, got: %v", err)
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("exactly one of targetRef or targetSelector must be set"))
		})
	})

	ginkgo.Context("Validating webhook rules on real apiserver", func() {
		const (
			expectAllowed = iota
			expectForbidden
			expectInvalid
		)

		ginkgo.DescribeTable("ValidateCreate on real apiserver",
			func(build func() *kueuealpha.WalltimePolicy, outcome int, errSubstr string) {
				wp := build()
				err := k8sClient.Create(ctx, wp)
				switch outcome {
				case expectAllowed:
					gomega.Expect(err).NotTo(gomega.HaveOccurred())
				case expectForbidden:
					gomega.Expect(err).To(gomega.HaveOccurred())
					gomega.Expect(apierrors.IsForbidden(err)).To(gomega.BeTrue(), "expected Forbidden error, got: %v", err)
					if errSubstr != "" {
						gomega.Expect(err.Error()).To(gomega.ContainSubstring(errSubstr))
					}
				case expectInvalid:
					gomega.Expect(err).To(gomega.HaveOccurred())
					gomega.Expect(err).To(testing.BeAPIError(testing.InvalidError), "expected Invalid error, got: %v", err)
					if errSubstr != "" {
						gomega.Expect(err.Error()).To(gomega.ContainSubstring(errSubstr))
					}
				}
			},
			ginkgo.Entry("allows valid ClusterQueue policy with duration and maxPerJob",
				func() *kueuealpha.WalltimePolicy {
					return makeWalltimePolicy("valid-cq").
						enforcementMode(kueuealpha.EnforcementModeEnforce).
						targetRef(kueuealpha.PolicyTargetKindClusterQueue, "cq-gpu", nil).
						defaultSeconds(3600).
						maxSeconds(7200).
						gracePeriodSeconds(300).
						warningLeadTimeSeconds(900).
						overridePartitionMax(kueuealpha.PartitionMaxOverrideNever).
						maxPerJob("nvidia.com/gpu", 1382400).
						obj()
				},
				expectAllowed, ""),
			ginkgo.Entry("allows valid LocalQueue policy with namespace and Audit mode",
				func() *kueuealpha.WalltimePolicy {
					return makeWalltimePolicy("valid-lq").
						enforcementMode(kueuealpha.EnforcementModeAudit).
						targetRef(kueuealpha.PolicyTargetKindLocalQueue, "lq-a", ptr.To(ns.Name)).
						defaultSeconds(3600).
						maxSeconds(3600).
						warningLeadTimeSeconds(3600).
						obj()
				},
				expectAllowed, ""),
			ginkgo.Entry("allows overridePartitionMax=Allow on WorkloadPriorityClass target",
				func() *kueuealpha.WalltimePolicy {
					return makeWalltimePolicy("valid-wpc-override").
						targetRef(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "qos-high", nil).
						maxSeconds(259200).
						overridePartitionMax(kueuealpha.PartitionMaxOverrideAllow).
						obj()
				},
				expectAllowed, ""),
			ginkgo.Entry("rejects maxPerJob when duration is omitted",
				func() *kueuealpha.WalltimePolicy {
					return makeWalltimePolicy("invalid-maxperjob-no-duration").
						targetRef(kueuealpha.PolicyTargetKindClusterQueue, "cq-gpu", nil).
						maxPerJob("nvidia.com/gpu", 1382400).
						obj()
				},
				expectForbidden, "duration.defaultSeconds must be set when maxPerJob is configured"),
			ginkgo.Entry("rejects maxPerJob when duration has maxSeconds but no defaultSeconds",
				func() *kueuealpha.WalltimePolicy {
					return makeWalltimePolicy("invalid-maxperjob-no-default").
						targetRef(kueuealpha.PolicyTargetKindClusterQueue, "cq-gpu", nil).
						maxSeconds(7200).
						maxPerJob("nvidia.com/gpu", 1382400).
						obj()
				},
				expectForbidden, "defaultSeconds must be set when maxPerJob is configured"),
			ginkgo.Entry("rejects defaultSeconds greater than maxSeconds",
				func() *kueuealpha.WalltimePolicy {
					return makeWalltimePolicy("invalid-default-gt-max").
						targetRef(kueuealpha.PolicyTargetKindClusterQueue, "cq-gpu", nil).
						defaultSeconds(7201).
						maxSeconds(7200).
						obj()
				},
				expectForbidden, "must be less than or equal to maxSeconds (7200)"),
			ginkgo.Entry("rejects warningLeadTimeSeconds greater than maxSeconds",
				func() *kueuealpha.WalltimePolicy {
					return makeWalltimePolicy("invalid-warn-gt-max").
						targetRef(kueuealpha.PolicyTargetKindClusterQueue, "cq-gpu", nil).
						maxSeconds(3600).
						warningLeadTimeSeconds(3601).
						obj()
				},
				expectForbidden, "must be less than or equal to maxSeconds (3600)"),
			ginkgo.Entry("rejects overridePartitionMax=Allow on ClusterQueue target",
				func() *kueuealpha.WalltimePolicy {
					return makeWalltimePolicy("invalid-override-cq").
						targetRef(kueuealpha.PolicyTargetKindClusterQueue, "cq-gpu", nil).
						maxSeconds(7200).
						overridePartitionMax(kueuealpha.PartitionMaxOverrideAllow).
						obj()
				},
				expectForbidden, "overridePartitionMax=Allow is only permitted when targeting WorkloadPriorityClass"),
			ginkgo.Entry("rejects overridePartitionMax=Allow on LocalQueue targetSelector",
				func() *kueuealpha.WalltimePolicy {
					return makeWalltimePolicy("invalid-override-lq").
						targetSelector(kueuealpha.PolicyTargetKindLocalQueue, metav1.LabelSelector{
							MatchLabels: map[string]string{"tier": "standard"},
						}).
						maxSeconds(7200).
						overridePartitionMax(kueuealpha.PartitionMaxOverrideAllow).
						obj()
				},
				expectForbidden, "overridePartitionMax=Allow is only permitted when targeting WorkloadPriorityClass"),
			ginkgo.Entry("rejects overridePartitionMax=Allow on Cohort target",
				func() *kueuealpha.WalltimePolicy {
					return makeWalltimePolicy("invalid-override-cohort").
						targetRef(kueuealpha.PolicyTargetKindCohort, "prod", nil).
						maxSeconds(7200).
						overridePartitionMax(kueuealpha.PartitionMaxOverrideAllow).
						obj()
				},
				expectForbidden, "overridePartitionMax=Allow is only permitted when targeting WorkloadPriorityClass"),
			ginkgo.Entry("rejects LocalQueue targetRef missing namespace",
				func() *kueuealpha.WalltimePolicy {
					return makeWalltimePolicy("invalid-lq-no-ns").
						targetRef(kueuealpha.PolicyTargetKindLocalQueue, "lq-a", nil).
						defaultSeconds(3600).
						obj()
				},
				expectForbidden, "namespace is required when targeting LocalQueue"),
			ginkgo.Entry("rejects ClusterQueue targetRef with namespace set",
				func() *kueuealpha.WalltimePolicy {
					return makeWalltimePolicy("invalid-cq-with-ns").
						targetRef(kueuealpha.PolicyTargetKindClusterQueue, "cq-a", ptr.To("default")).
						defaultSeconds(3600).
						obj()
				},
				expectForbidden, "namespace must not be set when targeting cluster-scoped kind ClusterQueue"),
			ginkgo.Entry("rejects invalid labelSelector in targetSelector",
				func() *kueuealpha.WalltimePolicy {
					return makeWalltimePolicy("invalid-selector").
						targetSelector(kueuealpha.PolicyTargetKindLocalQueue, metav1.LabelSelector{
							MatchExpressions: []metav1.LabelSelectorRequirement{
								{Key: "tier", Operator: metav1.LabelSelectorOpIn},
							},
						}).
						defaultSeconds(3600).
						obj()
				},
				expectForbidden, "must be specified when `operator` is 'In' or 'NotIn'"),
			ginkgo.Entry("rejects invalid resource name in maxPerJob",
				func() *kueuealpha.WalltimePolicy {
					return makeWalltimePolicy("invalid-maxperjob-res").
						targetRef(kueuealpha.PolicyTargetKindClusterQueue, "cq-gpu", nil).
						defaultSeconds(3600).
						maxPerJob("@gpu", 1000).
						obj()
				},
				expectForbidden, "maxPerJob[0].name"),
			ginkgo.Entry("rejects non-positive defaultSeconds via CRD OpenAPI schema",
				func() *kueuealpha.WalltimePolicy {
					return makeWalltimePolicy("invalid-default-zero").
						targetRef(kueuealpha.PolicyTargetKindClusterQueue, "cq-gpu", nil).
						defaultSeconds(0).
						obj()
				},
				expectInvalid, "spec.duration.defaultSeconds"),
		)

		ginkgo.It("should enforce validating webhook rules on Update and permit Delete when feature gate is disabled", func() {
			wp := makeWalltimePolicy("update-validation").
				targetRef(kueuealpha.PolicyTargetKindClusterQueue, "cq-update", nil).
				defaultSeconds(3600).
				maxSeconds(7200).
				maxPerJob("nvidia.com/gpu", 10000).
				obj()
			gomega.Expect(k8sClient.Create(ctx, wp)).To(gomega.Succeed())

			ginkgo.By("rejecting update that removes defaultSeconds while maxPerJob is set")
			err := updateWalltimePolicyExpectError(wp.Name, func(curr *kueuealpha.WalltimePolicy) {
				curr.Spec.Duration.DefaultSeconds = nil
			})
			gomega.Expect(apierrors.IsForbidden(err)).To(gomega.BeTrue(), "expected Forbidden, got: %v", err)
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("defaultSeconds must be set when maxPerJob is configured"))

			ginkgo.By("rejecting update that sets defaultSeconds > maxSeconds")
			err = updateWalltimePolicyExpectError(wp.Name, func(curr *kueuealpha.WalltimePolicy) {
				curr.Spec.Duration.DefaultSeconds = ptr.To[int32](8000)
			})
			gomega.Expect(apierrors.IsForbidden(err)).To(gomega.BeTrue(), "expected Forbidden, got: %v", err)
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("must be less than or equal to maxSeconds (7200)"))

			ginkgo.By("rejecting update that sets overridePartitionMax=Allow on ClusterQueue")
			err = updateWalltimePolicyExpectError(wp.Name, func(curr *kueuealpha.WalltimePolicy) {
				curr.Spec.Duration.OverridePartitionMax = ptr.To(kueuealpha.PartitionMaxOverrideAllow)
			})
			gomega.Expect(apierrors.IsForbidden(err)).To(gomega.BeTrue(), "expected Forbidden, got: %v", err)
			gomega.Expect(err.Error()).To(gomega.ContainSubstring("overridePartitionMax=Allow is only permitted when targeting WorkloadPriorityClass"))

			ginkgo.By("allowing deletion even when WalltimePolicy feature gate is disabled")
			features.SetFeatureGateDuringTest(ginkgo.GinkgoTB(), features.WalltimePolicy, false)
			gomega.Expect(k8sClient.Delete(ctx, wp)).To(gomega.Succeed())
		})
	})

	ginkgo.Context("PolicyConflict status reconciliation and recovery", func() {
		var (
			rf *kueue.ResourceFlavor
			cq *kueue.ClusterQueue
		)

		ginkgo.BeforeEach(func() {
			rf = testing.MakeResourceFlavor("rf-" + ns.Name).Obj()
			gomega.Expect(k8sClient.Create(ctx, rf)).To(gomega.Succeed())

			cq = testing.MakeClusterQueue("cq-" + ns.Name).
				ResourceGroup(*testing.MakeFlavorQuotas(rf.Name).Resource(corev1.ResourceCPU, "10").Obj()).
				Obj()
			gomega.Expect(k8sClient.Create(ctx, cq)).To(gomega.Succeed())
		})

		ginkgo.AfterEach(func() {
			deleteAllWalltimePolicies(ctx, k8sClient)
			util.ExpectObjectToBeDeleted(ctx, k8sClient, cq, true)
			util.ExpectObjectToBeDeleted(ctx, k8sClient, rf, true)
		})

		ginkgo.It("should detect targetRef collisions and automatically recover when resolved", func() {
			policyClock.SetTime(time.Date(2026, 12, 30, 12, 30, 0, 0, time.UTC))

			wpA := makeWalltimePolicy("wp-ref-a").
				targetRef(kueuealpha.PolicyTargetKindClusterQueue, cq.Name, nil).
				defaultSeconds(3600).
				obj()
			gomega.Expect(k8sClient.Create(ctx, wpA)).To(gomega.Succeed())

			ginkgo.By("verifying single targetRef policy reconciles with NoConflict and matchedTargets=1")
			expectPolicyStatus(wpA.Name, 1, metav1.ConditionFalse, controllerconstants.PolicyConflictReasonNoConflict, nil)

			ginkgo.By("creating a colliding targetRef policy targeting the same ClusterQueue")
			conflictTime := time.Date(2026, 12, 30, 12, 31, 0, 0, time.UTC)
			policyClock.SetTime(conflictTime)
			wpB := makeWalltimePolicy("wp-ref-b").
				targetRef(kueuealpha.PolicyTargetKindClusterQueue, cq.Name, nil).
				defaultSeconds(1800).
				obj()
			gomega.Expect(k8sClient.Create(ctx, wpB)).To(gomega.Succeed())

			expectedTarget := cq.Name
			expectPolicyStatus(wpA.Name, 1, metav1.ConditionTrue, controllerconstants.PolicyConflictReasonOverlappingTarget, []string{expectedTarget})
			expectPolicyStatus(wpB.Name, 1, metav1.ConditionTrue, controllerconstants.PolicyConflictReasonOverlappingTarget, []string{expectedTarget})

			var updatedA kueuealpha.WalltimePolicy
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: wpA.Name}, &updatedA)).To(gomega.Succeed())
			condA := apimeta.FindStatusCondition(updatedA.Status.Conditions, controllerconstants.PolicyConflictCondition)
			gomega.Expect(condA).NotTo(gomega.BeNil())
			gomega.Expect(condA.LastTransitionTime.Time.UTC()).To(gomega.BeTemporally("==", conflictTime))
			gomega.Expect(condA.Message).To(gomega.And(
				gomega.ContainSubstring("ClusterQueue "+cq.Name),
				gomega.ContainSubstring(wpA.Name),
				gomega.ContainSubstring(wpB.Name),
			))
			gomega.Eventually(func(g gomega.Gomega) {
				g.Expect(policyEventSpy.eventsFor("", wpA.Name, controllerconstants.PolicyConflictCondition)).NotTo(gomega.BeEmpty())
			}, util.Timeout, util.Interval).Should(gomega.Succeed())

			ginkgo.By("deleting the colliding policy and verifying automatic recovery to NoConflict")
			policyClock.Step(time.Minute)
			gomega.Expect(k8sClient.Delete(ctx, wpB)).To(gomega.Succeed())

			expectPolicyStatus(wpA.Name, 1, metav1.ConditionFalse, controllerconstants.PolicyConflictReasonNoConflict, nil)
			gomega.Eventually(func(g gomega.Gomega) {
				g.Expect(policyEventSpy.eventsFor("", wpA.Name, controllerconstants.PolicyConflictReasonNoConflict)).NotTo(gomega.BeEmpty())
			}, util.Timeout, util.Interval).Should(gomega.Succeed())
		})

		ginkgo.It("should detect targetRef collisions on implicit Cohorts and recover when retargeted", func() {
			cohortName := "implicit-cohort-" + ns.Name
			wpA := makeWalltimePolicy("wp-cohort-a").
				targetRef(kueuealpha.PolicyTargetKindCohort, cohortName, nil).
				maxSeconds(7200).
				obj()
			wpB := makeWalltimePolicy("wp-cohort-b").
				targetRef(kueuealpha.PolicyTargetKindCohort, cohortName, nil).
				maxSeconds(3600).
				obj()
			gomega.Expect(k8sClient.Create(ctx, wpA)).To(gomega.Succeed())
			gomega.Expect(k8sClient.Create(ctx, wpB)).To(gomega.Succeed())

			expectedTarget := cohortName
			expectPolicyStatus(wpA.Name, 0, metav1.ConditionTrue, controllerconstants.PolicyConflictReasonOverlappingTarget, []string{expectedTarget})
			expectPolicyStatus(wpB.Name, 0, metav1.ConditionTrue, controllerconstants.PolicyConflictReasonOverlappingTarget, []string{expectedTarget})

			ginkgo.By("retargeting wp-cohort-b to a distinct cohort and verifying both policies recover")
			gomega.Eventually(func(g gomega.Gomega) {
				g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: wpB.Name}, wpB)).To(gomega.Succeed())
				wpB.Spec.TargetRef.Name = "other-cohort-" + ns.Name
				g.Expect(k8sClient.Update(ctx, wpB)).To(gomega.Succeed())
			}, util.Timeout, util.Interval).Should(gomega.Succeed())

			expectPolicyStatus(wpA.Name, 0, metav1.ConditionFalse, controllerconstants.PolicyConflictReasonNoConflict, nil)
			expectPolicyStatus(wpB.Name, 0, metav1.ConditionFalse, controllerconstants.PolicyConflictReasonNoConflict, nil)
		})

		ginkgo.It("should detect targetSelector label-change collisions and automatically recover on label removal", func() {
			lq := testing.MakeLocalQueue("lq-selector", ns.Name).
				ClusterQueue(cq.Name).
				Obj()
			lq.Labels = map[string]string{
				"test-ns": ns.Name,
				"tier":    "standard",
			}
			gomega.Expect(k8sClient.Create(ctx, lq)).To(gomega.Succeed())

			wpTier := makeWalltimePolicy("wp-sel-tier").
				targetSelector(kueuealpha.PolicyTargetKindLocalQueue, metav1.LabelSelector{
					MatchLabels: map[string]string{
						"test-ns": ns.Name,
						"tier":    "standard",
					},
				}).
				defaultSeconds(3600).
				obj()
			wpTeam := makeWalltimePolicy("wp-sel-team").
				targetSelector(kueuealpha.PolicyTargetKindLocalQueue, metav1.LabelSelector{
					MatchLabels: map[string]string{
						"test-ns": ns.Name,
						"team":    "ml",
					},
				}).
				defaultSeconds(1800).
				obj()
			gomega.Expect(k8sClient.Create(ctx, wpTier)).To(gomega.Succeed())
			gomega.Expect(k8sClient.Create(ctx, wpTeam)).To(gomega.Succeed())

			ginkgo.By("verifying disjoint selectors have no conflicts initially")
			expectPolicyStatus(wpTier.Name, 1, metav1.ConditionFalse, controllerconstants.PolicyConflictReasonNoConflict, nil)
			expectPolicyStatus(wpTeam.Name, 0, metav1.ConditionFalse, controllerconstants.PolicyConflictReasonNoConflict, nil)

			ginkgo.By("adding overlapping label team=ml to LocalQueue to trigger PolicyConflict on both selectors")
			gomega.Eventually(func(g gomega.Gomega) {
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(lq), lq)).To(gomega.Succeed())
				lq.Labels["team"] = "ml"
				g.Expect(k8sClient.Update(ctx, lq)).To(gomega.Succeed())
			}, util.Timeout, util.Interval).Should(gomega.Succeed())

			expectedTarget := ns.Name + "/" + lq.Name
			expectPolicyStatus(wpTier.Name, 1, metav1.ConditionTrue, controllerconstants.PolicyConflictReasonOverlappingTarget, []string{expectedTarget})
			expectPolicyStatus(wpTeam.Name, 1, metav1.ConditionTrue, controllerconstants.PolicyConflictReasonOverlappingTarget, []string{expectedTarget})

			ginkgo.By("removing overlapping label team=ml from LocalQueue and verifying automatic recovery")
			gomega.Eventually(func(g gomega.Gomega) {
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(lq), lq)).To(gomega.Succeed())
				delete(lq.Labels, "team")
				g.Expect(k8sClient.Update(ctx, lq)).To(gomega.Succeed())
			}, util.Timeout, util.Interval).Should(gomega.Succeed())

			expectPolicyStatus(wpTier.Name, 1, metav1.ConditionFalse, controllerconstants.PolicyConflictReasonNoConflict, nil)
			expectPolicyStatus(wpTeam.Name, 0, metav1.ConditionFalse, controllerconstants.PolicyConflictReasonNoConflict, nil)

			ginkgo.By("verifying targetRef vs targetSelector collision and recovery when target label changes")
			wpRef := makeWalltimePolicy("wp-ref-lq").
				targetRef(kueuealpha.PolicyTargetKindLocalQueue, lq.Name, ptr.To(ns.Name)).
				defaultSeconds(7200).
				obj()
			gomega.Expect(k8sClient.Create(ctx, wpRef)).To(gomega.Succeed())

			expectPolicyStatus(wpTier.Name, 1, metav1.ConditionTrue, controllerconstants.PolicyConflictReasonOverlappingTarget, []string{expectedTarget})
			expectPolicyStatus(wpRef.Name, 1, metav1.ConditionTrue, controllerconstants.PolicyConflictReasonOverlappingTarget, []string{expectedTarget})

			gomega.Eventually(func(g gomega.Gomega) {
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(lq), lq)).To(gomega.Succeed())
				lq.Labels["tier"] = "burst"
				g.Expect(k8sClient.Update(ctx, lq)).To(gomega.Succeed())
			}, util.Timeout, util.Interval).Should(gomega.Succeed())

			expectPolicyStatus(wpTier.Name, 0, metav1.ConditionFalse, controllerconstants.PolicyConflictReasonNoConflict, nil)
			expectPolicyStatus(wpRef.Name, 1, metav1.ConditionFalse, controllerconstants.PolicyConflictReasonNoConflict, nil)
		})
	})
})

func updateWalltimePolicyExpectError(policyName string, mutate func(*kueuealpha.WalltimePolicy)) error {
	var finalErr error
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		var curr kueuealpha.WalltimePolicy
		g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: policyName}, &curr)).To(gomega.Succeed())
		mutate(&curr)
		err := k8sClient.Update(ctx, &curr)
		g.Expect(err).To(gomega.HaveOccurred())
		g.Expect(apierrors.IsConflict(err)).To(gomega.BeFalse(), "retrying optimistic concurrency conflict: %v", err)
		finalErr = err
	}, util.Timeout, util.Interval).Should(gomega.Succeed())
	return finalErr
}

func expectPolicyStatus(
	policyName string,
	wantMatched int32,
	wantConflictStatus metav1.ConditionStatus,
	wantReason string,
	wantConflictingTargets []string,
) {
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		var wp kueuealpha.WalltimePolicy
		g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: policyName}, &wp)).To(gomega.Succeed())
		g.Expect(wp.Status.MatchedTargets).NotTo(gomega.BeNil())
		g.Expect(*wp.Status.MatchedTargets).To(gomega.Equal(wantMatched))
		if len(wantConflictingTargets) == 0 {
			g.Expect(wp.Status.ConflictingTargets).To(gomega.BeEmpty())
		} else {
			g.Expect(wp.Status.ConflictingTargets).To(gomega.Equal(wantConflictingTargets))
		}
		cond := apimeta.FindStatusCondition(wp.Status.Conditions, controllerconstants.PolicyConflictCondition)
		g.Expect(cond).NotTo(gomega.BeNil())
		g.Expect(cond.Status).To(gomega.Equal(wantConflictStatus))
		g.Expect(cond.Reason).To(gomega.Equal(wantReason))
		g.Expect(cond.ObservedGeneration).To(gomega.Equal(wp.Generation))
	}, util.Timeout, util.Interval).Should(gomega.Succeed())
}
