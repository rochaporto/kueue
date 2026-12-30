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
	"context"
	"sync"

	"github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/constants"
	controllerconsts "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/workload"
	"sigs.k8s.io/kueue/test/util"
)

type warningRecorder struct {
	mu       sync.Mutex
	warnings []string
}

var _ rest.WarningHandler = (*warningRecorder)(nil)

func (r *warningRecorder) HandleWarningHeader(_ int, _ string, text string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.warnings = append(r.warnings, text)
}

func (r *warningRecorder) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.warnings = nil
}

func (r *warningRecorder) Get() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.warnings))
	copy(out, r.warnings)
	return out
}

type walltimePolicyBuilder struct {
	wp kueuealpha.WalltimePolicy
}

func makeWalltimePolicy(name string) *walltimePolicyBuilder {
	return &walltimePolicyBuilder{
		wp: kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{
				Name: name,
			},
		},
	}
}

func (b *walltimePolicyBuilder) obj() *kueuealpha.WalltimePolicy {
	return b.wp.DeepCopy()
}

func (b *walltimePolicyBuilder) enforcementMode(mode kueuealpha.EnforcementMode) *walltimePolicyBuilder {
	b.wp.Spec.EnforcementMode = ptr.To(mode)
	return b
}

func (b *walltimePolicyBuilder) targetRef(kind kueuealpha.PolicyTargetKind, name string, namespace *string) *walltimePolicyBuilder {
	b.wp.Spec.TargetRef = &kueuealpha.PolicyTargetReference{
		Kind:      kind,
		Name:      name,
		Namespace: namespace,
	}
	return b
}

func (b *walltimePolicyBuilder) targetSelector(kind kueuealpha.PolicyTargetKind, matchLabels map[string]string) *walltimePolicyBuilder {
	b.wp.Spec.TargetSelector = &kueuealpha.PolicyTargetSelector{
		Kind: kind,
		LabelSelector: metav1.LabelSelector{
			MatchLabels: matchLabels,
		},
	}
	return b
}

func (b *walltimePolicyBuilder) defaultSeconds(sec int32) *walltimePolicyBuilder {
	if b.wp.Spec.Duration == nil {
		b.wp.Spec.Duration = &kueuealpha.DurationLimits{}
	}
	b.wp.Spec.Duration.DefaultSeconds = ptr.To(sec)
	return b
}

func (b *walltimePolicyBuilder) inFlightLimit(name corev1.ResourceName, limitSeconds int64) *walltimePolicyBuilder {
	b.wp.Spec.InFlightLimit = append(b.wp.Spec.InFlightLimit, kueuealpha.ResourceTimeLimit{
		Name:         name,
		LimitSeconds: limitSeconds,
	})
	return b
}

func createAndSync(ctx context.Context, obj client.Object) {
	gomega.ExpectWithOffset(1, k8sClient.Create(ctx, obj)).To(gomega.Succeed())
	key := client.ObjectKeyFromObject(obj)
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		got := obj.DeepCopyObject().(client.Object)
		g.Expect(mgrClient.Get(ctx, key, got)).To(gomega.Succeed())
	}, util.Timeout, util.Interval).Should(gomega.Succeed())
}

func createPolicyAndSync(ctx context.Context, wp *kueuealpha.WalltimePolicy) {
	createAndSync(ctx, wp)
	// Wait for WalltimePolicyReconciler to stamp PolicyConflict status so both
	// informer cache and Cache in-flight policy state are guaranteed synchronized.
	key := client.ObjectKeyFromObject(wp)
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		var got kueuealpha.WalltimePolicy
		g.Expect(k8sClient.Get(ctx, key, &got)).To(gomega.Succeed())
		cond := apimeta.FindStatusCondition(got.Status.Conditions, controllerconsts.PolicyConflictCondition)
		g.Expect(cond).NotTo(gomega.BeNil())
	}, util.Timeout, util.Interval).Should(gomega.Succeed())
}

func deletePolicyAndSync(ctx context.Context, wp *kueuealpha.WalltimePolicy) {
	if wp == nil {
		return
	}
	err := k8sClient.Delete(ctx, wp)
	if apierrors.IsNotFound(err) {
		return
	}
	gomega.ExpectWithOffset(1, err).To(gomega.Succeed())
	key := client.ObjectKeyFromObject(wp)
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		var got kueuealpha.WalltimePolicy
		g.Expect(mgrClient.Get(ctx, key, &got)).To(gomega.Satisfy(apierrors.IsNotFound))
	}, util.Timeout, util.Interval).Should(gomega.Succeed())
}

func expectWorkloadHeldForInFlightLimit(ctx context.Context, wl *kueue.Workload) {
	key := client.ObjectKeyFromObject(wl)
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		var got kueue.Workload
		g.Expect(k8sClient.Get(ctx, key, &got)).To(gomega.Succeed())
		g.Expect(got.Status.Admission).To(gomega.BeNil())
		qr := apimeta.FindStatusCondition(got.Status.Conditions, kueue.WorkloadQuotaReserved)
		g.Expect(qr).NotTo(gomega.BeNil())
		g.Expect(qr.Status).To(gomega.Equal(metav1.ConditionFalse))
		g.Expect(qr.Reason).To(gomega.Equal(constants.InFlightWalltimeLimitExceeded))
		g.Expect(workload.IsAdmitted(&got)).To(gomega.BeFalse())
	}, util.Timeout, util.Interval).Should(gomega.Succeed())
}

func evictWorkloadWithoutClearingAdmission(ctx context.Context, wl *kueue.Workload) {
	key := client.ObjectKeyFromObject(wl)
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		var got kueue.Workload
		g.Expect(k8sClient.Get(ctx, key, &got)).To(gomega.Succeed())
		workload.SetEvictedCondition(&got, kueue.WorkloadEvictedByPreemption, "evicted for test")
		g.Expect(workload.ApplyAdmissionStatus(ctx, k8sClient, &got, true)).To(gomega.Succeed())
	}, util.Timeout, util.Interval).Should(gomega.Succeed())
}

func readPolicyDecisionCounter(policy, mode, action, reason string) float64 {
	return testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues(policy, mode, action, reason))
}

func hasInFlightCommittedSeries(scopeKind, scopeName, res string) (float64, bool) {
	ch := make(chan prometheus.Metric, 64)
	go func() {
		metrics.WalltimeInFlightCommittedResourceSeconds.Collect(ch)
		close(ch)
	}()
	for m := range ch {
		var pb dto.Metric
		if err := m.Write(&pb); err != nil {
			continue
		}
		var gotKind, gotName, gotRes string
		for _, lp := range pb.GetLabel() {
			switch lp.GetName() {
			case "scope_kind":
				gotKind = lp.GetValue()
			case "scope_name":
				gotName = lp.GetValue()
			case "resource":
				gotRes = lp.GetValue()
			}
		}
		if gotKind == scopeKind && gotName == scopeName && gotRes == res {
			return pb.GetGauge().GetValue(), true
		}
	}
	return 0, false
}
