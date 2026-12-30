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
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	testingclock "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	config "sigs.k8s.io/kueue/apis/config/v1beta1"
	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	"sigs.k8s.io/kueue/pkg/cache"
	"sigs.k8s.io/kueue/pkg/constants"
	"sigs.k8s.io/kueue/pkg/controller/core"
	"sigs.k8s.io/kueue/pkg/controller/core/indexer"
	walltimecontroller "sigs.k8s.io/kueue/pkg/controller/walltime"
	"sigs.k8s.io/kueue/pkg/features"
	hierarchywalltime "sigs.k8s.io/kueue/pkg/hierarchy/walltime"
	"sigs.k8s.io/kueue/pkg/queue"
	"sigs.k8s.io/kueue/pkg/webhooks"
	"sigs.k8s.io/kueue/test/integration/framework"
	"sigs.k8s.io/kueue/test/util"
)

var (
	cfg                *rest.Config
	k8sClient          client.Client
	ctx                context.Context
	fwk                *framework.Framework
	crdPath            = filepath.Join("..", "..", "..", "config", "components", "crd", "bases")
	webhookPath        = filepath.Join("..", "..", "..", "config", "components", "webhook")
	policyClock        *testingclock.FakeClock
	workloadReconciler *core.WorkloadReconciler
	workloadEventSpy   *recordingEventSpy
	policyEventSpy     *recordingEventSpy
)

func TestAPIs(t *testing.T) {
	gomega.RegisterFailHandler(ginkgo.Fail)
	if !ginkgo.RunSpecs(t, "WalltimePolicy Suite") {
		t.Fatal("WalltimePolicy Suite failed")
	}
}

var _ = ginkgo.BeforeSuite(func() {
	gomega.Expect(utilfeature.DefaultMutableFeatureGate.Set(fmt.Sprintf("%s=true", features.WalltimePolicy))).To(gomega.Succeed())
	fwk = &framework.Framework{
		CRDPath:     crdPath,
		WebhookPath: webhookPath,
	}
	cfg = fwk.Init()
	ctx, k8sClient = fwk.SetupClient(cfg)
})

var _ = ginkgo.AfterSuite(func() {
	fwk.Teardown()
	gomega.Expect(utilfeature.DefaultMutableFeatureGate.Set(fmt.Sprintf("%s=false", features.WalltimePolicy))).To(gomega.Succeed())
})

func managerSetup(ctx context.Context, mgr manager.Manager) {
	err := indexer.Setup(ctx, mgr.GetFieldIndexer())
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	err = walltimecontroller.SetupIndexes(ctx, mgr.GetFieldIndexer())
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	failedWebhook, err := webhooks.Setup(mgr)
	gomega.Expect(err).ToNot(gomega.HaveOccurred(), "webhook", failedWebhook)

	err = webhooks.SetupWalltimePolicyWebhook(mgr)
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "walltimepolicy webhook")

	controllersCfg := &config.Configuration{}
	mgr.GetScheme().Default(controllersCfg)

	cCache := cache.New(mgr.GetClient())
	queues := queue.NewManager(mgr.GetClient(), cCache)

	rfRec := core.NewResourceFlavorReconciler(mgr.GetClient(), queues, cCache)
	gomega.Expect(rfRec.SetupWithManager(mgr, controllersCfg)).To(gomega.Succeed())

	acRec := core.NewAdmissionCheckReconciler(mgr.GetClient(), queues, cCache)
	gomega.Expect(acRec.SetupWithManager(mgr, controllersCfg)).To(gomega.Succeed())

	qRec := core.NewLocalQueueReconciler(mgr.GetClient(), queues, cCache)
	gomega.Expect(qRec.SetupWithManager(mgr, controllersCfg)).To(gomega.Succeed())

	cqRec := core.NewClusterQueueReconciler(
		mgr.GetClient(),
		queues,
		cCache,
		core.WithWatchers(rfRec, acRec),
	)
	gomega.Expect(mgr.Add(cqRec)).To(gomega.Succeed())
	rfRec.AddUpdateWatcher(cqRec)
	acRec.AddUpdateWatchers(cqRec)
	gomega.Expect(cqRec.SetupWithManager(mgr, controllersCfg)).To(gomega.Succeed())

	cohortRec := core.NewCohortReconciler(mgr.GetClient(), cCache, queues)
	gomega.Expect(cohortRec.SetupWithManager(mgr, controllersCfg)).To(gomega.Succeed())

	workloadEventSpy = newRecordingEventSpy(mgr.GetEventRecorderFor(constants.WorkloadControllerName))
	workloadReconciler = core.NewWorkloadReconciler(
		mgr.GetClient(),
		queues,
		cCache,
		workloadEventSpy,
		core.WithWorkloadUpdateWatchers(qRec, cqRec),
		core.WithWalltimeEvaluator(hierarchywalltime.NewResolver(mgr.GetClient())),
	)
	gomega.Expect(workloadReconciler.SetupWithManager(mgr, controllersCfg)).To(gomega.Succeed())

	policyClock = testingclock.NewFakeClock(time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC))
	policyEventSpy = newRecordingEventSpy(mgr.GetEventRecorderFor(walltimecontroller.ControllerName))
	policyRec := walltimecontroller.NewReconciler(
		mgr.GetClient(),
		policyEventSpy,
		walltimecontroller.WithClock(policyClock),
	)
	gomega.Expect(policyRec.SetupWithManager(mgr)).To(gomega.Succeed())
}

type recordedEvent struct {
	objectKind      string
	objectNamespace string
	objectName      string
	eventType       string
	reason          string
	message         string
}

// recordingEventSpy forwards every emitted event to the real manager EventRecorder
// (persisting real Kubernetes Events to the apiserver) while recording exact invocation
// counts so deduplication assertions cannot be masked by client-go EventCorrelator.
type recordingEventSpy struct {
	delegate record.EventRecorder
	mu       sync.Mutex
	events   []recordedEvent
}

var _ record.EventRecorder = (*recordingEventSpy)(nil)

func newRecordingEventSpy(delegate record.EventRecorder) *recordingEventSpy {
	return &recordingEventSpy{delegate: delegate}
}

func (s *recordingEventSpy) Event(object runtime.Object, eventtype, reason, message string) {
	s.record(object, eventtype, reason, message)
	if s.delegate != nil {
		s.delegate.Event(object, eventtype, reason, message)
	}
}

func (s *recordingEventSpy) Eventf(object runtime.Object, eventtype, reason, messageFmt string, args ...interface{}) {
	msg := fmt.Sprintf(messageFmt, args...)
	s.record(object, eventtype, reason, msg)
	if s.delegate != nil {
		s.delegate.Eventf(object, eventtype, reason, messageFmt, args...)
	}
}

func (s *recordingEventSpy) AnnotatedEventf(object runtime.Object, annotations map[string]string, eventtype, reason, messageFmt string, args ...interface{}) {
	msg := fmt.Sprintf(messageFmt, args...)
	s.record(object, eventtype, reason, msg)
	if s.delegate != nil {
		s.delegate.AnnotatedEventf(object, annotations, eventtype, reason, messageFmt, args...)
	}
}

func (s *recordingEventSpy) record(object runtime.Object, eventtype, reason, message string) {
	var kind, ns, name string
	if object != nil {
		if gvk := object.GetObjectKind().GroupVersionKind(); gvk.Kind != "" {
			kind = gvk.Kind
		} else {
			kind = fmt.Sprintf("%T", object)
		}
		if acc, err := meta.Accessor(object); err == nil {
			ns = acc.GetNamespace()
			name = acc.GetName()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, recordedEvent{
		objectKind:      kind,
		objectNamespace: ns,
		objectName:      name,
		eventType:       eventtype,
		reason:          reason,
		message:         message,
	})
}

func (s *recordingEventSpy) reset() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = nil
}

func (s *recordingEventSpy) eventsFor(namespace, name, reason string) []recordedEvent {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []recordedEvent
	for _, ev := range s.events {
		if ev.objectNamespace == namespace && ev.objectName == name && ev.reason == reason {
			out = append(out, ev)
		}
	}
	return out
}

// walltimePolicyBuilder is a self-contained fluent builder for WalltimePolicy test objects.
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

func (b *walltimePolicyBuilder) targetSelector(kind kueuealpha.PolicyTargetKind, sel metav1.LabelSelector) *walltimePolicyBuilder {
	b.wp.Spec.TargetSelector = &kueuealpha.PolicyTargetSelector{
		Kind:          kind,
		LabelSelector: sel,
	}
	return b
}

func (b *walltimePolicyBuilder) ensureDuration() *kueuealpha.DurationLimits {
	if b.wp.Spec.Duration == nil {
		b.wp.Spec.Duration = &kueuealpha.DurationLimits{}
	}
	return b.wp.Spec.Duration
}

func (b *walltimePolicyBuilder) defaultSeconds(sec int32) *walltimePolicyBuilder {
	b.ensureDuration().DefaultSeconds = ptr.To(sec)
	return b
}

func (b *walltimePolicyBuilder) maxSeconds(sec int32) *walltimePolicyBuilder {
	b.ensureDuration().MaxSeconds = ptr.To(sec)
	return b
}

func (b *walltimePolicyBuilder) gracePeriodSeconds(sec int32) *walltimePolicyBuilder {
	b.ensureDuration().GracePeriodSeconds = ptr.To(sec)
	return b
}

func (b *walltimePolicyBuilder) warningLeadTimeSeconds(sec int32) *walltimePolicyBuilder {
	b.ensureDuration().WarningLeadTimeSeconds = ptr.To(sec)
	return b
}

func (b *walltimePolicyBuilder) overridePartitionMax(policy kueuealpha.PartitionMaxOverridePolicy) *walltimePolicyBuilder {
	b.ensureDuration().OverridePartitionMax = ptr.To(policy)
	return b
}

func (b *walltimePolicyBuilder) maxPerJob(name corev1.ResourceName, limitSeconds int64) *walltimePolicyBuilder {
	b.wp.Spec.MaxPerJob = append(b.wp.Spec.MaxPerJob, kueuealpha.ResourceTimeLimit{
		Name:         name,
		LimitSeconds: limitSeconds,
	})
	return b
}

func deleteAllWalltimePolicies(ctx context.Context, c client.Client) {
	var list kueuealpha.WalltimePolicyList
	gomega.ExpectWithOffset(1, c.List(ctx, &list)).To(gomega.Succeed())
	for i := range list.Items {
		wp := &list.Items[i]
		err := c.Delete(ctx, wp)
		if !apierrors.IsNotFound(err) {
			gomega.ExpectWithOffset(1, err).To(gomega.Succeed())
		}
	}
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		var remaining kueuealpha.WalltimePolicyList
		g.Expect(c.List(ctx, &remaining)).To(gomega.Succeed())
		g.Expect(remaining.Items).To(gomega.BeEmpty())
	}, util.Timeout, util.Interval).Should(gomega.Succeed())
}
