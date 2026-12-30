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

package main

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	crconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	configapi "sigs.k8s.io/kueue/apis/config/v1beta1"
	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/cache"
	"sigs.k8s.io/kueue/pkg/controller/core"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	walltimecontroller "sigs.k8s.io/kueue/pkg/controller/walltime"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/queue"
	"sigs.k8s.io/kueue/pkg/webhooks"
)

type spyFieldIndexer struct {
	fields    map[string][]string
	failField string
	failErr   error
}

func newSpyFieldIndexer() *spyFieldIndexer {
	return &spyFieldIndexer{fields: make(map[string][]string)}
}

func (s *spyFieldIndexer) IndexField(_ context.Context, obj client.Object, field string, _ client.IndexerFunc) error {
	if s.failField != "" && field == s.failField {
		return s.failErr
	}
	typeName := fmt.Sprintf("%T", obj)
	s.fields[typeName] = append(s.fields[typeName], field)
	return nil
}

type fakeCache struct {
	ctrlcache.Cache
}

type fakeMainManager struct {
	ctrl.Manager
	scheme        *runtime.Scheme
	indexer       client.FieldIndexer
	client        client.Client
	getClientHits int
	recorderNames []string
	added         []manager.Runnable
}

func (m *fakeMainManager) GetScheme() *runtime.Scheme {
	return m.scheme
}

func (m *fakeMainManager) GetFieldIndexer() client.FieldIndexer {
	return m.indexer
}

func (m *fakeMainManager) GetClient() client.Client {
	m.getClientHits++
	return m.client
}

func (m *fakeMainManager) GetCache() ctrlcache.Cache {
	return &fakeCache{}
}

func (m *fakeMainManager) GetLogger() logr.Logger {
	return logr.Discard()
}

func (m *fakeMainManager) GetControllerOptions() crconfig.Controller {
	return crconfig.Controller{SkipNameValidation: ptr.To(true)}
}

func (m *fakeMainManager) GetEventRecorderFor(name string) record.EventRecorder {
	m.recorderNames = append(m.recorderNames, name)
	return record.NewFakeRecorder(16)
}

func (m *fakeMainManager) Add(r manager.Runnable) error {
	m.added = append(m.added, r)
	return nil
}

func newFakeMainManager(t *testing.T, objs ...client.Object) *fakeMainManager {
	t.Helper()
	s := runtime.NewScheme()
	if err := kueue.AddToScheme(s); err != nil {
		t.Fatalf("AddToScheme(v1beta1): %v", err)
	}
	if err := kueuealpha.AddToScheme(s); err != nil {
		t.Fatalf("AddToScheme(v1alpha1): %v", err)
	}
	return &fakeMainManager{
		scheme:  s,
		indexer: newSpyFieldIndexer(),
		client:  fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).Build(),
	}
}

func TestSetupIndexesWalltimePolicyGate(t *testing.T) {
	wpType := fmt.Sprintf("%T", &kueuealpha.WalltimePolicy{})

	t.Run("disabled by default skips WalltimePolicy indexes", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, false)
		features.SetFeatureGateDuringTest(t, features.TopologyAwareScheduling, false)
		features.SetFeatureGateDuringTest(t, features.MultiKueue, false)
		features.SetFeatureGateDuringTest(t, features.ProvisioningACC, false)

		idx := newSpyFieldIndexer()
		mgr := &fakeMainManager{indexer: idx}
		cfg := &configapi.Configuration{Integrations: &configapi.Integrations{}}

		if err := setupIndexes(context.Background(), mgr, cfg); err != nil {
			t.Fatalf("setupIndexes() unexpected error: %v", err)
		}
		if got := idx.fields[wpType]; len(got) != 0 {
			t.Errorf("WalltimePolicy indexes registered while gate disabled = %v, want empty", got)
		}
	})

	t.Run("enabled registers all WalltimePolicy indexes", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.TopologyAwareScheduling, false)
		features.SetFeatureGateDuringTest(t, features.MultiKueue, false)
		features.SetFeatureGateDuringTest(t, features.ProvisioningACC, false)

		idx := newSpyFieldIndexer()
		mgr := &fakeMainManager{indexer: idx}
		cfg := &configapi.Configuration{Integrations: &configapi.Integrations{}}

		if err := setupIndexes(context.Background(), mgr, cfg); err != nil {
			t.Fatalf("setupIndexes() unexpected error: %v", err)
		}
		got := idx.fields[wpType]
		want := []string{
			walltimecontroller.TargetKindKey,
			walltimecontroller.TargetRefKey,
			walltimecontroller.TargetSelectorKindKey,
		}
		if len(got) != len(want) {
			t.Fatalf("WalltimePolicy indexes = %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("WalltimePolicy index[%d] = %q, want %q", i, got[i], want[i])
			}
		}
	})

	t.Run("enabled propagates WalltimePolicy indexer error", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.TopologyAwareScheduling, false)
		features.SetFeatureGateDuringTest(t, features.MultiKueue, false)
		features.SetFeatureGateDuringTest(t, features.ProvisioningACC, false)

		wantErr := errors.New("boom")
		idx := newSpyFieldIndexer()
		idx.failField = walltimecontroller.TargetRefKey
		idx.failErr = wantErr
		mgr := &fakeMainManager{indexer: idx}
		cfg := &configapi.Configuration{Integrations: &configapi.Integrations{}}

		err := setupIndexes(context.Background(), mgr, cfg)
		if !errors.Is(err, wantErr) {
			t.Fatalf("setupIndexes() err = %v, want wrapped %v", err, wantErr)
		}
	})
}

func TestNewWalltimeWiringAndJobframeworkOptions(t *testing.T) {
	t.Run("disabled returns nil resolver and leaves options unchanged", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, false)
		mgr := newFakeMainManager(t)
		cfg := &configapi.Configuration{Integrations: &configapi.Integrations{}}

		resolver, coreOpts, webhookOpts := newWalltimeWiring(mgr)
		if resolver != nil {
			t.Errorf("newWalltimeWiring() resolver = %v, want nil", resolver)
		}
		if len(coreOpts) != 0 {
			t.Errorf("newWalltimeWiring() coreOpts len = %d, want 0", len(coreOpts))
		}
		if len(webhookOpts) != 0 {
			t.Errorf("newWalltimeWiring() webhookOpts len = %d, want 0", len(webhookOpts))
		}
		if mgr.getClientHits != 0 {
			t.Errorf("mgr.GetClient() called %d times, want 0 when disabled", mgr.getClientHits)
		}

		jfOpts := jobframework.ProcessOptions(buildJobframeworkOptions(cfg, nil, nil, nil, resolver)...)
		if jfOpts.WalltimeEvaluator != nil {
			t.Errorf("jobframework Options.WalltimeEvaluator = %v, want nil when disabled", jfOpts.WalltimeEvaluator)
		}
	})

	t.Run("enabled shares single cached Resolver across core, webhooks, and jobframework", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

		lq := &kueue.LocalQueue{
			ObjectMeta: metav1.ObjectMeta{Name: "team-lq", Namespace: "team-ns"},
			Spec:       kueue.LocalQueueSpec{ClusterQueue: "gpu-cq"},
		}
		cq := &kueue.ClusterQueue{
			ObjectMeta: metav1.ObjectMeta{Name: "gpu-cq"},
		}
		wp := &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "lq-policy"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
				TargetRef: &kueuealpha.PolicyTargetReference{
					Kind:      kueuealpha.PolicyTargetKindLocalQueue,
					Namespace: ptr.To("team-ns"),
					Name:      "team-lq",
				},
				Duration: &kueuealpha.DurationLimits{
					DefaultSeconds:         ptr.To[int32](3600),
					MaxSeconds:             ptr.To[int32](7200),
					WarningLeadTimeSeconds: ptr.To[int32](600),
				},
			},
		}

		mgr := newFakeMainManager(t, lq, cq, wp)
		cfg := &configapi.Configuration{Integrations: &configapi.Integrations{}}

		resolver, coreOpts, webhookOpts := newWalltimeWiring(mgr)
		if resolver == nil {
			t.Fatalf("newWalltimeWiring() resolver = nil, want non-nil")
		}
		if mgr.getClientHits != 1 {
			t.Errorf("mgr.GetClient() called %d times, want 1", mgr.getClientHits)
		}
		if len(coreOpts) != 1 {
			t.Fatalf("newWalltimeWiring() coreOpts len = %d, want 1", len(coreOpts))
		}
		if len(webhookOpts) != 1 {
			t.Fatalf("newWalltimeWiring() webhookOpts len = %d, want 1", len(webhookOpts))
		}

		// Verify jobframework shares the exact same resolver pointer.
		jfOpts := jobframework.ProcessOptions(buildJobframeworkOptions(cfg, nil, nil, nil, resolver)...)
		if jfOpts.WalltimeEvaluator != resolver {
			t.Errorf("jobframework Options.WalltimeEvaluator = %p, want shared resolver %p", jfOpts.WalltimeEvaluator, resolver)
		}

		// Verify WorkloadWebhook wired with webhookOpts resolves policies using the shared resolver.
		wh := webhooks.NewWorkloadWebhook(webhookOpts...)
		wl := &kueue.Workload{
			ObjectMeta: metav1.ObjectMeta{Name: "wl-1", Namespace: "team-ns"},
			Spec:       kueue.WorkloadSpec{QueueName: "team-lq"},
		}
		if err := wh.Default(context.Background(), wl); err != nil {
			t.Fatalf("WorkloadWebhook.Default() unexpected error: %v", err)
		}
		if wl.Spec.MaximumExecutionTimeSeconds == nil || *wl.Spec.MaximumExecutionTimeSeconds != 3600 {
			t.Errorf("Workload.Spec.MaximumExecutionTimeSeconds = %v, want 3600", wl.Spec.MaximumExecutionTimeSeconds)
		}

		// Verify core.NewWorkloadReconciler accepts coreOpts cleanly.
		if rec := core.NewWorkloadReconciler(mgr.client, nil, nil, record.NewFakeRecorder(4), coreOpts...); rec == nil {
			t.Fatalf("core.NewWorkloadReconciler() returned nil")
		}
	})
}

func TestSetupWalltimePolicyController(t *testing.T) {
	t.Run("disabled skips controller registration without touching manager", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, false)
		mgr := newFakeMainManager(t)

		if err := setupWalltimePolicyController(mgr, nil, nil); err != nil {
			t.Fatalf("setupWalltimePolicyController() unexpected error: %v", err)
		}
		if mgr.getClientHits != 0 || len(mgr.recorderNames) != 0 || len(mgr.added) != 0 {
			t.Errorf("manager touched while disabled: getClientHits=%d recorders=%v added=%d",
				mgr.getClientHits, mgr.recorderNames, len(mgr.added))
		}
	})

	t.Run("enabled rejects nil manager", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		if err := setupWalltimePolicyController(nil, nil, nil); err == nil {
			t.Fatalf("setupWalltimePolicyController(nil) = nil, want error")
		}
	})

	t.Run("enabled registers WalltimePolicyReconciler with cache and queues", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
		mgr := newFakeMainManager(t)
		cCache := cache.New(mgr.client)
		queues := queue.NewManager(mgr.client, cCache)

		if err := setupWalltimePolicyController(mgr, cCache, queues); err != nil {
			t.Fatalf("setupWalltimePolicyController() unexpected error: %v", err)
		}
		if len(mgr.added) != 1 {
			t.Errorf("len(mgr.added) = %d, want 1", len(mgr.added))
		}
		if len(mgr.recorderNames) != 1 || mgr.recorderNames[0] != "kueue-walltimepolicy-controller" {
			t.Errorf("mgr.recorderNames = %v, want [kueue-walltimepolicy-controller]", mgr.recorderNames)
		}
	})
}

func TestBuildSchedulerOptionsAndInFlightWiring(t *testing.T) {
	t.Run("disabled omits explicit WithInFlightEvaluator option", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, false)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, false)

		mgr := newFakeMainManager(t)
		cCache := cache.New(mgr.client)
		cfg := &configapi.Configuration{}

		opts := buildSchedulerOptions(cCache, cfg)
		if len(opts) != 2 {
			t.Fatalf("buildSchedulerOptions() len = %d, want 2 when gate disabled", len(opts))
		}
	})

	t.Run("enabled explicitly wires WithInFlightEvaluator(cCache) and registers scheduler", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)

		mgr := newFakeMainManager(t)
		cCache := cache.New(mgr.client)
		queues := queue.NewManager(mgr.client, cCache)
		cfg := &configapi.Configuration{}

		opts := buildSchedulerOptions(cCache, cfg)
		if len(opts) != 3 {
			t.Fatalf("buildSchedulerOptions() len = %d, want 3 when gate enabled", len(opts))
		}

		setupScheduler(mgr, cCache, queues, cfg)
		if len(mgr.added) != 1 {
			t.Fatalf("len(mgr.added) = %d, want 1 after setupScheduler", len(mgr.added))
		}
	})

	t.Run("AllAlpha=true enables both WalltimePolicy and InFlightResourceTimeQuotas", func(t *testing.T) {
		prev := utilfeature.DefaultMutableFeatureGate.DeepCopy()
		t.Cleanup(func() {
			utilfeature.DefaultMutableFeatureGate = prev
			utilfeature.DefaultFeatureGate = prev
		})
		if err := utilfeature.DefaultMutableFeatureGate.Set("AllAlpha=true"); err != nil {
			t.Fatalf("Set(AllAlpha=true): %v", err)
		}
		if !features.Enabled(features.WalltimePolicy) {
			t.Errorf("WalltimePolicy = false under AllAlpha=true, want true")
		}
		if !features.InFlightResourceTimeQuotasEnabled() {
			t.Errorf("InFlightResourceTimeQuotasEnabled() = false under AllAlpha=true, want true")
		}
	})

	t.Run("manager context cancellation stops queue burn-down timers cleanly", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)

		mgr := newFakeMainManager(t)
		cCache := cache.New(mgr.client)
		queues := queue.NewManager(mgr.client, cCache, queue.WithInFlightMinRequeueInterval(50*time.Millisecond))

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			queues.CleanUpOnContext(ctx)
			close(done)
		}()

		queues.ScheduleInFlightBurnDown("ClusterQueue/cq-shutdown", "cq-shutdown", time.Hour)
		cancel()

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatalf("queues.CleanUpOnContext did not return promptly on context cancellation")
		}
	})
}
