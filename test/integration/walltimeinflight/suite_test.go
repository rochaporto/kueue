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
	"path/filepath"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	config "sigs.k8s.io/kueue/apis/config/v1beta1"
	"sigs.k8s.io/kueue/pkg/cache"
	"sigs.k8s.io/kueue/pkg/constants"
	"sigs.k8s.io/kueue/pkg/controller/core"
	"sigs.k8s.io/kueue/pkg/controller/core/indexer"
	walltimecontroller "sigs.k8s.io/kueue/pkg/controller/walltime"
	"sigs.k8s.io/kueue/pkg/features"
	hierarchywalltime "sigs.k8s.io/kueue/pkg/hierarchy/walltime"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/queue"
	"sigs.k8s.io/kueue/pkg/scheduler"
	"sigs.k8s.io/kueue/pkg/webhooks"
	"sigs.k8s.io/kueue/test/integration/framework"
)

const integrationBurnDownMinRequeueInterval = 500 * time.Millisecond

var (
	cfg                    *rest.Config
	k8sClient              client.Client
	mgrClient              client.Client
	warnRecorder           *warningRecorder
	fwk                    *framework.Framework
	ctx                    context.Context
	defaultWalltimeEnabled bool
	defaultInFlightEnabled bool
)

func TestWalltimeInFlight(t *testing.T) {
	gomega.RegisterFailHandler(ginkgo.Fail)
	if !ginkgo.RunSpecs(t, "Walltime In-Flight Integration Suite") {
		t.Fatalf("Walltime In-Flight Integration Suite failed")
	}
}

var _ = ginkgo.BeforeSuite(func() {
	defaultWalltimeEnabled = features.Enabled(features.WalltimePolicy)
	defaultInFlightEnabled = features.Enabled(features.InFlightResourceTimeQuotas)
	gomega.Expect(defaultWalltimeEnabled).To(gomega.BeFalse(), "WalltimePolicy feature gate must default to false")
	gomega.Expect(defaultInFlightEnabled).To(gomega.BeFalse(), "InFlightResourceTimeQuotas feature gate must default to false")

	gomega.Expect(features.SetEnable(features.WalltimePolicy, true)).To(gomega.Succeed())
	gomega.Expect(features.SetEnable(features.InFlightResourceTimeQuotas, true)).To(gomega.Succeed())

	metrics.Register()

	fwk = &framework.Framework{
		CRDPath:     filepath.Join("..", "..", "..", "config", "components", "crd", "bases"),
		WebhookPath: filepath.Join("..", "..", "..", "config", "components", "webhook"),
	}
	cfg = fwk.Init()

	var baseClient client.Client
	ctx, baseClient = fwk.SetupClient(cfg)

	warnRecorder = &warningRecorder{}
	warnCfg := rest.CopyConfig(cfg)
	warnCfg.WarningHandler = warnRecorder

	var err error
	k8sClient, err = client.New(warnCfg, client.Options{Scheme: baseClient.Scheme()})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	fwk.StartManager(ctx, cfg, managerAndSchedulerSetup)
})

var _ = ginkgo.AfterSuite(func() {
	if fwk != nil {
		fwk.StopManager(ctx)
		fwk.Teardown()
	}
	gomega.Expect(features.SetEnable(features.InFlightResourceTimeQuotas, defaultInFlightEnabled)).To(gomega.Succeed())
	gomega.Expect(features.SetEnable(features.WalltimePolicy, defaultWalltimeEnabled)).To(gomega.Succeed())
})

func managerAndSchedulerSetup(ctx context.Context, mgr manager.Manager) {
	mgrClient = mgr.GetClient()

	gomega.Expect(indexer.Setup(ctx, mgr.GetFieldIndexer())).To(gomega.Succeed())
	gomega.Expect(walltimecontroller.SetupIndexes(ctx, mgr.GetFieldIndexer())).To(gomega.Succeed())

	resolver := hierarchywalltime.NewResolver(mgr.GetClient())

	failedWebhook, err := webhooks.Setup(mgr, webhooks.WithWalltimeEvaluator(resolver))
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "webhook", failedWebhook)

	configuration := &config.Configuration{
		FairSharing: &config.FairSharing{
			Enable: true,
		},
	}
	mgr.GetScheme().Default(configuration)

	cCache := cache.New(mgr.GetClient(), cache.WithFairSharing(true))
	queues := queue.NewManager(
		mgr.GetClient(),
		cCache,
		queue.WithInFlightMinRequeueInterval(integrationBurnDownMinRequeueInterval),
	)

	failedCtrl, err := core.SetupControllersWithOptions(
		mgr,
		queues,
		cCache,
		configuration,
		core.WithWalltimeEvaluator(resolver),
	)
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "controller", failedCtrl)

	wpRec := walltimecontroller.NewReconciler(
		mgr.GetClient(),
		mgr.GetEventRecorderFor("kueue-walltimepolicy-controller"),
		walltimecontroller.WithCache(cCache),
		walltimecontroller.WithQueues(queues),
	)
	gomega.Expect(wpRec.SetupWithManager(mgr)).To(gomega.Succeed())

	go queues.CleanUpOnContext(ctx)
	go cCache.CleanUpOnContext(ctx)

	sched := scheduler.New(
		queues,
		cCache,
		mgr.GetClient(),
		mgr.GetEventRecorderFor(constants.AdmissionName),
		scheduler.WithFairSharing(configuration.FairSharing),
		scheduler.WithInFlightEvaluator(cCache),
	)
	gomega.Expect(sched.Start(ctx)).To(gomega.Succeed())
}
