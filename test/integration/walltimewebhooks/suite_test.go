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
	"context"
	"path/filepath"
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	configapi "sigs.k8s.io/kueue/apis/config/v1beta1"
	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/cache"
	"sigs.k8s.io/kueue/pkg/controller/core/indexer"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/controller/jobs/job"
	"sigs.k8s.io/kueue/pkg/controller/jobs/pod"
	"sigs.k8s.io/kueue/pkg/controller/jobs/statefulset"
	walltimecontroller "sigs.k8s.io/kueue/pkg/controller/walltime"
	"sigs.k8s.io/kueue/pkg/features"
	hierarchywalltime "sigs.k8s.io/kueue/pkg/hierarchy/walltime"
	"sigs.k8s.io/kueue/pkg/queue"
	"sigs.k8s.io/kueue/pkg/util/kubeversion"
	"sigs.k8s.io/kueue/pkg/webhooks"
	"sigs.k8s.io/kueue/test/integration/framework"
)

var (
	cfg                    *rest.Config
	k8sClient              client.Client
	mgrClient              client.Client
	warnRecorder           *warningRecorder
	fwk                    *framework.Framework
	ctx                    context.Context
	defaultWalltimeEnabled bool
)

func TestWalltimeWebhooks(t *testing.T) {
	gomega.RegisterFailHandler(ginkgo.Fail)
	if !ginkgo.RunSpecs(t, "Walltime Webhooks Integration Suite") {
		t.Fatalf("Walltime Webhooks Integration Suite failed")
	}
}

var _ = ginkgo.BeforeSuite(func() {
	defaultWalltimeEnabled = features.Enabled(features.WalltimePolicy)
	gomega.Expect(defaultWalltimeEnabled).To(gomega.BeFalse(), "WalltimePolicy feature gate must default to false")
	gomega.Expect(features.SetEnable(features.WalltimePolicy, true)).To(gomega.Succeed())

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

	discoveryClient, err := discovery.NewDiscoveryClientForConfig(cfg)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	serverVersionFetcher := kubeversion.NewServerVersionFetcher(discoveryClient)
	gomega.Expect(serverVersionFetcher.FetchServerVersion()).To(gomega.Succeed())

	fwk.StartManager(ctx, cfg, func(ctx context.Context, mgr manager.Manager) {
		mgrClient = mgr.GetClient()

		gomega.Expect(indexer.Setup(ctx, mgr.GetFieldIndexer())).To(gomega.Succeed())
		gomega.Expect(walltimecontroller.SetupIndexes(ctx, mgr.GetFieldIndexer())).To(gomega.Succeed())

		resolver := hierarchywalltime.NewResolver(mgr.GetClient())

		gomega.Expect(webhooks.SetupWalltimePolicyWebhook(mgr)).To(gomega.Succeed())
		gomega.Expect(webhooks.SetupWorkloadWebhook(mgr, webhooks.WithWalltimeEvaluator(resolver))).To(gomega.Succeed())

		// Register supporting core webhooks declared in config/components/webhook
		// without calling webhooks.Setup (which would register Workload without
		// WithWalltimeEvaluator).
		gomega.Expect(ctrl.NewWebhookManagedBy(mgr).
			For(&kueue.ClusterQueue{}).
			WithDefaulter(&webhooks.ClusterQueueWebhook{}).
			WithValidator(&webhooks.ClusterQueueWebhook{}).
			Complete()).To(gomega.Succeed())
		gomega.Expect(ctrl.NewWebhookManagedBy(mgr).
			For(&kueuealpha.Cohort{}).
			WithValidator(&webhooks.CohortWebhook{}).
			Complete()).To(gomega.Succeed())
		gomega.Expect(ctrl.NewWebhookManagedBy(mgr).
			For(&kueue.ResourceFlavor{}).
			WithDefaulter(&webhooks.ResourceFlavorWebhook{}).
			WithValidator(&webhooks.ResourceFlavorWebhook{}).
			Complete()).To(gomega.Succeed())

		cCache := cache.New(mgr.GetClient())
		queues := queue.NewManager(mgr.GetClient(), cCache)

		jobOpts := []jobframework.Option{
			jobframework.WithManageJobsWithoutQueueName(false),
			jobframework.WithKubeServerVersion(serverVersionFetcher),
			jobframework.WithCache(cCache),
			jobframework.WithQueues(queues),
			jobframework.WithWalltimeEvaluator(resolver),
			jobframework.WithIntegrationOptions(
				corev1.SchemeGroupVersion.WithKind("Pod").String(),
				&configapi.PodIntegrationOptions{
					PodSelector: &metav1.LabelSelector{},
					NamespaceSelector: &metav1.LabelSelector{
						MatchExpressions: []metav1.LabelSelectorRequirement{
							{
								Key:      "kubernetes.io/metadata.name",
								Operator: metav1.LabelSelectorOpNotIn,
								Values:   []string{"kube-system", "kueue-system"},
							},
						},
					},
				},
			),
		}

		gomega.Expect(job.SetupWebhook(mgr, jobOpts...)).To(gomega.Succeed())
		gomega.Expect(pod.SetupWebhook(mgr, jobOpts...)).To(gomega.Succeed())
		gomega.Expect(statefulset.SetupWebhook(mgr, jobOpts...)).To(gomega.Succeed())

		jobframework.EnableIntegration(job.FrameworkName)
		jobframework.EnableIntegration(pod.FrameworkName)
		jobframework.EnableIntegration(statefulset.FrameworkName)

		reconciler := walltimecontroller.NewReconciler(mgr.GetClient(), mgr.GetEventRecorderFor("walltimepolicy"))
		gomega.Expect(reconciler.SetupWithManager(mgr)).To(gomega.Succeed())
	})
})

var _ = ginkgo.AfterSuite(func() {
	if fwk != nil {
		fwk.StopManager(ctx)
		fwk.Teardown()
	}
	gomega.Expect(features.SetEnable(features.WalltimePolicy, defaultWalltimeEnabled)).To(gomega.Succeed())
})
