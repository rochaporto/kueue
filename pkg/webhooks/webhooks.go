/*
Copyright 2022 The Kubernetes Authors.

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

package webhooks

import (
	ctrl "sigs.k8s.io/controller-runtime"

	"sigs.k8s.io/kueue/pkg/features"
	hierarchywalltime "sigs.k8s.io/kueue/pkg/hierarchy/walltime"
)

// Setup sets up the webhooks for core controllers. It returns the name of the
// webhook that failed to create and an error, if any.
func Setup(mgr ctrl.Manager, opts ...WorkloadWebhookOption) (string, error) {
	if err := setupWorkloadWebhook(mgr, opts...); err != nil {
		return "Workload", err
	}

	if err := setupWebhookForResourceFlavor(mgr); err != nil {
		return "ResourceFlavor", err
	}

	if err := setupWebhookForClusterQueue(mgr); err != nil {
		return "ClusterQueue", err
	}

	if err := setupWebhookForCohort(mgr); err != nil {
		return "Cohort", err
	}

	if features.Enabled(features.WalltimePolicy) {
		if err := SetupWalltimePolicyWebhook(mgr); err != nil {
			return "WalltimePolicy", err
		}
	}

	return "", nil
}

func setupWorkloadWebhook(mgr ctrl.Manager, opts ...WorkloadWebhookOption) error {
	if features.Enabled(features.WalltimePolicy) {
		workloadOpts := make([]WorkloadWebhookOption, 0, len(opts)+1)
		if mgr != nil && NewWorkloadWebhook(opts...).walltimeEvaluator == nil {
			workloadOpts = append(workloadOpts, WithWalltimeEvaluator(hierarchywalltime.NewResolver(mgr.GetClient())))
		}
		workloadOpts = append(workloadOpts, opts...)
		return SetupWorkloadWebhook(mgr, workloadOpts...)
	}
	if len(opts) > 0 {
		return SetupWorkloadWebhook(mgr, opts...)
	}
	return setupWebhookForWorkload(mgr)
}
