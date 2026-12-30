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

package core

import (
	"testing"

	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	configapi "sigs.k8s.io/kueue/apis/config/v1beta1"
	hierarchywalltime "sigs.k8s.io/kueue/pkg/hierarchy/walltime"
	walltimeutil "sigs.k8s.io/kueue/pkg/util/walltime"
)

type fakeCoreManager struct {
	ctrl.Manager
	client client.Client
}

func (m *fakeCoreManager) GetClient() client.Client {
	return m.client
}

func (m *fakeCoreManager) GetEventRecorderFor(string) record.EventRecorder {
	return record.NewFakeRecorder(4)
}

func TestNewCoreWorkloadReconcilerWalltimeEvaluator(t *testing.T) {
	cli := fake.NewClientBuilder().Build()
	mgr := &fakeCoreManager{client: cli}
	cfg := &configapi.Configuration{}

	t.Run("defaults to NoopEvaluator when no options provided", func(t *testing.T) {
		rec := newCoreWorkloadReconciler(mgr, nil, nil, cfg, nil, nil)
		if _, ok := rec.walltimeEvaluator.(walltimeutil.NoopEvaluator); !ok {
			t.Errorf("walltimeEvaluator = %T, want walltimeutil.NoopEvaluator", rec.walltimeEvaluator)
		}
	})

	t.Run("forwards WithWalltimeEvaluator and ignores nil options", func(t *testing.T) {
		resolver := hierarchywalltime.NewResolver(cli)
		rec := newCoreWorkloadReconciler(mgr, nil, nil, cfg, nil, nil, nil, WithWalltimeEvaluator(resolver), nil)
		if rec.walltimeEvaluator != resolver {
			t.Errorf("walltimeEvaluator = %p, want shared resolver %p", rec.walltimeEvaluator, resolver)
		}
	})
}
