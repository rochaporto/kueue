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

package webhooks

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/features"
	hierarchywalltime "sigs.k8s.io/kueue/pkg/hierarchy/walltime"
)

type spyWebhookServer struct {
	webhook.Server
	mux      *http.ServeMux
	handlers map[string]http.Handler
}

func newSpyWebhookServer() *spyWebhookServer {
	return &spyWebhookServer{
		mux:      http.NewServeMux(),
		handlers: make(map[string]http.Handler),
	}
}

func (s *spyWebhookServer) Register(path string, hook http.Handler) {
	s.mux.Handle(path, hook)
	s.handlers[path] = hook
}

func (s *spyWebhookServer) WebhookMux() *http.ServeMux {
	return s.mux
}

type fakeWebhookManager struct {
	ctrl.Manager
	scheme        *runtime.Scheme
	server        *spyWebhookServer
	client        client.Client
	getClientHits int
}

func (m *fakeWebhookManager) GetScheme() *runtime.Scheme {
	return m.scheme
}

func (m *fakeWebhookManager) GetWebhookServer() webhook.Server {
	return m.server
}

func (m *fakeWebhookManager) GetLogger() logr.Logger {
	return logr.Discard()
}

func (m *fakeWebhookManager) GetClient() client.Client {
	m.getClientHits++
	return m.client
}

func (m *fakeWebhookManager) GetConfig() *rest.Config {
	return &rest.Config{}
}

func newFakeWebhookManager(t *testing.T, objs ...client.Object) *fakeWebhookManager {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := kueue.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme(v1beta1): %v", err)
	}
	if err := kueuealpha.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme(v1alpha1): %v", err)
	}
	cli := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	return &fakeWebhookManager{
		scheme: scheme,
		server: newSpyWebhookServer(),
		client: cli,
	}
}

func invokeAdmissionWebhook(t *testing.T, handler http.Handler, op admissionv1.Operation, obj any) admissionv1.AdmissionReview {
	t.Helper()
	rawObj, err := json.Marshal(obj)
	if err != nil {
		t.Fatalf("marshal object: %v", err)
	}
	reqBody, err := json.Marshal(&admissionv1.AdmissionReview{
		TypeMeta: metav1.TypeMeta{
			APIVersion: admissionv1.SchemeGroupVersion.String(),
			Kind:       "AdmissionReview",
		},
		Request: &admissionv1.AdmissionRequest{
			UID:       "test-uid",
			Operation: op,
			Object:    runtime.RawExtension{Raw: rawObj},
		},
	})
	if err != nil {
		t.Fatalf("marshal AdmissionReview: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("webhook HTTP status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	var resp admissionv1.AdmissionReview
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal AdmissionReview response: %v", err)
	}
	if resp.Response == nil {
		t.Fatalf("AdmissionReview response is nil; body=%s", rec.Body.String())
	}
	return resp
}

func TestSetupWalltimePolicyDisabled(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, false)

	mgr := newFakeWebhookManager(t)
	failed, err := Setup(mgr)
	if err != nil {
		t.Fatalf("Setup() unexpected error (failed=%q): %v", failed, err)
	}

	const wpPath = "/validate-kueue-x-k8s-io-v1alpha1-walltimepolicy"
	if _, ok := mgr.server.handlers[wpPath]; ok {
		t.Errorf("Setup() registered %s while WalltimePolicy feature gate is false", wpPath)
	}
	if mgr.getClientHits != 0 {
		t.Errorf("mgr.GetClient() called %d times, want 0 when WalltimePolicy feature gate is false", mgr.getClientHits)
	}

	expectedPaths := []string{
		"/mutate-kueue-x-k8s-io-v1beta1-workload",
		"/validate-kueue-x-k8s-io-v1beta1-workload",
		"/mutate-kueue-x-k8s-io-v1beta1-resourceflavor",
		"/validate-kueue-x-k8s-io-v1beta1-resourceflavor",
		"/mutate-kueue-x-k8s-io-v1beta1-clusterqueue",
		"/validate-kueue-x-k8s-io-v1beta1-clusterqueue",
		"/validate-kueue-x-k8s-io-v1alpha1-cohort",
	}
	for _, p := range expectedPaths {
		if _, ok := mgr.server.handlers[p]; !ok {
			t.Errorf("Setup() missing expected core webhook path %s", p)
		}
	}
}

func TestSetupWalltimePolicyEnabledDefaultResolver(t *testing.T) {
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
				DefaultSeconds: ptr.To[int32](3600),
				MaxSeconds:     ptr.To[int32](7200),
			},
		},
	}

	mgr := newFakeWebhookManager(t, lq, cq, wp)
	failed, err := Setup(mgr)
	if err != nil {
		t.Fatalf("Setup() unexpected error (failed=%q): %v", failed, err)
	}

	const wpPath = "/validate-kueue-x-k8s-io-v1alpha1-walltimepolicy"
	wpHandler, ok := mgr.server.handlers[wpPath]
	if !ok {
		t.Fatalf("Setup() did not register %s when WalltimePolicy feature gate is true", wpPath)
	}

	// Verify WalltimePolicy validating webhook rejects invalid policy (missing targetRef/targetSelector).
	invalidWP := &kueuealpha.WalltimePolicy{ObjectMeta: metav1.ObjectMeta{Name: "bad"}}
	wpResp := invokeAdmissionWebhook(t, wpHandler, admissionv1.Create, invalidWP)
	if wpResp.Response.Allowed {
		t.Errorf("WalltimePolicy webhook allowed invalid policy without targetRef/targetSelector")
	}

	// Verify Workload mutating webhook uses the concrete Resolver to default maximumExecutionTimeSeconds.
	wlMutateHandler, ok := mgr.server.handlers["/mutate-kueue-x-k8s-io-v1beta1-workload"]
	if !ok {
		t.Fatalf("Workload mutating webhook handler not registered")
	}
	wl := &kueue.Workload{
		ObjectMeta: metav1.ObjectMeta{Name: "wl-1", Namespace: "team-ns"},
		Spec: kueue.WorkloadSpec{
			QueueName: "team-lq",
		},
	}
	wlResp := invokeAdmissionWebhook(t, wlMutateHandler, admissionv1.Create, wl)
	if !wlResp.Response.Allowed {
		t.Fatalf("Workload mutating webhook denied valid workload: %+v", wlResp.Response.Result)
	}
	if len(wlResp.Response.Patch) == 0 {
		t.Fatalf("Workload mutating webhook produced empty patch; expected DefaultSeconds=3600 from WalltimePolicy resolver")
	}
	if !bytes.Contains(wlResp.Response.Patch, []byte("3600")) {
		t.Errorf("Workload mutating webhook patch = %s, want patch setting maximumExecutionTimeSeconds to 3600", string(wlResp.Response.Patch))
	}
}

func TestSetupWalltimePolicyEnabledSharedResolver(t *testing.T) {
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
				DefaultSeconds: ptr.To[int32](1800),
				MaxSeconds:     ptr.To[int32](3600),
			},
		},
	}

	mgr := newFakeWebhookManager(t, lq, cq, wp)
	sharedResolver := hierarchywalltime.NewResolver(mgr.client)

	failed, err := Setup(mgr, WithWalltimeEvaluator(sharedResolver))
	if err != nil {
		t.Fatalf("Setup(mgr, WithWalltimeEvaluator) unexpected error (failed=%q): %v", failed, err)
	}
	if mgr.getClientHits != 0 {
		t.Errorf("mgr.GetClient() called %d times, want 0 when shared resolver is passed via WithWalltimeEvaluator", mgr.getClientHits)
	}

	// Verify Workload validating webhook rejects a workload exceeding MaxSeconds using the shared resolver.
	wlValidateHandler, ok := mgr.server.handlers["/validate-kueue-x-k8s-io-v1beta1-workload"]
	if !ok {
		t.Fatalf("Workload validating webhook handler not registered")
	}
	wl := &kueue.Workload{
		ObjectMeta: metav1.ObjectMeta{Name: "wl-too-long", Namespace: "team-ns"},
		Spec: kueue.WorkloadSpec{
			QueueName:                   "team-lq",
			MaximumExecutionTimeSeconds: ptr.To[int32](7200),
		},
	}
	resp := invokeAdmissionWebhook(t, wlValidateHandler, admissionv1.Create, wl)
	if resp.Response.Allowed {
		t.Errorf("Workload validating webhook allowed workload with 7200s > MaxSeconds 3600s")
	}
}

func TestSetupInFlightResourceTimeQuotasEnforcement(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)

	lq := &kueue.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "team-lq",
			Namespace: "team-ns",
			Labels:    map[string]string{"tier": "standard"},
		},
		Spec: kueue.LocalQueueSpec{ClusterQueue: "gpu-cq"},
	}
	cq := &kueue.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-cq"},
	}
	wp := &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "standard-inflight"},
		Spec: kueuealpha.WalltimePolicySpec{
			EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
			TargetSelector: &kueuealpha.PolicyTargetSelector{
				Kind: kueuealpha.PolicyTargetKindLocalQueue,
				LabelSelector: metav1.LabelSelector{
					MatchLabels: map[string]string{"tier": "standard"},
				},
			},
			Duration: &kueuealpha.DurationLimits{
				DefaultSeconds: ptr.To[int32](14400),
			},
			InFlightLimit: []kueuealpha.ResourceTimeLimit{
				{Name: "nvidia.com/gpu", LimitSeconds: 7372800},
			},
		},
	}

	mgr := newFakeWebhookManager(t, lq, cq, wp)
	failed, err := Setup(mgr)
	if err != nil {
		t.Fatalf("Setup() unexpected error (failed=%q): %v", failed, err)
	}

	// WalltimePolicy validating webhook rejects inFlightLimit without duration.defaultSeconds.
	wpHandler := mgr.server.handlers["/validate-kueue-x-k8s-io-v1alpha1-walltimepolicy"]
	badWP := &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "bad-inflight"},
		Spec: kueuealpha.WalltimePolicySpec{
			TargetRef: &kueuealpha.PolicyTargetReference{
				Kind: kueuealpha.PolicyTargetKindClusterQueue,
				Name: "gpu-cq",
			},
			InFlightLimit: []kueuealpha.ResourceTimeLimit{
				{Name: "nvidia.com/gpu", LimitSeconds: 7372800},
			},
		},
	}
	if wpResp := invokeAdmissionWebhook(t, wpHandler, admissionv1.Create, badWP); wpResp.Response.Allowed {
		t.Errorf("WalltimePolicy webhook allowed inFlightLimit without duration.defaultSeconds")
	}

	// Workload validating webhook rejects nil maximumExecutionTimeSeconds under Enforce inFlightLimit.
	wlValidateHandler := mgr.server.handlers["/validate-kueue-x-k8s-io-v1beta1-workload"]
	unboundedWL := &kueue.Workload{
		ObjectMeta: metav1.ObjectMeta{Name: "wl-unbounded", Namespace: "team-ns"},
		Spec: kueue.WorkloadSpec{
			QueueName: "team-lq",
		},
	}
	if wlResp := invokeAdmissionWebhook(t, wlValidateHandler, admissionv1.Create, unboundedWL); wlResp.Response.Allowed {
		t.Errorf("Workload validating webhook allowed nil maximumExecutionTimeSeconds under Enforce inFlightLimit policy")
	}
}
