/*
Copyright The Kubernetes Authors.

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

package recipes_test

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"

	configapi "sigs.k8s.io/kueue/apis/config/v1beta1"
	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	kueueconfig "sigs.k8s.io/kueue/pkg/config"

	// Register built-in job framework integrations (batch/job, pod, statefulset)
	// so pkg/config.Load validates integrations.frameworks identically to the
	// live controller-manager binary.
	_ "sigs.k8s.io/kueue/pkg/controller/jobs"
)

const (
	cernNGTManagedLabelKey   = "ngt-managed"
	cernNGTManagedLabelValue = "true"
	cernNGTTierLabelKey      = "ngt-tier"
	cernNGTB300TierValue     = "b300"

	cernNGTCohortName          = "ngt-cohort"
	cernNGTGeneralQueueName    = "t4-gpu"
	cernNGTB300QueueName       = "b300-gpu"
	cernNGTExceptionQoSName    = "qos-deadline-exception"
	cernNGTDefaultLocalQueue   = "default"
	cernNGTExceptionAllowLabel = "ngt.cern.ch/deadline-exception-allowed"

	expectedDefaultSeconds       int32 = 86400   // 24h
	expectedGeneralCapSeconds    int32 = 604800  // 7d
	expectedB300CapSeconds       int32 = 259200  // 3d
	expectedCohortCeilingSeconds int32 = 1209600 // 14d
	expectedExceptionSeconds     int32 = 1209600 // 14d
	expectedGracePeriodSeconds   int32 = 300     // 5m
	expectedWarningLeadSeconds   int32 = 3600    // 1h

	auditPoliciesFile     = "walltime-policies-audit.yaml"
	enforcePoliciesFile   = "walltime-policies-enforce.yaml"
	alertmanagerFile      = "alertmanager-config.yaml"
	overCapJobFile        = "job-over-cap-rejected.yaml"
	defaultWalltimeFile   = "job-default-walltime.yaml"
	deadlineExceptionFile = "job-deadline-exception.yaml"
	propagatedSTSFile     = "notebook-statefulset-propagated.yaml"
	kueueConfigFile       = "kueue-config.yaml"
)

func newKueueConfigScheme() (*runtime.Scheme, error) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		configapi.AddToScheme,
		corev1.AddToScheme,
		batchv1.AddToScheme,
		appsv1.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			return nil, fmt.Errorf("registering Kueue config scheme: %w", err)
		}
	}
	return scheme, nil
}

// decodeKueueConfigurationStrict decodes and validates a Kueue v1beta1
// Configuration document using the real pkg/config.Load loader (which enables
// serializer.EnableStrict and runs Kueue's own config validation).
func decodeKueueConfigurationStrict(doc []byte) (*configapi.Configuration, error) {
	scheme, err := newKueueConfigScheme()
	if err != nil {
		return nil, err
	}

	tmpFile, err := os.CreateTemp("", "cern-ngt-kueue-config-*.yaml")
	if err != nil {
		return nil, fmt.Errorf("creating temp config file: %w", err)
	}
	tmpPath := tmpFile.Name()
	defer func() {
		_ = os.Remove(tmpPath)
	}()

	if _, err := tmpFile.Write(doc); err != nil {
		_ = tmpFile.Close()
		return nil, fmt.Errorf("writing temp config file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return nil, fmt.Errorf("closing temp config file: %w", err)
	}

	_, cfg, err := kueueconfig.Load(scheme, tmpPath)
	if err != nil {
		return nil, err
	}
	return &cfg, nil
}

// kubeflowNotebook is a narrow, strictly-decoded representation of the
// kubeflow.org/v1 Notebook CRD (not present in go.mod).
type kubeflowNotebook struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              kubeflowNotebookSpec `json:"spec"`
}

type kubeflowNotebookSpec struct {
	Template corev1.PodTemplateSpec `json:"template"`
}

// prometheusRule is a narrow, strictly-decoded representation of the
// monitoring.coreos.com/v1 PrometheusRule CRD (not present in go.mod).
type prometheusRule struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              prometheusRuleSpec `json:"spec"`
}

type prometheusRuleSpec struct {
	Groups []prometheusRuleGroup `json:"groups"`
}

type prometheusRuleGroup struct {
	Name  string               `json:"name"`
	Rules []prometheusRuleItem `json:"rules"`
}

type prometheusRuleItem struct {
	Alert       string            `json:"alert,omitempty"`
	Record      string            `json:"record,omitempty"`
	Expr        string            `json:"expr"`
	For         string            `json:"for,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

// alertmanagerConfig is a narrow, strictly-decoded representation of an
// Alertmanager configuration file.
type alertmanagerConfig struct {
	Global    *alertmanagerGlobal    `json:"global,omitempty"`
	Route     *alertmanagerRoute     `json:"route,omitempty"`
	Receivers []alertmanagerReceiver `json:"receivers,omitempty"`
}

type alertmanagerGlobal struct {
	ResolveTimeout string `json:"resolve_timeout,omitempty"`
}

type alertmanagerRoute struct {
	Receiver       string              `json:"receiver,omitempty"`
	GroupBy        []string            `json:"group_by,omitempty"`
	GroupWait      string              `json:"group_wait,omitempty"`
	GroupInterval  string              `json:"group_interval,omitempty"`
	RepeatInterval string              `json:"repeat_interval,omitempty"`
	Matchers       []string            `json:"matchers,omitempty"`
	Routes         []alertmanagerRoute `json:"routes,omitempty"`
}

type alertmanagerReceiver struct {
	Name           string                      `json:"name"`
	WebhookConfigs []alertmanagerWebhookConfig `json:"webhook_configs,omitempty"`
	SlackConfigs   []alertmanagerSlackConfig   `json:"slack_configs,omitempty"`
	EmailConfigs   []alertmanagerEmailConfig   `json:"email_configs,omitempty"`
}

type alertmanagerWebhookConfig struct {
	URL          string `json:"url"`
	SendResolved *bool  `json:"send_resolved,omitempty"`
}

type alertmanagerSlackConfig struct {
	APIURLFile string `json:"api_url_file,omitempty"`
	Channel    string `json:"channel,omitempty"`
	Title      string `json:"title,omitempty"`
	Text       string `json:"text,omitempty"`
}

type alertmanagerEmailConfig struct {
	To        string `json:"to,omitempty"`
	From      string `json:"from,omitempty"`
	Smarthost string `json:"smarthost,omitempty"`
}

type namespacedKey struct {
	namespace string
	name      string
}

func (k namespacedKey) String() string {
	return k.namespace + "/" + k.name
}

type sourcedObj[T any] struct {
	file string
	obj  T
}

type recipeBundle struct {
	configs      []sourcedObj[*configapi.Configuration]
	namespaces   map[string]sourcedObj[*corev1.Namespace]
	flavors      map[string]sourcedObj[*kueue.ResourceFlavor]
	cohorts      map[string]sourcedObj[*kueuealpha.Cohort]
	clusterQ     map[string]sourcedObj[*kueue.ClusterQueue]
	localQ       map[namespacedKey]sourcedObj[*kueue.LocalQueue]
	priorities   map[string]sourcedObj[*kueue.WorkloadPriorityClass]
	auditWPs     map[string]sourcedObj[*kueuealpha.WalltimePolicy]
	enforceWPs   map[string]sourcedObj[*kueuealpha.WalltimePolicy]
	otherWPs     []sourcedObj[*kueuealpha.WalltimePolicy]
	vapPolicies  map[string]sourcedObj[*admissionregistrationv1.ValidatingAdmissionPolicy]
	vapBindings  map[string]sourcedObj[*admissionregistrationv1.ValidatingAdmissionPolicyBinding]
	promRules    []sourcedObj[*prometheusRule]
	alertmanager []sourcedObj[*alertmanagerConfig]
	jobs         []sourcedObj[*batchv1.Job]
	pods         []sourcedObj[*corev1.Pod]
	statefulSets []sourcedObj[*appsv1.StatefulSet]
	notebooks    []sourcedObj[*kubeflowNotebook]
}

func newRecipeBundle() *recipeBundle {
	return &recipeBundle{
		namespaces:  make(map[string]sourcedObj[*corev1.Namespace]),
		flavors:     make(map[string]sourcedObj[*kueue.ResourceFlavor]),
		cohorts:     make(map[string]sourcedObj[*kueuealpha.Cohort]),
		clusterQ:    make(map[string]sourcedObj[*kueue.ClusterQueue]),
		localQ:      make(map[namespacedKey]sourcedObj[*kueue.LocalQueue]),
		priorities:  make(map[string]sourcedObj[*kueue.WorkloadPriorityClass]),
		auditWPs:    make(map[string]sourcedObj[*kueuealpha.WalltimePolicy]),
		enforceWPs:  make(map[string]sourcedObj[*kueuealpha.WalltimePolicy]),
		vapPolicies: make(map[string]sourcedObj[*admissionregistrationv1.ValidatingAdmissionPolicy]),
		vapBindings: make(map[string]sourcedObj[*admissionregistrationv1.ValidatingAdmissionPolicyBinding]),
	}
}

func findRepoRoot() (string, error) {
	_, thisFile, _, ok := goruntime.Caller(0)
	if !ok {
		return "", errors.New("unable to determine caller path via runtime.Caller")
	}
	dir := filepath.Dir(thisFile)
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("could not locate go.mod above %s", thisFile)
		}
		dir = parent
	}
}

func loadRecipeDir(dir string) (map[string][]byte, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("reading recipe directory %s: %w", dir, err)
	}
	files := make(map[string][]byte)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".yaml") && !strings.HasSuffix(name, ".yml") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, fmt.Errorf("reading %s: %w", name, err)
		}
		files[name] = raw
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no YAML manifests found in %s", dir)
	}
	return files, nil
}

func splitYAMLDocuments(raw []byte) ([][]byte, error) {
	reader := utilyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(raw)))
	var docs [][]byte
	for {
		doc, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("splitting YAML documents: %w", err)
		}
		if isBlankOrCommentsOnly(doc) {
			continue
		}
		docs = append(docs, doc)
	}
	return docs, nil
}

func isBlankOrCommentsOnly(doc []byte) bool {
	scanner := bufio.NewScanner(bytes.NewReader(doc))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line != "" && !strings.HasPrefix(line, "#") && line != "---" && line != "..." {
			return false
		}
	}
	return true
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func validateRecipeFiles(files map[string][]byte) (*recipeBundle, error) {
	var allErrs []error

	allErrs = append(allErrs, validateSanitization(files)...)

	bundle, parseErr := parseRecipeFiles(files)
	if parseErr != nil {
		allErrs = append(allErrs, parseErr)
		return nil, errors.Join(allErrs...)
	}

	if valErr := validateRecipeBundle(bundle); valErr != nil {
		allErrs = append(allErrs, valErr)
	}

	if len(allErrs) > 0 {
		return bundle, errors.Join(allErrs...)
	}
	return bundle, nil
}

func parseRecipeFiles(files map[string][]byte) (*recipeBundle, error) {
	bundle := newRecipeBundle()
	var errs []error

	for _, name := range sortedKeys(files) {
		raw := files[name]
		docs, err := splitYAMLDocuments(raw)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
			continue
		}
		if len(docs) == 0 {
			errs = append(errs, fmt.Errorf("%s: file contains no YAML documents", name))
			continue
		}
		for i, doc := range docs {
			if err := decodeDocument(bundle, name, i, doc); err != nil {
				errs = append(errs, err)
			}
		}
	}

	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return bundle, nil
}

func decodeDocument(bundle *recipeBundle, file string, docIdx int, doc []byte) error {
	var tm metav1.TypeMeta
	if err := yaml.Unmarshal(doc, &tm); err != nil {
		return fmt.Errorf("%s[doc %d]: invalid YAML syntax: %w", file, docIdx, err)
	}

	if tm.APIVersion == "" && tm.Kind == "" {
		if file == alertmanagerFile {
			var cfg alertmanagerConfig
			if err := yaml.UnmarshalStrict(doc, &cfg); err != nil {
				return fmt.Errorf("%s[doc %d]: strict decode of Alertmanager config failed: %w", file, docIdx, err)
			}
			bundle.alertmanager = append(bundle.alertmanager, sourcedObj[*alertmanagerConfig]{file: file, obj: &cfg})
			return nil
		}
		return fmt.Errorf("%s[doc %d]: missing apiVersion/kind", file, docIdx)
	}

	switch {
	case tm.APIVersion == configapi.GroupVersion.String() && tm.Kind == "Configuration":
		cfg, err := decodeKueueConfigurationStrict(doc)
		if err != nil {
			return fmt.Errorf("%s[doc %d]: strict decode of Kueue Configuration failed: %w", file, docIdx, err)
		}
		bundle.configs = append(bundle.configs, sourcedObj[*configapi.Configuration]{file: file, obj: cfg})

	case tm.APIVersion == "v1" && tm.Kind == "Namespace":
		var ns corev1.Namespace
		if err := yaml.UnmarshalStrict(doc, &ns); err != nil {
			return fmt.Errorf("%s[doc %d]: strict decode of Namespace failed: %w", file, docIdx, err)
		}
		if ns.Name == "" {
			return fmt.Errorf("%s[doc %d]: Namespace metadata.name must be non-empty", file, docIdx)
		}
		if _, exists := bundle.namespaces[ns.Name]; exists {
			return fmt.Errorf("%s[doc %d]: duplicate Namespace %q", file, docIdx, ns.Name)
		}
		bundle.namespaces[ns.Name] = sourcedObj[*corev1.Namespace]{file: file, obj: &ns}

	case tm.APIVersion == "v1" && tm.Kind == "Pod":
		var pod corev1.Pod
		if err := yaml.UnmarshalStrict(doc, &pod); err != nil {
			return fmt.Errorf("%s[doc %d]: strict decode of Pod failed: %w", file, docIdx, err)
		}
		bundle.pods = append(bundle.pods, sourcedObj[*corev1.Pod]{file: file, obj: &pod})

	case tm.APIVersion == "batch/v1" && tm.Kind == "Job":
		var job batchv1.Job
		if err := yaml.UnmarshalStrict(doc, &job); err != nil {
			return fmt.Errorf("%s[doc %d]: strict decode of Job failed: %w", file, docIdx, err)
		}
		bundle.jobs = append(bundle.jobs, sourcedObj[*batchv1.Job]{file: file, obj: &job})

	case tm.APIVersion == "apps/v1" && tm.Kind == "StatefulSet":
		var sts appsv1.StatefulSet
		if err := yaml.UnmarshalStrict(doc, &sts); err != nil {
			return fmt.Errorf("%s[doc %d]: strict decode of StatefulSet failed: %w", file, docIdx, err)
		}
		bundle.statefulSets = append(bundle.statefulSets, sourcedObj[*appsv1.StatefulSet]{file: file, obj: &sts})

	case tm.APIVersion == admissionregistrationv1.SchemeGroupVersion.String() && tm.Kind == "ValidatingAdmissionPolicy":
		var vap admissionregistrationv1.ValidatingAdmissionPolicy
		if err := yaml.UnmarshalStrict(doc, &vap); err != nil {
			return fmt.Errorf("%s[doc %d]: strict decode of ValidatingAdmissionPolicy failed: %w", file, docIdx, err)
		}
		if vap.Name == "" {
			return fmt.Errorf("%s[doc %d]: ValidatingAdmissionPolicy metadata.name must be non-empty", file, docIdx)
		}
		if _, exists := bundle.vapPolicies[vap.Name]; exists {
			return fmt.Errorf("%s[doc %d]: duplicate ValidatingAdmissionPolicy %q", file, docIdx, vap.Name)
		}
		bundle.vapPolicies[vap.Name] = sourcedObj[*admissionregistrationv1.ValidatingAdmissionPolicy]{file: file, obj: &vap}

	case tm.APIVersion == admissionregistrationv1.SchemeGroupVersion.String() && tm.Kind == "ValidatingAdmissionPolicyBinding":
		var binding admissionregistrationv1.ValidatingAdmissionPolicyBinding
		if err := yaml.UnmarshalStrict(doc, &binding); err != nil {
			return fmt.Errorf("%s[doc %d]: strict decode of ValidatingAdmissionPolicyBinding failed: %w", file, docIdx, err)
		}
		if binding.Name == "" {
			return fmt.Errorf("%s[doc %d]: ValidatingAdmissionPolicyBinding metadata.name must be non-empty", file, docIdx)
		}
		if _, exists := bundle.vapBindings[binding.Name]; exists {
			return fmt.Errorf("%s[doc %d]: duplicate ValidatingAdmissionPolicyBinding %q", file, docIdx, binding.Name)
		}
		bundle.vapBindings[binding.Name] = sourcedObj[*admissionregistrationv1.ValidatingAdmissionPolicyBinding]{file: file, obj: &binding}

	case tm.APIVersion == kueue.GroupVersion.String() && tm.Kind == "ResourceFlavor":
		var rf kueue.ResourceFlavor
		if err := yaml.UnmarshalStrict(doc, &rf); err != nil {
			return fmt.Errorf("%s[doc %d]: strict decode of ResourceFlavor failed: %w", file, docIdx, err)
		}
		if rf.Name == "" {
			return fmt.Errorf("%s[doc %d]: ResourceFlavor metadata.name must be non-empty", file, docIdx)
		}
		if _, exists := bundle.flavors[rf.Name]; exists {
			return fmt.Errorf("%s[doc %d]: duplicate ResourceFlavor %q", file, docIdx, rf.Name)
		}
		bundle.flavors[rf.Name] = sourcedObj[*kueue.ResourceFlavor]{file: file, obj: &rf}

	case tm.APIVersion == kueue.GroupVersion.String() && tm.Kind == "ClusterQueue":
		var cq kueue.ClusterQueue
		if err := yaml.UnmarshalStrict(doc, &cq); err != nil {
			return fmt.Errorf("%s[doc %d]: strict decode of ClusterQueue failed: %w", file, docIdx, err)
		}
		if cq.Name == "" {
			return fmt.Errorf("%s[doc %d]: ClusterQueue metadata.name must be non-empty", file, docIdx)
		}
		if _, exists := bundle.clusterQ[cq.Name]; exists {
			return fmt.Errorf("%s[doc %d]: duplicate ClusterQueue %q", file, docIdx, cq.Name)
		}
		bundle.clusterQ[cq.Name] = sourcedObj[*kueue.ClusterQueue]{file: file, obj: &cq}

	case tm.APIVersion == kueue.GroupVersion.String() && tm.Kind == "LocalQueue":
		var lq kueue.LocalQueue
		if err := yaml.UnmarshalStrict(doc, &lq); err != nil {
			return fmt.Errorf("%s[doc %d]: strict decode of LocalQueue failed: %w", file, docIdx, err)
		}
		if lq.Name == "" || lq.Namespace == "" {
			return fmt.Errorf("%s[doc %d]: LocalQueue must set metadata.name and metadata.namespace", file, docIdx)
		}
		key := namespacedKey{namespace: lq.Namespace, name: lq.Name}
		if _, exists := bundle.localQ[key]; exists {
			return fmt.Errorf("%s[doc %d]: duplicate LocalQueue %q", file, docIdx, key)
		}
		bundle.localQ[key] = sourcedObj[*kueue.LocalQueue]{file: file, obj: &lq}

	case tm.APIVersion == kueue.GroupVersion.String() && tm.Kind == "WorkloadPriorityClass":
		var wpc kueue.WorkloadPriorityClass
		if err := yaml.UnmarshalStrict(doc, &wpc); err != nil {
			return fmt.Errorf("%s[doc %d]: strict decode of WorkloadPriorityClass failed: %w", file, docIdx, err)
		}
		if wpc.Name == "" {
			return fmt.Errorf("%s[doc %d]: WorkloadPriorityClass metadata.name must be non-empty", file, docIdx)
		}
		if _, exists := bundle.priorities[wpc.Name]; exists {
			return fmt.Errorf("%s[doc %d]: duplicate WorkloadPriorityClass %q", file, docIdx, wpc.Name)
		}
		bundle.priorities[wpc.Name] = sourcedObj[*kueue.WorkloadPriorityClass]{file: file, obj: &wpc}

	case tm.APIVersion == kueuealpha.GroupVersion.String() && tm.Kind == "Cohort":
		var cohort kueuealpha.Cohort
		if err := yaml.UnmarshalStrict(doc, &cohort); err != nil {
			return fmt.Errorf("%s[doc %d]: strict decode of Cohort failed: %w", file, docIdx, err)
		}
		if cohort.Name == "" {
			return fmt.Errorf("%s[doc %d]: Cohort metadata.name must be non-empty", file, docIdx)
		}
		if _, exists := bundle.cohorts[cohort.Name]; exists {
			return fmt.Errorf("%s[doc %d]: duplicate Cohort %q", file, docIdx, cohort.Name)
		}
		bundle.cohorts[cohort.Name] = sourcedObj[*kueuealpha.Cohort]{file: file, obj: &cohort}

	case tm.APIVersion == kueuealpha.GroupVersion.String() && tm.Kind == "WalltimePolicy":
		var wp kueuealpha.WalltimePolicy
		if err := yaml.UnmarshalStrict(doc, &wp); err != nil {
			return fmt.Errorf("%s[doc %d]: strict decode of WalltimePolicy failed: %w", file, docIdx, err)
		}
		if wp.Name == "" {
			return fmt.Errorf("%s[doc %d]: WalltimePolicy metadata.name must be non-empty", file, docIdx)
		}
		item := sourcedObj[*kueuealpha.WalltimePolicy]{file: file, obj: &wp}
		switch file {
		case auditPoliciesFile:
			if _, exists := bundle.auditWPs[wp.Name]; exists {
				return fmt.Errorf("%s[doc %d]: duplicate audit WalltimePolicy %q", file, docIdx, wp.Name)
			}
			bundle.auditWPs[wp.Name] = item
		case enforcePoliciesFile:
			if _, exists := bundle.enforceWPs[wp.Name]; exists {
				return fmt.Errorf("%s[doc %d]: duplicate enforce WalltimePolicy %q", file, docIdx, wp.Name)
			}
			bundle.enforceWPs[wp.Name] = item
		default:
			bundle.otherWPs = append(bundle.otherWPs, item)
		}

	case tm.APIVersion == "kubeflow.org/v1" && tm.Kind == "Notebook":
		var nb kubeflowNotebook
		if err := yaml.UnmarshalStrict(doc, &nb); err != nil {
			return fmt.Errorf("%s[doc %d]: strict decode of Kubeflow Notebook failed: %w", file, docIdx, err)
		}
		bundle.notebooks = append(bundle.notebooks, sourcedObj[*kubeflowNotebook]{file: file, obj: &nb})

	case tm.APIVersion == "monitoring.coreos.com/v1" && tm.Kind == "PrometheusRule":
		var pr prometheusRule
		if err := yaml.UnmarshalStrict(doc, &pr); err != nil {
			return fmt.Errorf("%s[doc %d]: strict decode of PrometheusRule failed: %w", file, docIdx, err)
		}
		bundle.promRules = append(bundle.promRules, sourcedObj[*prometheusRule]{file: file, obj: &pr})

	default:
		return fmt.Errorf("%s[doc %d]: unsupported resource apiVersion=%q kind=%q", file, docIdx, tm.APIVersion, tm.Kind)
	}

	return nil
}
