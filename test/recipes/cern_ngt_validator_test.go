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
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"

	configapi "sigs.k8s.io/kueue/apis/config/v1beta1"
	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	controllerconsts "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobs/statefulset"
	walltimeutil "sigs.k8s.io/kueue/pkg/util/walltime"
	"sigs.k8s.io/kueue/pkg/webhooks"
)

const (
	cernNGTManagedLabelKey   = "ngt-managed"
	cernNGTManagedLabelValue = "true"

	cernNGTCohortName          = "ngt-cohort"
	cernNGTGeneralQueueName    = "t4-gpu"
	cernNGTB300QueueName       = "b300-gpu"
	cernNGTExceptionQoSName    = "qos-deadline-exception"
	cernNGTDefaultLocalQueue   = "default"
	cernNGTExceptionAllowLabel = "ngt.cern.ch/deadline-exception-allowed"

	expectedDefaultSeconds     int32 = 86400   // 24h
	expectedGeneralCapSeconds  int32 = 604800  // 7d
	expectedB300CapSeconds     int32 = 259200  // 3d
	expectedExceptionSeconds   int32 = 1209600 // 14d
	expectedGracePeriodSeconds int32 = 300     // 5m
	expectedWarningLeadSeconds int32 = 3600    // 1h

	auditPoliciesFile   = "walltime-policies-audit.yaml"
	enforcePoliciesFile = "walltime-policies-enforce.yaml"
	alertmanagerFile    = "alertmanager-config.yaml"
	overCapJobFile      = "job-over-cap-rejected.yaml"
	defaultWalltimeFile = "job-default-walltime.yaml"
	propagatedSTSFile   = "notebook-statefulset-propagated.yaml"
)

// recipeKueueConfiguration embeds the in-tree Kueue Configuration type and adds
// KEP 1A / v0.11+ top-level configuration fields used by the CERN NGT recipe
// while preserving strict unknown-field rejection.
type recipeKueueConfiguration struct {
	configapi.Configuration      `json:",inline"`
	FeatureGates                 map[string]bool       `json:"featureGates,omitempty"`
	ManagedJobsNamespaceSelector *metav1.LabelSelector `json:"managedJobsNamespaceSelector,omitempty"`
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
	configs      []sourcedObj[*recipeKueueConfiguration]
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
	_, thisFile, _, ok := runtime.Caller(0)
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
	case (tm.APIVersion == configapi.GroupVersion.String() || tm.APIVersion == "config.kueue.x-k8s.io/v1beta2") && tm.Kind == "Configuration":
		var cfg recipeKueueConfiguration
		if err := yaml.UnmarshalStrict(doc, &cfg); err != nil {
			return fmt.Errorf("%s[doc %d]: strict decode of Kueue Configuration failed: %w", file, docIdx, err)
		}
		bundle.configs = append(bundle.configs, sourcedObj[*recipeKueueConfiguration]{file: file, obj: &cfg})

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

func validateRecipeBundle(b *recipeBundle) error {
	var errs []error
	errs = append(errs, validateConfiguration(b)...)
	errs = append(errs, validateTopology(b)...)
	errs = append(errs, validateWalltimePolicies(b)...)
	errs = append(errs, validateExceptionQoSGuard(b)...)
	errs = append(errs, validateObservability(b)...)
	errs = append(errs, validateWorkloads(b)...)
	return errors.Join(errs...)
}

func validateConfiguration(b *recipeBundle) []error {
	var errs []error
	if len(b.configs) != 1 {
		return []error{fmt.Errorf("expected exactly 1 Kueue Configuration manifest, got %d", len(b.configs))}
	}
	cfg := b.configs[0].obj
	file := b.configs[0].file

	if !cfg.FeatureGates["WalltimePolicy"] {
		errs = append(errs, fmt.Errorf("%s: featureGates.WalltimePolicy must be true", file))
	}
	if !cfg.FeatureGates["LocalQueueDefaulting"] {
		errs = append(errs, fmt.Errorf("%s: featureGates.LocalQueueDefaulting must be true", file))
	}

	errs = append(errs, validateManagedNamespaceSelector(file, "managedJobsNamespaceSelector", cfg.ManagedJobsNamespaceSelector, b)...)

	if cfg.Integrations == nil {
		errs = append(errs, fmt.Errorf("%s: integrations must be configured", file))
		return errs
	}

	frameworks := cfg.Integrations.Frameworks
	if !slices.Contains(frameworks, "batch/job") {
		errs = append(errs, fmt.Errorf("%s: integrations.frameworks %v must include %q", file, frameworks, "batch/job"))
	}
	if !slices.Contains(frameworks, "pod") {
		errs = append(errs, fmt.Errorf("%s: integrations.frameworks %v must include %q", file, frameworks, "pod"))
	}
	if !slices.Contains(frameworks, statefulset.FrameworkName) && !slices.Contains(frameworks, "apps/statefulset") {
		errs = append(errs, fmt.Errorf("%s: integrations.frameworks %v must include %q or %q", file, frameworks, statefulset.FrameworkName, "apps/statefulset"))
	}

	if cfg.Integrations.PodOptions != nil && cfg.Integrations.PodOptions.NamespaceSelector != nil {
		errs = append(errs, validateManagedNamespaceSelector(file, "integrations.podOptions.namespaceSelector", cfg.Integrations.PodOptions.NamespaceSelector, b)...)
	}

	return errs
}

func validateManagedNamespaceSelector(file, fieldName string, sel *metav1.LabelSelector, b *recipeBundle) []error {
	if sel == nil {
		return []error{fmt.Errorf("%s: %s must be set to scope Kueue to %s=%s namespaces", file, fieldName, cernNGTManagedLabelKey, cernNGTManagedLabelValue)}
	}
	parsed, err := metav1.LabelSelectorAsSelector(sel)
	if err != nil {
		return []error{fmt.Errorf("%s: invalid %s: %w", file, fieldName, err)}
	}

	var errs []error
	if sel.MatchLabels[cernNGTManagedLabelKey] != cernNGTManagedLabelValue {
		errs = append(errs, fmt.Errorf("%s: %s.matchLabels[%q] = %q, want %q", file, fieldName, cernNGTManagedLabelKey, sel.MatchLabels[cernNGTManagedLabelKey], cernNGTManagedLabelValue))
	}

	// Verify system / unlabeled namespaces are never matched by the selector.
	systemNamespaces := []struct {
		name   string
		labels labels.Set
	}{
		{name: "kube-system", labels: labels.Set{"kubernetes.io/metadata.name": "kube-system"}},
		{name: "kueue-system", labels: labels.Set{"kubernetes.io/metadata.name": "kueue-system"}},
		{name: "unlabeled-user-ns", labels: labels.Set{}},
	}
	for _, sysNS := range systemNamespaces {
		if parsed.Matches(sysNS.labels) {
			errs = append(errs, fmt.Errorf("%s: %s must NOT match %s", file, fieldName, sysNS.name))
		}
	}

	for _, nsName := range sortedKeys(b.namespaces) {
		ns := b.namespaces[nsName].obj
		if !parsed.Matches(labels.Set(ns.Labels)) {
			errs = append(errs, fmt.Errorf("%s: %s does not match recipe user Namespace %q (labels=%v)", file, fieldName, ns.Name, ns.Labels))
		}
	}

	return errs
}

func validateTopology(b *recipeBundle) []error {
	var errs []error

	if len(b.namespaces) == 0 {
		errs = append(errs, errors.New("recipe must declare at least one managed user Namespace"))
	}
	for _, nsName := range sortedKeys(b.namespaces) {
		ns := b.namespaces[nsName].obj
		if ns.Labels[cernNGTManagedLabelKey] != cernNGTManagedLabelValue {
			errs = append(errs, fmt.Errorf("%s: Namespace %q must carry label %s=%q, got %q",
				b.namespaces[nsName].file, ns.Name, cernNGTManagedLabelKey, cernNGTManagedLabelValue, ns.Labels[cernNGTManagedLabelKey]))
		}
	}

	for _, reqFlavor := range []string{cernNGTB300QueueName, cernNGTGeneralQueueName} {
		if _, ok := b.flavors[reqFlavor]; !ok {
			errs = append(errs, fmt.Errorf("missing required ResourceFlavor %q", reqFlavor))
		}
	}

	if _, ok := b.cohorts[cernNGTCohortName]; !ok {
		errs = append(errs, fmt.Errorf("missing required shared Cohort %q", cernNGTCohortName))
	}

	for _, reqCQ := range []string{cernNGTGeneralQueueName, cernNGTB300QueueName} {
		if _, ok := b.clusterQ[reqCQ]; !ok {
			errs = append(errs, fmt.Errorf("missing required ClusterQueue %q", reqCQ))
		}
	}

	for _, cqName := range sortedKeys(b.clusterQ) {
		item := b.clusterQ[cqName]
		cq := item.obj
		cohortRef := string(cq.Spec.Cohort)
		if cohortRef == "" {
			errs = append(errs, fmt.Errorf("%s: ClusterQueue %q must reference shared Cohort %q", item.file, cq.Name, cernNGTCohortName))
		} else if _, ok := b.cohorts[cohortRef]; !ok {
			errs = append(errs, fmt.Errorf("%s: ClusterQueue %q references undeclared Cohort %q", item.file, cq.Name, cohortRef))
		}

		if cq.Spec.NamespaceSelector != nil {
			errs = append(errs, validateManagedNamespaceSelector(item.file, fmt.Sprintf("ClusterQueue/%s.spec.namespaceSelector", cq.Name), cq.Spec.NamespaceSelector, b)...)
		}

		if len(cq.Spec.ResourceGroups) == 0 {
			errs = append(errs, fmt.Errorf("%s: ClusterQueue %q must declare at least one resourceGroup", item.file, cq.Name))
		}
		referencedFlavors := make(map[string]bool)
		for _, rg := range cq.Spec.ResourceGroups {
			for _, fq := range rg.Flavors {
				flavorName := string(fq.Name)
				referencedFlavors[flavorName] = true
				if _, ok := b.flavors[flavorName]; !ok {
					errs = append(errs, fmt.Errorf("%s: ClusterQueue %q references undeclared ResourceFlavor %q", item.file, cq.Name, flavorName))
				}
			}
		}
		if (cq.Name == cernNGTGeneralQueueName || cq.Name == cernNGTB300QueueName) && !referencedFlavors[cq.Name] {
			errs = append(errs, fmt.Errorf("%s: ClusterQueue %q must reference ResourceFlavor %q", item.file, cq.Name, cq.Name))
		}
	}

	if len(b.localQ) == 0 {
		errs = append(errs, errors.New("recipe must declare at least one LocalQueue"))
	}
	lqKeys := make([]namespacedKey, 0, len(b.localQ))
	for k := range b.localQ {
		lqKeys = append(lqKeys, k)
	}
	slices.SortFunc(lqKeys, func(a, b namespacedKey) int {
		if a.namespace != b.namespace {
			return strings.Compare(a.namespace, b.namespace)
		}
		return strings.Compare(a.name, b.name)
	})
	foundDefaultLQ := false
	for _, key := range lqKeys {
		item := b.localQ[key]
		lq := item.obj
		if _, ok := b.namespaces[lq.Namespace]; !ok {
			errs = append(errs, fmt.Errorf("%s: LocalQueue %q references undeclared Namespace %q", item.file, key, lq.Namespace))
		}
		cqRef := string(lq.Spec.ClusterQueue)
		if _, ok := b.clusterQ[cqRef]; !ok {
			errs = append(errs, fmt.Errorf("%s: LocalQueue %q references undeclared ClusterQueue %q", item.file, key, cqRef))
		}
		if lq.Name == cernNGTDefaultLocalQueue {
			foundDefaultLQ = true
		}
	}
	if !foundDefaultLQ {
		errs = append(errs, fmt.Errorf("missing %q LocalQueue required for LocalQueueDefaulting", cernNGTDefaultLocalQueue))
	}

	wpc, ok := b.priorities[cernNGTExceptionQoSName]
	if !ok {
		errs = append(errs, fmt.Errorf("missing required WorkloadPriorityClass %q", cernNGTExceptionQoSName))
	} else if wpc.obj.Value <= 0 {
		errs = append(errs, fmt.Errorf("%s: WorkloadPriorityClass %q value = %d, want > 0", wpc.file, wpc.obj.Name, wpc.obj.Value))
	}

	return errs
}

func validateWalltimePolicies(b *recipeBundle) []error {
	var errs []error

	if len(b.auditWPs) == 0 {
		errs = append(errs, fmt.Errorf("missing Audit WalltimePolicies in %s", auditPoliciesFile))
	}
	if len(b.enforceWPs) == 0 {
		errs = append(errs, fmt.Errorf("missing Enforce WalltimePolicies in %s", enforcePoliciesFile))
	}

	// Validate each individual policy against Kueue's real WalltimePolicy
	// validator, targetRef resolution, and KEP 1A scope (no KEP 1B inFlightLimit).
	validateSet := func(setName string, policies map[string]sourcedObj[*kueuealpha.WalltimePolicy], expectedMode kueuealpha.EnforcementMode) {
		for _, name := range sortedKeys(policies) {
			item := policies[name]
			wp := item.obj
			if fieldErrs := webhooks.ValidateWalltimePolicy(wp); len(fieldErrs) > 0 {
				errs = append(errs, fmt.Errorf("%s: WalltimePolicy %q failed webhook validation: %v", item.file, wp.Name, fieldErrs.ToAggregate()))
			}
			if wp.Spec.EnforcementMode == nil || *wp.Spec.EnforcementMode != expectedMode {
				errs = append(errs, fmt.Errorf("%s: %s WalltimePolicy %q enforcementMode = %v, want %q",
					item.file, setName, wp.Name, wp.Spec.EnforcementMode, expectedMode))
			}
			if len(wp.Spec.InFlightLimit) > 0 {
				errs = append(errs, fmt.Errorf("%s: WalltimePolicy %q must not configure out-of-scope KEP 1B inFlightLimit", item.file, wp.Name))
			}
			if err := resolveWalltimeTargetRef(b, item.file, wp); err != nil {
				errs = append(errs, err)
			}
		}
		errs = append(errs, validateNumericPolicyContracts(setName, policies)...)
	}

	validateSet("Audit", b.auditWPs, kueuealpha.EnforcementModeAudit)
	validateSet("Enforce", b.enforceWPs, kueuealpha.EnforcementModeEnforce)

	for _, item := range b.otherWPs {
		if fieldErrs := webhooks.ValidateWalltimePolicy(item.obj); len(fieldErrs) > 0 {
			errs = append(errs, fmt.Errorf("%s: WalltimePolicy %q failed webhook validation: %v", item.file, item.obj.Name, fieldErrs.ToAggregate()))
		}
		if err := resolveWalltimeTargetRef(b, item.file, item.obj); err != nil {
			errs = append(errs, err)
		}
	}

	// Verify 1:1 parity between Audit and Enforce policy sets: identical names,
	// targetRefs, and numeric bounds, differing only in enforcementMode.
	auditNames := sortedKeys(b.auditWPs)
	enforceNames := sortedKeys(b.enforceWPs)
	if !slices.Equal(auditNames, enforceNames) {
		errs = append(errs, fmt.Errorf("Audit/Enforce WalltimePolicy name mismatch: audit=%v enforce=%v", auditNames, enforceNames))
		return errs
	}

	for _, name := range auditNames {
		auditWP := b.auditWPs[name].obj
		enforceWP := b.enforceWPs[name].obj

		auditSpec := auditWP.Spec.DeepCopy()
		enforceSpec := enforceWP.Spec.DeepCopy()
		auditSpec.EnforcementMode = nil
		enforceSpec.EnforcementMode = nil

		if !equality.Semantic.DeepEqual(auditSpec, enforceSpec) {
			errs = append(errs, fmt.Errorf("Audit/Enforce parity mismatch for WalltimePolicy %q: specs differ beyond enforcementMode", name))
		}
	}

	return errs
}

func resolveWalltimeTargetRef(b *recipeBundle, file string, wp *kueuealpha.WalltimePolicy) error {
	if wp.Spec.TargetRef == nil {
		return fmt.Errorf("%s: WalltimePolicy %q must set spec.targetRef", file, wp.Name)
	}
	ref := wp.Spec.TargetRef
	switch ref.Kind {
	case kueuealpha.PolicyTargetKindCohort:
		if _, ok := b.cohorts[ref.Name]; !ok {
			return fmt.Errorf("%s: WalltimePolicy %q targetRef Cohort/%q does not resolve to a declared Cohort", file, wp.Name, ref.Name)
		}
	case kueuealpha.PolicyTargetKindClusterQueue:
		if _, ok := b.clusterQ[ref.Name]; !ok {
			return fmt.Errorf("%s: WalltimePolicy %q targetRef ClusterQueue/%q does not resolve to a declared ClusterQueue", file, wp.Name, ref.Name)
		}
	case kueuealpha.PolicyTargetKindLocalQueue:
		if ref.Namespace == nil || *ref.Namespace == "" {
			return fmt.Errorf("%s: WalltimePolicy %q targetRef LocalQueue/%q must set namespace", file, wp.Name, ref.Name)
		}
		key := namespacedKey{namespace: *ref.Namespace, name: ref.Name}
		if _, ok := b.localQ[key]; !ok {
			return fmt.Errorf("%s: WalltimePolicy %q targetRef LocalQueue/%q does not resolve to a declared LocalQueue", file, wp.Name, key)
		}
	case kueuealpha.PolicyTargetKindWorkloadPriorityClass:
		if _, ok := b.priorities[ref.Name]; !ok {
			return fmt.Errorf("%s: WalltimePolicy %q targetRef WorkloadPriorityClass/%q does not resolve to a declared WorkloadPriorityClass", file, wp.Name, ref.Name)
		}
	default:
		return fmt.Errorf("%s: WalltimePolicy %q has unsupported targetRef.kind %q", file, wp.Name, ref.Kind)
	}
	return nil
}

func validateNumericPolicyContracts(setName string, policies map[string]sourcedObj[*kueuealpha.WalltimePolicy]) []error {
	var errs []error

	findByTarget := func(kind kueuealpha.PolicyTargetKind, name string) *kueuealpha.WalltimePolicy {
		for _, pName := range sortedKeys(policies) {
			wp := policies[pName].obj
			if wp.Spec.TargetRef != nil && wp.Spec.TargetRef.Kind == kind && wp.Spec.TargetRef.Name == name {
				return wp
			}
		}
		return nil
	}

	// 1. Global Cohort defaults: default 24h (86400s), general max 7d (604800s),
	// grace period 5m (300s), warning lead time 1h (3600s).
	cohortWP := findByTarget(kueuealpha.PolicyTargetKindCohort, cernNGTCohortName)
	if cohortWP == nil || cohortWP.Spec.Duration == nil {
		errs = append(errs, fmt.Errorf("%s policies: missing WalltimePolicy targeting Cohort/%s with duration limits", setName, cernNGTCohortName))
	} else {
		d := cohortWP.Spec.Duration
		if d.DefaultSeconds == nil || *d.DefaultSeconds != expectedDefaultSeconds {
			errs = append(errs, fmt.Errorf("%s policy %q: duration.defaultSeconds = %v, want %d (24h)", setName, cohortWP.Name, int32PtrStr(d.DefaultSeconds), expectedDefaultSeconds))
		}
		if d.MaxSeconds == nil || *d.MaxSeconds != expectedGeneralCapSeconds {
			errs = append(errs, fmt.Errorf("%s policy %q: duration.maxSeconds = %v, want %d (7d)", setName, cohortWP.Name, int32PtrStr(d.MaxSeconds), expectedGeneralCapSeconds))
		}
		if d.GracePeriodSeconds == nil || *d.GracePeriodSeconds != expectedGracePeriodSeconds {
			errs = append(errs, fmt.Errorf("%s policy %q: duration.gracePeriodSeconds = %v, want %d (5m)", setName, cohortWP.Name, int32PtrStr(d.GracePeriodSeconds), expectedGracePeriodSeconds))
		}
		if d.WarningLeadTimeSeconds == nil || *d.WarningLeadTimeSeconds != expectedWarningLeadSeconds {
			errs = append(errs, fmt.Errorf("%s policy %q: duration.warningLeadTimeSeconds = %v, want %d (1h)", setName, cohortWP.Name, int32PtrStr(d.WarningLeadTimeSeconds), expectedWarningLeadSeconds))
		}
	}

	// 2. General / t4-gpu tier cap: 7d (604800s).
	t4WP := findByTarget(kueuealpha.PolicyTargetKindClusterQueue, cernNGTGeneralQueueName)
	if t4WP == nil || t4WP.Spec.Duration == nil {
		errs = append(errs, fmt.Errorf("%s policies: missing WalltimePolicy targeting ClusterQueue/%s with duration limits", setName, cernNGTGeneralQueueName))
	} else if t4WP.Spec.Duration.MaxSeconds == nil || *t4WP.Spec.Duration.MaxSeconds != expectedGeneralCapSeconds {
		errs = append(errs, fmt.Errorf("%s policy %q: duration.maxSeconds = %v, want %d (7d)", setName, t4WP.Name, int32PtrStr(t4WP.Spec.Duration.MaxSeconds), expectedGeneralCapSeconds))
	}

	// 3. Scarce b300-gpu tier cap: 3d (259200s).
	b300WP := findByTarget(kueuealpha.PolicyTargetKindClusterQueue, cernNGTB300QueueName)
	if b300WP == nil || b300WP.Spec.Duration == nil {
		errs = append(errs, fmt.Errorf("%s policies: missing WalltimePolicy targeting ClusterQueue/%s with duration limits", setName, cernNGTB300QueueName))
	} else if b300WP.Spec.Duration.MaxSeconds == nil || *b300WP.Spec.Duration.MaxSeconds != expectedB300CapSeconds {
		errs = append(errs, fmt.Errorf("%s policy %q: duration.maxSeconds = %v, want %d (3d)", setName, b300WP.Name, int32PtrStr(b300WP.Spec.Duration.MaxSeconds), expectedB300CapSeconds))
	}

	// 4. Exception tier: 14d (1209600s) with overridePartitionMax: Allow.
	excWP := findByTarget(kueuealpha.PolicyTargetKindWorkloadPriorityClass, cernNGTExceptionQoSName)
	if excWP == nil || excWP.Spec.Duration == nil {
		errs = append(errs, fmt.Errorf("%s policies: missing WalltimePolicy targeting WorkloadPriorityClass/%s with duration limits", setName, cernNGTExceptionQoSName))
	} else {
		d := excWP.Spec.Duration
		if d.MaxSeconds == nil || *d.MaxSeconds != expectedExceptionSeconds {
			errs = append(errs, fmt.Errorf("%s policy %q: duration.maxSeconds = %v, want %d (14d)", setName, excWP.Name, int32PtrStr(d.MaxSeconds), expectedExceptionSeconds))
		}
		if d.OverridePartitionMax == nil || *d.OverridePartitionMax != kueuealpha.PartitionMaxOverrideAllow {
			errs = append(errs, fmt.Errorf("%s policy %q: duration.overridePartitionMax = %v, want %q", setName, excWP.Name, d.OverridePartitionMax, kueuealpha.PartitionMaxOverrideAllow))
		}
	}

	return errs
}

func int32PtrStr(v *int32) string {
	if v == nil {
		return "<nil>"
	}
	return strconv.FormatInt(int64(*v), 10)
}

func validateExceptionQoSGuard(b *recipeBundle) []error {
	var errs []error

	if len(b.vapPolicies) == 0 {
		errs = append(errs, errors.New("missing ValidatingAdmissionPolicy guarding qos-deadline-exception"))
	}
	if len(b.vapBindings) == 0 {
		errs = append(errs, errors.New("missing ValidatingAdmissionPolicyBinding guarding qos-deadline-exception"))
	}

	guardedQoS := false
	for _, name := range sortedKeys(b.vapPolicies) {
		item := b.vapPolicies[name]
		vap := item.obj
		if vap.Spec.FailurePolicy == nil || *vap.Spec.FailurePolicy != admissionregistrationv1.Fail {
			errs = append(errs, fmt.Errorf("%s: ValidatingAdmissionPolicy %q must set failurePolicy=Fail", item.file, vap.Name))
		}
		coveredResources := make(map[string]bool)
		if vap.Spec.MatchConstraints != nil {
			for _, rule := range vap.Spec.MatchConstraints.ResourceRules {
				for _, res := range rule.Resources {
					coveredResources[res] = true
				}
			}
		}
		for _, reqRes := range []string{"pods", "jobs", "statefulsets"} {
			if !coveredResources[reqRes] {
				errs = append(errs, fmt.Errorf("%s: ValidatingAdmissionPolicy %q must match resource %q", item.file, vap.Name, reqRes))
			}
		}
		for _, v := range vap.Spec.Validations {
			if strings.Contains(v.Expression, cernNGTExceptionQoSName) &&
				strings.Contains(v.Expression, controllerconsts.WorkloadPriorityClassLabel) &&
				strings.Contains(v.Expression, cernNGTExceptionAllowLabel) {
				guardedQoS = true
			}
		}
	}
	if len(b.vapPolicies) > 0 && !guardedQoS {
		errs = append(errs, fmt.Errorf("ValidatingAdmissionPolicy must reference exact priority class %q, label %q, and namespace approval label %q",
			cernNGTExceptionQoSName, controllerconsts.WorkloadPriorityClassLabel, cernNGTExceptionAllowLabel))
	}

	for _, name := range sortedKeys(b.vapBindings) {
		item := b.vapBindings[name]
		binding := item.obj
		if _, ok := b.vapPolicies[binding.Spec.PolicyName]; !ok {
			errs = append(errs, fmt.Errorf("%s: ValidatingAdmissionPolicyBinding %q references undeclared ValidatingAdmissionPolicy %q",
				item.file, binding.Name, binding.Spec.PolicyName))
		}
		if !slices.Contains(binding.Spec.ValidationActions, admissionregistrationv1.Deny) {
			errs = append(errs, fmt.Errorf("%s: ValidatingAdmissionPolicyBinding %q must include Deny in validationActions", item.file, binding.Name))
		}
		if binding.Spec.MatchResources == nil || binding.Spec.MatchResources.NamespaceSelector == nil {
			errs = append(errs, fmt.Errorf("%s: ValidatingAdmissionPolicyBinding %q must scope matchResources.namespaceSelector to %s=%s",
				item.file, binding.Name, cernNGTManagedLabelKey, cernNGTManagedLabelValue))
		} else {
			errs = append(errs, validateManagedNamespaceSelector(item.file, fmt.Sprintf("ValidatingAdmissionPolicyBinding/%s.spec.matchResources.namespaceSelector", binding.Name),
				binding.Spec.MatchResources.NamespaceSelector, b)...)
		}
	}

	return errs
}

func validateObservability(b *recipeBundle) []error {
	var errs []error

	if len(b.promRules) == 0 {
		errs = append(errs, errors.New("missing PrometheusRule manifest"))
		return errs
	}

	var (
		hasRemainingMetric bool
		hasDecisionsMetric bool
		promChannels       = make(map[string]bool)
	)
	for _, item := range b.promRules {
		pr := item.obj
		if len(pr.Spec.Groups) == 0 {
			errs = append(errs, fmt.Errorf("%s: PrometheusRule %q must declare at least one rule group", item.file, pr.Name))
		}
		for _, g := range pr.Spec.Groups {
			if g.Name == "" || len(g.Rules) == 0 {
				errs = append(errs, fmt.Errorf("%s: PrometheusRule group %q must have a non-empty name and at least one rule", item.file, g.Name))
			}
			for _, r := range g.Rules {
				if r.Alert == "" && r.Record == "" {
					errs = append(errs, fmt.Errorf("%s: PrometheusRule group %q contains rule without alert or record name", item.file, g.Name))
				}
				if strings.TrimSpace(r.Expr) == "" {
					errs = append(errs, fmt.Errorf("%s: PrometheusRule alert %q must have a non-empty expr", item.file, r.Alert))
				}
				if strings.Contains(r.Expr, "kueue_workload_walltime_remaining_seconds") {
					hasRemainingMetric = true
				}
				if strings.Contains(r.Expr, "kueue_walltime_policy_decisions_total") {
					hasDecisionsMetric = true
				}
				if ch := r.Labels["channel"]; ch != "" {
					promChannels[ch] = true
				}
			}
		}
	}
	if !hasRemainingMetric {
		errs = append(errs, errors.New("PrometheusRule must reference metric kueue_workload_walltime_remaining_seconds"))
	}
	if !hasDecisionsMetric {
		errs = append(errs, errors.New("PrometheusRule must reference metric kueue_walltime_policy_decisions_total"))
	}

	for _, item := range b.alertmanager {
		cfg := item.obj
		receivers := make(map[string]bool, len(cfg.Receivers))
		for _, r := range cfg.Receivers {
			if r.Name == "" {
				errs = append(errs, fmt.Errorf("%s: Alertmanager receiver must have a non-empty name", item.file))
				continue
			}
			receivers[r.Name] = true
		}
		if cfg.Route == nil {
			errs = append(errs, fmt.Errorf("%s: Alertmanager config must define route", item.file))
			continue
		}
		if cfg.Route.Receiver == "" || !receivers[cfg.Route.Receiver] {
			errs = append(errs, fmt.Errorf("%s: Alertmanager root route references undeclared receiver %q", item.file, cfg.Route.Receiver))
		}
		for _, child := range cfg.Route.Routes {
			if child.Receiver == "" || !receivers[child.Receiver] {
				errs = append(errs, fmt.Errorf("%s: Alertmanager child route references undeclared receiver %q", item.file, child.Receiver))
			}
			for _, m := range child.Matchers {
				if strings.HasPrefix(m, "channel=") {
					ch := strings.Trim(strings.TrimPrefix(m, "channel="), `"`)
					if len(promChannels) > 0 && !promChannels[ch] {
						errs = append(errs, fmt.Errorf("%s: Alertmanager matcher channel=%q does not match any PrometheusRule alert channel", item.file, ch))
					}
				}
			}
		}
	}

	return errs
}

func validateWorkloads(b *recipeBundle) []error {
	var errs []error

	if len(b.jobs) == 0 {
		errs = append(errs, errors.New("recipe must include at least one batch/v1 Job workload"))
	}
	if len(b.pods) == 0 {
		errs = append(errs, errors.New("recipe must include at least one v1 Pod workload (ContainerSSH)"))
	}
	if len(b.notebooks) == 0 {
		errs = append(errs, errors.New("recipe must include at least one kubeflow.org/v1 Notebook workload"))
	}

	validateWorkloadCommon := func(file, kind string, meta metav1.ObjectMeta, grace *int64) {
		if meta.Name == "" {
			errs = append(errs, fmt.Errorf("%s: %s metadata.name must be non-empty", file, kind))
		}
		if _, ok := b.namespaces[meta.Namespace]; !ok {
			errs = append(errs, fmt.Errorf("%s: %s %q references undeclared Namespace %q", file, kind, meta.Name, meta.Namespace))
		}

		if qName, hasQueue := meta.Labels[controllerconsts.QueueLabel]; hasQueue {
			key := namespacedKey{namespace: meta.Namespace, name: qName}
			if _, ok := b.localQ[key]; !ok {
				errs = append(errs, fmt.Errorf("%s: %s %q references undeclared LocalQueue %q", file, kind, meta.Name, key))
			}
		}

		if prioName, hasPrio := meta.Labels[controllerconsts.WorkloadPriorityClassLabel]; hasPrio {
			if _, ok := b.priorities[prioName]; !ok {
				errs = append(errs, fmt.Errorf("%s: %s %q references undeclared WorkloadPriorityClass %q", file, kind, meta.Name, prioName))
			}
		}

		walltimeVal, hasWalltime := meta.Labels[controllerconsts.WalltimeLabel]
		maxExecVal, hasMaxExec := meta.Labels[controllerconsts.MaxExecTimeSecondsLabel]
		if hasWalltime || hasMaxExec {
			secs, fromWalltime, err := walltimeutil.ResolveWalltimeLabelValues(walltimeVal, hasWalltime, maxExecVal, hasMaxExec)
			if err != nil {
				errs = append(errs, fmt.Errorf("%s: %s %q has invalid walltime labels: %w", file, kind, meta.Name, err))
			} else if hasWalltime && (!fromWalltime || secs == nil || *secs <= 0) {
				errs = append(errs, fmt.Errorf("%s: %s %q walltime %q resolved to non-positive duration", file, kind, meta.Name, walltimeVal))
			} else if secs != nil {
				// Enforce tier-cap consistency for valid vs intentional negative over-cap fixtures.
				errs = append(errs, validateWorkloadDurationAgainstTier(b, file, kind, meta, *secs)...)
			}
		}

		if file == defaultWalltimeFile && (hasWalltime || hasMaxExec) {
			errs = append(errs, fmt.Errorf("%s: default-walltime example must omit %q and %q labels",
				file, controllerconsts.WalltimeLabel, controllerconsts.MaxExecTimeSecondsLabel))
		}

		if grace == nil || *grace <= 0 || *grace > int64(expectedGracePeriodSeconds) {
			errs = append(errs, fmt.Errorf("%s: %s %q terminationGracePeriodSeconds = %v, want in (0, %d]", file, kind, meta.Name, grace, expectedGracePeriodSeconds))
		}
	}

	for _, item := range b.jobs {
		validateWorkloadCommon(item.file, "Job", item.obj.ObjectMeta, item.obj.Spec.Template.Spec.TerminationGracePeriodSeconds)
	}
	for _, item := range b.pods {
		validateWorkloadCommon(item.file, "Pod", item.obj.ObjectMeta, item.obj.Spec.TerminationGracePeriodSeconds)
	}
	for _, item := range b.notebooks {
		validateWorkloadCommon(item.file, "Notebook", item.obj.ObjectMeta, item.obj.Spec.Template.Spec.TerminationGracePeriodSeconds)
	}
	for _, item := range b.statefulSets {
		sts := item.obj
		validateWorkloadCommon(item.file, "StatefulSet", sts.ObjectMeta, sts.Spec.Template.Spec.TerminationGracePeriodSeconds)
		if item.file == propagatedSTSFile {
			if _, duplicated := sts.Spec.Template.Labels[controllerconsts.WalltimeLabel]; duplicated {
				errs = append(errs, fmt.Errorf("%s: StatefulSet %q must not duplicate %q on spec.template.metadata.labels", item.file, sts.Name, controllerconsts.WalltimeLabel))
			}
		}
	}

	return errs
}

func validateWorkloadDurationAgainstTier(b *recipeBundle, file, kind string, meta metav1.ObjectMeta, secs int32) []error {
	qName := meta.Labels[controllerconsts.QueueLabel]
	if qName == "" {
		qName = cernNGTDefaultLocalQueue
	}
	lqItem, ok := b.localQ[namespacedKey{namespace: meta.Namespace, name: qName}]
	if !ok {
		return nil // already reported by queue reference validation
	}

	tierCap := expectedGeneralCapSeconds
	if string(lqItem.obj.Spec.ClusterQueue) == cernNGTB300QueueName {
		tierCap = expectedB300CapSeconds
	}
	if meta.Labels[controllerconsts.WorkloadPriorityClassLabel] == cernNGTExceptionQoSName {
		tierCap = expectedExceptionSeconds
	}

	if file == overCapJobFile {
		if secs <= tierCap {
			return []error{fmt.Errorf("%s: negative over-cap example %s %q walltime %ds must exceed tier cap %ds", file, kind, meta.Name, secs, tierCap)}
		}
		return nil
	}

	if secs > tierCap {
		return []error{fmt.Errorf("%s: valid example %s %q walltime %ds exceeds governing tier cap %ds", file, kind, meta.Name, secs, tierCap)}
	}
	return nil
}

var (
	forbiddenURLOrHostPatterns = []*regexp.Regexp{
		regexp.MustCompile(`(?i)https?://[^\s'"]*cern\.ch`),
		regexp.MustCompile(`(?i)\b(?:registry|gitlab|smtp|web|mattermost|auth|sso|openshift)\.cern\.ch\b`),
		regexp.MustCompile(`(?i)[a-z0-9._%+-]+@[a-z0-9.-]*cern\.ch\b`),
		regexp.MustCompile(`(?i)\b[a-z0-9.-]+\.corp\.google\.com\b`),
		regexp.MustCompile(`(?i)\b[a-z0-9.-]+\.corp\.goog\b`),
	}
	forbiddenCredentialPatterns = []*regexp.Regexp{
		regexp.MustCompile(`(?i)https?://hooks\.slack\.com/services/`),
		regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----`),
		regexp.MustCompile(`(?im)^\s*(?:api_key|api_url|auth_password|bearer_token|client_secret|password|secret_key|webhook_secret)\s*:\s*\S+`),
		regexp.MustCompile(`(?m)^\s*kind\s*:\s*Secret\s*$`),
	}
	forbiddenKEP2Substrings = []string{
		"hardBudget",
		"walltime-budget-check",
	}
)

func validateSanitization(files map[string][]byte) []error {
	var errs []error
	for _, name := range sortedKeys(files) {
		content := string(files[name])
		for _, re := range forbiddenURLOrHostPatterns {
			if match := re.FindString(content); match != "" {
				errs = append(errs, fmt.Errorf("%s: contains forbidden internal URL/host %q", name, match))
			}
		}
		for _, re := range forbiddenCredentialPatterns {
			if match := re.FindString(content); match != "" {
				errs = append(errs, fmt.Errorf("%s: contains forbidden hardcoded credential/secret pattern %q", name, strings.TrimSpace(match)))
			}
		}
		for _, sub := range forbiddenKEP2Substrings {
			if strings.Contains(content, sub) {
				errs = append(errs, fmt.Errorf("%s: contains unshipped KEP 2 reference %q", name, sub))
			}
		}
	}
	return errs
}
