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
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/kueue/pkg/features"
)

func loadCERNNGTManifests(t *testing.T) map[string][]byte {
	t.Helper()
	repoRoot, err := findRepoRoot()
	if err != nil {
		t.Fatalf("locating repo root: %v", err)
	}
	dir := filepath.Join(repoRoot, "site", "static", "examples", "walltime", "cern-ngt")
	files, err := loadRecipeDir(dir)
	if err != nil {
		t.Fatalf("loading CERN NGT manifests from %s: %v", dir, err)
	}
	return files
}

func cloneFiles(src map[string][]byte) map[string][]byte {
	dst := make(map[string][]byte, len(src))
	maps.Copy(dst, src)
	return dst
}

func mustReplace(t *testing.T, files map[string][]byte, name, oldStr, newStr string) {
	t.Helper()
	raw, ok := files[name]
	if !ok {
		t.Fatalf("fixture file %q not found", name)
	}
	content := string(raw)
	if !strings.Contains(content, oldStr) {
		t.Fatalf("fixture file %q does not contain expected substring %q", name, oldStr)
	}
	files[name] = []byte(strings.Replace(content, oldStr, newStr, 1))
}

func TestCERNNGTRecipeManifests(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	files := loadCERNNGTManifests(t)

	expectedFiles := []string{
		"alertmanager-config.yaml",
		"exception-qos-guard.yaml",
		"job-deadline-exception.yaml",
		"job-default-walltime.yaml",
		"job-explicit-walltime.yaml",
		"job-over-cap-rejected.yaml",
		"kueue-config.yaml",
		"notebook-default-walltime.yaml",
		"notebook-statefulset-propagated.yaml",
		"pod-containerssh.yaml",
		"prometheus-rule.yaml",
		"queue-topology.yaml",
		"walltime-policies-audit.yaml",
		"walltime-policies-enforce.yaml",
	}
	gotFiles := sortedKeys(files)
	if !slices.Equal(gotFiles, expectedFiles) {
		t.Fatalf("CERN NGT manifest files = %v, want %v", gotFiles, expectedFiles)
	}

	bundle, err := validateRecipeFiles(files)
	if err != nil {
		t.Fatalf("validateRecipeFiles() failed on CERN NGT manifests:\n%v", err)
	}

	// Spot-check decoded resource inventory to guard against silent drops.
	if got := len(bundle.auditWPs); got != 4 {
		t.Errorf("audit WalltimePolicy count = %d, want 4", got)
	}
	if got := len(bundle.enforceWPs); got != 4 {
		t.Errorf("enforce WalltimePolicy count = %d, want 4", got)
	}
	if got := len(bundle.jobs); got != 4 {
		t.Errorf("Job manifest count = %d, want 4", got)
	}
	if got := len(bundle.pods); got != 1 {
		t.Errorf("Pod manifest count = %d, want 1", got)
	}
	if got := len(bundle.notebooks); got != 1 {
		t.Errorf("Notebook manifest count = %d, want 1", got)
	}
	if got := len(bundle.statefulSets); got != 1 {
		t.Errorf("StatefulSet manifest count = %d, want 1", got)
	}
	if got := len(bundle.alertmanager); got != 1 {
		t.Errorf("Alertmanager config count = %d, want 1", got)
	}
}

func TestCERNNGTRecipeValidatorDetectsViolations(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	base := loadCERNNGTManifests(t)

	tests := []struct {
		name        string
		mutate      func(t *testing.T, files map[string][]byte)
		wantErrPart string
	}{
		{
			name: "invalid YAML syntax",
			mutate: func(_ *testing.T, files map[string][]byte) {
				files["kueue-config.yaml"] = []byte("apiVersion: config.kueue.x-k8s.io/v1beta1\nkind: [\n")
			},
			wantErrPart: "invalid YAML syntax",
		},
		{
			name: "unknown field on WalltimePolicy rejected strictly",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "walltime-policies-enforce.yaml",
					"    maxSeconds: 259200",
					"    maxSeconds: 259200\n    unknownPolicyField: 123")
			},
			wantErrPart: "strict decode of WalltimePolicy failed",
		},
		{
			name: "unknown field on Kueue Configuration rejected strictly",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "kueue-config.yaml",
					"  LocalQueueDefaulting: true",
					"  LocalQueueDefaulting: true\nunknownConfigKey: true")
			},
			wantErrPart: "strict decode of Kueue Configuration failed",
		},
		{
			name: "unknown field on Kubeflow Notebook rejected strictly",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "notebook-default-walltime.yaml",
					"spec:\n  template:",
					"spec:\n  bogusNotebookField: true\n  template:")
			},
			wantErrPart: "strict decode of Kubeflow Notebook failed",
		},
		{
			name: "unknown field on PrometheusRule rejected strictly",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "prometheus-rule.yaml",
					"    - name: kueue.walltime.ngt",
					"    - name: kueue.walltime.ngt\n      unexpectedField: 1")
			},
			wantErrPart: "strict decode of PrometheusRule failed",
		},
		{
			name: "unknown field on Alertmanager config rejected strictly",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "alertmanager-config.yaml",
					"  resolve_timeout: 5m",
					"  resolve_timeout: 5m\n  unknown_alertmanager_key: true")
			},
			wantErrPart: "strict decode of Alertmanager config failed",
		},
		{
			name: "unsupported resource GVK rejected",
			mutate: func(_ *testing.T, files map[string][]byte) {
				files["unknown-crd.yaml"] = []byte("apiVersion: example.com/v1\nkind: MysteryResource\nmetadata:\n  name: test\n")
			},
			wantErrPart: "unsupported resource",
		},
		{
			name: "mismatched Audit vs Enforce cap detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "walltime-policies-enforce.yaml",
					"maxSeconds: 259200",
					"maxSeconds: 300000")
			},
			wantErrPart: "Audit/Enforce parity mismatch",
		},
		{
			name: "missing Audit vs Enforce policy counterpart detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "walltime-policies-enforce.yaml",
					"name: ngt-b300-tier-cap",
					"name: ngt-b300-tier-cap-renamed")
			},
			wantErrPart: "Audit/Enforce WalltimePolicy name mismatch",
		},
		{
			name: "wrong global defaultSeconds numeric contract detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "walltime-policies-audit.yaml", "defaultSeconds: 86400", "defaultSeconds: 43200")
				mustReplace(t, files, "walltime-policies-enforce.yaml", "defaultSeconds: 86400", "defaultSeconds: 43200")
			},
			wantErrPart: "duration.defaultSeconds = 43200, want 86400",
		},
		{
			name: "exception policy missing overridePartitionMax Allow detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "walltime-policies-audit.yaml", "overridePartitionMax: Allow", "overridePartitionMax: Never")
				mustReplace(t, files, "walltime-policies-enforce.yaml", "overridePartitionMax: Allow", "overridePartitionMax: Never")
			},
			wantErrPart: "duration.overridePartitionMax",
		},
		{
			name: "dangling LocalQueue ClusterQueue ref detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "queue-topology.yaml",
					"  clusterQueue: b300-gpu",
					"  clusterQueue: missing-cq")
			},
			wantErrPart: `references undeclared ClusterQueue "missing-cq"`,
		},
		{
			name: "dangling ClusterQueue ResourceFlavor ref detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "queue-topology.yaml",
					"        - name: b300-gpu",
					"        - name: nonexistent-flavor")
			},
			wantErrPart: `references undeclared ResourceFlavor "nonexistent-flavor"`,
		},
		{
			name: "dangling ClusterQueue Cohort ref detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "queue-topology.yaml",
					"  cohort: ngt-cohort",
					"  cohort: missing-cohort")
			},
			wantErrPart: `references undeclared Cohort "missing-cohort"`,
		},
		{
			name: "dangling WalltimePolicy targetRef detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "walltime-policies-audit.yaml",
					"    kind: ClusterQueue\n    name: b300-gpu",
					"    kind: ClusterQueue\n    name: ghost-gpu")
			},
			wantErrPart: `does not resolve to a declared ClusterQueue`,
		},
		{
			name: "kube-system matched by managedJobsNamespaceSelector detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "kueue-config.yaml",
					"managedJobsNamespaceSelector:\n  matchLabels:\n    ngt-managed: \"true\"",
					"managedJobsNamespaceSelector: {}")
			},
			wantErrPart: "must NOT match kube-system",
		},
		{
			name: "kube-system matched by podOptions namespaceSelector detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "kueue-config.yaml",
					"    namespaceSelector:\n      matchLabels:\n        ngt-managed: \"true\"",
					"    namespaceSelector: {}")
			},
			wantErrPart: "must NOT match kube-system",
		},
		{
			name: "LocalQueueDefaulting feature gate disabled detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "kueue-config.yaml",
					"LocalQueueDefaulting: true",
					"LocalQueueDefaulting: false")
			},
			wantErrPart: "featureGates.LocalQueueDefaulting must be true",
		},
		{
			name: "missing statefulset framework integration detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "kueue-config.yaml",
					"    - \"statefulset\" # requires enabling pod integration\n",
					"")
			},
			wantErrPart: `must include "statefulset" or "apps/statefulset"`,
		},
		{
			name: "user Namespace missing ngt-managed label detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "queue-topology.yaml",
					"    ngt-managed: \"true\"",
					"    ngt-managed: \"false\"")
			},
			wantErrPart: `must carry label ngt-managed="true"`,
		},
		{
			name: "ValidatingAdmissionPolicy missing qos-deadline-exception detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "exception-qos-guard.yaml",
					"'qos-deadline-exception'",
					"'wrong-priority-class'")
			},
			wantErrPart: `exact priority class "qos-deadline-exception"`,
		},
		{
			name: "dangling ValidatingAdmissionPolicyBinding policyName detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "exception-qos-guard.yaml",
					"policyName: ngt-guard-deadline-exception-qos",
					"policyName: missing-vap")
			},
			wantErrPart: `references undeclared ValidatingAdmissionPolicy "missing-vap"`,
		},
		{
			name: "PrometheusRule missing remaining seconds metric detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				raw := strings.ReplaceAll(string(files["prometheus-rule.yaml"]), "kueue_workload_walltime_remaining_seconds", "other_metric")
				files["prometheus-rule.yaml"] = []byte(raw)
			},
			wantErrPart: "kueue_workload_walltime_remaining_seconds",
		},
		{
			name: "PrometheusRule missing policy decisions metric detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				raw := strings.ReplaceAll(string(files["prometheus-rule.yaml"]), "kueue_walltime_policy_decisions_total", "other_metric")
				files["prometheus-rule.yaml"] = []byte(raw)
			},
			wantErrPart: "kueue_walltime_policy_decisions_total",
		},
		{
			name: "Alertmanager route referencing undeclared receiver detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "alertmanager-config.yaml",
					"receiver: session-expiry-webhook",
					"receiver: ghost-receiver")
			},
			wantErrPart: `undeclared receiver "ghost-receiver"`,
		},
		{
			name: "workload referencing undeclared LocalQueue detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "job-explicit-walltime.yaml",
					"kueue.x-k8s.io/queue-name: b300-queue",
					"kueue.x-k8s.io/queue-name: unknown-queue")
			},
			wantErrPart: `references undeclared LocalQueue "ngt-alice/unknown-queue"`,
		},
		{
			name: "workload referencing undeclared WorkloadPriorityClass detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "job-deadline-exception.yaml",
					"kueue.x-k8s.io/priority-class: qos-deadline-exception",
					"kueue.x-k8s.io/priority-class: unknown-qos")
			},
			wantErrPart: `references undeclared WorkloadPriorityClass "unknown-qos"`,
		},
		{
			name: "workload with invalid walltime duration detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "pod-containerssh.yaml",
					`kueue.x-k8s.io/walltime: "10h"`,
					`kueue.x-k8s.io/walltime: "10w"`)
			},
			wantErrPart: "invalid walltime labels",
		},
		{
			name: "workload with dual walltime and max-exec-time-seconds labels detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "pod-containerssh.yaml",
					`kueue.x-k8s.io/walltime: "10h"`,
					"kueue.x-k8s.io/walltime: \"10h\"\n    kueue.x-k8s.io/max-exec-time-seconds: \"36000\"")
			},
			wantErrPart: "invalid walltime labels",
		},
		{
			name: "valid example exceeding b300-gpu tier cap detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "job-explicit-walltime.yaml",
					`kueue.x-k8s.io/walltime: "10h"`,
					`kueue.x-k8s.io/walltime: "5d"`)
			},
			wantErrPart: "exceeds governing tier cap 259200s",
		},
		{
			name: "StatefulSet duplicating walltime label on pod template detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "notebook-statefulset-propagated.yaml",
					"  template:\n    metadata:\n      labels:\n        app: alice-analysis-notebook",
					"  template:\n    metadata:\n      labels:\n        app: alice-analysis-notebook\n        kueue.x-k8s.io/walltime: \"3d\"")
			},
			wantErrPart: "must not duplicate",
		},
		{
			name: "missing Notebook workload type detected",
			mutate: func(_ *testing.T, files map[string][]byte) {
				delete(files, "notebook-default-walltime.yaml")
			},
			wantErrPart: "at least one kubeflow.org/v1 Notebook workload",
		},
		{
			name: "CERN-internal URL leaked in manifest detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "alertmanager-config.yaml",
					"https://notifications.example.org/webhooks/kueue-walltime",
					"https://hooks.cern.ch/webhooks/kueue-walltime")
			},
			wantErrPart: "forbidden internal URL/host",
		},
		{
			name: "CERN-internal container registry leaked in manifest detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "pod-containerssh.yaml",
					"registry.k8s.io/busybox:1.27.2",
					"registry.cern.ch/ngt/interactive-shell:v1")
			},
			wantErrPart: "forbidden internal URL/host",
		},
		{
			name: "hardcoded Slack webhook secret leaked in manifest detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				syntheticSlackURL := "https://" + "hooks.slack.com" + "/services/TEST/FAKE/PLACEHOLDER"
				mustReplace(t, files, "alertmanager-config.yaml",
					"https://notifications.example.org/webhooks/kueue-walltime",
					syntheticSlackURL)
			},
			wantErrPart: "forbidden hardcoded credential/secret",
		},
		{
			name: "hardcoded password field leaked in manifest detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "alertmanager-config.yaml",
					"resolve_timeout: 5m",
					"resolve_timeout: 5m\n  password: super-secret-value")
			},
			wantErrPart: "forbidden hardcoded credential/secret",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mutated := cloneFiles(base)
			tc.mutate(t, mutated)

			_, err := validateRecipeFiles(mutated)
			if err == nil {
				t.Fatalf("validateRecipeFiles() unexpectedly succeeded for violation %q; want error containing %q", tc.name, tc.wantErrPart)
			}
			if !strings.Contains(err.Error(), tc.wantErrPart) {
				t.Fatalf("validateRecipeFiles() error = %q, want substring %q", err.Error(), tc.wantErrPart)
			}
		})
	}
}
