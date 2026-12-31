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

package webhooks

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	"sigs.k8s.io/yaml"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	controllerconsts "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	walltimeutil "sigs.k8s.io/kueue/pkg/util/walltime"
)

type prometheusRuleManifest struct {
	APIVersion string             `json:"apiVersion"`
	Kind       string             `json:"kind"`
	Metadata   metav1.ObjectMeta  `json:"metadata"`
	Spec       prometheusRuleSpec `json:"spec"`
}

type prometheusRuleSpec struct {
	Groups []prometheusRuleGroup `json:"groups"`
}

type prometheusRuleGroup struct {
	Name  string               `json:"name"`
	Rules []prometheusRuleItem `json:"rules"`
}

type prometheusRuleItem struct {
	Alert       string            `json:"alert"`
	Expr        string            `json:"expr"`
	For         string            `json:"for,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

func TestWalltimeExamples(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)

	const examplesDir = "../../site/static/examples/walltime"
	expectedFiles := []string{
		"alert-rule.yaml",
		"audit-policy.yaml",
		"qos-override-policy.yaml",
		"sample-job.yaml",
		"sample-jobset.yaml",
		"sample-pod.yaml",
		"tenant-policy.yaml",
	}

	paths, err := filepath.Glob(filepath.Join(examplesDir, "*.yaml"))
	if err != nil {
		t.Fatalf("globbing walltime examples: %v", err)
	}
	gotFiles := make([]string, 0, len(paths))
	for _, p := range paths {
		gotFiles = append(gotFiles, filepath.Base(p))
	}
	slices.Sort(gotFiles)
	if !slices.Equal(gotFiles, expectedFiles) {
		t.Fatalf("walltime example manifests = %v, want %v", gotFiles, expectedFiles)
	}

	forbiddenSubstrings := []string{"hardBudget", "walltime-budget-check"}
	verifiedMetrics := []string{
		"kueue_workload_walltime_remaining_seconds",
		"kueue_walltime_policy_decisions_total",
		"kueue_walltime_inflight_committed_resource_seconds",
	}

	for _, name := range expectedFiles {
		t.Run(name, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join(examplesDir, name))
			if err != nil {
				t.Fatalf("reading %s: %v", name, err)
			}
			content := string(raw)
			for _, forbidden := range forbiddenSubstrings {
				if strings.Contains(content, forbidden) {
					t.Errorf("%s contains unshipped KEP 2 reference %q", name, forbidden)
				}
			}

			switch name {
			case "audit-policy.yaml", "tenant-policy.yaml", "qos-override-policy.yaml":
				validateWalltimePolicyExample(t, name, raw)
			case "sample-job.yaml":
				var job batchv1.Job
				mustUnmarshalStrict(t, name, raw, &job)
				if job.APIVersion != "batch/v1" || job.Kind != "Job" {
					t.Errorf("got GVK %s/%s, want batch/v1/Job", job.APIVersion, job.Kind)
				}
				assertWorkloadWalltimeLabels(t, job.Labels)
				assertGracePeriodPositive(t, "spec.template.spec", job.Spec.Template.Spec.TerminationGracePeriodSeconds)
			case "sample-jobset.yaml":
				var js jobsetv1alpha2.JobSet
				mustUnmarshalStrict(t, name, raw, &js)
				if js.APIVersion != jobsetv1alpha2.GroupVersion.String() || js.Kind != "JobSet" {
					t.Errorf("got GVK %s/%s, want %s/JobSet", js.APIVersion, js.Kind, jobsetv1alpha2.GroupVersion.String())
				}
				assertWorkloadWalltimeLabels(t, js.Labels)
				if len(js.Spec.ReplicatedJobs) == 0 {
					t.Fatal("JobSet must define at least one replicatedJob")
				}
				for _, rj := range js.Spec.ReplicatedJobs {
					assertGracePeriodPositive(t, "replicatedJob "+rj.Name, rj.Template.Spec.Template.Spec.TerminationGracePeriodSeconds)
				}
			case "sample-pod.yaml":
				var pod corev1.Pod
				mustUnmarshalStrict(t, name, raw, &pod)
				if pod.APIVersion != "v1" || pod.Kind != "Pod" {
					t.Errorf("got GVK %s/%s, want v1/Pod", pod.APIVersion, pod.Kind)
				}
				assertWorkloadWalltimeLabels(t, pod.Labels)
				assertGracePeriodPositive(t, "spec", pod.Spec.TerminationGracePeriodSeconds)
			case "alert-rule.yaml":
				var rule prometheusRuleManifest
				mustUnmarshalStrict(t, name, raw, &rule)
				if rule.APIVersion != "monitoring.coreos.com/v1" || rule.Kind != "PrometheusRule" {
					t.Errorf("got GVK %s/%s, want monitoring.coreos.com/v1/PrometheusRule", rule.APIVersion, rule.Kind)
				}
				if rule.Metadata.Name == "" {
					t.Error("PrometheusRule metadata.name must be non-empty")
				}
				if len(rule.Spec.Groups) == 0 {
					t.Fatal("PrometheusRule spec.groups must be non-empty")
				}
				foundConflictAlert := false
				for _, g := range rule.Spec.Groups {
					if g.Name == "" || len(g.Rules) == 0 {
						t.Errorf("group %q must have non-empty name and rules", g.Name)
					}
					for _, r := range g.Rules {
						if r.Alert == "" || r.Expr == "" {
							t.Errorf("rule in group %q must define non-empty alert and expr", g.Name)
						}
						if !containsAny(r.Expr, verifiedMetrics) {
							t.Errorf("alert %q expr %q does not reference a verified walltime metric %v", r.Alert, r.Expr, verifiedMetrics)
						}
						if r.Alert == "KueueWalltimePolicyConflict" {
							foundConflictAlert = true
							if !strings.Contains(r.Expr, `action=~"conflict|deny"`) {
								t.Errorf("alert %q expr %q must match both conflict and deny actions via action=~\"conflict|deny\"", r.Alert, r.Expr)
							}
						}
					}
				}
				if !foundConflictAlert {
					t.Error("alert-rule.yaml must define KueueWalltimePolicyConflict alert")
				}
			default:
				t.Fatalf("unhandled example file %s", name)
			}
		})
	}

	t.Run("strict decoding rejects unknown KEP 2 fields", func(t *testing.T) {
		var wp kueuealpha.WalltimePolicy
		badYAML := []byte("apiVersion: kueue.x-k8s.io/v1alpha1\nkind: WalltimePolicy\nmetadata:\n  name: bad\nspec:\n  hardBudget: 100\n")
		if err := yaml.UnmarshalStrict(badYAML, &wp); err == nil {
			t.Fatal("yaml.UnmarshalStrict() succeeded on unknown field hardBudget, want error")
		}
	})
}

func validateWalltimePolicyExample(t *testing.T, name string, raw []byte) {
	t.Helper()
	var wp kueuealpha.WalltimePolicy
	mustUnmarshalStrict(t, name, raw, &wp)

	if wp.APIVersion != kueuealpha.GroupVersion.String() || wp.Kind != "WalltimePolicy" {
		t.Errorf("got GVK %s/%s, want %s/WalltimePolicy", wp.APIVersion, wp.Kind, kueuealpha.GroupVersion.String())
	}
	if wp.Name == "" {
		t.Error("WalltimePolicy metadata.name must be non-empty")
	}
	if errs := ValidateWalltimePolicy(&wp); len(errs) > 0 {
		t.Fatalf("ValidateWalltimePolicy(%s) returned errors: %v", name, errs.ToAggregate())
	}

	switch name {
	case "audit-policy.yaml":
		if wp.Spec.EnforcementMode == nil || *wp.Spec.EnforcementMode != kueuealpha.EnforcementModeAudit {
			t.Errorf("audit-policy.yaml enforcementMode = %v, want %q", wp.Spec.EnforcementMode, kueuealpha.EnforcementModeAudit)
		}
	case "tenant-policy.yaml":
		if wp.Spec.EnforcementMode == nil || *wp.Spec.EnforcementMode != kueuealpha.EnforcementModeEnforce {
			t.Errorf("tenant-policy.yaml enforcementMode = %v, want %q", wp.Spec.EnforcementMode, kueuealpha.EnforcementModeEnforce)
		}
		if wp.Spec.Duration == nil || wp.Spec.Duration.DefaultSeconds == nil || len(wp.Spec.MaxPerJob) == 0 || len(wp.Spec.InFlightLimit) == 0 {
			t.Error("tenant-policy.yaml must configure duration.defaultSeconds, maxPerJob, and inFlightLimit")
		}
	case "qos-override-policy.yaml":
		if wp.Spec.TargetRef == nil || wp.Spec.TargetRef.Kind != kueuealpha.PolicyTargetKindWorkloadPriorityClass {
			t.Error("qos-override-policy.yaml must target a WorkloadPriorityClass")
		}
		if wp.Spec.Duration == nil || wp.Spec.Duration.OverridePartitionMax == nil || *wp.Spec.Duration.OverridePartitionMax != kueuealpha.PartitionMaxOverrideAllow {
			t.Error("qos-override-policy.yaml must set duration.overridePartitionMax=Allow")
		}
	}
}

func assertWorkloadWalltimeLabels(t *testing.T, labels map[string]string) {
	t.Helper()
	if labels[controllerconsts.QueueLabel] == "" {
		t.Errorf("missing required label %q", controllerconsts.QueueLabel)
	}
	if _, hasMaxExec := labels[controllerconsts.MaxExecTimeSecondsLabel]; hasMaxExec {
		t.Errorf("must not combine %q with %q", controllerconsts.WalltimeLabel, controllerconsts.MaxExecTimeSecondsLabel)
	}
	walltimeVal, hasWalltime := labels[controllerconsts.WalltimeLabel]
	if !hasWalltime {
		t.Fatalf("missing required label %q", controllerconsts.WalltimeLabel)
	}
	secs, fromWalltime, err := walltimeutil.ResolveWalltimeLabelValues(walltimeVal, hasWalltime, "", false)
	if err != nil || !fromWalltime || secs == nil || *secs <= 0 {
		t.Fatalf("ResolveWalltimeLabelValues(%q) = (%v, %v, %v), want positive seconds from walltime label", walltimeVal, secs, fromWalltime, err)
	}
}

func assertGracePeriodPositive(t *testing.T, fieldDesc string, grace *int64) {
	t.Helper()
	if grace == nil || *grace <= 0 {
		t.Errorf("%s terminationGracePeriodSeconds = %v, want > 0", fieldDesc, grace)
	}
}

func mustUnmarshalStrict(t *testing.T, name string, raw []byte, dst any) {
	t.Helper()
	if err := yaml.UnmarshalStrict(raw, dst); err != nil {
		t.Fatalf("strict unmarshal of %s failed: %v", name, err)
	}
}

func containsAny(s string, subs []string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}
