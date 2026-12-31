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
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	kueueconfig "sigs.k8s.io/kueue/pkg/config"
	controllerconsts "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/hierarchy/walltime"
	walltimeutil "sigs.k8s.io/kueue/pkg/util/walltime"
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

	repoRoot, err := findRepoRoot()
	if err != nil {
		t.Fatalf("locating repo root: %v", err)
	}

	// Verify kueue-config.yaml directly on disk with real pkg/config.Load
	// (which uses serializer.EnableStrict and Kueue's own config validator).
	cfgScheme, err := newKueueConfigScheme()
	if err != nil {
		t.Fatalf("building Kueue config scheme: %v", err)
	}
	cfgPath := filepath.Join(repoRoot, "site", "static", "examples", "walltime", "cern-ngt", kueueConfigFile)
	_, loadedCfg, err := kueueconfig.Load(cfgScheme, cfgPath)
	if err != nil {
		t.Fatalf("pkg/config.Load(%s) failed: %v", cfgPath, err)
	}
	if loadedCfg.ManageJobsWithoutQueueName {
		t.Errorf("%s: manageJobsWithoutQueueName = true, want false", kueueConfigFile)
	}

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

func resolvePolicyForHierarchy(
	t *testing.T,
	policies []kueuealpha.WalltimePolicy,
	cohort *kueuealpha.Cohort,
	cq *kueue.ClusterQueue,
	lq *kueue.LocalQueue,
	wpc *kueue.WorkloadPriorityClass,
) walltime.EffectivePolicy {
	t.Helper()

	var hierarchy walltime.PolicyHierarchy
	attach := func(kind kueuealpha.PolicyTargetKind, ns, name string, lbls map[string]string, dst **kueuealpha.WalltimePolicy) {
		conflict, err := walltime.DetectTargetConflicts(policies, kind, ns, name, lbls)
		if err != nil {
			t.Fatalf("DetectTargetConflicts(%s/%s): %v", kind, name, err)
		}
		if conflict != nil {
			hierarchy.Conflicts = append(hierarchy.Conflicts, *conflict)
			return
		}
		for i := range policies {
			matched, err := walltime.MatchesTarget(&policies[i], kind, ns, name, lbls)
			if err != nil {
				t.Fatalf("MatchesTarget(%s, %s/%s): %v", policies[i].Name, kind, name, err)
			}
			if matched {
				p := policies[i]
				*dst = &p
				return
			}
		}
	}

	if cohort != nil {
		var cohortPolicy *kueuealpha.WalltimePolicy
		attach(kueuealpha.PolicyTargetKindCohort, "", cohort.Name, cohort.Labels, &cohortPolicy)
		if cohortPolicy != nil {
			hierarchy.Cohorts = append(hierarchy.Cohorts, cohortPolicy)
		}
	}
	if cq != nil {
		attach(kueuealpha.PolicyTargetKindClusterQueue, "", cq.Name, cq.Labels, &hierarchy.ClusterQueue)
	}
	if lq != nil {
		attach(kueuealpha.PolicyTargetKindLocalQueue, lq.Namespace, lq.Name, lq.Labels, &hierarchy.LocalQueue)
	}
	if wpc != nil {
		attach(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", wpc.Name, wpc.Labels, &hierarchy.WorkloadPriorityClass)
	}

	return walltime.ResolveEffectivePolicy(hierarchy)
}

func findJobByFile(t *testing.T, bundle *recipeBundle, file string) *batchv1.Job {
	t.Helper()
	for _, item := range bundle.jobs {
		if item.file == file {
			return item.obj
		}
	}
	t.Fatalf("Job manifest %q not found in bundle", file)
	return nil
}

func TestCERNNGTEffectivePolicyResolution(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	files := loadCERNNGTManifests(t)
	bundle, err := validateRecipeFiles(files)
	if err != nil {
		t.Fatalf("validateRecipeFiles() failed:\n%v", err)
	}

	cohort := bundle.cohorts[cernNGTCohortName].obj
	t4CQ := bundle.clusterQ[cernNGTGeneralQueueName].obj
	b300CQ := bundle.clusterQ[cernNGTB300QueueName].obj
	unlabeledCQ := &kueue.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{
			Name: "cpu-batch",
		},
		Spec: kueue.ClusterQueueSpec{
			Cohort: cernNGTCohortName,
		},
	}

	exceptionJob := findJobByFile(t, bundle, deadlineExceptionFile)
	overCapJob := findJobByFile(t, bundle, overCapJobFile)
	defaultJob := findJobByFile(t, bundle, defaultWalltimeFile)

	policySets := []struct {
		name     string
		mode     kueuealpha.EnforcementMode
		policies map[string]sourcedObj[*kueuealpha.WalltimePolicy]
	}{
		{
			name:     "Enforce",
			mode:     kueuealpha.EnforcementModeEnforce,
			policies: bundle.enforceWPs,
		},
		{
			name:     "Audit",
			mode:     kueuealpha.EnforcementModeAudit,
			policies: bundle.auditWPs,
		},
	}

	for _, ps := range policySets {
		t.Run(ps.name, func(t *testing.T) {
			policies := make([]kueuealpha.WalltimePolicy, 0, len(ps.policies))
			for _, name := range sortedKeys(ps.policies) {
				policies = append(policies, *ps.policies[name].obj)
			}

			t.Run("t4-gpu resolves to 24h default and 7d max without conflicts", func(t *testing.T) {
				eff := resolvePolicyForHierarchy(t, policies, cohort, t4CQ, nil, nil)
				if eff.HasConflicts() {
					t.Fatalf("t4-gpu got unexpected PolicyConflicts: %+v", eff.Conflicts)
				}
				if eff.EnforcementMode != ps.mode {
					t.Errorf("EnforcementMode = %q, want %q", eff.EnforcementMode, ps.mode)
				}
				if eff.DefaultSeconds == nil || eff.DefaultSeconds.Seconds != expectedDefaultSeconds {
					t.Errorf("DefaultSeconds = %+v, want %d", eff.DefaultSeconds, expectedDefaultSeconds)
				}
				if eff.MaxSeconds == nil || eff.MaxSeconds.Seconds != expectedGeneralCapSeconds || eff.MaxSeconds.Source.PolicyName != "ngt-t4-tier-cap" {
					t.Errorf("MaxSeconds = %+v, want %d from ngt-t4-tier-cap", eff.MaxSeconds, expectedGeneralCapSeconds)
				}
				if eff.GracePeriodSeconds == nil || eff.GracePeriodSeconds.Seconds != expectedGracePeriodSeconds {
					t.Errorf("GracePeriodSeconds = %+v, want %d", eff.GracePeriodSeconds, expectedGracePeriodSeconds)
				}
				if eff.WarningLeadTimeSeconds == nil || eff.WarningLeadTimeSeconds.Seconds != expectedWarningLeadSeconds {
					t.Errorf("WarningLeadTimeSeconds = %+v, want %d", eff.WarningLeadTimeSeconds, expectedWarningLeadSeconds)
				}
			})

			t.Run("b300-gpu resolves to 24h default and 3d max without conflicts", func(t *testing.T) {
				eff := resolvePolicyForHierarchy(t, policies, cohort, b300CQ, nil, nil)
				if eff.HasConflicts() {
					t.Fatalf("b300-gpu got unexpected PolicyConflicts: %+v", eff.Conflicts)
				}
				if eff.EnforcementMode != ps.mode {
					t.Errorf("EnforcementMode = %q, want %q", eff.EnforcementMode, ps.mode)
				}
				if eff.DefaultSeconds == nil || eff.DefaultSeconds.Seconds != expectedDefaultSeconds {
					t.Errorf("DefaultSeconds = %+v, want %d", eff.DefaultSeconds, expectedDefaultSeconds)
				}
				if eff.MaxSeconds == nil || eff.MaxSeconds.Seconds != expectedB300CapSeconds || eff.MaxSeconds.Source.PolicyName != "ngt-b300-tier-cap" {
					t.Errorf("MaxSeconds = %+v, want %d from ngt-b300-tier-cap", eff.MaxSeconds, expectedB300CapSeconds)
				}
			})

			t.Run("unlabeled third ClusterQueue under ngt-cohort resolves to 7d max without conflicts", func(t *testing.T) {
				eff := resolvePolicyForHierarchy(t, policies, cohort, unlabeledCQ, nil, nil)
				if eff.HasConflicts() {
					t.Fatalf("unlabeled ClusterQueue got unexpected PolicyConflicts: %+v", eff.Conflicts)
				}
				if eff.EnforcementMode != ps.mode {
					t.Errorf("EnforcementMode = %q, want %q", eff.EnforcementMode, ps.mode)
				}
				if eff.DefaultSeconds == nil || eff.DefaultSeconds.Seconds != expectedDefaultSeconds {
					t.Errorf("DefaultSeconds = %+v, want %d", eff.DefaultSeconds, expectedDefaultSeconds)
				}
				if eff.MaxSeconds == nil || eff.MaxSeconds.Seconds != expectedGeneralCapSeconds || eff.MaxSeconds.Source.PolicyName != "ngt-t4-tier-cap" {
					t.Errorf("MaxSeconds = %+v, want %d from ngt-t4-tier-cap", eff.MaxSeconds, expectedGeneralCapSeconds)
				}
			})

			t.Run("job-deadline-exception.yaml resolves to 14d max and is admitted without clamping", func(t *testing.T) {
				qName := exceptionJob.Labels[controllerconsts.QueueLabel]
				lq := bundle.localQ[namespacedKey{namespace: exceptionJob.Namespace, name: qName}].obj
				cq := bundle.clusterQ[string(lq.Spec.ClusterQueue)].obj
				prioName := exceptionJob.Labels[controllerconsts.WorkloadPriorityClassLabel]
				wpc := bundle.priorities[prioName].obj

				eff := resolvePolicyForHierarchy(t, policies, cohort, cq, lq, wpc)
				if eff.HasConflicts() {
					t.Fatalf("deadline exception got unexpected PolicyConflicts: %+v", eff.Conflicts)
				}
				if !eff.OverridePartitionMax {
					t.Fatalf("OverridePartitionMax = false, want true")
				}
				if eff.MaxSeconds == nil || eff.MaxSeconds.Seconds != expectedExceptionSeconds {
					t.Fatalf("MaxSeconds = %+v, want %d (14d)", eff.MaxSeconds, expectedExceptionSeconds)
				}

				wtVal, hasWT := exceptionJob.Labels[controllerconsts.WalltimeLabel]
				secs, _, err := walltimeutil.ResolveWalltimeLabelValues(wtVal, hasWT, "", false)
				if err != nil || secs == nil {
					t.Fatalf("ResolveWalltimeLabelValues(%q) = (%v, %v), want %d", wtVal, secs, err, expectedExceptionSeconds)
				}
				evalRes := walltime.EvaluateWorkload(eff, walltimeutil.WorkloadInput{
					Namespace:                  exceptionJob.Namespace,
					QueueName:                  qName,
					PriorityClassName:          prioName,
					RequestedWalltimeSeconds:   secs,
					MaxTerminationGraceSeconds: exceptionJob.Spec.Template.Spec.TerminationGracePeriodSeconds,
				})
				if len(evalRes.Violations) != 0 {
					t.Errorf("EvaluateWorkload() returned violations %+v, want none", evalRes.Violations)
				}
				if len(evalRes.AuditFindings) != 0 {
					t.Errorf("EvaluateWorkload() returned audit findings %+v, want none", evalRes.AuditFindings)
				}
				if evalRes.DecisionOutcome != walltimeutil.DecisionOutcomeAllow {
					t.Errorf("DecisionOutcome = %q, want %q", evalRes.DecisionOutcome, walltimeutil.DecisionOutcomeAllow)
				}
				if evalRes.EffectiveWalltimeSeconds == nil || *evalRes.EffectiveWalltimeSeconds != expectedExceptionSeconds {
					t.Errorf("EffectiveWalltimeSeconds = %v, want %d (unclamped 14d)", evalRes.EffectiveWalltimeSeconds, expectedExceptionSeconds)
				}
			})

			t.Run("job-over-cap-rejected.yaml violates 7d cap", func(t *testing.T) {
				qName := overCapJob.Labels[controllerconsts.QueueLabel]
				lq := bundle.localQ[namespacedKey{namespace: overCapJob.Namespace, name: qName}].obj
				cq := bundle.clusterQ[string(lq.Spec.ClusterQueue)].obj
				eff := resolvePolicyForHierarchy(t, policies, cohort, cq, lq, nil)
				wtVal, hasWT := overCapJob.Labels[controllerconsts.WalltimeLabel]
				secs, _, err := walltimeutil.ResolveWalltimeLabelValues(wtVal, hasWT, "", false)
				if err != nil || secs == nil {
					t.Fatalf("ResolveWalltimeLabelValues(%q) = (%v, %v)", wtVal, secs, err)
				}
				evalRes := walltime.EvaluateWorkload(eff, walltimeutil.WorkloadInput{
					Namespace:                  overCapJob.Namespace,
					QueueName:                  qName,
					RequestedWalltimeSeconds:   secs,
					MaxTerminationGraceSeconds: overCapJob.Spec.Template.Spec.TerminationGracePeriodSeconds,
				})
				if ps.mode == kueuealpha.EnforcementModeEnforce {
					if evalRes.DecisionOutcome != walltimeutil.DecisionOutcomeDeny || len(evalRes.Violations) == 0 {
						t.Errorf("Enforce evaluation = (outcome=%q, violations=%+v), want Deny with MaxWall violation", evalRes.DecisionOutcome, evalRes.Violations)
					}
				} else {
					if len(evalRes.Violations) != 0 || len(evalRes.AuditFindings) == 0 {
						t.Errorf("Audit evaluation = (violations=%+v, auditFindings=%+v), want 0 violations and >=1 audit finding", evalRes.Violations, evalRes.AuditFindings)
					}
				}
			})

			t.Run("job-default-walltime.yaml receives 24h default under Enforce and non-destructive audit under Audit", func(t *testing.T) {
				qName := defaultJob.Labels[controllerconsts.QueueLabel]
				lq := bundle.localQ[namespacedKey{namespace: defaultJob.Namespace, name: qName}].obj
				cq := bundle.clusterQ[string(lq.Spec.ClusterQueue)].obj
				eff := resolvePolicyForHierarchy(t, policies, cohort, cq, lq, nil)
				evalRes := walltime.EvaluateWorkload(eff, walltimeutil.WorkloadInput{
					Namespace:                  defaultJob.Namespace,
					QueueName:                  qName,
					MaxTerminationGraceSeconds: defaultJob.Spec.Template.Spec.TerminationGracePeriodSeconds,
				})
				if ps.mode == kueuealpha.EnforcementModeEnforce {
					if evalRes.DefaultedWalltimeSeconds == nil || *evalRes.DefaultedWalltimeSeconds != expectedDefaultSeconds {
						t.Errorf("DefaultedWalltimeSeconds = %v, want %d", evalRes.DefaultedWalltimeSeconds, expectedDefaultSeconds)
					}
				} else {
					if evalRes.DefaultedWalltimeSeconds != nil {
						t.Errorf("Audit mode mutated DefaultedWalltimeSeconds = %d, want nil", *evalRes.DefaultedWalltimeSeconds)
					}
					if len(evalRes.AuditFindings) == 0 {
						t.Errorf("Audit mode returned 0 AuditFindings, want DefaultTime finding")
					}
				}
			})
		})
	}
}

func TestCERNNGTRecipeDocumentation(t *testing.T) {
	repoRoot, err := findRepoRoot()
	if err != nil {
		t.Fatalf("locating repo root: %v", err)
	}

	docPath := filepath.Join(repoRoot, "site", "content", "en", "docs", "tasks", "manage", "recipes", "cern_ngt_walltime.md")
	raw, err := os.ReadFile(docPath)
	if err != nil {
		t.Fatalf("reading recipe documentation %s: %v", docPath, err)
	}
	content := string(raw)

	files := loadCERNNGTManifests(t)
	for _, name := range sortedKeys(files) {
		shortcode := fmt.Sprintf(`{{< include "examples/walltime/cern-ngt/%s" "yaml" >}}`, name)
		if !strings.Contains(content, shortcode) {
			t.Errorf("%s missing expected Hugo include shortcode %s", docPath, shortcode)
		}
	}
	if got := strings.Count(content, `{{< include "examples/walltime/cern-ngt/`); got != len(files) {
		t.Errorf("%s include shortcode count = %d, want %d", docPath, got, len(files))
	}

	staleSnippets := []string{
		"kubectl patch walltimepolicy ngt-global-defaults",
		"--feature-gates=WalltimePolicy=true,LocalQueueDefaulting=true",
		"zero patches to `notebook-controller`",
	}
	for _, stale := range staleSnippets {
		if strings.Contains(content, stale) {
			t.Errorf("%s still contains stale v3 snippet %q", docPath, stale)
		}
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
					"\nmanageJobsWithoutQueueName: false\n",
					"\nmanageJobsWithoutQueueName: false\nunknownConfigKey: true\n")
			},
			wantErrPart: "strict decode of Kueue Configuration failed",
		},
		{
			name: "v1beta2 featureGates rejected strictly on v1beta1 Configuration",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "kueue-config.yaml",
					"\nmanageJobsWithoutQueueName: false\n",
					"\nmanageJobsWithoutQueueName: false\nfeatureGates:\n  WalltimePolicy: true\n")
			},
			wantErrPart: "strict decode of Kueue Configuration failed",
		},
		{
			name: "v1beta2 managedJobsNamespaceSelector rejected strictly on v1beta1 Configuration",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "kueue-config.yaml",
					"\nmanageJobsWithoutQueueName: false\n",
					"\nmanageJobsWithoutQueueName: false\nmanagedJobsNamespaceSelector:\n  matchLabels:\n    ngt-managed: \"true\"\n")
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
			name: "Cohort maxSeconds != 1209600 detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "walltime-policies-audit.yaml", "maxSeconds: 1209600            # 14d Cohort safety ceiling", "maxSeconds: 604800             # 7d stale ceiling")
				mustReplace(t, files, "walltime-policies-enforce.yaml", "maxSeconds: 1209600            # 14d Cohort safety ceiling", "maxSeconds: 604800             # 7d stale ceiling")
			},
			wantErrPart: "duration.maxSeconds = 604800, want 1209600",
		},
		{
			name: "wrong targetSelector cap detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "walltime-policies-audit.yaml", "maxSeconds: 604800", "maxSeconds: 432000")
				mustReplace(t, files, "walltime-policies-enforce.yaml", "maxSeconds: 604800", "maxSeconds: 432000")
			},
			wantErrPart: "duration.maxSeconds = 432000, want 604800",
		},
		{
			name: "wrong targetSelector expression detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "walltime-policies-audit.yaml", "operator: NotIn", "operator: In")
				mustReplace(t, files, "walltime-policies-enforce.yaml", "operator: NotIn", "operator: In")
			},
			wantErrPart: "targetSelector.labelSelector must match only ngt-tier NotIn",
		},
		{
			name: "ClusterQueue b300-gpu missing ngt-tier label detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "queue-topology.yaml",
					"  name: b300-gpu\n  labels:\n    ngt-tier: b300",
					"  name: b300-gpu")
			},
			wantErrPart: "PolicyConflict",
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
			name: "kube-system matched by podOptions namespaceSelector detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "kueue-config.yaml",
					"    namespaceSelector:\n      matchLabels:\n        ngt-managed: \"true\"",
					"    namespaceSelector: {}")
			},
			wantErrPart: `should not match the "kube-system" namespace`,
		},
		{
			name: "unlabeled namespace matched by podOptions namespaceSelector detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "kueue-config.yaml",
					"    namespaceSelector:\n      matchLabels:\n        ngt-managed: \"true\"",
					"    namespaceSelector:\n      matchExpressions:\n        - key: kubernetes.io/metadata.name\n          operator: NotIn\n          values: [\"kube-system\", \"kueue-system\"]")
			},
			wantErrPart: "must NOT match unlabeled-user-ns",
		},
		{
			name: "manageJobsWithoutQueueName enabled detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "kueue-config.yaml",
					"\nmanageJobsWithoutQueueName: false\n",
					"\nmanageJobsWithoutQueueName: true\n")
			},
			wantErrPart: "manageJobsWithoutQueueName must be false",
		},
		{
			name: "missing statefulset framework integration detected",
			mutate: func(t *testing.T, files map[string][]byte) {
				mustReplace(t, files, "kueue-config.yaml",
					"    - \"statefulset\" # requires enabling pod integration\n",
					"")
			},
			wantErrPart: `must include "statefulset"`,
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
