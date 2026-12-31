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
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	controllerconsts "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobs/statefulset"
	"sigs.k8s.io/kueue/pkg/hierarchy/walltime"
	walltimeutil "sigs.k8s.io/kueue/pkg/util/walltime"
	"sigs.k8s.io/kueue/pkg/webhooks"
)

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

	if cfg.ManageJobsWithoutQueueName {
		errs = append(errs, fmt.Errorf("%s: manageJobsWithoutQueueName must be false on Kueue v0.10", file))
	}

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
	if !slices.Contains(frameworks, statefulset.FrameworkName) {
		errs = append(errs, fmt.Errorf("%s: integrations.frameworks %v must include %q", file, frameworks, statefulset.FrameworkName))
	}

	if cfg.Integrations.PodOptions == nil || cfg.Integrations.PodOptions.NamespaceSelector == nil {
		errs = append(errs, fmt.Errorf("%s: integrations.podOptions.namespaceSelector must be configured", file))
	} else {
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

	if b300CQ, ok := b.clusterQ[cernNGTB300QueueName]; ok {
		if got := b300CQ.obj.Labels[cernNGTTierLabelKey]; got != cernNGTB300TierValue {
			errs = append(errs, fmt.Errorf("%s: ClusterQueue %q must carry label %s=%q, got %q",
				b300CQ.file, b300CQ.obj.Name, cernNGTTierLabelKey, cernNGTB300TierValue, got))
		}
	}
	if t4CQ, ok := b.clusterQ[cernNGTGeneralQueueName]; ok {
		if got := t4CQ.obj.Labels[cernNGTTierLabelKey]; got == cernNGTB300TierValue {
			errs = append(errs, fmt.Errorf("%s: ClusterQueue %q must not carry label %s=%q",
				t4CQ.file, t4CQ.obj.Name, cernNGTTierLabelKey, cernNGTB300TierValue))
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
		errs = append(errs, fmt.Errorf("missing required %q LocalQueue", cernNGTDefaultLocalQueue))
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
	// validator, targetRef/targetSelector resolution, conflict-free matching, and
	// KEP 1A scope (no KEP 1B inFlightLimit).
	validateSet := func(setName string, policies map[string]sourcedObj[*kueuealpha.WalltimePolicy], expectedMode kueuealpha.EnforcementMode) {
		policyList := make([]kueuealpha.WalltimePolicy, 0, len(policies))
		for _, name := range sortedKeys(policies) {
			item := policies[name]
			wp := item.obj
			policyList = append(policyList, *wp)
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
		errs = append(errs, detectPolicyConflictsInBundle(setName, policyList, b)...)
		errs = append(errs, validateNumericPolicyContracts(setName, policies, b)...)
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
	// targets (targetRef and targetSelector), and numeric bounds, differing only
	// in enforcementMode.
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
	switch {
	case wp.Spec.TargetRef == nil && wp.Spec.TargetSelector == nil:
		return fmt.Errorf("%s: WalltimePolicy %q must set exactly one of spec.targetRef or spec.targetSelector", file, wp.Name)
	case wp.Spec.TargetRef != nil && wp.Spec.TargetSelector != nil:
		return fmt.Errorf("%s: WalltimePolicy %q must not set both spec.targetRef and spec.targetSelector", file, wp.Name)
	case wp.Spec.TargetSelector != nil:
		return resolveWalltimeTargetSelector(b, file, wp)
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

func resolveWalltimeTargetSelector(b *recipeBundle, file string, wp *kueuealpha.WalltimePolicy) error {
	sel := wp.Spec.TargetSelector
	if _, err := metav1.LabelSelectorAsSelector(&sel.LabelSelector); err != nil {
		return fmt.Errorf("%s: WalltimePolicy %q has invalid targetSelector: %w", file, wp.Name, err)
	}

	matched := 0
	switch sel.Kind {
	case kueuealpha.PolicyTargetKindCohort:
		for _, name := range sortedKeys(b.cohorts) {
			obj := b.cohorts[name].obj
			ok, err := walltime.MatchesTarget(wp, sel.Kind, "", obj.Name, obj.Labels)
			if err != nil {
				return fmt.Errorf("%s: evaluating WalltimePolicy %q targetSelector: %w", file, wp.Name, err)
			}
			if ok {
				matched++
			}
		}
	case kueuealpha.PolicyTargetKindClusterQueue:
		for _, name := range sortedKeys(b.clusterQ) {
			obj := b.clusterQ[name].obj
			ok, err := walltime.MatchesTarget(wp, sel.Kind, "", obj.Name, obj.Labels)
			if err != nil {
				return fmt.Errorf("%s: evaluating WalltimePolicy %q targetSelector: %w", file, wp.Name, err)
			}
			if ok {
				matched++
			}
		}
	case kueuealpha.PolicyTargetKindLocalQueue:
		for key, item := range b.localQ {
			obj := item.obj
			ok, err := walltime.MatchesTarget(wp, sel.Kind, key.namespace, key.name, obj.Labels)
			if err != nil {
				return fmt.Errorf("%s: evaluating WalltimePolicy %q targetSelector: %w", file, wp.Name, err)
			}
			if ok {
				matched++
			}
		}
	case kueuealpha.PolicyTargetKindWorkloadPriorityClass:
		for _, name := range sortedKeys(b.priorities) {
			obj := b.priorities[name].obj
			ok, err := walltime.MatchesTarget(wp, sel.Kind, "", obj.Name, obj.Labels)
			if err != nil {
				return fmt.Errorf("%s: evaluating WalltimePolicy %q targetSelector: %w", file, wp.Name, err)
			}
			if ok {
				matched++
			}
		}
	default:
		return fmt.Errorf("%s: WalltimePolicy %q has unsupported targetSelector.kind %q", file, wp.Name, sel.Kind)
	}

	if matched == 0 {
		return fmt.Errorf("%s: WalltimePolicy %q targetSelector for %s does not match any declared %s", file, wp.Name, sel.Kind, sel.Kind)
	}
	return nil
}

func detectPolicyConflictsInBundle(setName string, policies []kueuealpha.WalltimePolicy, b *recipeBundle) []error {
	var errs []error
	check := func(kind kueuealpha.PolicyTargetKind, ns, name string, lbls map[string]string) {
		conflict, err := walltime.DetectTargetConflicts(policies, kind, ns, name, lbls)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s policies: evaluating target conflicts for %s %s: %w", setName, kind, name, err))
			return
		}
		if conflict != nil {
			errs = append(errs, fmt.Errorf("%s policies: %s", setName, conflict.Message()))
		}
	}

	for _, name := range sortedKeys(b.cohorts) {
		obj := b.cohorts[name].obj
		check(kueuealpha.PolicyTargetKindCohort, "", obj.Name, obj.Labels)
	}
	for _, name := range sortedKeys(b.clusterQ) {
		obj := b.clusterQ[name].obj
		check(kueuealpha.PolicyTargetKindClusterQueue, "", obj.Name, obj.Labels)
	}
	for key, item := range b.localQ {
		check(kueuealpha.PolicyTargetKindLocalQueue, key.namespace, key.name, item.obj.Labels)
	}
	for _, name := range sortedKeys(b.priorities) {
		obj := b.priorities[name].obj
		check(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", obj.Name, obj.Labels)
	}
	return errs
}

func validateNumericPolicyContracts(setName string, policies map[string]sourcedObj[*kueuealpha.WalltimePolicy], b *recipeBundle) []error {
	var errs []error

	findByTargetRef := func(kind kueuealpha.PolicyTargetKind, name string) *kueuealpha.WalltimePolicy {
		for _, pName := range sortedKeys(policies) {
			wp := policies[pName].obj
			if wp.Spec.TargetRef != nil && wp.Spec.TargetRef.Kind == kind && wp.Spec.TargetRef.Name == name {
				return wp
			}
		}
		return nil
	}

	findByTargetSelector := func(kind kueuealpha.PolicyTargetKind) *kueuealpha.WalltimePolicy {
		for _, pName := range sortedKeys(policies) {
			wp := policies[pName].obj
			if wp.Spec.TargetSelector != nil && wp.Spec.TargetSelector.Kind == kind {
				return wp
			}
		}
		return nil
	}

	// 1. Global Cohort defaults: default 24h (86400s), 14d Cohort safety ceiling
	// (1209600s), grace period 5m (300s), warning lead time 1h (3600s).
	cohortWP := findByTargetRef(kueuealpha.PolicyTargetKindCohort, cernNGTCohortName)
	if cohortWP == nil || cohortWP.Spec.Duration == nil {
		errs = append(errs, fmt.Errorf("%s policies: missing WalltimePolicy targeting Cohort/%s with duration limits", setName, cernNGTCohortName))
	} else {
		d := cohortWP.Spec.Duration
		if d.DefaultSeconds == nil || *d.DefaultSeconds != expectedDefaultSeconds {
			errs = append(errs, fmt.Errorf("%s policy %q: duration.defaultSeconds = %v, want %d (24h)", setName, cohortWP.Name, int32PtrStr(d.DefaultSeconds), expectedDefaultSeconds))
		}
		if d.MaxSeconds == nil || *d.MaxSeconds != expectedCohortCeilingSeconds {
			errs = append(errs, fmt.Errorf("%s policy %q: duration.maxSeconds = %v, want %d (14d Cohort safety ceiling)", setName, cohortWP.Name, int32PtrStr(d.MaxSeconds), expectedCohortCeilingSeconds))
		}
		if d.GracePeriodSeconds == nil || *d.GracePeriodSeconds != expectedGracePeriodSeconds {
			errs = append(errs, fmt.Errorf("%s policy %q: duration.gracePeriodSeconds = %v, want %d (5m)", setName, cohortWP.Name, int32PtrStr(d.GracePeriodSeconds), expectedGracePeriodSeconds))
		}
		if d.WarningLeadTimeSeconds == nil || *d.WarningLeadTimeSeconds != expectedWarningLeadSeconds {
			errs = append(errs, fmt.Errorf("%s policy %q: duration.warningLeadTimeSeconds = %v, want %d (1h)", setName, cohortWP.Name, int32PtrStr(d.WarningLeadTimeSeconds), expectedWarningLeadSeconds))
		}
	}

	// 2. General / t4-gpu tier cap: ClusterQueue targetSelector (ngt-tier NotIn ["b300"])
	// enforcing 7d (604800s) on t4-gpu and any future unlabeled ClusterQueue.
	t4WP := findByTargetSelector(kueuealpha.PolicyTargetKindClusterQueue)
	if t4WP == nil || t4WP.Spec.Duration == nil {
		errs = append(errs, fmt.Errorf("%s policies: missing WalltimePolicy using ClusterQueue targetSelector with duration limits", setName))
	} else {
		if t4WP.Spec.Duration.MaxSeconds == nil || *t4WP.Spec.Duration.MaxSeconds != expectedGeneralCapSeconds {
			errs = append(errs, fmt.Errorf("%s policy %q: duration.maxSeconds = %v, want %d (7d)", setName, t4WP.Name, int32PtrStr(t4WP.Spec.Duration.MaxSeconds), expectedGeneralCapSeconds))
		}
		expectedExpr := metav1.LabelSelectorRequirement{
			Key:      cernNGTTierLabelKey,
			Operator: metav1.LabelSelectorOpNotIn,
			Values:   []string{cernNGTB300TierValue},
		}
		sel := t4WP.Spec.TargetSelector.LabelSelector
		if len(sel.MatchLabels) != 0 || len(sel.MatchExpressions) != 1 || !equality.Semantic.DeepEqual(sel.MatchExpressions[0], expectedExpr) {
			errs = append(errs, fmt.Errorf("%s policy %q: targetSelector.labelSelector must match only %s NotIn [%q], got %+v",
				setName, t4WP.Name, cernNGTTierLabelKey, cernNGTB300TierValue, sel))
		}
		if t4CQ, ok := b.clusterQ[cernNGTGeneralQueueName]; ok {
			if matched, err := walltime.MatchesTarget(t4WP, kueuealpha.PolicyTargetKindClusterQueue, "", t4CQ.obj.Name, t4CQ.obj.Labels); err != nil || !matched {
				errs = append(errs, fmt.Errorf("%s policy %q: targetSelector must match ClusterQueue/%s (matched=%v, err=%v)", setName, t4WP.Name, cernNGTGeneralQueueName, matched, err))
			}
		}
		if b300CQ, ok := b.clusterQ[cernNGTB300QueueName]; ok {
			if matched, err := walltime.MatchesTarget(t4WP, kueuealpha.PolicyTargetKindClusterQueue, "", b300CQ.obj.Name, b300CQ.obj.Labels); err != nil || matched {
				errs = append(errs, fmt.Errorf("%s policy %q: targetSelector must NOT match ClusterQueue/%s (matched=%v, err=%v)", setName, t4WP.Name, cernNGTB300QueueName, matched, err))
			}
		}
		if matched, err := walltime.MatchesTarget(t4WP, kueuealpha.PolicyTargetKindClusterQueue, "", "future-unlabeled-cq", nil); err != nil || !matched {
			errs = append(errs, fmt.Errorf("%s policy %q: targetSelector must match future unlabeled ClusterQueue (matched=%v, err=%v)", setName, t4WP.Name, matched, err))
		}
	}

	// 3. Scarce b300-gpu tier cap: 3d (259200s).
	b300WP := findByTargetRef(kueuealpha.PolicyTargetKindClusterQueue, cernNGTB300QueueName)
	if b300WP == nil || b300WP.Spec.Duration == nil {
		errs = append(errs, fmt.Errorf("%s policies: missing WalltimePolicy targeting ClusterQueue/%s with duration limits", setName, cernNGTB300QueueName))
	} else if b300WP.Spec.Duration.MaxSeconds == nil || *b300WP.Spec.Duration.MaxSeconds != expectedB300CapSeconds {
		errs = append(errs, fmt.Errorf("%s policy %q: duration.maxSeconds = %v, want %d (3d)", setName, b300WP.Name, int32PtrStr(b300WP.Spec.Duration.MaxSeconds), expectedB300CapSeconds))
	}

	// 4. Exception tier: 14d (1209600s) with overridePartitionMax: Allow.
	excWP := findByTargetRef(kueuealpha.PolicyTargetKindWorkloadPriorityClass, cernNGTExceptionQoSName)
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
