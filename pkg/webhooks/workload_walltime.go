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
	"context"
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	apivalidation "k8s.io/apimachinery/pkg/api/validation"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	kueueconstants "sigs.k8s.io/kueue/pkg/constants"
	controllerconsts "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	hierarchywalltime "sigs.k8s.io/kueue/pkg/hierarchy/walltime"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/util/limitrange"
	utilresource "sigs.k8s.io/kueue/pkg/util/resource"
	walltimeutil "sigs.k8s.io/kueue/pkg/util/walltime"
	"sigs.k8s.io/kueue/pkg/workload"
)

const (
	walltimeMetricActionDefault  = "default"
	walltimeMetricActionReject   = "reject"
	walltimeMetricActionConflict = "conflict"
	walltimeMetricActionAudit    = "audit"

	walltimeMetricReasonDefaultTime     = "DefaultTime"
	walltimeMetricReasonPolicyViolation = "PolicyViolation"
	walltimeMetricReasonAuditFinding    = "AuditFinding"
	walltimeMetricReasonInFlightLimit   = "InFlightLimit"

	walltimeUnknownPolicyName = "unknown"

	// walltimeDefaultedAnnotation marks a Workload whose spec.maximumExecutionTimeSeconds
	// was injected by DefaultTime in Default so ValidateCreate can emit the DefaultTime
	// warning and decision metric across separate mutating/validating admission calls.
	walltimeDefaultedAnnotation = "kueue.x-k8s.io/walltime-defaulted"
)

type inFlightPolicyResolver interface {
	ResolveInFlightPolicies(ctx context.Context, namespace, queueName, priorityClassName string) ([]hierarchywalltime.ScopedInFlightPolicy, []hierarchywalltime.PolicyConflict, error)
}

var _ inFlightPolicyResolver = (*hierarchywalltime.Resolver)(nil)

// defaultWorkloadWalltime translates user-provided walltime labels and injects
// policy DefaultTime into Workload.spec.maximumExecutionTimeSeconds when in
// Enforce mode (or when no Audit policy applies to label translation).
// It is strictly non-mutating in Audit mode and never mutates PodSpec fields.
func (w *WorkloadWebhook) defaultWorkloadWalltime(ctx context.Context, wl *kueue.Workload) error {
	if wl.Spec.MaximumExecutionTimeSeconds != nil {
		return nil
	}

	labelSeconds, _, labelErr := resolveWorkloadWalltimeLabels(wl)
	if labelErr != nil {
		// Defer malformed label / dual-label rejection to ValidateCreate so clients
		// receive structured field.Error responses without mutating the Workload.
		return nil
	}

	input := buildWalltimeInput(wl, labelSeconds)
	res, err := w.walltimeEvaluator.Evaluate(ctx, input)
	if err != nil {
		return fmt.Errorf("evaluating walltime policy: %w", err)
	}

	if isAuditResult(res) {
		return nil
	}

	if labelSeconds != nil {
		v := *labelSeconds
		wl.Spec.MaximumExecutionTimeSeconds = &v
		return nil
	}

	if res.EnforcementMode == walltimeutil.EnforcementModeEnforce && res.DefaultedWalltimeSeconds != nil {
		v := *res.DefaultedWalltimeSeconds
		wl.Spec.MaximumExecutionTimeSeconds = &v
		if wl.Annotations == nil {
			wl.Annotations = make(map[string]string)
		}
		wl.Annotations[walltimeDefaultedAnnotation] = strconv.FormatInt(int64(v), 10)
	}

	return nil
}

// validateWorkloadWalltimeCreate enforces walltime label syntax, dual-label
// exclusivity, and policy ceilings on Workload creation, returning warnings
// for DefaultTime injections and Audit findings while recording decision metrics.
func (w *WorkloadWebhook) validateWorkloadWalltimeCreate(ctx context.Context, wl *kueue.Workload) (admission.Warnings, field.ErrorList, error) {
	return w.evaluateWorkloadWalltime(ctx, wl, true)
}

// validateWorkloadWalltimeUpdate enforces post-admission immutability of
// Workload.spec.maximumExecutionTimeSeconds and walltime labels, and re-evaluates
// walltime policies whenever walltime-relevant fields change on update.
func (w *WorkloadWebhook) validateWorkloadWalltimeUpdate(ctx context.Context, oldWL, newWL *kueue.Workload) (admission.Warnings, field.ErrorList, error) {
	if workload.IsAdmitted(oldWL) {
		if immutErrs := validateAdmittedWalltimeImmutability(oldWL, newWL); len(immutErrs) > 0 {
			return nil, immutErrs, nil
		}
	}

	if !walltimeRelevantFieldsChanged(oldWL, newWL) {
		return nil, nil, nil
	}

	return w.evaluateWorkloadWalltime(ctx, newWL, false)
}

func (w *WorkloadWebhook) evaluateWorkloadWalltime(ctx context.Context, wl *kueue.Workload, isCreate bool) (admission.Warnings, field.ErrorList, error) {
	labelSeconds, _, labelErr := resolveWorkloadWalltimeLabels(wl)
	if labelErr != nil {
		return nil, field.ErrorList{labelErr}, nil
	}

	var (
		res walltimeutil.EvaluationResult
		err error
	)
	if isCreate && isPolicyDefaultedWorkload(wl, labelSeconds) {
		res, err = w.walltimeEvaluator.Evaluate(ctx, buildWalltimeInputWithRequested(wl, nil))
		if err != nil {
			return nil, nil, fmt.Errorf("evaluating walltime policy: %w", err)
		}
		// Verify that the current Enforce policy still injects the exact value stored on
		// spec.maximumExecutionTimeSeconds; otherwise re-evaluate the actual spec value
		// fail-closed so a stale or forged annotation can never bypass policy ceilings.
		if res.EnforcementMode != walltimeutil.EnforcementModeEnforce ||
			res.DefaultedWalltimeSeconds == nil ||
			*res.DefaultedWalltimeSeconds != *wl.Spec.MaximumExecutionTimeSeconds {
			res, err = w.walltimeEvaluator.Evaluate(ctx, buildWalltimeInput(wl, labelSeconds))
			if err != nil {
				return nil, nil, fmt.Errorf("evaluating walltime policy: %w", err)
			}
		}
	} else {
		res, err = w.walltimeEvaluator.Evaluate(ctx, buildWalltimeInput(wl, labelSeconds))
		if err != nil {
			return nil, nil, fmt.Errorf("evaluating walltime policy: %w", err)
		}
	}

	inFlightWarnings, inFlightErrs, inFlightRecorded, inFlightErr := w.validateWorkloadInFlightWalltime(ctx, wl, len(res.Violations) > 0)
	if inFlightErr != nil {
		return nil, nil, inFlightErr
	}

	// If spec.maximumExecutionTimeSeconds is nil and rejected by an Enforce inFlightLimit
	// policy, defaulting did not occur; suppress any projected DefaultTime decision/warning
	// from Evaluate while preserving real violations and audit findings.
	if wl.Spec.MaximumExecutionTimeSeconds == nil && len(inFlightErrs) > 0 {
		res.DefaultedWalltimeSeconds = nil
		if res.DecisionOutcome == walltimeutil.DecisionOutcomeDefaulted {
			res.DecisionOutcome = walltimeutil.DecisionOutcomeAllow
		}
		res.Warnings = filterAuditWarningsOnly(res.Warnings)
	}

	recordWalltimePolicyDecisions(res, inFlightRecorded)
	warnings := collectWalltimeWarnings(res, inFlightWarnings)

	if isAuditResult(res) && len(inFlightErrs) == 0 {
		return warnings, nil, nil
	}

	var allErrs field.ErrorList
	for _, v := range res.Violations {
		allErrs = append(allErrs, violationToFieldError(v))
	}
	allErrs = append(allErrs, inFlightErrs...)
	if len(allErrs) == 0 && res.DecisionOutcome == walltimeutil.DecisionOutcomeDeny {
		allErrs = append(allErrs, field.Forbidden(field.NewPath("spec"), "denied by walltime policy"))
	}

	return warnings, allErrs, nil
}

func (w *WorkloadWebhook) validateWorkloadInFlightWalltime(
	ctx context.Context,
	wl *kueue.Workload,
	hasExistingViolations bool,
) (admission.Warnings, field.ErrorList, bool, error) {
	if !features.InFlightResourceTimeQuotasEnabled() || wl.Spec.MaximumExecutionTimeSeconds != nil {
		return nil, nil, false, nil
	}

	resolver, ok := w.walltimeEvaluator.(inFlightPolicyResolver)
	if !ok || resolver == nil {
		return nil, nil, false, nil
	}

	scopedPolicies, conflicts, err := resolver.ResolveInFlightPolicies(
		ctx,
		wl.Namespace,
		workloadQueueNameForWalltime(wl),
		workloadPriorityClassNameForWalltime(wl),
	)
	if err != nil {
		return nil, nil, false, fmt.Errorf("resolving in-flight walltime policies: %w", err)
	}

	var (
		enforcing []hierarchywalltime.ScopedInFlightPolicy
		warnings  admission.Warnings
		allErrs   field.ErrorList
		recorded  bool
	)

	for _, p := range scopedPolicies {
		if len(p.Limits) == 0 {
			continue
		}
		policyName := nonEmptyOrDefault(p.PolicyName, walltimeUnknownPolicyName)
		switch p.EffectiveEnforcementMode() {
		case kueuealpha.EnforcementModeEnforce:
			enforcing = append(enforcing, p)
			metrics.ReportWalltimePolicyDecision(
				policyName,
				walltimeutil.EnforcementModeEnforce,
				walltimeMetricActionReject,
				walltimeMetricReasonInFlightLimit,
			)
			recorded = true
		case kueuealpha.EnforcementModeAudit:
			metrics.ReportWalltimePolicyDecision(
				policyName,
				walltimeutil.EnforcementModeAudit,
				walltimeMetricActionReject,
				walltimeMetricReasonInFlightLimit,
			)
			recorded = true
			scopeDesc := formatInFlightPolicyScope(p.Scope)
			if scopeDesc != "" {
				warnings = append(warnings, fmt.Sprintf(
					"[Audit] spec.maximumExecutionTimeSeconds is not set; governing WalltimePolicy %q (%s) configures inFlightLimit and would reject an unbounded workload under Enforce mode",
					policyName,
					scopeDesc,
				))
			} else {
				warnings = append(warnings, fmt.Sprintf(
					"[Audit] spec.maximumExecutionTimeSeconds is not set; governing WalltimePolicy %q configures inFlightLimit and would reject an unbounded workload under Enforce mode",
					policyName,
				))
			}
		}
	}

	if len(enforcing) > 0 {
		allErrs = append(allErrs, field.Required(
			field.NewPath("spec", "maximumExecutionTimeSeconds"),
			formatEnforcedInFlightLimitError(enforcing),
		))
	}

	if !hasExistingViolations {
		for _, c := range conflicts {
			if c.EffectiveEnforcementMode() == kueuealpha.EnforcementModeEnforce {
				policyLabel := nonEmptyOrDefault(strings.Join(c.PolicyNames, ","), walltimeUnknownPolicyName)
				metrics.ReportWalltimePolicyDecision(
					policyLabel,
					walltimeutil.EnforcementModeEnforce,
					walltimeMetricActionConflict,
					controllerconsts.PolicyConflictCondition,
				)
				recorded = true
				allErrs = append(allErrs, field.Forbidden(field.NewPath("spec"), c.Message()))
			}
		}
	}

	return warnings, allErrs, recorded, nil
}

func formatInFlightPolicyScope(scope hierarchywalltime.InFlightScopeKey) string {
	if scope.Kind != "" && scope.ScopeName() != "" {
		return fmt.Sprintf("%s %q", scope.Kind, scope.ScopeName())
	}
	if scope.Kind != "" {
		return string(scope.Kind)
	}
	return scope.ScopeName()
}

func formatEnforcedInFlightLimitError(policies []hierarchywalltime.ScopedInFlightPolicy) string {
	refs := make([]string, 0, len(policies))
	for _, p := range policies {
		policyName := nonEmptyOrDefault(p.PolicyName, walltimeUnknownPolicyName)
		if scope := formatInFlightPolicyScope(p.Scope); scope != "" {
			refs = append(refs, fmt.Sprintf("%q (%s)", policyName, scope))
		} else {
			refs = append(refs, fmt.Sprintf("%q", policyName))
		}
	}
	if len(refs) == 1 {
		return fmt.Sprintf(
			"must be set because governing WalltimePolicy %s enforces inFlightLimit; set spec.maximumExecutionTimeSeconds (or a walltime label) or ensure policy duration.defaultSeconds defaulting is applied",
			refs[0],
		)
	}
	return fmt.Sprintf(
		"must be set because governing WalltimePolicies %s enforce inFlightLimit; set spec.maximumExecutionTimeSeconds (or a walltime label) or ensure policy duration.defaultSeconds defaulting is applied",
		strings.Join(refs, ", "),
	)
}

func filterAuditWarningsOnly(warnings []string) []string {
	var filtered []string
	for _, w := range warnings {
		if strings.HasPrefix(strings.TrimSpace(w), "[Audit]") {
			filtered = append(filtered, w)
		}
	}
	return filtered
}

func isPolicyDefaultedWorkload(wl *kueue.Workload, labelSeconds *int32) bool {
	if labelSeconds != nil || wl.Spec.MaximumExecutionTimeSeconds == nil {
		return false
	}
	raw, ok := wl.GetAnnotations()[walltimeDefaultedAnnotation]
	if !ok || raw == "" {
		return false
	}
	v, err := strconv.ParseInt(raw, 10, 32)
	return err == nil && int32(v) == *wl.Spec.MaximumExecutionTimeSeconds
}

func resolveWorkloadWalltimeLabels(wl *kueue.Workload) (*int32, bool, *field.Error) {
	labels := wl.GetLabels()
	walltimeVal, hasWalltime := labels[controllerconsts.WalltimeLabel]
	maxExecVal, hasMaxExec := labels[controllerconsts.MaxExecTimeSecondsLabel]

	seconds, fromWalltime, err := walltimeutil.ResolveWalltimeLabelValues(walltimeVal, hasWalltime, maxExecVal, hasMaxExec)
	if err != nil {
		labelsPath := field.NewPath("metadata", "labels")
		if hasWalltime {
			return nil, fromWalltime, field.Invalid(labelsPath.Key(controllerconsts.WalltimeLabel), walltimeVal, err.Error())
		}
		return nil, fromWalltime, field.Invalid(labelsPath.Key(controllerconsts.MaxExecTimeSecondsLabel), maxExecVal, err.Error())
	}

	return seconds, fromWalltime, nil
}

func buildWalltimeInput(wl *kueue.Workload, labelSeconds *int32) walltimeutil.WorkloadInput {
	var requested *int32
	if wl.Spec.MaximumExecutionTimeSeconds != nil {
		v := *wl.Spec.MaximumExecutionTimeSeconds
		requested = &v
	} else if labelSeconds != nil {
		v := *labelSeconds
		requested = &v
	}
	return buildWalltimeInputWithRequested(wl, requested)
}

func buildWalltimeInputWithRequested(wl *kueue.Workload, requested *int32) walltimeutil.WorkloadInput {
	totalResources, maxGrace := aggregatePodSetsWalltimeAttributes(wl.Spec.PodSets)

	return walltimeutil.WorkloadInput{
		Namespace:                  wl.Namespace,
		QueueName:                  workloadQueueNameForWalltime(wl),
		PriorityClassName:          workloadPriorityClassNameForWalltime(wl),
		RequestedWalltimeSeconds:   requested,
		MaxTerminationGraceSeconds: maxGrace,
		TotalResources:             totalResources,
	}
}

func workloadQueueNameForWalltime(wl *kueue.Workload) string {
	if wl.Spec.QueueName != "" {
		return wl.Spec.QueueName
	}
	return wl.GetLabels()[controllerconsts.QueueLabel]
}

func workloadPriorityClassNameForWalltime(wl *kueue.Workload) string {
	if wl.Spec.PriorityClassName != "" {
		if wl.Spec.PriorityClassSource == kueueconstants.PodPriorityClassSource {
			return ""
		}
		return wl.Spec.PriorityClassName
	}
	return wl.GetLabels()[controllerconsts.WorkloadPriorityClassLabel]
}

// aggregatePodSetsWalltimeAttributes computes total requested resources across all
// PodSets (scaled by each PodSet's Count) and the maximum explicitly configured
// PodSpec.TerminationGracePeriodSeconds, without mutating any PodSet or PodSpec.
func aggregatePodSetsWalltimeAttributes(podSets []kueue.PodSet) (corev1.ResourceList, *int64) {
	var totalResources corev1.ResourceList
	var maxGrace *int64

	for i := range podSets {
		ps := &podSets[i]
		if grace := ps.Template.Spec.TerminationGracePeriodSeconds; grace != nil {
			if maxGrace == nil || *grace > *maxGrace {
				v := *grace
				maxGrace = &v
			}
		}

		if ps.Count <= 0 {
			continue
		}

		perPod := podSpecEffectiveRequests(&ps.Template.Spec)
		if len(perPod) == 0 {
			continue
		}

		scaled := make(corev1.ResourceList, len(perPod))
		for name, qty := range perPod {
			scaledQty := scaleQuantity(qty, ps.Count)
			if !scaledQty.IsZero() {
				scaled[name] = scaledQty
			}
		}
		if len(scaled) > 0 {
			totalResources = utilresource.MergeResourceListKeepSum(totalResources, scaled)
		}
	}

	if len(totalResources) == 0 {
		return nil, maxGrace
	}
	return totalResources, maxGrace
}

func podSpecEffectiveRequests(spec *corev1.PodSpec) corev1.ResourceList {
	hasLimits := false
	for i := range spec.Containers {
		if len(spec.Containers[i].Resources.Limits) > 0 {
			hasLimits = true
			break
		}
	}
	if !hasLimits {
		for i := range spec.InitContainers {
			if len(spec.InitContainers[i].Resources.Limits) > 0 {
				hasLimits = true
				break
			}
		}
	}
	if !hasLimits {
		return limitrange.TotalRequests(spec)
	}

	// Copy only the resource-bearing container fields so spec is never mutated
	// while matching Kueue's limits-as-missing-requests semantics.
	podCopy := &corev1.PodSpec{
		Containers:     make([]corev1.Container, len(spec.Containers)),
		InitContainers: make([]corev1.Container, len(spec.InitContainers)),
		Overhead:       spec.Overhead,
	}
	for i := range spec.Containers {
		podCopy.Containers[i].Resources.Requests = utilresource.MergeResourceListKeepFirst(
			spec.Containers[i].Resources.Requests,
			spec.Containers[i].Resources.Limits,
		)
	}
	for i := range spec.InitContainers {
		podCopy.InitContainers[i].RestartPolicy = spec.InitContainers[i].RestartPolicy
		podCopy.InitContainers[i].Resources.Requests = utilresource.MergeResourceListKeepFirst(
			spec.InitContainers[i].Resources.Requests,
			spec.InitContainers[i].Resources.Limits,
		)
	}
	return limitrange.TotalRequests(podCopy)
}

func scaleQuantity(q resource.Quantity, count int32) resource.Quantity {
	if count <= 0 || q.IsZero() {
		return resource.Quantity{}
	}
	if count == 1 {
		return q.DeepCopy()
	}

	var total resource.Quantity
	initialized := false
	base := q.DeepCopy()
	for n := count; n > 0; n >>= 1 {
		if n&1 == 1 {
			if !initialized {
				total = base.DeepCopy()
				initialized = true
			} else {
				total.Add(base)
			}
		}
		if n > 1 {
			base.Add(base)
		}
	}
	return total
}

func isAuditResult(res walltimeutil.EvaluationResult) bool {
	if res.EnforcementMode == walltimeutil.EnforcementModeAudit ||
		res.DecisionOutcome == walltimeutil.DecisionOutcomeAudit {
		return true
	}
	return res.EnforcementMode == "" && res.DecisionOutcome == "" && len(res.AuditFindings) > 0
}

func recordWalltimePolicyDecisions(res walltimeutil.EvaluationResult, externalRecorded bool) {
	audit := isAuditResult(res)
	mode := res.EnforcementMode
	if mode == "" {
		if audit {
			mode = walltimeutil.EnforcementModeAudit
		} else {
			mode = walltimeutil.EnforcementModeEnforce
		}
	}

	recorded := false

	for _, f := range res.AuditFindings {
		policy := nonEmptyOrDefault(f.PolicyName, walltimeUnknownPolicyName)
		action := nonEmptyOrDefault(f.Action, walltimeMetricActionAudit)
		reason := nonEmptyOrDefault(f.Reason, walltimeMetricReasonAuditFinding)
		metrics.ReportWalltimePolicyDecision(policy, walltimeutil.EnforcementModeAudit, action, reason)
		recorded = true
	}

	for _, v := range res.Violations {
		policy := nonEmptyOrDefault(v.PolicyName, walltimeUnknownPolicyName)
		reason := nonEmptyOrDefault(v.Reason, walltimeMetricReasonPolicyViolation)
		action := walltimeMetricActionReject
		if reason == controllerconsts.PolicyConflictCondition {
			action = walltimeMetricActionConflict
		}
		if audit {
			metrics.ReportWalltimePolicyDecision(policy, walltimeutil.EnforcementModeAudit, action, reason)
		} else {
			metrics.ReportWalltimePolicyDecision(policy, mode, action, reason)
		}
		recorded = true
	}

	if res.DefaultedWalltimeSeconds != nil || res.DecisionOutcome == walltimeutil.DecisionOutcomeDefaulted {
		if !audit || !recorded {
			metrics.ReportWalltimePolicyDecision(walltimeUnknownPolicyName, mode, walltimeMetricActionDefault, walltimeMetricReasonDefaultTime)
			recorded = true
		}
	}

	if !recorded && !externalRecorded {
		if audit {
			metrics.ReportWalltimePolicyDecision(walltimeUnknownPolicyName, walltimeutil.EnforcementModeAudit, walltimeMetricActionAudit, walltimeMetricReasonAuditFinding)
		} else if res.DecisionOutcome == walltimeutil.DecisionOutcomeDeny {
			metrics.ReportWalltimePolicyDecision(walltimeUnknownPolicyName, mode, walltimeMetricActionReject, walltimeMetricReasonPolicyViolation)
		}
	}
}

func collectWalltimeWarnings(res walltimeutil.EvaluationResult, extraWarnings admission.Warnings) admission.Warnings {
	var warnings admission.Warnings
	seen := sets.New[string]()
	addWarning := func(msg string) {
		msg = strings.TrimSpace(msg)
		if msg == "" || seen.Has(msg) {
			return
		}
		seen.Insert(msg)
		warnings = append(warnings, msg)
	}

	for _, w := range res.Warnings {
		addWarning(w)
	}

	audit := isAuditResult(res)
	hasWarningContaining := func(substr string) bool {
		if substr == "" {
			return false
		}
		for _, existing := range warnings {
			if strings.Contains(existing, substr) {
				return true
			}
		}
		return false
	}

	for _, f := range res.AuditFindings {
		if f.Message != "" && hasWarningContaining(strings.TrimSpace(f.Message)) {
			continue
		}
		if f.Message == "" && len(res.Warnings) > 0 && (f.PolicyName == "" || hasWarningContaining(f.PolicyName)) {
			continue
		}
		addWarning(formatAuditWarning(f.Message, f.PolicyName, f.Action, f.Reason))
	}

	for _, w := range extraWarnings {
		addWarning(w)
	}

	if audit && len(warnings) == 0 {
		for _, v := range res.Violations {
			addWarning(formatAuditWarning(v.Message, v.PolicyName, walltimeMetricActionReject, v.Reason))
		}
	}

	if len(warnings) == 0 && (res.DefaultedWalltimeSeconds != nil || res.DecisionOutcome == walltimeutil.DecisionOutcomeDefaulted) {
		if res.DefaultedWalltimeSeconds != nil {
			if audit {
				addWarning(fmt.Sprintf("[Audit] no walltime specified; policy would apply default %ds under Enforce mode", *res.DefaultedWalltimeSeconds))
			} else {
				addWarning(fmt.Sprintf("no walltime specified; applied default %ds from walltime policy", *res.DefaultedWalltimeSeconds))
			}
		} else if audit {
			addWarning("[Audit] no walltime specified; policy would apply default walltime under Enforce mode")
		} else {
			addWarning("no walltime specified; applied default walltime from walltime policy")
		}
	}

	if len(warnings) == 0 && audit {
		addWarning("[Audit] walltime policy audit finding recorded")
	}

	return warnings
}

func formatAuditWarning(msg, policyName, action, reason string) string {
	msg = strings.TrimSpace(msg)
	if msg != "" {
		if strings.HasPrefix(msg, "[Audit]") {
			return msg
		}
		return fmt.Sprintf("[Audit] %s", msg)
	}
	policy := nonEmptyOrDefault(policyName, walltimeUnknownPolicyName)
	act := nonEmptyOrDefault(action, walltimeMetricActionAudit)
	if reason != "" {
		return fmt.Sprintf("[Audit] policy %s would %s (%s)", policy, act, reason)
	}
	return fmt.Sprintf("[Audit] policy %s would %s", policy, act)
}

func violationToFieldError(v walltimeutil.Violation) *field.Error {
	fldPath := violationFieldPath(v.Field)
	detail := strings.TrimSpace(v.Message)
	if detail == "" {
		policy := nonEmptyOrDefault(v.PolicyName, walltimeUnknownPolicyName)
		reason := nonEmptyOrDefault(v.Reason, walltimeMetricReasonPolicyViolation)
		detail = fmt.Sprintf("walltime policy violation (policy %q, reason %s)", policy, reason)
	} else if v.PolicyName != "" && !strings.Contains(detail, v.PolicyName) {
		if v.Reason != "" && !strings.Contains(detail, v.Reason) {
			detail = fmt.Sprintf("%s (policy %q, reason %s)", detail, v.PolicyName, v.Reason)
		} else {
			detail = fmt.Sprintf("%s (policy %q)", detail, v.PolicyName)
		}
	}
	return field.Forbidden(fldPath, detail)
}

func violationFieldPath(rawField string) *field.Path {
	switch strings.TrimSpace(rawField) {
	case "duration", "spec.maximumExecutionTimeSeconds", "maximumExecutionTimeSeconds":
		return field.NewPath("spec", "maximumExecutionTimeSeconds")
	case "gracePeriod", "gracePeriodSeconds", "duration.gracePeriodSeconds", "terminationGracePeriodSeconds", "maxPerJob", "resources", "spec.podSets":
		return field.NewPath("spec", "podSets")
	case "", "policyConflict", "policy":
		return field.NewPath("spec")
	default:
		return field.NewPath(rawField)
	}
}

func validateAdmittedWalltimeImmutability(oldWL, newWL *kueue.Workload) field.ErrorList {
	var allErrs field.ErrorList

	if !ptr.Equal(newWL.Spec.MaximumExecutionTimeSeconds, oldWL.Spec.MaximumExecutionTimeSeconds) {
		allErrs = append(allErrs, apivalidation.ValidateImmutableField(
			newWL.Spec.MaximumExecutionTimeSeconds,
			oldWL.Spec.MaximumExecutionTimeSeconds,
			field.NewPath("spec", "maximumExecutionTimeSeconds"),
		)...)
	}

	labelsPath := field.NewPath("metadata", "labels")
	oldLabels := oldWL.GetLabels()
	newLabels := newWL.GetLabels()
	for _, key := range []string{controllerconsts.WalltimeLabel, controllerconsts.MaxExecTimeSecondsLabel} {
		oldVal, oldExists := oldLabels[key]
		newVal, newExists := newLabels[key]
		if oldExists != newExists || oldVal != newVal {
			var oldPtr, newPtr *string
			if oldExists {
				oldPtr = ptr.To(oldVal)
			}
			if newExists {
				newPtr = ptr.To(newVal)
			}
			allErrs = append(allErrs, apivalidation.ValidateImmutableField(
				newPtr,
				oldPtr,
				labelsPath.Key(key),
			)...)
		}
	}

	return allErrs
}

func walltimeRelevantFieldsChanged(oldWL, newWL *kueue.Workload) bool {
	if oldWL.Namespace != newWL.Namespace ||
		oldWL.Spec.QueueName != newWL.Spec.QueueName ||
		workloadPriorityClassNameForWalltime(oldWL) != workloadPriorityClassNameForWalltime(newWL) ||
		!ptr.Equal(oldWL.Spec.MaximumExecutionTimeSeconds, newWL.Spec.MaximumExecutionTimeSeconds) {
		return true
	}

	oldLabels := oldWL.GetLabels()
	newLabels := newWL.GetLabels()
	for _, key := range []string{
		controllerconsts.WalltimeLabel,
		controllerconsts.MaxExecTimeSecondsLabel,
		controllerconsts.QueueLabel,
		controllerconsts.WorkloadPriorityClassLabel,
	} {
		oldVal, oldExists := oldLabels[key]
		newVal, newExists := newLabels[key]
		if oldExists != newExists || oldVal != newVal {
			return true
		}
	}

	oldResources, oldGrace := aggregatePodSetsWalltimeAttributes(oldWL.Spec.PodSets)
	newResources, newGrace := aggregatePodSetsWalltimeAttributes(newWL.Spec.PodSets)
	if !ptr.Equal(oldGrace, newGrace) || !apiequality.Semantic.DeepEqual(oldResources, newResources) {
		return true
	}

	return false
}

func nonEmptyOrDefault(val, fallback string) string {
	if val != "" {
		return val
	}
	return fallback
}
