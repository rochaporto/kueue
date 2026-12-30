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

package jobframework

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apivalidation "k8s.io/apimachinery/pkg/api/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/util/limitrange"
	resourceutil "sigs.k8s.io/kueue/pkg/util/resource"
	walltimeutil "sigs.k8s.io/kueue/pkg/util/walltime"
	"sigs.k8s.io/kueue/pkg/workload"
)

const (
	// walltimeTranslatedAnnotation records the integer seconds written to
	// kueue.x-k8s.io/max-exec-time-seconds when ApplyDefaultWalltime translates
	// kueue.x-k8s.io/walltime. Because WithLosslessDefaulter strips JSON-patch
	// remove operations, keeping kueue.x-k8s.io/walltime and marking the exact
	// translated value allows ValidateWalltimeOnCreate/Update to distinguish
	// webhook translation from a user-supplied dual-label conflict.
	walltimeTranslatedAnnotation = "kueue.x-k8s.io/walltime-translated"

	// walltimeDefaultedAnnotation records the integer seconds injected into
	// kueue.x-k8s.io/max-exec-time-seconds when ApplyDefaultWalltime applies an
	// Enforce DefaultTime policy, enabling ValidateWalltimeOnCreate to surface
	// the AdmissionResponse warning after verifying the value with the Evaluator.
	walltimeDefaultedAnnotation = "kueue.x-k8s.io/walltime-defaulted"
)

var (
	walltimeLabelPath          = labelsPath.Key(constants.WalltimeLabel)
	terminationGracePeriodPath = field.NewPath("spec", "template", "spec", "terminationGracePeriodSeconds")
)

// ApplyDefaultWalltime translates kueue.x-k8s.io/walltime into
// kueue.x-k8s.io/max-exec-time-seconds and injects policy DefaultTime values
// during mutating admission when the WalltimePolicy feature gate is enabled.
//
// Under Audit enforcement mode, ApplyDefaultWalltime performs zero mutations.
// It never mutates PodSpec.terminationGracePeriodSeconds.
func ApplyDefaultWalltime(ctx context.Context, job GenericJob, eval walltimeutil.Evaluator) error {
	if !features.Enabled(features.WalltimePolicy) || job == nil || job.Object() == nil {
		return nil
	}
	if isJobOwnerManagedByKueue(job) {
		return nil
	}

	obj := job.Object()
	labels := obj.GetLabels()
	walltimeVal, hasWalltime := labels[constants.WalltimeLabel]
	maxExecVal, hasMaxExec := labels[constants.MaxExecTimeSecondsLabel]

	var requestedSeconds *int32
	var fromWalltime bool
	if hasWalltime && hasMaxExec {
		if !hasWebhookOwnedMaxExec(obj, maxExecVal) {
			// Clear any inconsistent or spoofed translation marker before deferring
			// the dual-label conflict to ValidateWalltimeOnCreate/Update.
			clearAnnotationValue(obj, walltimeTranslatedAnnotation)
			return nil
		}
		wtSec, _, wtErr := walltimeutil.ResolveWalltimeLabelValues(walltimeVal, true, "", false)
		if wtErr != nil {
			// Defer invalid walltime syntax to validation without mutating the
			// webhook-owned marker.
			return nil
		}
		meSec, _, meErr := walltimeutil.ResolveWalltimeLabelValues("", false, maxExecVal, true)
		if meErr == nil && wtSec != nil && meSec != nil && *wtSec == *meSec {
			// Already consistently translated by the webhook (reinvocation or
			// unchanged UPDATE): no-op and preserve the translation marker.
			return nil
		}
		// max-exec-time-seconds is still webhook-owned while walltime changed
		// (e.g. suspended job updated via kubectl apply/patch): re-translate
		// using the new walltime value.
		requestedSeconds = wtSec
		fromWalltime = true
	} else {
		var err error
		requestedSeconds, fromWalltime, err = walltimeutil.ResolveWalltimeLabelValues(walltimeVal, hasWalltime, maxExecVal, hasMaxExec)
		if err != nil {
			// Defer syntax errors to ValidateWalltimeOnCreate/Update so they
			// surface as structured field.ErrorList admission denials.
			return nil
		}
	}

	if eval == nil {
		if fromWalltime && requestedSeconds != nil {
			setWalltimeMaxExecAndAnnotation(obj, *requestedSeconds, walltimeTranslatedAnnotation)
		}
		if requestedSeconds != nil {
			clearAnnotationValue(obj, walltimeDefaultedAnnotation)
		}
		return nil
	}

	input := buildWalltimeWorkloadInput(job, requestedSeconds)
	res, err := eval.Evaluate(ctx, input)
	if err != nil {
		return fmt.Errorf("evaluating walltime policy: %w", err)
	}

	// Strictly non-destructive Audit mode: zero mutations to labels or annotations.
	if res.EnforcementMode == walltimeutil.EnforcementModeAudit {
		return nil
	}

	if requestedSeconds != nil {
		clearAnnotationValue(obj, walltimeDefaultedAnnotation)
	}

	if fromWalltime && requestedSeconds != nil {
		setWalltimeMaxExecAndAnnotation(obj, *requestedSeconds, walltimeTranslatedAnnotation)
		return nil
	}

	if requestedSeconds == nil && res.DefaultedWalltimeSeconds != nil && *res.DefaultedWalltimeSeconds > 0 {
		setWalltimeMaxExecAndAnnotation(obj, *res.DefaultedWalltimeSeconds, walltimeDefaultedAnnotation)
	}

	return nil
}

// ValidateWalltimeOnCreate validates kueue.x-k8s.io/walltime syntax, dual-label
// conflicts, and applicable WalltimePolicy rules on job creation when the
// WalltimePolicy feature gate is enabled.
//
// In Enforce mode it rejects policy violations and emits AdmissionResponse warnings
// when DefaultTime was applied. In Audit mode it never rejects and surfaces
// audit AdmissionResponse warnings. Policy decisions are recorded in
// kueue_walltime_policy_decisions_total.
func ValidateWalltimeOnCreate(ctx context.Context, job GenericJob, eval walltimeutil.Evaluator) (admission.Warnings, field.ErrorList) {
	if !features.Enabled(features.WalltimePolicy) || job == nil || job.Object() == nil {
		return nil, nil
	}
	if isJobOwnerManagedByKueue(job) {
		return nil, nil
	}

	obj := job.Object()
	requestedSeconds, hasWalltime, defaultedByWebhook, errList := resolveJobWalltimeLabels(obj, true, false)
	if len(errList) > 0 || eval == nil {
		return nil, errList
	}

	var res walltimeutil.EvaluationResult
	var err error

	if defaultedByWebhook && requestedSeconds != nil {
		// Re-evaluate with omitted RequestedWalltimeSeconds so the Evaluator can
		// confirm the DefaultTime value, surface its DefaultTime warning, and still
		// validate gracePeriod / MaxTRESMinsPerJob against the defaulted walltime.
		res, err = eval.Evaluate(ctx, buildWalltimeWorkloadInput(job, nil))
		if err != nil {
			return nil, field.ErrorList{field.InternalError(labelsPath, fmt.Errorf("evaluating walltime policy: %w", err))}
		}
		// Fail closed if the annotation was spoofed or policy default changed and
		// does not match the max-exec-time-seconds label value on the object.
		if res.DefaultedWalltimeSeconds == nil || *res.DefaultedWalltimeSeconds != *requestedSeconds {
			res, err = eval.Evaluate(ctx, buildWalltimeWorkloadInput(job, requestedSeconds))
			if err != nil {
				return nil, field.ErrorList{field.InternalError(labelsPath, fmt.Errorf("evaluating walltime policy: %w", err))}
			}
		}
	} else {
		res, err = eval.Evaluate(ctx, buildWalltimeWorkloadInput(job, requestedSeconds))
		if err != nil {
			return nil, field.ErrorList{field.InternalError(labelsPath, fmt.Errorf("evaluating walltime policy: %w", err))}
		}
	}

	return processWalltimeEvaluationResult(res, hasWalltime)
}

// ValidateWalltimeOnUpdate enforces post-admission immutability of
// kueue.x-k8s.io/walltime, validates walltime label syntax and dual-label
// conflicts, and re-evaluates WalltimePolicy rules when walltime-relevant job
// attributes change while the WalltimePolicy feature gate is enabled.
func ValidateWalltimeOnUpdate(ctx context.Context, oldJob, newJob GenericJob, eval walltimeutil.Evaluator) (admission.Warnings, field.ErrorList) {
	if !features.Enabled(features.WalltimePolicy) || oldJob == nil || newJob == nil || oldJob.Object() == nil || newJob.Object() == nil {
		return nil, nil
	}
	if isJobOwnerManagedByKueue(newJob) {
		return nil, nil
	}

	var allErrs field.ErrorList
	if !newJob.IsSuspended() || !oldJob.IsSuspended() {
		allErrs = append(allErrs, apivalidation.ValidateImmutableField(
			newJob.Object().GetLabels()[constants.WalltimeLabel],
			oldJob.Object().GetLabels()[constants.WalltimeLabel],
			walltimeLabelPath,
		)...)
	}

	oldMaxExec := oldJob.Object().GetLabels()[constants.MaxExecTimeSecondsLabel]
	newMaxExec := newJob.Object().GetLabels()[constants.MaxExecTimeSecondsLabel]
	allowStaleWebhookOwned := hasWebhookOwnedMaxExec(oldJob.Object(), oldMaxExec) && oldMaxExec == newMaxExec

	requestedSeconds, hasWalltime, _, labelErrs := resolveJobWalltimeLabels(newJob.Object(), true, allowStaleWebhookOwned)
	allErrs = append(allErrs, labelErrs...)
	if len(allErrs) > 0 || eval == nil {
		return nil, allErrs
	}

	if !walltimeInputsChanged(oldJob, newJob) {
		return nil, nil
	}

	res, err := eval.Evaluate(ctx, buildWalltimeWorkloadInput(newJob, requestedSeconds))
	if err != nil {
		return nil, field.ErrorList{field.InternalError(labelsPath, fmt.Errorf("evaluating walltime policy: %w", err))}
	}

	warnings, evalErrs := processWalltimeEvaluationResult(res, hasWalltime)
	allErrs = append(allErrs, evalErrs...)
	return warnings, allErrs
}

func isJobOwnerManagedByKueue(job GenericJob) bool {
	owner := metav1.GetControllerOf(job.Object())
	return owner != nil && IsOwnerManagedByKueue(owner)
}

func clearAnnotationValue(obj client.Object, key string) {
	anns := obj.GetAnnotations()
	if anns == nil {
		return
	}
	if _, exists := anns[key]; exists {
		// Overwrite with "" rather than delete so WithLosslessDefaulter
		// (which drops JSON-patch remove operations) preserves the clearing.
		anns[key] = ""
		obj.SetAnnotations(anns)
	}
}

func setWalltimeMaxExecAndAnnotation(obj client.Object, seconds int32, annotationKey string) {
	formatted := strconv.FormatInt(int64(seconds), 10)
	labels := obj.GetLabels()
	if labels == nil {
		labels = make(map[string]string, 1)
	}
	labels[constants.MaxExecTimeSecondsLabel] = formatted
	obj.SetLabels(labels)

	anns := obj.GetAnnotations()
	if anns == nil {
		anns = make(map[string]string, 1)
	}
	anns[annotationKey] = formatted
	obj.SetAnnotations(anns)
}

func hasWebhookOwnedMaxExec(obj client.Object, maxExecVal string) bool {
	anns := obj.GetAnnotations()
	return anns != nil && anns[walltimeTranslatedAnnotation] != "" && anns[walltimeTranslatedAnnotation] == maxExecVal
}

func resolveJobWalltimeLabels(obj client.Object, allowTranslatedPair, allowStaleWebhookOwned bool) (seconds *int32, hasWalltime bool, defaultedByWebhook bool, errs field.ErrorList) {
	labels := obj.GetLabels()
	walltimeVal, hasWT := labels[constants.WalltimeLabel]
	maxExecVal, hasME := labels[constants.MaxExecTimeSecondsLabel]

	if hasWT && hasME && allowTranslatedPair && hasWebhookOwnedMaxExec(obj, maxExecVal) {
		wtSec, _, wtErr := walltimeutil.ResolveWalltimeLabelValues(walltimeVal, true, "", false)
		meSec, _, meErr := walltimeutil.ResolveWalltimeLabelValues("", false, maxExecVal, true)
		if wtErr == nil && meErr == nil && wtSec != nil && meSec != nil && *wtSec == *meSec {
			return wtSec, true, false, nil
		}
		if allowStaleWebhookOwned {
			if wtErr != nil {
				return nil, true, false, field.ErrorList{field.Invalid(walltimeLabelPath, walltimeVal, wtErr.Error())}
			}
			return wtSec, true, false, nil
		}
	}

	resolved, fromWT, err := walltimeutil.ResolveWalltimeLabelValues(walltimeVal, hasWT, maxExecVal, hasME)
	if err != nil {
		if errors.Is(err, walltimeutil.ErrDualLabelConflict) {
			return nil, hasWT, false, field.ErrorList{field.Invalid(walltimeLabelPath, walltimeVal, err.Error())}
		}
		if fromWT {
			return nil, true, false, field.ErrorList{field.Invalid(walltimeLabelPath, walltimeVal, err.Error())}
		}
		return nil, false, false, field.ErrorList{field.Invalid(maxExecTimeLabelPath, maxExecVal, err.Error())}
	}

	if hasME && !hasWT && resolved != nil {
		if anns := obj.GetAnnotations(); anns != nil && anns[walltimeDefaultedAnnotation] == maxExecVal {
			defaultedByWebhook = true
		}
	}

	return resolved, hasWT, defaultedByWebhook, nil
}

func buildWalltimeWorkloadInput(job GenericJob, requestedSeconds *int32) walltimeutil.WorkloadInput {
	maxGrace, totalResources := computePodSetsWalltimeInputs(job.PodSets())

	var reqCopy *int32
	if requestedSeconds != nil {
		v := *requestedSeconds
		reqCopy = &v
	}

	return walltimeutil.WorkloadInput{
		Namespace:                  job.Object().GetNamespace(),
		QueueName:                  QueueName(job),
		PriorityClassName:          workloadPriorityClassName(job),
		RequestedWalltimeSeconds:   reqCopy,
		MaxTerminationGraceSeconds: maxGrace,
		TotalResources:             totalResources,
	}
}

// computePodSetsWalltimeInputs extracts the maximum explicitly configured
// PodSpec.terminationGracePeriodSeconds and summed multi-PodSet resource totals
// without ever mutating the job's PodSpecs.
func computePodSetsWalltimeInputs(podSets []kueue.PodSet) (*int64, corev1.ResourceList) {
	var maxGrace *int64
	var totalResources corev1.ResourceList

	for i := range podSets {
		ps := &podSets[i]
		if ps.Template.Spec.TerminationGracePeriodSeconds != nil {
			grace := *ps.Template.Spec.TerminationGracePeriodSeconds
			if maxGrace == nil || grace > *maxGrace {
				v := grace
				maxGrace = &v
			}
		}

		if ps.Count <= 0 {
			continue
		}

		// Deep-copy PodSpec before adjusting missing requests from limits so the
		// user's job manifest is never mutated.
		specCopy := ps.Template.Spec.DeepCopy()
		workload.UseLimitsAsMissingRequestsInPod(specCopy)
		perPod := limitrange.TotalRequests(specCopy)
		if len(perPod) == 0 {
			continue
		}

		scaled := make(corev1.ResourceList, len(perPod))
		for resName, qty := range perPod {
			if qty.Sign() <= 0 {
				continue
			}
			q := qty.DeepCopy()
			q.Mul(int64(ps.Count))
			scaled[resName] = q
		}
		if len(scaled) > 0 {
			totalResources = resourceutil.MergeResourceListKeepSum(totalResources, scaled)
		}
	}

	return maxGrace, totalResources
}

func processWalltimeEvaluationResult(res walltimeutil.EvaluationResult, hasWalltime bool) (admission.Warnings, field.ErrorList) {
	var warnings admission.Warnings
	seenWarnings := make(map[string]struct{}, len(res.Warnings)+len(res.AuditFindings))
	addWarning := func(msg string) {
		if msg == "" {
			return
		}
		if _, exists := seenWarnings[msg]; exists {
			return
		}
		seenWarnings[msg] = struct{}{}
		warnings = append(warnings, msg)
	}

	for _, w := range res.Warnings {
		addWarning(w)
	}

	// Audit mode: zero rejections; surface warnings and record metrics only.
	if res.EnforcementMode == walltimeutil.EnforcementModeAudit {
		recorded := false
		for _, f := range res.AuditFindings {
			if _, alreadyRaw := seenWarnings[f.Message]; !alreadyRaw {
				addWarning(formatAuditWarning(f))
			}
			action := f.Action
			if action == "" {
				action = walltimeutil.DecisionOutcomeAudit
			}
			metrics.ReportWalltimePolicyDecision(f.PolicyName, walltimeutil.EnforcementModeAudit, action, f.Reason)
			recorded = true
		}
		// Defensive guard: even if an Evaluator populates Violations under Audit
		// mode, convert them to audit warnings and never reject.
		for _, v := range res.Violations {
			if _, alreadyRaw := seenWarnings[v.Message]; !alreadyRaw {
				addWarning(formatAuditViolationWarning(v))
			}
			metrics.ReportWalltimePolicyDecision(v.PolicyName, walltimeutil.EnforcementModeAudit, walltimeutil.DecisionOutcomeAudit, v.Reason)
			recorded = true
		}
		if !recorded && (res.DecisionOutcome != "" || len(warnings) > 0) {
			action := res.DecisionOutcome
			if action == "" {
				action = walltimeutil.DecisionOutcomeAudit
			}
			metrics.ReportWalltimePolicyDecision("", walltimeutil.EnforcementModeAudit, action, "")
		}
		return warnings, nil
	}

	mode := res.EnforcementMode
	if mode == "" {
		mode = walltimeutil.EnforcementModeEnforce
	}

	// Surface any AuditFindings from mixed-mode hierarchies as warnings.
	for _, f := range res.AuditFindings {
		if _, alreadyRaw := seenWarnings[f.Message]; !alreadyRaw {
			addWarning(formatAuditWarning(f))
		}
		action := f.Action
		if action == "" {
			action = walltimeutil.DecisionOutcomeAudit
		}
		metrics.ReportWalltimePolicyDecision(f.PolicyName, walltimeutil.EnforcementModeAudit, action, f.Reason)
	}

	var errs field.ErrorList
	for _, v := range res.Violations {
		errs = append(errs, field.Forbidden(fieldPathForViolation(v, hasWalltime), formatViolationDetail(v)))
		metrics.ReportWalltimePolicyDecision(v.PolicyName, mode, walltimeutil.DecisionOutcomeDeny, v.Reason)
	}

	if len(errs) == 0 {
		switch {
		case res.DefaultedWalltimeSeconds != nil || res.DecisionOutcome == walltimeutil.DecisionOutcomeDefaulted:
			if len(warnings) == 0 && res.DefaultedWalltimeSeconds != nil {
				addWarning(fmt.Sprintf("no walltime specified; applied default %ds from WalltimePolicy", *res.DefaultedWalltimeSeconds))
			}
			metrics.ReportWalltimePolicyDecision("", mode, walltimeutil.DecisionOutcomeDefaulted, "DefaultTime")
		case res.DecisionOutcome == walltimeutil.DecisionOutcomeAllow:
			metrics.ReportWalltimePolicyDecision("", mode, walltimeutil.DecisionOutcomeAllow, "")
		}
	}

	return warnings, errs
}

func formatAuditWarning(f walltimeutil.AuditFinding) string {
	msg := f.Message
	if msg == "" {
		msg = fmt.Sprintf("policy %q audit finding (%s)", f.PolicyName, f.Reason)
	}
	if !strings.HasPrefix(msg, "[Audit]") {
		msg = "[Audit] " + msg
	}
	return msg
}

func formatAuditViolationWarning(v walltimeutil.Violation) string {
	msg := formatViolationDetail(v)
	if !strings.HasPrefix(msg, "[Audit]") {
		msg = "[Audit] " + msg
	}
	return msg
}

func formatViolationDetail(v walltimeutil.Violation) string {
	if v.Message != "" {
		return v.Message
	}
	if v.PolicyName != "" && v.Reason != "" {
		return fmt.Sprintf("walltime policy %q violation (%s)", v.PolicyName, v.Reason)
	}
	if v.Reason != "" {
		return fmt.Sprintf("walltime policy violation (%s)", v.Reason)
	}
	return "walltime policy violation"
}

func fieldPathForViolation(v walltimeutil.Violation, hasWalltime bool) *field.Path {
	switch strings.ToLower(v.Field) {
	case "graceperiod", "graceperiodseconds", "duration.graceperiodseconds", "terminationgraceperiodseconds":
		return terminationGracePeriodPath
	case "policy", "policyconflict":
		return queueNameLabelPath
	default:
		if hasWalltime {
			return walltimeLabelPath
		}
		return maxExecTimeLabelPath
	}
}

func walltimeInputsChanged(oldJob, newJob GenericJob) bool {
	oldLabels := oldJob.Object().GetLabels()
	newLabels := newJob.Object().GetLabels()

	if oldLabels[constants.WalltimeLabel] != newLabels[constants.WalltimeLabel] {
		return true
	}
	if oldLabels[constants.MaxExecTimeSecondsLabel] != newLabels[constants.MaxExecTimeSecondsLabel] {
		return true
	}
	if QueueName(oldJob) != QueueName(newJob) {
		return true
	}
	if workloadPriorityClassName(oldJob) != workloadPriorityClassName(newJob) {
		return true
	}

	oldGrace, oldRes := computePodSetsWalltimeInputs(oldJob.PodSets())
	newGrace, newRes := computePodSetsWalltimeInputs(newJob.PodSets())
	if (oldGrace == nil) != (newGrace == nil) {
		return true
	}
	if oldGrace != nil && newGrace != nil && *oldGrace != *newGrace {
		return true
	}
	return !resourceListsEqual(oldRes, newRes)
}

func resourceListsEqual(a, b corev1.ResourceList) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		vb, ok := b[k]
		if !ok || va.Cmp(vb) != 0 {
			return false
		}
	}
	return true
}
