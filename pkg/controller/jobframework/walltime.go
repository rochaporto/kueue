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

package jobframework

import (
	"context"
	"fmt"
	"strconv"
	"time"

	apivalidation "k8s.io/apimachinery/pkg/api/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/walltime"
	"sigs.k8s.io/kueue/pkg/workload"
)

const walltimeDefaultedByAnnotation = "kueue.x-k8s.io/walltime-defaulted-by"

// ApplyDefaultWalltime injects the most specific Enforce WalltimePolicy's duration.default
// onto the job when the user omitted both walltime labels. Under Audit mode it never mutates.
func ApplyDefaultWalltime(ctx context.Context, k8sClient client.Reader, job GenericJob) error {
	if job == nil {
		return nil
	}
	return ApplyDefaultWalltimeForObject(ctx, k8sClient, job.Object())
}

// ApplyDefaultWalltimeForObject injects the most specific Enforce WalltimePolicy's
// duration.default onto obj when the user omitted both walltime labels.
// Under Audit mode it never mutates.
func ApplyDefaultWalltimeForObject(ctx context.Context, k8sClient client.Reader, obj client.Object) error {
	if !features.Enabled(features.WalltimePolicy) || k8sClient == nil || obj == nil {
		return nil
	}
	lbls := obj.GetLabels()
	if _, hasWalltime := lbls[constants.WalltimeLabel]; hasWalltime {
		return nil
	}
	if _, hasMaxExec := lbls[constants.MaxExecTimeSecondsLabel]; hasMaxExec {
		return nil
	}

	eff, err := resolveEffectiveWalltimeForObject(ctx, k8sClient, obj)
	if err != nil || eff == nil || eff.Default == nil {
		return err
	}

	// Never mutate when a policy conflict exists at any enforced tier.
	for _, c := range eff.Conflicts {
		if c.Enforced {
			return nil
		}
	}

	secs := int32(eff.Default.Duration / time.Second)
	if secs <= 0 {
		return nil
	}
	if lbls == nil {
		lbls = make(map[string]string, 1)
	}
	lbls[constants.MaxExecTimeSecondsLabel] = strconv.Itoa(int(secs))
	obj.SetLabels(lbls)

	ann := obj.GetAnnotations()
	if ann == nil {
		ann = make(map[string]string, 1)
	}
	ann[walltimeDefaultedByAnnotation] = fmt.Sprintf("%s policy %s", eff.Default.Source.TargetKind, eff.Default.Source.PolicyName)
	obj.SetAnnotations(ann)

	metrics.ReportWalltimePolicyDecision(eff.Default.Source.PolicyName, string(kueue.EnforcementModeEnforce), "default", "DefaultApplied")
	return nil
}

// ValidateJobWalltime runs KEP 1 static WalltimePolicy validation (PolicyConflict,
// Duration.Max, GracePeriod ceiling, and MaxPerJob) and returns AdmissionResponse warnings.
func ValidateJobWalltime(ctx context.Context, k8sClient client.Client, job GenericJob) (admission.Warnings, field.ErrorList, error) {
	if !features.Enabled(features.WalltimePolicy) || k8sClient == nil || job == nil {
		return nil, nil, nil
	}
	var podSets []kueue.PodSet
	if ps, psErr := job.PodSets(ctx, k8sClient); psErr == nil {
		podSets = ps
	}
	return ValidateObjectWalltime(ctx, k8sClient, job.Object(), podSets)
}

// ValidateJobWalltimeOnUpdate enforces KEP 1 static WalltimePolicy constraints on update
// when the job is suspended or when walltime/queue/priority labels change, preventing
// suspended jobs from raising walltime past duration.max or maxPerJob while keeping
// running jobs updatable (e.g., for eviction or finalizer removal).
func ValidateJobWalltimeOnUpdate(ctx context.Context, k8sClient client.Client, oldJob, newJob GenericJob) (admission.Warnings, field.ErrorList, error) {
	if !features.Enabled(features.WalltimePolicy) || k8sClient == nil || oldJob == nil || newJob == nil {
		return nil, nil, nil
	}
	if !newJob.IsSuspended() && !walltimeRelevantLabelsChanged(oldJob.Object(), newJob.Object()) {
		return nil, nil, nil
	}
	return ValidateJobWalltime(ctx, k8sClient, newJob)
}

// ValidateObjectWalltime runs KEP 1 static WalltimePolicy validation (label syntax/dual-label
// check for non-GenericJob integrations, PolicyConflict, Duration.Max, GracePeriod ceiling,
// and MaxPerJob) for any client.Object and its PodSets.
func ValidateObjectWalltime(ctx context.Context, k8sClient client.Reader, obj client.Object, podSets []kueue.PodSet) (admission.Warnings, field.ErrorList, error) {
	if !features.Enabled(features.WalltimePolicy) || k8sClient == nil || obj == nil {
		return nil, nil, nil
	}
	eff, err := resolveEffectiveWalltimeForObject(ctx, k8sClient, obj)
	if err != nil || eff == nil {
		return nil, nil, err
	}

	reqSecs, sourceLabel, parseErr := walltime.ParseObjectWalltimeLabels(obj)
	if parseErr != nil {
		// Syntax / dual-label errors are already reported by validateCreateForMaxExecTime
		// for GenericJob webhooks; report them here for non-GenericJob integrations if needed.
		return nil, nil, nil
	}

	labelPath := maxExecTimeLabelPath
	if sourceLabel == constants.WalltimeLabel {
		labelPath = walltimeLabelPath
	}

	valRes := walltime.ValidateStaticLimits(eff, reqSecs, podSets, labelPath)
	warnings := admission.Warnings(valRes.Warnings)

	// Emit AdmissionResponse warning if DefaultTime was injected during mutation.
	if defaultedBy := obj.GetAnnotations()[walltimeDefaultedByAnnotation]; defaultedBy != "" && reqSecs != nil {
		dur := time.Duration(*reqSecs) * time.Second
		if eff.Max != nil {
			warnings = append(warnings, fmt.Sprintf(
				"no walltime specified; applied default %s (%ds) from %s (max: %s).",
				walltime.FormatDuration(dur), *reqSecs, defaultedBy, walltime.FormatDuration(eff.Max.Duration),
			))
		} else {
			warnings = append(warnings, fmt.Sprintf(
				"no walltime specified; applied default %s (%ds) from %s.",
				walltime.FormatDuration(dur), *reqSecs, defaultedBy,
			))
		}
	}

	for _, d := range valRes.Decisions {
		metrics.ReportWalltimePolicyDecision(d.Policy, string(d.Mode), d.Action, d.Reason)
	}

	return warnings, valRes.Errors, nil
}

// ValidateObjectWalltimeLabels validates walltime label syntax and dual-label conflicts
// for non-GenericJob integrations (Deployment, StatefulSet, LeaderWorkerSet, DisaggregatedSet).
func ValidateObjectWalltimeLabels(obj client.Object) field.ErrorList {
	if !features.Enabled(features.WalltimePolicy) || obj == nil {
		return nil
	}
	_, sourceLabel, err := walltime.ParseObjectWalltimeLabels(obj)
	if err != nil {
		path := maxExecTimeLabelPath
		val := obj.GetLabels()[constants.MaxExecTimeSecondsLabel]
		if sourceLabel == constants.WalltimeLabel {
			path = walltimeLabelPath
			val = obj.GetLabels()[constants.WalltimeLabel]
		}
		return field.ErrorList{field.Invalid(path, val, err.Error())}
	}
	return nil
}

// ValidateObjectWalltimeOnUpdate validates walltime labels and policies on update for
// non-GenericJob integrations when suspended or when walltime/queue/priority labels change.
// When immutableWhenRunning is true (StatefulSet, LeaderWorkerSet, DisaggregatedSet),
// modifying walltime labels while !isSuspended is rejected as immutable.
func ValidateObjectWalltimeOnUpdate(
	ctx context.Context,
	k8sClient client.Reader,
	oldObj, newObj client.Object,
	podSets []kueue.PodSet,
	isSuspended bool,
	immutableWhenRunning bool,
) (admission.Warnings, field.ErrorList, error) {
	if !features.Enabled(features.WalltimePolicy) || oldObj == nil || newObj == nil {
		return nil, nil, nil
	}
	if immutableWhenRunning && !isSuspended {
		var errs field.ErrorList
		oldMax, oldMaxFound := oldObj.GetLabels()[constants.MaxExecTimeSecondsLabel]
		newMax, newMaxFound := newObj.GetLabels()[constants.MaxExecTimeSecondsLabel]
		if oldMaxFound != newMaxFound || oldMax != newMax {
			errs = append(errs, field.Invalid(maxExecTimeLabelPath, newMax, apivalidation.FieldImmutableErrorMsg))
		}
		oldWT, oldWTFound := oldObj.GetLabels()[constants.WalltimeLabel]
		newWT, newWTFound := newObj.GetLabels()[constants.WalltimeLabel]
		if oldWTFound != newWTFound || oldWT != newWT {
			errs = append(errs, field.Invalid(walltimeLabelPath, newWT, apivalidation.FieldImmutableErrorMsg))
		}
		if len(errs) > 0 {
			return nil, errs, nil
		}
	}
	if !isSuspended && !walltimeRelevantLabelsChanged(oldObj, newObj) {
		return nil, nil, nil
	}
	if errs := ValidateObjectWalltimeLabels(newObj); len(errs) > 0 {
		return nil, errs, nil
	}
	if k8sClient == nil {
		return nil, nil, nil
	}
	return ValidateObjectWalltime(ctx, k8sClient, newObj, podSets)
}

// SyncMaximumExecutionTimeSeconds synchronizes Workload.Spec.MaximumExecutionTimeSeconds
// from obj's walltime labels while the Workload does not hold a quota reservation.
// Returns true if wl was modified.
func SyncMaximumExecutionTimeSeconds(obj client.Object, wl *kueue.Workload) bool {
	if !features.Enabled(features.WalltimePolicy) || obj == nil || wl == nil || workload.HasQuotaReservation(wl) {
		return false
	}
	desired := MaximumExecutionTimeSecondsForObject(obj)
	if ptr.Equal(wl.Spec.MaximumExecutionTimeSeconds, desired) {
		return false
	}
	wl.Spec.MaximumExecutionTimeSeconds = desired
	return true
}

func walltimeRelevantLabelsChanged(oldObj, newObj client.Object) bool {
	oldL := oldObj.GetLabels()
	newL := newObj.GetLabels()
	for _, key := range []string{
		constants.WalltimeLabel,
		constants.MaxExecTimeSecondsLabel,
		constants.QueueLabel,
		constants.WorkloadPriorityClassLabel,
	} {
		if oldL[key] != newL[key] {
			return true
		}
	}
	return false
}

func resolveEffectiveWalltimeForObject(ctx context.Context, k8sClient client.Reader, obj client.Object) (*walltime.EffectivePolicy, error) {
	policies, err := walltime.ListPoliciesFromClient(ctx, k8sClient)
	if err != nil || len(policies) == 0 {
		return nil, err
	}
	hierarchy, err := walltime.BuildHierarchyFromClient(
		ctx,
		k8sClient,
		obj.GetNamespace(),
		QueueNameForObject(obj),
		WorkloadPriorityClassName(obj),
	)
	if err != nil {
		return nil, err
	}
	return walltime.ResolveEffectivePolicy(policies, hierarchy), nil
}
