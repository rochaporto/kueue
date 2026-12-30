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

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1validation "k8s.io/apimachinery/pkg/apis/meta/v1/validation"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	"sigs.k8s.io/kueue/pkg/features"
)

const (
	maxResourceTimeLimitEntries = 64
)

var (
	validEnforcementModes = []string{
		string(kueuealpha.EnforcementModeAudit),
		string(kueuealpha.EnforcementModeEnforce),
	}
	validPolicyTargetKinds = []string{
		string(kueuealpha.PolicyTargetKindCohort),
		string(kueuealpha.PolicyTargetKindClusterQueue),
		string(kueuealpha.PolicyTargetKindLocalQueue),
		string(kueuealpha.PolicyTargetKindWorkloadPriorityClass),
	}
	validPartitionMaxOverrides = []string{
		string(kueuealpha.PartitionMaxOverrideNever),
		string(kueuealpha.PartitionMaxOverrideAllow),
	}
)

// WalltimePolicyWebhook validates WalltimePolicy objects on create and update.
type WalltimePolicyWebhook struct{}

// SetupWalltimePolicyWebhook registers the validating webhook for WalltimePolicy with the manager.
func SetupWalltimePolicyWebhook(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr).
		For(&kueuealpha.WalltimePolicy{}).
		WithValidator(&WalltimePolicyWebhook{}).
		Complete()
}

// +kubebuilder:webhook:path=/validate-kueue-x-k8s-io-v1alpha1-walltimepolicy,mutating=false,failurePolicy=fail,sideEffects=None,groups=kueue.x-k8s.io,resources=walltimepolicies,verbs=create;update,versions=v1alpha1,name=vwalltimepolicy.kb.io,admissionReviewVersions=v1

var _ admission.CustomValidator = &WalltimePolicyWebhook{}

// ValidateCreate implements admission.CustomValidator so a webhook will be registered for the type.
func (w *WalltimePolicyWebhook) ValidateCreate(ctx context.Context, obj runtime.Object) (admission.Warnings, error) {
	wp, ok := obj.(*kueuealpha.WalltimePolicy)
	if !ok || wp == nil {
		return nil, fmt.Errorf("expected a WalltimePolicy object, got %T", obj)
	}
	log := ctrl.LoggerFrom(ctx).WithName("walltimepolicy-webhook")
	log.V(5).Info("Validating WalltimePolicy create", "walltimePolicy", klog.KObj(wp))
	return nil, ValidateWalltimePolicy(wp).ToAggregate()
}

// ValidateUpdate implements admission.CustomValidator so a webhook will be registered for the type.
func (w *WalltimePolicyWebhook) ValidateUpdate(ctx context.Context, oldObj, newObj runtime.Object) (admission.Warnings, error) {
	newWP, ok := newObj.(*kueuealpha.WalltimePolicy)
	if !ok || newWP == nil {
		return nil, fmt.Errorf("expected a WalltimePolicy object, got %T", newObj)
	}
	oldWP, _ := oldObj.(*kueuealpha.WalltimePolicy)
	log := ctrl.LoggerFrom(ctx).WithName("walltimepolicy-webhook")
	log.V(5).Info("Validating WalltimePolicy update", "walltimePolicy", klog.KObj(newWP))
	return nil, ValidateWalltimePolicyUpdate(newWP, oldWP).ToAggregate()
}

// ValidateDelete implements admission.CustomValidator so a webhook will be registered for the type.
func (w *WalltimePolicyWebhook) ValidateDelete(_ context.Context, _ runtime.Object) (admission.Warnings, error) {
	return nil, nil
}

// ValidateWalltimePolicy validates a WalltimePolicy specification and returns all field errors.
func ValidateWalltimePolicy(wp *kueuealpha.WalltimePolicy) field.ErrorList {
	return validateWalltimePolicy(wp, nil)
}

// ValidateWalltimePolicyUpdate validates an update to a WalltimePolicy.
func ValidateWalltimePolicyUpdate(newObj, oldObj *kueuealpha.WalltimePolicy) field.ErrorList {
	return validateWalltimePolicy(newObj, oldObj)
}

func validateWalltimePolicy(wp, oldWP *kueuealpha.WalltimePolicy) field.ErrorList {
	if wp == nil {
		return field.ErrorList{
			field.Required(field.NewPath(""), "walltime policy must not be nil"),
		}
	}

	specPath := field.NewPath("spec")
	if !features.Enabled(features.WalltimePolicy) {
		return field.ErrorList{
			field.Forbidden(specPath, fmt.Sprintf("feature gate %s is not enabled", features.WalltimePolicy)),
		}
	}

	var allErrs field.ErrorList
	spec := &wp.Spec

	allErrs = append(allErrs, validateWalltimePolicyEnforcementMode(spec.EnforcementMode, specPath.Child("enforcementMode"))...)

	targetKind, targetErrs := validateWalltimePolicyTarget(spec, specPath)
	allErrs = append(allErrs, targetErrs...)

	durationPath := specPath.Child("duration")
	if spec.Duration != nil {
		allErrs = append(allErrs, validateWalltimePolicyDuration(spec.Duration, targetKind, durationPath)...)
	}

	allErrs = append(allErrs, validateResourceTimeLimits(spec.MaxPerJob, spec.Duration, specPath.Child("maxPerJob"), durationPath, "maxPerJob")...)
	allErrs = append(allErrs, validateWalltimePolicyInFlightLimit(spec.InFlightLimit, oldWP, spec.Duration, specPath.Child("inFlightLimit"), durationPath)...)

	return allErrs
}

func validateWalltimePolicyEnforcementMode(mode *kueuealpha.EnforcementMode, fldPath *field.Path) field.ErrorList {
	if mode == nil {
		return nil
	}
	switch *mode {
	case kueuealpha.EnforcementModeAudit, kueuealpha.EnforcementModeEnforce:
		return nil
	default:
		return field.ErrorList{
			field.NotSupported(fldPath, *mode, validEnforcementModes),
		}
	}
}

func validateWalltimePolicyTarget(spec *kueuealpha.WalltimePolicySpec, specPath *field.Path) (kueuealpha.PolicyTargetKind, field.ErrorList) {
	var allErrs field.ErrorList

	switch {
	case spec.TargetRef == nil && spec.TargetSelector == nil:
		allErrs = append(allErrs, field.Required(specPath, "exactly one of targetRef or targetSelector must be set"))
		return "", allErrs
	case spec.TargetRef != nil && spec.TargetSelector != nil:
		allErrs = append(allErrs, field.Invalid(specPath, "targetRef,targetSelector", "targetRef and targetSelector are mutually exclusive"))
		allErrs = append(allErrs, validatePolicyTargetReference(spec.TargetRef, specPath.Child("targetRef"))...)
		allErrs = append(allErrs, validatePolicyTargetSelector(spec.TargetSelector, specPath.Child("targetSelector"))...)
		return "", allErrs
	case spec.TargetRef != nil:
		allErrs = append(allErrs, validatePolicyTargetReference(spec.TargetRef, specPath.Child("targetRef"))...)
		return spec.TargetRef.Kind, allErrs
	default:
		allErrs = append(allErrs, validatePolicyTargetSelector(spec.TargetSelector, specPath.Child("targetSelector"))...)
		return spec.TargetSelector.Kind, allErrs
	}
}

func validatePolicyTargetReference(ref *kueuealpha.PolicyTargetReference, fldPath *field.Path) field.ErrorList {
	var allErrs field.ErrorList

	allErrs = append(allErrs, validatePolicyTargetKind(ref.Kind, fldPath.Child("kind"))...)

	namePath := fldPath.Child("name")
	if ref.Name == "" {
		allErrs = append(allErrs, field.Required(namePath, "target name must be specified"))
	} else {
		for _, msg := range validation.IsDNS1123Subdomain(ref.Name) {
			allErrs = append(allErrs, field.Invalid(namePath, ref.Name, msg))
		}
	}

	nsPath := fldPath.Child("namespace")
	switch ref.Kind {
	case kueuealpha.PolicyTargetKindLocalQueue:
		if ref.Namespace == nil || *ref.Namespace == "" {
			allErrs = append(allErrs, field.Required(nsPath, "namespace is required when targeting LocalQueue"))
		} else {
			for _, msg := range validation.IsDNS1123Label(*ref.Namespace) {
				allErrs = append(allErrs, field.Invalid(nsPath, *ref.Namespace, msg))
			}
		}
	case kueuealpha.PolicyTargetKindCohort,
		kueuealpha.PolicyTargetKindClusterQueue,
		kueuealpha.PolicyTargetKindWorkloadPriorityClass:
		if ref.Namespace != nil {
			allErrs = append(allErrs, field.Forbidden(nsPath, fmt.Sprintf("namespace must not be set when targeting cluster-scoped kind %s", ref.Kind)))
		}
	}

	return allErrs
}

func validatePolicyTargetSelector(sel *kueuealpha.PolicyTargetSelector, fldPath *field.Path) field.ErrorList {
	var allErrs field.ErrorList

	allErrs = append(allErrs, validatePolicyTargetKind(sel.Kind, fldPath.Child("kind"))...)
	allErrs = append(allErrs, metav1validation.ValidateLabelSelector(
		&sel.LabelSelector,
		metav1validation.LabelSelectorValidationOptions{},
		fldPath.Child("labelSelector"),
	)...)

	return allErrs
}

func validatePolicyTargetKind(kind kueuealpha.PolicyTargetKind, fldPath *field.Path) field.ErrorList {
	if kind == "" {
		return field.ErrorList{
			field.Required(fldPath, "target kind must be specified"),
		}
	}
	if !isValidPolicyTargetKind(kind) {
		return field.ErrorList{
			field.NotSupported(fldPath, kind, validPolicyTargetKinds),
		}
	}
	return nil
}

func isValidPolicyTargetKind(kind kueuealpha.PolicyTargetKind) bool {
	switch kind {
	case kueuealpha.PolicyTargetKindCohort,
		kueuealpha.PolicyTargetKindClusterQueue,
		kueuealpha.PolicyTargetKindLocalQueue,
		kueuealpha.PolicyTargetKindWorkloadPriorityClass:
		return true
	default:
		return false
	}
}

func validateWalltimePolicyDuration(d *kueuealpha.DurationLimits, targetKind kueuealpha.PolicyTargetKind, fldPath *field.Path) field.ErrorList {
	var allErrs field.ErrorList

	if d.DefaultSeconds != nil && *d.DefaultSeconds <= 0 {
		allErrs = append(allErrs, field.Invalid(fldPath.Child("defaultSeconds"), *d.DefaultSeconds, "must be greater than 0"))
	}
	if d.MaxSeconds != nil && *d.MaxSeconds <= 0 {
		allErrs = append(allErrs, field.Invalid(fldPath.Child("maxSeconds"), *d.MaxSeconds, "must be greater than 0"))
	}
	if d.DefaultSeconds != nil && d.MaxSeconds != nil && *d.DefaultSeconds > 0 && *d.MaxSeconds > 0 && *d.DefaultSeconds > *d.MaxSeconds {
		allErrs = append(allErrs, field.Invalid(
			fldPath.Child("defaultSeconds"),
			*d.DefaultSeconds,
			fmt.Sprintf("must be less than or equal to maxSeconds (%d)", *d.MaxSeconds),
		))
	}
	if d.GracePeriodSeconds != nil && *d.GracePeriodSeconds <= 0 {
		allErrs = append(allErrs, field.Invalid(fldPath.Child("gracePeriodSeconds"), *d.GracePeriodSeconds, "must be greater than 0"))
	}
	if d.WarningLeadTimeSeconds != nil {
		warnPath := fldPath.Child("warningLeadTimeSeconds")
		if *d.WarningLeadTimeSeconds <= 0 {
			allErrs = append(allErrs, field.Invalid(warnPath, *d.WarningLeadTimeSeconds, "must be greater than 0"))
		} else if d.MaxSeconds != nil && *d.MaxSeconds > 0 && *d.WarningLeadTimeSeconds > *d.MaxSeconds {
			allErrs = append(allErrs, field.Invalid(
				warnPath,
				*d.WarningLeadTimeSeconds,
				fmt.Sprintf("must be less than or equal to maxSeconds (%d)", *d.MaxSeconds),
			))
		}
	}

	if d.OverridePartitionMax != nil {
		overridePath := fldPath.Child("overridePartitionMax")
		switch *d.OverridePartitionMax {
		case kueuealpha.PartitionMaxOverrideNever:
			// Valid for all target kinds (also the CRD schema default).
		case kueuealpha.PartitionMaxOverrideAllow:
			if isValidPolicyTargetKind(targetKind) && targetKind != kueuealpha.PolicyTargetKindWorkloadPriorityClass {
				allErrs = append(allErrs, field.Forbidden(
					overridePath,
					"overridePartitionMax=Allow is only permitted when targeting WorkloadPriorityClass",
				))
			}
		default:
			allErrs = append(allErrs, field.NotSupported(overridePath, *d.OverridePartitionMax, validPartitionMaxOverrides))
		}
	}

	return allErrs
}

func validateWalltimePolicyInFlightLimit(
	limits []kueuealpha.ResourceTimeLimit,
	oldWP *kueuealpha.WalltimePolicy,
	duration *kueuealpha.DurationLimits,
	inFlightLimitPath *field.Path,
	durationPath *field.Path,
) field.ErrorList {
	if len(limits) == 0 {
		return nil
	}
	if !features.Enabled(features.InFlightResourceTimeQuotas) {
		if oldWP != nil && apiequality.Semantic.DeepEqual(oldWP.Spec.InFlightLimit, limits) {
			return nil
		}
		return field.ErrorList{
			field.Forbidden(inFlightLimitPath, fmt.Sprintf("feature gate %s is not enabled", features.InFlightResourceTimeQuotas)),
		}
	}
	return validateResourceTimeLimits(limits, duration, inFlightLimitPath, durationPath, "inFlightLimit")
}

func validateResourceTimeLimits(
	limits []kueuealpha.ResourceTimeLimit,
	duration *kueuealpha.DurationLimits,
	limitsPath *field.Path,
	durationPath *field.Path,
	fieldName string,
) field.ErrorList {
	if len(limits) == 0 {
		return nil
	}

	var allErrs field.ErrorList

	// Cross-field invariant: duration.defaultSeconds is required whenever resource-time limits are configured.
	switch {
	case duration == nil:
		allErrs = append(allErrs, field.Required(durationPath, fmt.Sprintf("duration.defaultSeconds must be set when %s is configured", fieldName)))
	case duration.DefaultSeconds == nil:
		allErrs = append(allErrs, field.Required(durationPath.Child("defaultSeconds"), fmt.Sprintf("defaultSeconds must be set when %s is configured", fieldName)))
	}

	if len(limits) > maxResourceTimeLimitEntries {
		allErrs = append(allErrs, field.TooMany(limitsPath, len(limits), maxResourceTimeLimitEntries))
	}

	seen := sets.New[corev1.ResourceName]()
	for i, limit := range limits {
		entryPath := limitsPath.Index(i)
		namePath := entryPath.Child("name")
		if limit.Name == "" {
			allErrs = append(allErrs, field.Required(namePath, "resource name must be specified"))
		} else {
			allErrs = append(allErrs, validateResourceName(limit.Name, namePath)...)
			if seen.Has(limit.Name) {
				allErrs = append(allErrs, field.Duplicate(namePath, limit.Name))
			} else {
				seen.Insert(limit.Name)
			}
		}

		if limit.LimitSeconds <= 0 {
			allErrs = append(allErrs, field.Invalid(entryPath.Child("limitSeconds"), limit.LimitSeconds, "must be greater than 0"))
		}
	}

	return allErrs
}
