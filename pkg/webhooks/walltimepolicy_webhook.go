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
	"context"

	metav1validation "k8s.io/apimachinery/pkg/apis/meta/v1/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/util/roletracker"
)

type WalltimePolicyWebhook struct{}

func setupWebhookForWalltimePolicy(mgr ctrl.Manager, roleTracker *roletracker.RoleTracker) error {
	wh := &WalltimePolicyWebhook{}
	return ctrl.NewWebhookManagedBy(mgr, &kueue.WalltimePolicy{}).
		WithDefaulter(wh).
		WithValidator(wh).
		WithLogConstructor(roletracker.WebhookLogConstructor(roleTracker)).
		Complete()
}

// +kubebuilder:webhook:path=/mutate-kueue-x-k8s-io-v1beta2-walltimepolicy,mutating=true,failurePolicy=fail,sideEffects=None,groups=kueue.x-k8s.io,resources=walltimepolicies,verbs=create;update,versions=v1beta2,name=mwalltimepolicy.kb.io,admissionReviewVersions=v1

var _ admission.Defaulter[*kueue.WalltimePolicy] = &WalltimePolicyWebhook{}

func (w *WalltimePolicyWebhook) Default(_ context.Context, wp *kueue.WalltimePolicy) error {
	if wp.Spec.EnforcementMode == "" {
		wp.Spec.EnforcementMode = kueue.EnforcementModeEnforce
	}
	return nil
}

// +kubebuilder:webhook:path=/validate-kueue-x-k8s-io-v1beta2-walltimepolicy,mutating=false,failurePolicy=fail,sideEffects=None,groups=kueue.x-k8s.io,resources=walltimepolicies,verbs=create;update,versions=v1beta2,name=vwalltimepolicy.kb.io,admissionReviewVersions=v1

var _ admission.Validator[*kueue.WalltimePolicy] = &WalltimePolicyWebhook{}

func (w *WalltimePolicyWebhook) ValidateCreate(_ context.Context, wp *kueue.WalltimePolicy) (admission.Warnings, error) {
	return nil, ValidateWalltimePolicy(wp).ToAggregate()
}

func (w *WalltimePolicyWebhook) ValidateUpdate(_ context.Context, _, newWP *kueue.WalltimePolicy) (admission.Warnings, error) {
	return nil, ValidateWalltimePolicy(newWP).ToAggregate()
}

func (w *WalltimePolicyWebhook) ValidateDelete(_ context.Context, _ *kueue.WalltimePolicy) (admission.Warnings, error) {
	return nil, nil
}

var validPolicyTargetKinds = []string{
	string(kueue.PolicyTargetKindCohort),
	string(kueue.PolicyTargetKindClusterQueue),
	string(kueue.PolicyTargetKindLocalQueue),
	string(kueue.PolicyTargetKindWorkloadPriorityClass),
}

// ValidateWalltimePolicy validates a WalltimePolicy specification according to KEP 1 invariants.
func ValidateWalltimePolicy(wp *kueue.WalltimePolicy) field.ErrorList {
	var allErrs field.ErrorList
	specPath := field.NewPath("spec")

	// EnforcementMode
	if wp.Spec.EnforcementMode != "" &&
		wp.Spec.EnforcementMode != kueue.EnforcementModeAudit &&
		wp.Spec.EnforcementMode != kueue.EnforcementModeEnforce {
		allErrs = append(allErrs, field.NotSupported(
			specPath.Child("enforcementMode"),
			wp.Spec.EnforcementMode,
			[]string{string(kueue.EnforcementModeAudit), string(kueue.EnforcementModeEnforce)},
		))
	}

	// TargetRef vs TargetSelector (exactly one required)
	hasRef := wp.Spec.TargetRef != nil
	hasSel := wp.Spec.TargetSelector != nil
	if hasRef == hasSel {
		allErrs = append(allErrs, field.Invalid(specPath, "", "exactly one of targetRef or targetSelector must be set"))
	}

	var targetKind kueue.PolicyTargetKind
	if hasRef {
		ref := wp.Spec.TargetRef
		refPath := specPath.Child("targetRef")
		targetKind = ref.Kind
		if !isValidTargetKind(ref.Kind) {
			allErrs = append(allErrs, field.NotSupported(refPath.Child("kind"), ref.Kind, validPolicyTargetKinds))
		}
		if ref.Name == "" {
			allErrs = append(allErrs, field.Required(refPath.Child("name"), "must be non-empty"))
		}
		if ref.Kind == kueue.PolicyTargetKindLocalQueue {
			if ref.Namespace == "" {
				allErrs = append(allErrs, field.Required(refPath.Child("namespace"), "must be set when kind is LocalQueue"))
			}
		} else if ref.Namespace != "" {
			allErrs = append(allErrs, field.Invalid(refPath.Child("namespace"), ref.Namespace, "must be empty for cluster-scoped target kinds"))
		}
	}

	if hasSel {
		sel := wp.Spec.TargetSelector
		selPath := specPath.Child("targetSelector")
		targetKind = sel.Kind
		if !isValidTargetKind(sel.Kind) {
			allErrs = append(allErrs, field.NotSupported(selPath.Child("kind"), sel.Kind, validPolicyTargetKinds))
		}
		if len(sel.MatchLabels) == 0 {
			allErrs = append(allErrs, field.Required(selPath.Child("matchLabels"), "must contain at least one label"))
		} else {
			allErrs = append(allErrs, metav1validation.ValidateLabels(sel.MatchLabels, selPath.Child("matchLabels"))...)
		}
	}

	// Duration validation
	if d := wp.Spec.Duration; d != nil {
		durPath := specPath.Child("duration")
		if d.Default != nil && d.Default.Duration <= 0 {
			allErrs = append(allErrs, field.Invalid(durPath.Child("default"), d.Default.Duration, "must be greater than 0"))
		}
		if d.Max != nil && d.Max.Duration <= 0 {
			allErrs = append(allErrs, field.Invalid(durPath.Child("max"), d.Max.Duration, "must be greater than 0"))
		}
		if d.Default != nil && d.Max != nil && d.Default.Duration > d.Max.Duration {
			allErrs = append(allErrs, field.Invalid(durPath.Child("default"), d.Default.Duration, "must not exceed duration.max"))
		}
		if d.GracePeriod != nil && d.GracePeriod.Duration <= 0 {
			allErrs = append(allErrs, field.Invalid(durPath.Child("gracePeriod"), d.GracePeriod.Duration, "must be greater than 0"))
		}
		if d.WarningLeadTime != nil && d.WarningLeadTime.Duration <= 0 {
			allErrs = append(allErrs, field.Invalid(durPath.Child("warningLeadTime"), d.WarningLeadTime.Duration, "must be greater than 0"))
		}
		if d.WarningLeadTime != nil && d.Max != nil && d.WarningLeadTime.Duration >= d.Max.Duration {
			allErrs = append(allErrs, field.Invalid(durPath.Child("warningLeadTime"), d.WarningLeadTime.Duration, "must be less than duration.max"))
		}
		if d.OverridePartitionMax && targetKind != kueue.PolicyTargetKindWorkloadPriorityClass {
			allErrs = append(allErrs, field.Invalid(
				durPath.Child("overridePartitionMax"),
				d.OverridePartitionMax,
				"can only be true when targeting WorkloadPriorityClass",
			))
		}
	}

	// MaxPerJob & InFlightLimit positive duration check + Duration.Default requirement
	for resName, dur := range wp.Spec.MaxPerJob {
		if dur.Duration <= 0 {
			allErrs = append(allErrs, field.Invalid(specPath.Child("maxPerJob").Key(string(resName)), dur.Duration, "must be greater than 0"))
		}
	}
	for resName, dur := range wp.Spec.InFlightLimit {
		if dur.Duration <= 0 {
			allErrs = append(allErrs, field.Invalid(specPath.Child("inFlightLimit").Key(string(resName)), dur.Duration, "must be greater than 0"))
		}
	}

	// KEP 1 invariant: require Duration.Default whenever MaxPerJob or InFlightLimit is configured,
	// guaranteeing no unbounded workloads bypass resource-time math.
	if (len(wp.Spec.MaxPerJob) > 0 || len(wp.Spec.InFlightLimit) > 0) &&
		(wp.Spec.Duration == nil || wp.Spec.Duration.Default == nil || wp.Spec.Duration.Default.Duration <= 0) {
		allErrs = append(allErrs, field.Required(
			specPath.Child("duration", "default"),
			"must be set when maxPerJob or inFlightLimit is configured",
		))
	}

	return allErrs
}

func isValidTargetKind(k kueue.PolicyTargetKind) bool {
	switch k {
	case kueue.PolicyTargetKindCohort,
		kueue.PolicyTargetKindClusterQueue,
		kueue.PolicyTargetKindLocalQueue,
		kueue.PolicyTargetKindWorkloadPriorityClass:
		return true
	default:
		return false
	}
}
