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

package util

import (
	"maps"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
)

// WalltimePolicyWrapper wraps a WalltimePolicy for fluent construction in tests.
type WalltimePolicyWrapper struct {
	kueuealpha.WalltimePolicy
}

// MakeWalltimePolicy creates a wrapper for a cluster-scoped WalltimePolicy.
func MakeWalltimePolicy(name string) *WalltimePolicyWrapper {
	return &WalltimePolicyWrapper{
		WalltimePolicy: kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{
				Name: name,
			},
		},
	}
}

// Obj returns the inner WalltimePolicy.
func (w *WalltimePolicyWrapper) Obj() *kueuealpha.WalltimePolicy {
	return &w.WalltimePolicy
}

// Clone returns a deep copy of the wrapper.
func (w *WalltimePolicyWrapper) Clone() *WalltimePolicyWrapper {
	return &WalltimePolicyWrapper{
		WalltimePolicy: *w.DeepCopy(),
	}
}

// Generation sets metadata.generation.
func (w *WalltimePolicyWrapper) Generation(num int64) *WalltimePolicyWrapper {
	w.ObjectMeta.Generation = num
	return w
}

// Label sets a single metadata label.
func (w *WalltimePolicyWrapper) Label(k, v string) *WalltimePolicyWrapper {
	if w.ObjectMeta.Labels == nil {
		w.ObjectMeta.Labels = make(map[string]string)
	}
	w.ObjectMeta.Labels[k] = v
	return w
}

// Labels replaces metadata.labels with a copy of labels.
func (w *WalltimePolicyWrapper) Labels(labels map[string]string) *WalltimePolicyWrapper {
	if labels == nil {
		w.ObjectMeta.Labels = nil
		return w
	}
	w.ObjectMeta.Labels = maps.Clone(labels)
	return w
}

// Annotation sets a single metadata annotation.
func (w *WalltimePolicyWrapper) Annotation(k, v string) *WalltimePolicyWrapper {
	if w.ObjectMeta.Annotations == nil {
		w.ObjectMeta.Annotations = make(map[string]string)
	}
	w.ObjectMeta.Annotations[k] = v
	return w
}

// Annotations replaces metadata.annotations with a copy of annotations.
func (w *WalltimePolicyWrapper) Annotations(annotations map[string]string) *WalltimePolicyWrapper {
	if annotations == nil {
		w.ObjectMeta.Annotations = nil
		return w
	}
	w.ObjectMeta.Annotations = maps.Clone(annotations)
	return w
}

// EnforcementMode sets spec.enforcementMode.
func (w *WalltimePolicyWrapper) EnforcementMode(mode kueuealpha.EnforcementMode) *WalltimePolicyWrapper {
	w.Spec.EnforcementMode = ptr.To(mode)
	return w
}

// TargetRef sets spec.targetRef for a cluster-scoped target (Cohort, ClusterQueue, WorkloadPriorityClass).
func (w *WalltimePolicyWrapper) TargetRef(kind kueuealpha.PolicyTargetKind, name string) *WalltimePolicyWrapper {
	w.Spec.TargetRef = &kueuealpha.PolicyTargetReference{
		Kind: kind,
		Name: name,
	}
	return w
}

// TargetRefWithNamespace sets spec.targetRef with an explicit namespace (required for LocalQueue targets).
func (w *WalltimePolicyWrapper) TargetRefWithNamespace(kind kueuealpha.PolicyTargetKind, namespace, name string) *WalltimePolicyWrapper {
	w.Spec.TargetRef = &kueuealpha.PolicyTargetReference{
		Kind:      kind,
		Namespace: ptr.To(namespace),
		Name:      name,
	}
	return w
}

// TargetSelector sets spec.targetSelector with a deep copy of selector.
func (w *WalltimePolicyWrapper) TargetSelector(kind kueuealpha.PolicyTargetKind, selector metav1.LabelSelector) *WalltimePolicyWrapper {
	copied := selector.DeepCopy()
	w.Spec.TargetSelector = &kueuealpha.PolicyTargetSelector{
		Kind:          kind,
		LabelSelector: *copied,
	}
	return w
}

// TargetSelectorMatchLabels sets spec.targetSelector using matchLabels.
func (w *WalltimePolicyWrapper) TargetSelectorMatchLabels(kind kueuealpha.PolicyTargetKind, matchLabels map[string]string) *WalltimePolicyWrapper {
	return w.TargetSelector(kind, metav1.LabelSelector{
		MatchLabels: maps.Clone(matchLabels),
	})
}

// Duration replaces spec.duration with a deep copy of d.
func (w *WalltimePolicyWrapper) Duration(d *kueuealpha.DurationLimits) *WalltimePolicyWrapper {
	if d == nil {
		w.Spec.Duration = nil
		return w
	}
	w.Spec.Duration = d.DeepCopy()
	return w
}

func (w *WalltimePolicyWrapper) ensureDuration() *kueuealpha.DurationLimits {
	if w.Spec.Duration == nil {
		w.Spec.Duration = &kueuealpha.DurationLimits{}
	}
	return w.Spec.Duration
}

// DefaultSeconds sets spec.duration.defaultSeconds.
func (w *WalltimePolicyWrapper) DefaultSeconds(seconds int32) *WalltimePolicyWrapper {
	w.ensureDuration().DefaultSeconds = ptr.To(seconds)
	return w
}

// MaxSeconds sets spec.duration.maxSeconds.
func (w *WalltimePolicyWrapper) MaxSeconds(seconds int32) *WalltimePolicyWrapper {
	w.ensureDuration().MaxSeconds = ptr.To(seconds)
	return w
}

// GracePeriodSeconds sets spec.duration.gracePeriodSeconds.
func (w *WalltimePolicyWrapper) GracePeriodSeconds(seconds int32) *WalltimePolicyWrapper {
	w.ensureDuration().GracePeriodSeconds = ptr.To(seconds)
	return w
}

// WarningLeadTimeSeconds sets spec.duration.warningLeadTimeSeconds.
func (w *WalltimePolicyWrapper) WarningLeadTimeSeconds(seconds int32) *WalltimePolicyWrapper {
	w.ensureDuration().WarningLeadTimeSeconds = ptr.To(seconds)
	return w
}

// OverridePartitionMax sets spec.duration.overridePartitionMax.
func (w *WalltimePolicyWrapper) OverridePartitionMax(policy kueuealpha.PartitionMaxOverridePolicy) *WalltimePolicyWrapper {
	w.ensureDuration().OverridePartitionMax = ptr.To(policy)
	return w
}

// MaxPerJob appends a per-job resource-time limit entry to spec.maxPerJob.
func (w *WalltimePolicyWrapper) MaxPerJob(name corev1.ResourceName, limitSeconds int64) *WalltimePolicyWrapper {
	w.Spec.MaxPerJob = append(w.Spec.MaxPerJob, kueuealpha.ResourceTimeLimit{
		Name:         name,
		LimitSeconds: limitSeconds,
	})
	return w
}

// MaxPerJobLimits replaces spec.maxPerJob with a copy of limits.
func (w *WalltimePolicyWrapper) MaxPerJobLimits(limits ...kueuealpha.ResourceTimeLimit) *WalltimePolicyWrapper {
	if len(limits) == 0 {
		w.Spec.MaxPerJob = nil
		return w
	}
	copied := make([]kueuealpha.ResourceTimeLimit, len(limits))
	copy(copied, limits)
	w.Spec.MaxPerJob = copied
	return w
}

// InFlightLimit appends an in-flight resource-time limit entry to spec.inFlightLimit.
func (w *WalltimePolicyWrapper) InFlightLimit(name corev1.ResourceName, limitSeconds int64) *WalltimePolicyWrapper {
	w.Spec.InFlightLimit = append(w.Spec.InFlightLimit, kueuealpha.ResourceTimeLimit{
		Name:         name,
		LimitSeconds: limitSeconds,
	})
	return w
}

// InFlightLimits replaces spec.inFlightLimit with a copy of limits.
func (w *WalltimePolicyWrapper) InFlightLimits(limits ...kueuealpha.ResourceTimeLimit) *WalltimePolicyWrapper {
	if len(limits) == 0 {
		w.Spec.InFlightLimit = nil
		return w
	}
	copied := make([]kueuealpha.ResourceTimeLimit, len(limits))
	copy(copied, limits)
	w.Spec.InFlightLimit = copied
	return w
}

// Condition sets or updates a status condition on the WalltimePolicy.
func (w *WalltimePolicyWrapper) Condition(cond metav1.Condition) *WalltimePolicyWrapper {
	apimeta.SetStatusCondition(&w.Status.Conditions, cond)
	return w
}

// MatchedTargets sets status.matchedTargets.
func (w *WalltimePolicyWrapper) MatchedTargets(count int32) *WalltimePolicyWrapper {
	w.Status.MatchedTargets = ptr.To(count)
	return w
}

// ConflictingTargets replaces status.conflictingTargets with a copy of targets.
func (w *WalltimePolicyWrapper) ConflictingTargets(targets ...string) *WalltimePolicyWrapper {
	if len(targets) == 0 {
		w.Status.ConflictingTargets = nil
		return w
	}
	copied := make([]string, len(targets))
	copy(copied, targets)
	w.Status.ConflictingTargets = copied
	return w
}
