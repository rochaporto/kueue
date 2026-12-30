/*
Copyright 2024 The Kubernetes Authors.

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

package statefulset

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	apivalidation "k8s.io/apimachinery/pkg/api/validation"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/controller/jobs/pod"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/podset"
	walltimeutil "sigs.k8s.io/kueue/pkg/util/walltime"
)

type Webhook struct {
	client                     client.Client
	manageJobsWithoutQueueName bool
	walltimeEvaluator          walltimeutil.Evaluator
}

func newWebhook(c client.Client, opts ...jobframework.Option) *Webhook {
	options := jobframework.ProcessOptions(opts...)
	return &Webhook{
		client:                     c,
		manageJobsWithoutQueueName: options.ManageJobsWithoutQueueName,
		walltimeEvaluator:          options.WalltimeEvaluator,
	}
}

func SetupWebhook(mgr ctrl.Manager, opts ...jobframework.Option) error {
	wh := newWebhook(mgr.GetClient(), opts...)
	return ctrl.NewWebhookManagedBy(mgr).
		For(&appsv1.StatefulSet{}).
		WithDefaulter(wh).
		WithValidator(wh).
		Complete()
}

// +kubebuilder:webhook:path=/mutate-apps-v1-statefulset,mutating=true,failurePolicy=fail,sideEffects=None,groups="apps",resources=statefulsets,verbs=create,versions=v1,name=mstatefulset.kb.io,admissionReviewVersions=v1

var _ webhook.CustomDefaulter = &Webhook{}

func (wh *Webhook) Default(ctx context.Context, obj runtime.Object) error {
	ss := fromObject(obj)
	log := ctrl.LoggerFrom(ctx).WithName("statefulset-webhook")
	log.V(5).Info("Applying defaults")

	cqLabel, ok := ss.Labels[constants.QueueLabel]
	if !ok {
		return nil
	}

	if ss.Spec.Template.Labels == nil {
		ss.Spec.Template.Labels = make(map[string]string, 2)
	}

	ss.Spec.Template.Labels[constants.QueueLabel] = cqLabel
	ss.Spec.Template.Labels[pod.GroupNameLabel] = GetWorkloadName(ss.Name)

	if ss.Spec.Template.Annotations == nil {
		ss.Spec.Template.Annotations = make(map[string]string, 2)
	}
	ss.Spec.Template.Annotations[pod.GroupTotalCountAnnotation] = fmt.Sprint(ptr.Deref(ss.Spec.Replicas, 1))
	ss.Spec.Template.Annotations[pod.GroupFastAdmissionAnnotation] = "true"

	_, hadMaxExecBefore := ss.Labels[constants.MaxExecTimeSecondsLabel]
	if err := jobframework.ApplyDefaultWalltime(ctx, walltimeAdapter{ss}, wh.walltimeEvaluator); err != nil {
		return err
	}
	if features.Enabled(features.WalltimePolicy) {
		if maxExec, hasMaxExec := ss.Labels[constants.MaxExecTimeSecondsLabel]; hasMaxExec && (!hadMaxExecBefore || ss.Labels[constants.WalltimeLabel] == "") {
			if _, hasTemplateWT := ss.Spec.Template.Labels[constants.WalltimeLabel]; !hasTemplateWT {
				if _, hasTemplateME := ss.Spec.Template.Labels[constants.MaxExecTimeSecondsLabel]; !hasTemplateME {
					ss.Spec.Template.Labels[constants.MaxExecTimeSecondsLabel] = maxExec
				}
			}
		}
	}

	return nil
}

// +kubebuilder:webhook:path=/validate-apps-v1-statefulset,mutating=false,failurePolicy=fail,sideEffects=None,groups="apps",resources=statefulsets,verbs=create;update,versions=v1,name=vstatefulset.kb.io,admissionReviewVersions=v1

var _ webhook.CustomValidator = &Webhook{}

func (wh *Webhook) ValidateCreate(ctx context.Context, obj runtime.Object) (warnings admission.Warnings, err error) {
	ss := fromObject(obj)
	log := ctrl.LoggerFrom(ctx).WithName("statefulset-webhook")
	log.V(5).Info("Validating create")
	if !hasWalltimeOrQueueLabel(ss.Labels) {
		return nil, nil
	}
	warnings, walltimeErrs := jobframework.ValidateWalltimeOnCreate(ctx, walltimeAdapter{ss}, wh.walltimeEvaluator)
	return warnings, walltimeErrs.ToAggregate()
}

var (
	statefulsetLabelsPath         = field.NewPath("metadata", "labels")
	statefulsetQueueNameLabelPath = statefulsetLabelsPath.Key(constants.QueueLabel)
	statefulsetReplicasPath       = field.NewPath("spec", "replicas")
	statefulsetGroupNameLabelPath = statefulsetLabelsPath.Key(pod.GroupNameLabel)

	podSpecQueueNameLabelPath = field.NewPath("spec", "template", "metadata", "labels").
					Key(constants.QueueLabel)
)

func (wh *Webhook) ValidateUpdate(ctx context.Context, oldObj, newObj runtime.Object) (warnings admission.Warnings, err error) {
	oldStatefulSet := fromObject(oldObj)
	newStatefulSet := fromObject(newObj)

	log := ctrl.LoggerFrom(ctx).WithName("statefulset-webhook")
	log.V(5).Info("Validating update")
	allErrs := apivalidation.ValidateImmutableField(
		newStatefulSet.GetLabels()[constants.QueueLabel],
		oldStatefulSet.GetLabels()[constants.QueueLabel],
		statefulsetQueueNameLabelPath,
	)
	allErrs = append(allErrs, apivalidation.ValidateImmutableField(
		newStatefulSet.Spec.Template.GetLabels()[constants.QueueLabel],
		oldStatefulSet.Spec.Template.GetLabels()[constants.QueueLabel],
		podSpecQueueNameLabelPath,
	)...)
	allErrs = append(allErrs, apivalidation.ValidateImmutableField(
		newStatefulSet.GetLabels()[pod.GroupNameLabel],
		oldStatefulSet.GetLabels()[pod.GroupNameLabel],
		statefulsetGroupNameLabelPath,
	)...)

	// TODO(#3279): support resizes later
	allErrs = append(allErrs, apivalidation.ValidateImmutableField(
		newStatefulSet.Spec.Replicas,
		oldStatefulSet.Spec.Replicas,
		statefulsetReplicasPath,
	)...)

	if hasWalltimeOrQueueLabel(oldStatefulSet.Labels) || hasWalltimeOrQueueLabel(newStatefulSet.Labels) {
		walltimeWarns, walltimeErrs := jobframework.ValidateWalltimeOnUpdate(ctx, walltimeAdapter{oldStatefulSet}, walltimeAdapter{newStatefulSet}, wh.walltimeEvaluator)
		warnings = append(warnings, walltimeWarns...)
		allErrs = append(allErrs, walltimeErrs...)
	}

	return warnings, allErrs.ToAggregate()
}

func (wh *Webhook) ValidateDelete(context.Context, runtime.Object) (warnings admission.Warnings, err error) {
	return nil, nil
}

func GetWorkloadName(statefulSetName string) string {
	// Passing empty UID as it is not available before object creation
	return jobframework.GetWorkloadNameForOwnerWithGVK(statefulSetName, "", gvk)
}

func hasWalltimeOrQueueLabel(labels map[string]string) bool {
	if labels == nil {
		return false
	}
	if labels[constants.QueueLabel] != "" {
		return true
	}
	if _, ok := labels[constants.WalltimeLabel]; ok {
		return true
	}
	_, ok := labels[constants.MaxExecTimeSecondsLabel]
	return ok
}

type walltimeAdapter struct {
	*StatefulSet
}

var _ jobframework.GenericJob = walltimeAdapter{}

func (a walltimeAdapter) IsSuspended() bool { return false }

func (a walltimeAdapter) Suspend() {}

func (a walltimeAdapter) RunWithPodSetsInfo([]podset.PodSetInfo) error { return nil }

func (a walltimeAdapter) RestorePodSetsInfo([]podset.PodSetInfo) bool { return false }

func (a walltimeAdapter) Finished() (string, bool, bool) { return "", false, false }

func (a walltimeAdapter) PodSets() []kueue.PodSet {
	return []kueue.PodSet{
		{
			Name:     kueue.DefaultPodSetName,
			Count:    ptr.Deref(a.Spec.Replicas, 1),
			Template: *a.Spec.Template.DeepCopy(),
		},
	}
}

func (a walltimeAdapter) IsActive() bool { return false }

func (a walltimeAdapter) PodsReady() bool { return false }
