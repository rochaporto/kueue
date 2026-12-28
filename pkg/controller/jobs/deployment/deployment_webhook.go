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

package deployment

import (
	"context"

	appsv1 "k8s.io/api/apps/v1"
	apivalidation "k8s.io/apimachinery/pkg/api/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	qcache "sigs.k8s.io/kueue/pkg/cache/queue"
	"sigs.k8s.io/kueue/pkg/constants"
	controllerconstants "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	podconstants "sigs.k8s.io/kueue/pkg/controller/jobs/pod/constants"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/util/waitforpodsready"
	"sigs.k8s.io/kueue/pkg/util/webhook"
)

type Webhook struct {
	integrationManager           *jobframework.IntegrationManager
	client                       client.Client
	manageJobsWithoutQueueName   bool
	managedJobsNamespaceSelector labels.Selector
	queues                       *qcache.Manager
	maxTimeoutOnWorkload         *metav1.Duration
}

func SetupWebhook(mgr ctrl.Manager, opts ...jobframework.Option) error {
	options := jobframework.ProcessOptions(opts...)
	wh := &Webhook{
		integrationManager:           options.IntegrationManager,
		client:                       mgr.GetClient(),
		manageJobsWithoutQueueName:   options.ManageJobsWithoutQueueName,
		managedJobsNamespaceSelector: options.ManagedJobsNamespaceSelector,
		queues:                       options.Queues,
		maxTimeoutOnWorkload:         options.MaxTimeoutOnWorkload,
	}
	obj := &appsv1.Deployment{}
	if options.NoopWebhook {
		return webhook.SetupNoopWebhook(mgr, obj)
	}
	return ctrl.NewWebhookManagedBy(mgr, obj).
		WithDefaulter(wh).
		WithValidator(wh).
		WithLogConstructor(jobframework.WebhookLogConstructor(fromObject(obj).GVK(), options.RoleTracker)).
		Complete()
}

// +kubebuilder:webhook:path=/mutate-apps-v1-deployment,mutating=true,failurePolicy=fail,sideEffects=None,groups="apps",resources=deployments,verbs=create;update,versions=v1,name=mdeployment.kb.io,admissionReviewVersions=v1

var _ admission.Defaulter[*appsv1.Deployment] = &Webhook{}

func (wh *Webhook) Default(ctx context.Context, obj *appsv1.Deployment) error {
	deployment := fromObject(obj)

	log := ctrl.LoggerFrom(ctx).WithName("deployment-webhook")
	log.V(5).Info("Propagating queue-name")

	oldDeploymentObj, err := webhook.OldObjectFromContext[appsv1.Deployment](ctx)
	if err != nil {
		return err
	}
	// Do not apply the default LocalQueue to a running Deployment without a
	// queue-name: an unrelated update (image bump, rollout restart) would move it
	// under Kueue and start a gated rolling update.
	if oldDeploymentObj == nil || jobframework.CanApplyDefaultLocalQueue(oldDeploymentObj.Status.ReadyReplicas == 0, oldDeploymentObj) {
		if err := wh.integrationManager.ApplyDefaultLocalQueue(ctx, wh.client, deployment.Object(), wh.queues.DefaultLocalQueueExist, wh.managedJobsNamespaceSelector); err != nil {
			return err
		}
	}
	// Do not apply the default WorkloadPriorityClass to a running Deployment without the label:
	// an unrelated update must not change its priority. Adding the label explicitly is allowed.
	if oldDeploymentObj == nil || jobframework.CanSetWorkloadPriorityClassName(oldDeploymentObj.Status.ReadyReplicas == 0, oldDeploymentObj) {
		if err := wh.integrationManager.ApplyDefaultWorkloadPriorityClass(ctx, wh.client, deployment.Object(), wh.managedJobsNamespaceSelector); err != nil {
			return err
		}
	}
	if oldDeploymentObj == nil || oldDeploymentObj.Status.ReadyReplicas == 0 {
		if err := jobframework.ApplyDefaultWalltimeForObject(ctx, wh.client, deployment.Object()); err != nil {
			return err
		}
	}
	suspend, err := wh.integrationManager.WorkloadShouldBeSuspended(
		ctx,
		deployment.Object(),
		wh.client,
		wh.manageJobsWithoutQueueName,
		wh.managedJobsNamespaceSelector,
		jobframework.WithDeletingObjectTolerance(true),
	)
	if err != nil {
		return err
	}
	if suspend {
		if deployment.Spec.Template.Annotations == nil {
			deployment.Spec.Template.Annotations = make(map[string]string, 1)
		}
		deployment.Spec.Template.Annotations[podconstants.SuspendedByParentAnnotation] = FrameworkName
		if deployment.Spec.Template.Labels == nil {
			deployment.Spec.Template.Labels = make(map[string]string, 1)
		}
		deployment.Spec.Template.Labels[constants.ManagedByKueueLabelKey] = constants.ManagedByKueueLabelValue
		queueName := jobframework.QueueNameForObject(deployment.Object())
		if queueName != "" {
			deployment.Spec.Template.Labels[controllerconstants.QueueLabel] = string(queueName)
		}
		if priorityClass := jobframework.WorkloadPriorityClassName(deployment.Object()); priorityClass != "" {
			deployment.Spec.Template.Labels[controllerconstants.WorkloadPriorityClassLabel] = priorityClass
		}
		if features.Enabled(features.WalltimePolicy) {
			if wt := deployment.Labels[controllerconstants.WalltimeLabel]; wt != "" {
				deployment.Spec.Template.Labels[controllerconstants.WalltimeLabel] = wt
			}
			if maxExec := deployment.Labels[controllerconstants.MaxExecTimeSecondsLabel]; maxExec != "" {
				deployment.Spec.Template.Labels[controllerconstants.MaxExecTimeSecondsLabel] = maxExec
			}
		}
		if waitforpodsready.WorkloadLevelWaitForPodsReadyEnabled() {
			if wfprAnnotationValue := deployment.GetAnnotations()[controllerconstants.WaitForPodsReadyAnnotation]; wfprAnnotationValue != "" {
				deployment.Spec.Template.Annotations[controllerconstants.WaitForPodsReadyAnnotation] = wfprAnnotationValue
			} else {
				delete(deployment.Spec.Template.Annotations, controllerconstants.WaitForPodsReadyAnnotation)
			}
		}
	}
	return nil
}

// +kubebuilder:webhook:path=/validate-apps-v1-deployment,mutating=false,failurePolicy=fail,sideEffects=None,groups="apps",resources=deployments,verbs=create;update,versions=v1,name=vdeployment.kb.io,admissionReviewVersions=v1

var _ admission.Validator[*appsv1.Deployment] = &Webhook{}

func (wh *Webhook) ValidateCreate(ctx context.Context, obj *appsv1.Deployment) (warnings admission.Warnings, err error) {
	deployment := fromObject(obj)

	log := ctrl.LoggerFrom(ctx).WithName("deployment-webhook")
	log.V(5).Info("Validating create")

	allErrs := jobframework.ValidateQueueName(deployment.Object())
	allErrs = append(allErrs, jobframework.ValidateElasticJobAnnotation(deployment.Object(), deployment.GVK())...)

	if features.Enabled(features.AdmissionGatedBy) {
		allErrs = append(allErrs, webhook.ValidateAdmissionGatedByAnnotationOnCreate(deployment.Object())...)
	}

	allErrs = append(allErrs, jobframework.ValidateWaitForPodsReadyAnnotation(deployment.Object(), wh.maxTimeoutOnWorkload)...)
	allErrs = append(allErrs, jobframework.ValidateObjectWalltimeLabels(deployment.Object())...)
	wtWarnings, wtErrs, err := jobframework.ValidateObjectWalltime(ctx, wh.client, deployment.Object(), deploymentPodSets(obj))
	if err != nil {
		return nil, err
	}
	warnings = append(warnings, wtWarnings...)
	allErrs = append(allErrs, wtErrs...)

	return warnings, allErrs.ToAggregate()
}

var (
	labelsPath         = field.NewPath("metadata", "labels")
	queueNameLabelPath = labelsPath.Key(controllerconstants.QueueLabel)
)

func (wh *Webhook) ValidateUpdate(ctx context.Context, oldObj, newObj *appsv1.Deployment) (warnings admission.Warnings, err error) {
	oldDeployment := fromObject(oldObj)
	newDeployment := fromObject(newObj)

	log := ctrl.LoggerFrom(ctx).WithName("deployment-webhook")
	log.V(5).Info("Validating update")

	oldQueueName := jobframework.QueueNameForObject(oldDeployment.Object())
	newQueueName := jobframework.QueueNameForObject(newDeployment.Object())

	allErrs := jobframework.ValidateQueueName(newDeployment.Object())
	allErrs = append(allErrs, jobframework.ValidateElasticJobAnnotation(newDeployment.Object(), newDeployment.GVK())...)

	// Removing the queue-name is forbidden.
	if newQueueName == "" {
		allErrs = append(allErrs, apivalidation.ValidateImmutableField(newQueueName, oldQueueName, queueNameLabelPath)...)
	}
	// A Deployment has no Deployment-level Workload: every Pod gets its own Workload from the
	// labels of the Pod template. Adding the priority class to a running Deployment therefore
	// only affects the new Pods that the rolling update creates, so only its removal is rejected.
	allErrs = append(allErrs, jobframework.ValidateWorkloadPriorityClassNameNotRemoved(
		oldDeployment.Object(),
		newDeployment.Object(),
	)...)

	if features.Enabled(features.AdmissionGatedBy) {
		allErrs = append(allErrs, webhook.ValidateAdmissionGatedByAnnotationOnUpdate(oldDeployment.Object(), newDeployment.Object())...)
	}

	allErrs = append(allErrs, jobframework.ValidateWaitForPodsReadyAnnotationOnUpdate(oldDeployment.Object(), newDeployment.Object(), wh.maxTimeoutOnWorkload)...)
	wtWarnings, wtErrs, err := jobframework.ValidateObjectWalltimeOnUpdate(
		ctx, wh.client, oldDeployment.Object(), newDeployment.Object(), deploymentPodSets(newObj), oldDeployment.Status.ReadyReplicas == 0, false,
	)
	if err != nil {
		return nil, err
	}
	warnings = append(warnings, wtWarnings...)
	allErrs = append(allErrs, wtErrs...)

	return warnings, allErrs.ToAggregate()
}

func deploymentPodSets(d *appsv1.Deployment) []kueue.PodSet {
	count := int32(1)
	if d.Spec.Replicas != nil {
		count = *d.Spec.Replicas
	}
	return []kueue.PodSet{{
		Name:     kueue.DefaultPodSetName,
		Count:    count,
		Template: *d.Spec.Template.DeepCopy(),
	}}
}

func (wh *Webhook) ValidateDelete(context.Context, *appsv1.Deployment) (warnings admission.Warnings, err error) {
	return nil, nil
}
