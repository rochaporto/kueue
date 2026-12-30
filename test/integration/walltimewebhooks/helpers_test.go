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

package walltimewebhooks

import (
	"context"
	"sync"
	"time"

	"github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	kueueconstants "sigs.k8s.io/kueue/pkg/constants"
	controllerconsts "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobs/pod"
	"sigs.k8s.io/kueue/pkg/metrics"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	testingjob "sigs.k8s.io/kueue/pkg/util/testingjobs/job"
	testingpod "sigs.k8s.io/kueue/pkg/util/testingjobs/pod"
	testingstatefulset "sigs.k8s.io/kueue/pkg/util/testingjobs/statefulset"
)

type walltimeFixture struct {
	ns      *corev1.Namespace
	cohort  *kueuealpha.Cohort
	cq      *kueue.ClusterQueue
	lq      *kueue.LocalQueue
	cleanWP []*kueuealpha.WalltimePolicy
	cleanPC []*kueue.WorkloadPriorityClass
}

func setupWalltimeFixture(ctx context.Context) *walltimeFixture {
	warnRecorder.Reset()
	metrics.WalltimePolicyDecisionsTotal.Reset()

	ns := createNamespaceAndSync(ctx, "walltime-wh-")
	cohort := utiltesting.MakeCohort("cohort-" + ns.Name).Obj()
	createAndSync(ctx, cohort)

	cq := utiltesting.MakeClusterQueue("cq-" + ns.Name).Cohort(cohort.Name).Obj()
	createAndSync(ctx, cq)

	lq := utiltesting.MakeLocalQueue("lq", ns.Name).ClusterQueue(cq.Name).Obj()
	lq.Labels = map[string]string{"tier": "standard", "env": ns.Name}
	createAndSync(ctx, lq)

	return &walltimeFixture{
		ns:     ns,
		cohort: cohort,
		cq:     cq,
		lq:     lq,
	}
}

func (f *walltimeFixture) registerPolicy(ctx context.Context, wp *kueuealpha.WalltimePolicy) {
	createAndSync(ctx, wp)
	f.cleanWP = append(f.cleanWP, wp)
}

func (f *walltimeFixture) registerPriorityClass(ctx context.Context, wpc *kueue.WorkloadPriorityClass) {
	createAndSync(ctx, wpc)
	f.cleanPC = append(f.cleanPC, wpc)
}

func (f *walltimeFixture) teardown(ctx context.Context) {
	if f == nil {
		return
	}
	for _, wp := range f.cleanWP {
		deleteAndSync(ctx, wp)
	}
	for _, wpc := range f.cleanPC {
		deleteAndSync(ctx, wpc)
	}
	cleanupNamespace(ctx, f.ns)
	deleteClusterQueueAndSync(ctx, f.cq)
	deleteAndSync(ctx, f.cohort)
}

const (
	eventuallyTimeout  = 10 * time.Second
	eventuallyInterval = 50 * time.Millisecond

	gpuResourceName = corev1.ResourceName("nvidia.com/gpu")
)

type warningRecorder struct {
	mu       sync.Mutex
	warnings []string
}

var _ rest.WarningHandler = (*warningRecorder)(nil)

func (r *warningRecorder) HandleWarningHeader(_ int, _ string, text string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.warnings = append(r.warnings, text)
}

func (r *warningRecorder) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.warnings = nil
}

func (r *warningRecorder) Get() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.warnings))
	copy(out, r.warnings)
	return out
}

// GetWalltime returns captured AdmissionResponse warnings excluding Kubernetes
// apiserver schema warnings (such as unknown field creationTimestamp on CRDs).
func (r *warningRecorder) GetWalltime() []string {
	all := r.Get()
	var filtered []string
	for _, w := range all {
		if len(w) >= 14 && w[:14] == "unknown field " {
			continue
		}
		filtered = append(filtered, w)
	}
	return filtered
}

func createAndSync(ctx context.Context, obj client.Object) {
	gomega.ExpectWithOffset(1, k8sClient.Create(ctx, obj)).To(gomega.Succeed())
	waitForCached(ctx, obj)
}

func waitForCached(ctx context.Context, obj client.Object) {
	key := client.ObjectKeyFromObject(obj)
	wantUID := obj.GetUID()
	wantGen := obj.GetGeneration()
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		got := obj.DeepCopyObject().(client.Object)
		g.Expect(mgrClient.Get(ctx, key, got)).To(gomega.Succeed())
		if wantUID != "" {
			g.Expect(got.GetUID()).To(gomega.Equal(wantUID))
		}
		if wantGen > 0 {
			g.Expect(got.GetGeneration()).To(gomega.BeNumerically(">=", wantGen))
		}
	}, eventuallyTimeout, eventuallyInterval).Should(gomega.Succeed())
}

func deleteAndSync(ctx context.Context, obj client.Object) {
	if obj == nil {
		return
	}
	err := k8sClient.Delete(ctx, obj)
	if apierrors.IsNotFound(err) {
		return
	}
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	key := client.ObjectKeyFromObject(obj)
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		got := obj.DeepCopyObject().(client.Object)
		g.Expect(apierrors.IsNotFound(mgrClient.Get(ctx, key, got))).To(gomega.BeTrue())
	}, eventuallyTimeout, eventuallyInterval).Should(gomega.Succeed())
}

func deleteClusterQueueAndSync(ctx context.Context, cq *kueue.ClusterQueue) {
	if cq == nil {
		return
	}
	key := client.ObjectKeyFromObject(cq)
	current := &kueue.ClusterQueue{}
	if err := k8sClient.Get(ctx, key, current); apierrors.IsNotFound(err) {
		return
	} else {
		gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	}
	if controllerutil.RemoveFinalizer(current, kueue.ResourceInUseFinalizerName) {
		gomega.ExpectWithOffset(1, k8sClient.Update(ctx, current)).To(gomega.Succeed())
	}
	deleteAndSync(ctx, current)
}

func createNamespaceAndSync(ctx context.Context, prefix string) *corev1.Namespace {
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: prefix,
		},
	}
	createAndSync(ctx, ns)
	return ns
}

func cleanupNamespace(ctx context.Context, ns *corev1.Namespace) {
	if ns == nil {
		return
	}
	gomega.ExpectWithOffset(1, client.IgnoreNotFound(
		k8sClient.DeleteAllOf(ctx, &batchv1.Job{}, client.InNamespace(ns.Name), client.PropagationPolicy(metav1.DeletePropagationBackground)),
	)).To(gomega.Succeed())
	gomega.ExpectWithOffset(1, client.IgnoreNotFound(
		k8sClient.DeleteAllOf(ctx, &appsv1.StatefulSet{}, client.InNamespace(ns.Name), client.PropagationPolicy(metav1.DeletePropagationBackground)),
	)).To(gomega.Succeed())
	gomega.ExpectWithOffset(1, client.IgnoreNotFound(
		k8sClient.DeleteAllOf(ctx, &kueue.Workload{}, client.InNamespace(ns.Name)),
	)).To(gomega.Succeed())
	gomega.ExpectWithOffset(1, client.IgnoreNotFound(
		k8sClient.DeleteAllOf(ctx, &kueue.LocalQueue{}, client.InNamespace(ns.Name)),
	)).To(gomega.Succeed())

	var podList corev1.PodList
	if err := k8sClient.List(ctx, &podList, client.InNamespace(ns.Name)); err == nil {
		for i := range podList.Items {
			p := &podList.Items[i]
			if controllerutil.RemoveFinalizer(p, pod.PodFinalizer) {
				gomega.ExpectWithOffset(1, client.IgnoreNotFound(k8sClient.Update(ctx, p))).To(gomega.Succeed())
			}
			gomega.ExpectWithOffset(1, client.IgnoreNotFound(k8sClient.Delete(ctx, p))).To(gomega.Succeed())
		}
	}
	gomega.ExpectWithOffset(1, client.IgnoreNotFound(k8sClient.Delete(ctx, ns))).To(gomega.Succeed())
}

func waitForPolicyConflictCondition(ctx context.Context, policyName string, wantStatus metav1.ConditionStatus) {
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		wp := &kueuealpha.WalltimePolicy{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: policyName}, wp)).To(gomega.Succeed())
		cond := apimeta.FindStatusCondition(wp.Status.Conditions, kueuealpha.WalltimePolicyConditionPolicyConflict)
		g.Expect(cond).NotTo(gomega.BeNil())
		g.Expect(cond.Status).To(gomega.Equal(wantStatus))
	}, eventuallyTimeout, eventuallyInterval).Should(gomega.Succeed())
}

func decisionCounterValue(policy, mode, action, reason string) float64 {
	return testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues(policy, mode, action, reason))
}

func makePolicyForRef(name string, mode kueuealpha.EnforcementMode, kind kueuealpha.PolicyTargetKind, ns *string, targetName string, dur *kueuealpha.DurationLimits, maxPerJob ...kueuealpha.ResourceTimeLimit) *kueuealpha.WalltimePolicy {
	return &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: kueuealpha.WalltimePolicySpec{
			EnforcementMode: ptr.To(mode),
			TargetRef: &kueuealpha.PolicyTargetReference{
				Kind:      kind,
				Name:      targetName,
				Namespace: ns,
			},
			Duration:  dur,
			MaxPerJob: maxPerJob,
		},
	}
}

func makePolicyForSelector(name string, mode kueuealpha.EnforcementMode, kind kueuealpha.PolicyTargetKind, matchLabels map[string]string, dur *kueuealpha.DurationLimits, maxPerJob ...kueuealpha.ResourceTimeLimit) *kueuealpha.WalltimePolicy {
	return &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: kueuealpha.WalltimePolicySpec{
			EnforcementMode: ptr.To(mode),
			TargetSelector: &kueuealpha.PolicyTargetSelector{
				Kind: kind,
				LabelSelector: metav1.LabelSelector{
					MatchLabels: matchLabels,
				},
			},
			Duration:  dur,
			MaxPerJob: maxPerJob,
		},
	}
}

type workloadOpts struct {
	queue         string
	walltime      string
	maxExecLabel  string
	maxExecSpec   *int32
	priorityClass string
	gracePeriod   *int64
	gpuPerPod     string
	parallelism   int32
	replicas      int32
	annotations   map[string]string
}

func applyResourceToPodSpec(spec *corev1.PodSpec, gracePeriod *int64, gpuPerPod string) {
	if gracePeriod != nil {
		v := *gracePeriod
		spec.TerminationGracePeriodSeconds = &v
	}
	if gpuPerPod != "" {
		qty := resource.MustParse(gpuPerPod)
		if spec.Containers[0].Resources.Requests == nil {
			spec.Containers[0].Resources.Requests = corev1.ResourceList{}
		}
		if spec.Containers[0].Resources.Limits == nil {
			spec.Containers[0].Resources.Limits = corev1.ResourceList{}
		}
		spec.Containers[0].Resources.Requests[gpuResourceName] = qty.DeepCopy()
		spec.Containers[0].Resources.Limits[gpuResourceName] = qty.DeepCopy()
	}
}

func applyCommonLabels(meta *metav1.ObjectMeta, opts workloadOpts) {
	if meta.Labels == nil {
		meta.Labels = make(map[string]string)
	}
	if opts.queue != "" {
		meta.Labels[controllerconsts.QueueLabel] = opts.queue
	}
	if opts.walltime != "" {
		meta.Labels[controllerconsts.WalltimeLabel] = opts.walltime
	}
	if opts.maxExecLabel != "" {
		meta.Labels[controllerconsts.MaxExecTimeSecondsLabel] = opts.maxExecLabel
	}
	if opts.priorityClass != "" {
		meta.Labels[controllerconsts.WorkloadPriorityClassLabel] = opts.priorityClass
	}
	for k, v := range opts.annotations {
		if meta.Annotations == nil {
			meta.Annotations = make(map[string]string)
		}
		meta.Annotations[k] = v
	}
}

func makeTestJob(name, ns string, opts workloadOpts) *batchv1.Job {
	j := testingjob.MakeJob(name, ns).Obj()
	if opts.parallelism > 0 {
		j.Spec.Parallelism = ptr.To(opts.parallelism)
	}
	applyCommonLabels(&j.ObjectMeta, opts)
	applyResourceToPodSpec(&j.Spec.Template.Spec, opts.gracePeriod, opts.gpuPerPod)
	return j
}

func makeTestPod(name, ns string, opts workloadOpts) *corev1.Pod {
	p := testingpod.MakePod(name, ns).Obj()
	applyCommonLabels(&p.ObjectMeta, opts)
	applyResourceToPodSpec(&p.Spec, opts.gracePeriod, opts.gpuPerPod)
	return p
}

func makeTestStatefulSet(name, ns string, opts workloadOpts) *appsv1.StatefulSet {
	ss := testingstatefulset.MakeStatefulSet(name, ns).Obj()
	if opts.replicas > 0 {
		ss.Spec.Replicas = ptr.To(opts.replicas)
	}
	applyCommonLabels(&ss.ObjectMeta, opts)
	applyResourceToPodSpec(&ss.Spec.Template.Spec, opts.gracePeriod, opts.gpuPerPod)
	return ss
}

func makeTestWorkload(name, ns string, opts workloadOpts) *kueue.Workload {
	wl := &kueue.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
		},
		Spec: kueue.WorkloadSpec{
			QueueName:                   opts.queue,
			MaximumExecutionTimeSeconds: opts.maxExecSpec,
			PodSets: []kueue.PodSet{
				{
					Name:  kueue.DefaultPodSetName,
					Count: 1,
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							RestartPolicy: corev1.RestartPolicyNever,
							Containers: []corev1.Container{
								{
									Name:  "c",
									Image: "pause",
									Resources: corev1.ResourceRequirements{
										Requests: corev1.ResourceList{},
										Limits:   corev1.ResourceList{},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	if opts.priorityClass != "" {
		wl.Spec.PriorityClassName = opts.priorityClass
		wl.Spec.PriorityClassSource = kueueconstants.WorkloadPriorityClassSource
		wl.Spec.Priority = ptr.To[int32](1000)
	}
	if opts.walltime != "" {
		if wl.Labels == nil {
			wl.Labels = make(map[string]string)
		}
		wl.Labels[controllerconsts.WalltimeLabel] = opts.walltime
	}
	if opts.maxExecLabel != "" {
		if wl.Labels == nil {
			wl.Labels = make(map[string]string)
		}
		wl.Labels[controllerconsts.MaxExecTimeSecondsLabel] = opts.maxExecLabel
	}
	for k, v := range opts.annotations {
		if wl.Annotations == nil {
			wl.Annotations = make(map[string]string)
		}
		wl.Annotations[k] = v
	}
	applyResourceToPodSpec(&wl.Spec.PodSets[0].Template.Spec, opts.gracePeriod, opts.gpuPerPod)
	return wl
}

func makeMultiPodSetWorkload(name, ns, queueName, walltime string, leaderCount, workerCount int32, gpuPerPod string) *kueue.Workload {
	makePodSet := func(psName string, count int32) kueue.PodSet {
		ps := kueue.PodSet{
			Name:  psName,
			Count: count,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{
						{
							Name:  "c",
							Image: "pause",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{},
								Limits:   corev1.ResourceList{},
							},
						},
					},
				},
			},
		}
		applyResourceToPodSpec(&ps.Template.Spec, nil, gpuPerPod)
		return ps
	}

	wl := &kueue.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels: map[string]string{
				controllerconsts.WalltimeLabel: walltime,
			},
		},
		Spec: kueue.WorkloadSpec{
			QueueName: queueName,
			PodSets: []kueue.PodSet{
				makePodSet("leader", leaderCount),
				makePodSet("worker", workerCount),
			},
		},
	}
	return wl
}
