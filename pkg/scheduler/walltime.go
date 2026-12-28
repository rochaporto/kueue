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

package scheduler

import (
	"context"
	"time"

	"github.com/go-logr/logr"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	qcache "sigs.k8s.io/kueue/pkg/cache/queue"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/walltime"
)

const (
	minInFlightBurnDownRetry = time.Second
	maxInFlightBurnDownRetry = time.Minute
)

// checkInFlightWalltimeLimit evaluates KEP 1 stateless in-flight resource-time quotas
// (WalltimePolicy.spec.inFlightLimit, Slurm GrpTRESRunMins) before QuotaReserved is pinned.
// It is strictly non-preempting in v1 and schedules a burn-down retry timer via e.retryAt
// when blocked. Returns true if the entry must be held inadmissible.
func (s *Scheduler) checkInFlightWalltimeLimit(
	ctx context.Context,
	log logr.Logger,
	e *entry,
	snapshot *schdcache.Snapshot,
	inCycleAdmitted []*kueue.Workload,
) bool {
	if !features.Enabled(features.InFlightResourceTimeQuotas) || s.walltimeStore == nil {
		return false
	}
	policies := s.walltimeStore.List()
	if len(policies) == 0 {
		return false
	}

	hierarchyOf := func(wl *kueue.Workload) walltime.TargetHierarchy {
		return s.resolveWorkloadWalltimeHierarchy(ctx, wl, snapshot)
	}

	eff := walltime.ResolveEffectivePolicy(policies, hierarchyOf(e.Obj))
	if len(eff.InFlightLimits) == 0 {
		return false
	}

	// Collect currently admitted workloads from the scheduler snapshot plus any
	// workloads admitted earlier in this same scheduling cycle (keyed so
	// in-cycle updates supersede any older snapshot entry).
	admittedByKey := make(map[string]*kueue.Workload)
	for _, cqSnap := range snapshot.ClusterQueues() {
		for _, wlInfo := range cqSnap.Workloads {
			if wlInfo != nil && wlInfo.Obj != nil {
				admittedByKey[wlInfo.Obj.Namespace+"/"+wlInfo.Obj.Name] = wlInfo.Obj
			}
		}
	}
	for _, wl := range inCycleAdmitted {
		if wl != nil {
			admittedByKey[wl.Namespace+"/"+wl.Name] = wl
		}
	}
	admitted := make([]*kueue.Workload, 0, len(admittedByKey))
	for _, wl := range admittedByKey {
		admitted = append(admitted, wl)
	}

	res := walltime.EvaluateInFlightLimits(s.clock.Now(), e.Obj, eff.InFlightLimits, admitted, hierarchyOf)

	for scopeKey, resMap := range res.CommittedByScopeRes {
		for resName, committedSecs := range resMap {
			metrics.ReportWalltimeInFlightCommitted(scopeKey, string(resName), committedSecs)
		}
	}
	for _, d := range res.Decisions {
		metrics.ReportWalltimePolicyDecision(d.Policy, string(d.Mode), d.Action, d.Reason)
	}

	if res.Allowed {
		return false
	}

	log.V(3).Info("Holding workload inadmissible due to inFlightLimit",
		"policy", res.BlockingPolicy,
		"scope", res.BlockingScope,
		"resource", res.BlockingResource,
		"earliestClearAfter", res.EarliestClearAfter,
		"message", res.Message,
	)
	e.quotaReservedReason = kueue.WorkloadQuotaReservedReasonInFlightWalltimeLimitExceeded
	e.inadmissibleMsg = res.Message
	// Use RequeueReasonGeneric (not RequeueReasonNoFit) so NotifyRetryInadmissibleAfter
	// still arms the burn-down timer while skipping SchedulingEquivalenceHashing bulk
	// eviction of shorter-walltime or sibling-LocalQueue same-shape workloads.
	e.requeueReason = qcache.RequeueReasonGeneric

	delay := res.EarliestClearAfter
	if delay < minInFlightBurnDownRetry {
		delay = minInFlightBurnDownRetry
	} else if delay > maxInFlightBurnDownRetry {
		delay = maxInFlightBurnDownRetry
	}
	retryAt := s.clock.Now().Add(delay)
	e.retryAt = &retryAt
	return true
}

func (s *Scheduler) resolveWorkloadWalltimeHierarchy(ctx context.Context, wl *kueue.Workload, snapshot *schdcache.Snapshot) walltime.TargetHierarchy {
	priorityClassName := ""
	if wl.Spec.PriorityClassRef != nil && wl.Spec.PriorityClassRef.Kind == kueue.WorkloadPriorityClassKind {
		priorityClassName = wl.Spec.PriorityClassRef.Name
	}

	if s.client != nil {
		if h, err := walltime.BuildHierarchyFromClient(ctx, s.client, wl.Namespace, wl.Spec.QueueName, priorityClassName); err == nil {
			if h.LocalQueue != nil || h.ClusterQueue != nil || h.WorkloadPriorityClass != nil {
				return h
			}
		}
	}

	// Fallback to snapshot hierarchy (useful in unit tests without full API objects).
	var h walltime.TargetHierarchy
	if priorityClassName != "" {
		h.WorkloadPriorityClass = &walltime.TargetObject{
			Kind: kueue.PolicyTargetKindWorkloadPriorityClass,
			Name: priorityClassName,
		}
	}
	if wl.Spec.QueueName != "" {
		h.LocalQueue = &walltime.TargetObject{
			Kind:      kueue.PolicyTargetKindLocalQueue,
			Namespace: wl.Namespace,
			Name:      string(wl.Spec.QueueName),
		}
	}
	var cqName kueue.ClusterQueueReference
	if wl.Status.Admission != nil && wl.Status.Admission.ClusterQueue != "" {
		cqName = wl.Status.Admission.ClusterQueue
	}
	if cqName != "" && snapshot != nil {
		if cqSnap := snapshot.ClusterQueue(cqName); cqSnap != nil {
			h.ClusterQueue = &walltime.TargetObject{
				Kind: kueue.PolicyTargetKindClusterQueue,
				Name: string(cqSnap.Name),
			}
			for parent := cqSnap.Parent(); parent != nil; parent = parent.Parent() {
				h.Cohorts = append(h.Cohorts, walltime.TargetObject{
					Kind: kueue.PolicyTargetKindCohort,
					Name: string(parent.GetName()),
				})
			}
		}
	}
	return h
}
