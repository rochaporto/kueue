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

package walltime

import (
	"context"
	"errors"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueuebeta "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	utilwalltime "sigs.k8s.io/kueue/pkg/util/walltime"
)

// Resolver resolves and evaluates hierarchical WalltimePolicies using cached
// informer reads from a controller-runtime client.Reader.
//
// Resolver is safe for concurrent use by multiple goroutines.
type Resolver struct {
	reader client.Reader
}

var _ utilwalltime.Evaluator = (*Resolver)(nil)

// NewResolver constructs a Resolver backed by reader (typically a manager's
// cached informer client.Reader).
func NewResolver(reader client.Reader) *Resolver {
	return &Resolver{reader: reader}
}

// Resolve walks LocalQueue -> ClusterQueue -> ancestor Cohorts -> WorkloadPriorityClass
// via cached reads, detects target-level PolicyConflicts at every traversed tier,
// and composes the immutable EffectivePolicy.
func (r *Resolver) Resolve(ctx context.Context, namespace, queueName, priorityClassName string) (EffectivePolicy, error) {
	if r == nil || r.reader == nil {
		return EffectivePolicy{}, errors.New("walltime policy resolver has nil client.Reader")
	}
	if err := ctx.Err(); err != nil {
		return EffectivePolicy{}, err
	}

	var policyList kueuealpha.WalltimePolicyList
	if err := r.reader.List(ctx, &policyList); err != nil {
		return EffectivePolicy{}, fmt.Errorf("listing WalltimePolicies: %w", err)
	}
	if len(policyList.Items) == 0 {
		return EffectivePolicy{composed: true}, nil
	}
	policies := policyList.Items

	var hierarchy PolicyHierarchy

	// 1. Walk LocalQueue -> ClusterQueue -> ancestor Cohorts (child -> root).
	if queueName != "" {
		var lq kueuebeta.LocalQueue
		err := r.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: queueName}, &lq)
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return EffectivePolicy{}, fmt.Errorf("getting LocalQueue %s/%s: %w", namespace, queueName, err)
			}
		} else {
			hierarchy.LocalQueueScope = NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, lq.Namespace, lq.Name)
			if err := attachTierPolicy(
				policies,
				kueuealpha.PolicyTargetKindLocalQueue,
				lq.Namespace,
				lq.Name,
				lq.Labels,
				&hierarchy.LocalQueue,
				&hierarchy.Conflicts,
			); err != nil {
				return EffectivePolicy{}, err
			}

			if cqName := string(lq.Spec.ClusterQueue); cqName != "" {
				var cq kueuebeta.ClusterQueue
				err := r.reader.Get(ctx, client.ObjectKey{Name: cqName}, &cq)
				if err != nil {
					if !apierrors.IsNotFound(err) {
						return EffectivePolicy{}, fmt.Errorf("getting ClusterQueue %s: %w", cqName, err)
					}
				} else {
					hierarchy.ClusterQueueScope = NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", cq.Name)
					if err := attachTierPolicy(
						policies,
						kueuealpha.PolicyTargetKindClusterQueue,
						"",
						cq.Name,
						cq.Labels,
						&hierarchy.ClusterQueue,
						&hierarchy.Conflicts,
					); err != nil {
						return EffectivePolicy{}, err
					}

					if cq.Spec.Cohort != "" {
						if err := r.walkCohorts(ctx, policies, cq.Spec.Cohort, &hierarchy); err != nil {
							return EffectivePolicy{}, err
						}
					}
				}
			}
		}
	}

	// 2. Resolve WorkloadPriorityClass (QoS).
	if priorityClassName != "" {
		var wpc kueuebeta.WorkloadPriorityClass
		err := r.reader.Get(ctx, client.ObjectKey{Name: priorityClassName}, &wpc)
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return EffectivePolicy{}, fmt.Errorf("getting WorkloadPriorityClass %s: %w", priorityClassName, err)
			}
		} else {
			hierarchy.WorkloadPriorityClassScope = NewInFlightScopeKey(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", wpc.Name)
			if err := attachTierPolicy(
				policies,
				kueuealpha.PolicyTargetKindWorkloadPriorityClass,
				"",
				wpc.Name,
				wpc.Labels,
				&hierarchy.WorkloadPriorityClass,
				&hierarchy.Conflicts,
			); err != nil {
				return EffectivePolicy{}, err
			}
		}
	}

	return ResolveEffectivePolicy(hierarchy), nil
}

func (r *Resolver) walkCohorts(
	ctx context.Context,
	policies []kueuealpha.WalltimePolicy,
	startCohort string,
	hierarchy *PolicyHierarchy,
) error {
	visited := make(map[string]struct{})
	cohortName := startCohort

	for cohortName != "" {
		if _, seen := visited[cohortName]; seen {
			// Guard against cyclic Cohort.spec.parent graphs.
			break
		}
		visited[cohortName] = struct{}{}

		var cohort kueuealpha.Cohort
		err := r.reader.Get(ctx, client.ObjectKey{Name: cohortName}, &cohort)
		if err != nil {
			if apierrors.IsNotFound(err) {
				// Implicit Cohort (referenced by ClusterQueue without a Cohort CRD object):
				// targetRef policies can still match by name; no parent to traverse further.
				var matchedPolicy *kueuealpha.WalltimePolicy
				if matchErr := attachTierPolicy(
					policies,
					kueuealpha.PolicyTargetKindCohort,
					"",
					cohortName,
					nil,
					&matchedPolicy,
					&hierarchy.Conflicts,
				); matchErr != nil {
					return matchErr
				}
				if matchedPolicy != nil {
					hierarchy.Cohorts = append(hierarchy.Cohorts, matchedPolicy)
					hierarchy.CohortScopes = append(hierarchy.CohortScopes, NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", cohortName))
				}
				break
			}
			return fmt.Errorf("getting Cohort %s: %w", cohortName, err)
		}

		var matchedPolicy *kueuealpha.WalltimePolicy
		if err := attachTierPolicy(
			policies,
			kueuealpha.PolicyTargetKindCohort,
			"",
			cohort.Name,
			cohort.Labels,
			&matchedPolicy,
			&hierarchy.Conflicts,
		); err != nil {
			return err
		}
		if matchedPolicy != nil {
			hierarchy.Cohorts = append(hierarchy.Cohorts, matchedPolicy)
			hierarchy.CohortScopes = append(hierarchy.CohortScopes, NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", cohort.Name))
		}

		cohortName = cohort.Spec.Parent
	}

	return nil
}

func attachTierPolicy(
	policies []kueuealpha.WalltimePolicy,
	kind kueuealpha.PolicyTargetKind,
	namespace, name string,
	labels map[string]string,
	dst **kueuealpha.WalltimePolicy,
	conflicts *[]PolicyConflict,
) error {
	matched, conflict, err := matchPolicies(policies, kind, namespace, name, labels)
	if err != nil {
		return err
	}
	if conflict != nil {
		*conflicts = append(*conflicts, *conflict)
		return nil
	}
	if len(matched) == 1 {
		p := matched[0]
		*dst = &p
	}
	return nil
}

// Evaluate implements pkg/util/walltime.Evaluator.
func (r *Resolver) Evaluate(ctx context.Context, input utilwalltime.WorkloadInput) (utilwalltime.EvaluationResult, error) {
	effective, err := r.Resolve(ctx, input.Namespace, input.QueueName, input.PriorityClassName)
	if err != nil {
		return utilwalltime.EvaluationResult{}, err
	}
	return EvaluateWorkload(effective, input), nil
}

// ResolveWarningLeadTime implements pkg/util/walltime.Evaluator.
//
// It resolves the most specific duration.warningLeadTimeSeconds in order:
// WorkloadPriorityClass -> LocalQueue -> ClusterQueue -> Cohort (child -> root).
// On Enforce-mode PolicyConflict it fails closed by returning a *PolicyConflictError
// wrapping ErrPolicyConflict.
func (r *Resolver) ResolveWarningLeadTime(ctx context.Context, namespace, queueName, priorityClassName string) (time.Duration, error) {
	effective, err := r.Resolve(ctx, namespace, queueName, priorityClassName)
	if err != nil {
		return 0, err
	}

	var enforceConflicts []PolicyConflict
	for _, c := range effective.Conflicts {
		if c.EffectiveEnforcementMode() == kueuealpha.EnforcementModeEnforce {
			enforceConflicts = append(enforceConflicts, c)
		}
	}
	if len(enforceConflicts) > 0 {
		return 0, &PolicyConflictError{Conflicts: enforceConflicts}
	}

	if effective.WarningLeadTimeSeconds == nil {
		return 0, nil
	}
	return time.Duration(effective.WarningLeadTimeSeconds.Seconds) * time.Second, nil
}

// ResolveInFlightPolicies walks LocalQueue -> ClusterQueue -> ancestor Cohorts ->
// WorkloadPriorityClass and returns all governing ScopedInFlightPolicy bindings
// (with independent per-object InFlightScopeKeys for targetSelector matches)
// alongside any target-level PolicyConflicts.
func (r *Resolver) ResolveInFlightPolicies(ctx context.Context, namespace, queueName, priorityClassName string) ([]ScopedInFlightPolicy, []PolicyConflict, error) {
	effective, err := r.Resolve(ctx, namespace, queueName, priorityClassName)
	if err != nil {
		return nil, nil, err
	}
	return effective.InFlightPolicies, effective.Conflicts, nil
}

// HasEnforcedInFlightLimit resolves the workload hierarchy and reports whether
// any governing Enforce-mode WalltimePolicy configures spec.inFlightLimit.
// On Enforce-mode PolicyConflict it fails closed by returning a *PolicyConflictError
// wrapping ErrPolicyConflict.
func (r *Resolver) HasEnforcedInFlightLimit(ctx context.Context, namespace, queueName, priorityClassName string) (bool, error) {
	effective, err := r.Resolve(ctx, namespace, queueName, priorityClassName)
	if err != nil {
		return false, err
	}

	var enforceConflicts []PolicyConflict
	for _, c := range effective.Conflicts {
		if c.EffectiveEnforcementMode() == kueuealpha.EnforcementModeEnforce {
			enforceConflicts = append(enforceConflicts, c)
		}
	}
	if len(enforceConflicts) > 0 {
		return false, &PolicyConflictError{Conflicts: enforceConflicts}
	}

	return effective.HasEnforcedInFlightLimit(), nil
}
