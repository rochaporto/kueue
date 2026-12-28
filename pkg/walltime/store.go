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

package walltime

import (
	"context"
	"sync"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

// Store is an in-memory, concurrency-safe cache of WalltimePolicy objects
// maintained by the WalltimePolicyReconciler for fast lookups in the scheduler
// and WorkloadReconciler without hitting the API server.
type Store struct {
	mu       sync.RWMutex
	policies map[string]*kueue.WalltimePolicy
}

// NewStore creates an empty WalltimePolicy store.
func NewStore() *Store {
	return &Store{
		policies: make(map[string]*kueue.WalltimePolicy),
	}
}

// Upsert inserts or updates a WalltimePolicy in the store.
func (s *Store) Upsert(p *kueue.WalltimePolicy) {
	if s == nil || p == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.policies[p.Name] = p.DeepCopy()
}

// Delete removes a WalltimePolicy by name from the store.
func (s *Store) Delete(name string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.policies, name)
}

// List returns a snapshot of all cached WalltimePolicy objects.
func (s *Store) List() []*kueue.WalltimePolicy {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*kueue.WalltimePolicy, 0, len(s.policies))
	for _, p := range s.policies {
		out = append(out, p)
	}
	return out
}

// BuildHierarchyFromClient resolves the TargetHierarchy for a workload/job using
// the controller-runtime client (typically backed by informer cache).
func BuildHierarchyFromClient(
	ctx context.Context,
	c client.Reader,
	namespace string,
	localQueueName kueue.LocalQueueName,
	priorityClassName string,
) (TargetHierarchy, error) {
	var h TargetHierarchy
	if c == nil {
		return h, nil
	}

	if priorityClassName != "" {
		var wpc kueue.WorkloadPriorityClass
		if err := c.Get(ctx, types.NamespacedName{Name: priorityClassName}, &wpc); err == nil {
			h.WorkloadPriorityClass = &TargetObject{
				Kind:   kueue.PolicyTargetKindWorkloadPriorityClass,
				Name:   wpc.Name,
				Labels: wpc.Labels,
			}
		} else if client.IgnoreNotFound(err) != nil {
			return h, err
		}
	}

	if localQueueName != "" && namespace != "" {
		var lq kueue.LocalQueue
		if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: string(localQueueName)}, &lq); err == nil {
			h.LocalQueue = &TargetObject{
				Kind:      kueue.PolicyTargetKindLocalQueue,
				Namespace: lq.Namespace,
				Name:      lq.Name,
				Labels:    lq.Labels,
			}
			if lq.Spec.ClusterQueue != "" {
				var cq kueue.ClusterQueue
				if err := c.Get(ctx, types.NamespacedName{Name: string(lq.Spec.ClusterQueue)}, &cq); err == nil {
					h.ClusterQueue = &TargetObject{
						Kind:   kueue.PolicyTargetKindClusterQueue,
						Name:   cq.Name,
						Labels: cq.Labels,
					}
					// Walk Cohort parent chain (child -> root) with cycle guard.
					visited := make(map[kueue.CohortReference]bool)
					curCohort := cq.Spec.CohortName
					for curCohort != "" && !visited[curCohort] {
						visited[curCohort] = true
						var cohort kueue.Cohort
						if err := c.Get(ctx, types.NamespacedName{Name: string(curCohort)}, &cohort); err != nil {
							if client.IgnoreNotFound(err) != nil {
								return h, err
							}
							break
						}
						h.Cohorts = append(h.Cohorts, TargetObject{
							Kind:   kueue.PolicyTargetKindCohort,
							Name:   cohort.Name,
							Labels: cohort.Labels,
						})
						curCohort = cohort.Spec.ParentName
					}
				} else if client.IgnoreNotFound(err) != nil {
					return h, err
				}
			}
		} else if client.IgnoreNotFound(err) != nil {
			return h, err
		}
	}

	return h, nil
}

// ListPoliciesFromClient lists all WalltimePolicies via the client reader.
func ListPoliciesFromClient(ctx context.Context, c client.Reader) ([]*kueue.WalltimePolicy, error) {
	if c == nil {
		return nil, nil
	}
	var list kueue.WalltimePolicyList
	if err := c.List(ctx, &list); err != nil {
		return nil, err
	}
	out := make([]*kueue.WalltimePolicy, len(list.Items))
	for i := range list.Items {
		out[i] = &list.Items[i]
	}
	return out, nil
}
