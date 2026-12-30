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

package cache

import (
	"maps"
	"slices"
	"strings"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
)

// WorkloadRemovalListener is invoked outside the cache lock when an in-flight
// workload is removed from a ClusterQueue (deleted, forgotten, or evicted).
type WorkloadRemovalListener func(wl *kueue.Workload, cqName string)

// AddWorkloadRemovalListener registers a listener notified whenever an in-flight
// workload is removed from the cache.
func (c *Cache) AddWorkloadRemovalListener(fn WorkloadRemovalListener) {
	if fn == nil {
		return
	}
	c.Lock()
	defer c.Unlock()
	c.workloadRemovalListeners = append(c.workloadRemovalListeners, fn)
}

func (c *Cache) snapshotRemovalListenersLocked() []WorkloadRemovalListener {
	if len(c.workloadRemovalListeners) == 0 {
		return nil
	}
	return slices.Clone(c.workloadRemovalListeners)
}

func notifyWorkloadRemovalListeners(listeners []WorkloadRemovalListener, wl *kueue.Workload, cqName string) {
	if wl == nil || len(listeners) == 0 {
		return
	}
	for _, fn := range listeners {
		fn(wl, cqName)
	}
}

// AddOrUpdateWalltimePolicy stores a deep copy of wp in the cache for lock-free
// snapshot propagation during scheduling cycles.
func (c *Cache) AddOrUpdateWalltimePolicy(wp *kueuealpha.WalltimePolicy) {
	if wp == nil || wp.Name == "" {
		return
	}
	c.Lock()
	defer c.Unlock()
	c.walltimePolicies[wp.Name] = wp.DeepCopy()
}

// DeleteWalltimePolicy removes the named WalltimePolicy from the cache.
func (c *Cache) DeleteWalltimePolicy(name string) {
	if name == "" {
		return
	}
	c.Lock()
	defer c.Unlock()
	delete(c.walltimePolicies, name)
}

// AddOrUpdateWorkloadPriorityClass stores a copy of the WorkloadPriorityClass's
// labels in the cache for targetSelector evaluation during scheduling cycles.
func (c *Cache) AddOrUpdateWorkloadPriorityClass(wpc *kueue.WorkloadPriorityClass) {
	if wpc == nil || wpc.Name == "" {
		return
	}
	c.Lock()
	defer c.Unlock()
	c.workloadPriorityClasses[wpc.Name] = maps.Clone(wpc.Labels)
}

// DeleteWorkloadPriorityClass removes the named WorkloadPriorityClass labels
// from the cache.
func (c *Cache) DeleteWorkloadPriorityClass(name string) {
	if name == "" {
		return
	}
	c.Lock()
	defer c.Unlock()
	delete(c.workloadPriorityClasses, name)
}

func (c *Cache) snapshotWalltimePoliciesLocked() []kueuealpha.WalltimePolicy {
	if len(c.walltimePolicies) == 0 {
		return nil
	}
	out := make([]kueuealpha.WalltimePolicy, 0, len(c.walltimePolicies))
	for _, wp := range c.walltimePolicies {
		out = append(out, *wp.DeepCopy())
	}
	slices.SortFunc(out, func(a, b kueuealpha.WalltimePolicy) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (c *Cache) snapshotWorkloadPriorityClassLabelsLocked() map[string]map[string]string {
	if len(c.workloadPriorityClasses) == 0 {
		return nil
	}
	out := make(map[string]map[string]string, len(c.workloadPriorityClasses))
	for name, lbls := range c.workloadPriorityClasses {
		out[name] = maps.Clone(lbls)
	}
	return out
}
