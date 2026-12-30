/*
Copyright 2022 The Kubernetes Authors.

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

package queue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	config "sigs.k8s.io/kueue/apis/config/v1beta1"
	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/constants"
	utilindexer "sigs.k8s.io/kueue/pkg/controller/core/indexer"
	"sigs.k8s.io/kueue/pkg/hierarchy"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/workload"
)

var (
	ErrQueueDoesNotExist         = errors.New("queue doesn't exist")
	ErrClusterQueueDoesNotExist  = errors.New("clusterQueue doesn't exist")
	errClusterQueueAlreadyExists = errors.New("clusterQueue already exists")
)

type options struct {
	podsReadyRequeuingTimestamp config.RequeuingTimestamp
	workloadInfoOptions         []workload.InfoOption
	inFlightMinRequeueInterval  time.Duration
	clock                       clock.Clock
}

// Option configures the manager.
type Option func(*options)

var defaultOptions = options{
	podsReadyRequeuingTimestamp: config.EvictionTimestamp,
	workloadInfoOptions:         []workload.InfoOption{},
	inFlightMinRequeueInterval:  constants.DefaultInFlightBurnDownMinRequeueInterval,
	clock:                       realClock,
}

// WithPodsReadyRequeuingTimestamp sets the timestamp that is used for ordering
// workloads that have been requeued due to the PodsReady condition.
func WithPodsReadyRequeuingTimestamp(ts config.RequeuingTimestamp) Option {
	return func(o *options) {
		o.podsReadyRequeuingTimestamp = ts
	}
}

// WithExcludedResourcePrefixes sets the list of excluded resource prefixes
func WithExcludedResourcePrefixes(excludedPrefixes []string) Option {
	return func(o *options) {
		o.workloadInfoOptions = append(o.workloadInfoOptions, workload.WithExcludedResourcePrefixes(excludedPrefixes))
	}
}

// WithResourceTransformations sets the resource transformations.
func WithResourceTransformations(transforms []config.ResourceTransformation) Option {
	return func(o *options) {
		o.workloadInfoOptions = append(o.workloadInfoOptions, workload.WithResourceTransformations(transforms))
	}
}

// WithInFlightMinRequeueInterval sets the minimum delay used when scheduling
// per-scope in-flight walltime burn-down requeue timers. Non-positive values
// fall back to constants.DefaultInFlightBurnDownMinRequeueInterval.
func WithInFlightMinRequeueInterval(d time.Duration) Option {
	return func(o *options) {
		if d > 0 {
			o.inFlightMinRequeueInterval = d
		} else {
			o.inFlightMinRequeueInterval = constants.DefaultInFlightBurnDownMinRequeueInterval
		}
	}
}

// WithClock overrides the clock used by the manager and its ClusterQueues.
// A nil clock is ignored and falls back to the real clock.
func WithClock(c clock.Clock) Option {
	return func(o *options) {
		if c != nil {
			o.clock = c
		}
	}
}

type Manager struct {
	sync.RWMutex
	cond sync.Cond

	client        client.Client
	statusChecker StatusChecker
	localQueues   map[string]*LocalQueue

	snapshotsMutex sync.RWMutex
	snapshots      map[string][]kueue.ClusterQueuePendingWorkload

	workloadOrdering workload.Ordering

	workloadInfoOptions []workload.InfoOption

	hm hierarchy.Manager[*ClusterQueue, *cohort]

	clock    clock.Clock
	burnDown *inFlightBurnDownController
}

func NewManager(client client.Client, checker StatusChecker, opts ...Option) *Manager {
	options := defaultOptions
	for _, opt := range opts {
		opt(&options)
	}
	clk := options.clock
	if clk == nil {
		clk = realClock
	}
	m := &Manager{
		client:         client,
		statusChecker:  checker,
		localQueues:    make(map[string]*LocalQueue),
		snapshotsMutex: sync.RWMutex{},
		snapshots:      make(map[string][]kueue.ClusterQueuePendingWorkload, 0),
		workloadOrdering: workload.Ordering{
			PodsReadyRequeuingTimestamp: options.podsReadyRequeuingTimestamp,
		},
		workloadInfoOptions: options.workloadInfoOptions,
		hm:                  hierarchy.NewManager[*ClusterQueue, *cohort](newCohort),
		clock:               clk,
	}
	m.cond.L = &m.RWMutex
	m.burnDown = newInFlightBurnDownController(clk, options.inFlightMinRequeueInterval, m.QueueInadmissibleWorkloads)
	return m
}

func (m *Manager) AddOrUpdateCohort(ctx context.Context, cohort *kueuealpha.Cohort) {
	m.Lock()
	defer m.Unlock()
	m.hm.AddCohort(cohort.Name)
	m.hm.UpdateCohortEdge(cohort.Name, cohort.Spec.Parent)
	if m.requeueWorkloadsCohort(ctx, m.hm.Cohorts[cohort.Name]) {
		m.Broadcast()
	}
}

func (m *Manager) DeleteCohort(cohortName string) {
	m.Lock()
	defer m.Unlock()
	m.hm.DeleteCohort(cohortName)
}

func (m *Manager) AddClusterQueue(ctx context.Context, cq *kueue.ClusterQueue) error {
	m.Lock()
	defer m.Unlock()

	if _, ok := m.hm.ClusterQueues[cq.Name]; ok {
		return errClusterQueueAlreadyExists
	}

	cqImpl, err := newClusterQueueWithClock(cq, m.workloadOrdering, m.clock)
	if err != nil {
		return err
	}
	m.hm.AddClusterQueue(cqImpl)
	m.hm.UpdateClusterQueueEdge(cq.Name, cq.Spec.Cohort)

	// Iterate through existing queues, as queues corresponding to this cluster
	// queue might have been added earlier.
	var queues kueue.LocalQueueList
	if err := m.client.List(ctx, &queues, client.MatchingFields{utilindexer.QueueClusterQueueKey: cq.Name}); err != nil {
		return fmt.Errorf("listing queues pointing to the cluster queue: %w", err)
	}
	addedWorkloads := false
	for _, q := range queues.Items {
		qImpl := m.localQueues[Key(&q)]
		if qImpl != nil {
			added := cqImpl.AddFromLocalQueue(qImpl)
			addedWorkloads = addedWorkloads || added
		}
	}

	queued := m.requeueWorkloadsCQ(ctx, cqImpl)
	m.reportPendingWorkloads(cq.Name, cqImpl)
	if queued || addedWorkloads {
		m.Broadcast()
	}
	return nil
}

func (m *Manager) UpdateClusterQueue(ctx context.Context, cq *kueue.ClusterQueue, specUpdated bool) error {
	m.Lock()
	defer m.Unlock()
	cqImpl, ok := m.hm.ClusterQueues[cq.Name]
	if !ok {
		return ErrClusterQueueDoesNotExist
	}

	oldActive := cqImpl.Active()
	// TODO(#8): recreate heap based on a change of queueing policy.
	if err := cqImpl.Update(cq); err != nil {
		return err
	}
	m.hm.UpdateClusterQueueEdge(cq.Name, cq.Spec.Cohort)

	// TODO(#8): Selectively move workloads based on the exact event.
	// If any workload becomes admissible or the queue becomes active.
	if (specUpdated && m.requeueWorkloadsCQ(ctx, cqImpl)) || (!oldActive && cqImpl.Active()) {
		m.reportPendingWorkloads(cq.Name, cqImpl)
		m.Broadcast()
	}
	return nil
}

func (m *Manager) DeleteClusterQueue(cq *kueue.ClusterQueue) {
	func() {
		m.Lock()
		defer m.Unlock()
		cqImpl := m.hm.ClusterQueues[cq.Name]
		if cqImpl == nil {
			return
		}
		m.hm.DeleteClusterQueue(cq.Name)
		metrics.ClearClusterQueueMetrics(cq.Name)
	}()
	m.CancelInFlightBurnDownForClusterQueue(kueue.ClusterQueueReference(cq.Name))
}

func (m *Manager) AddLocalQueue(ctx context.Context, q *kueue.LocalQueue) error {
	m.Lock()
	defer m.Unlock()

	key := Key(q)
	if _, ok := m.localQueues[key]; ok {
		return fmt.Errorf("queue %q already exists", q.Name)
	}
	qImpl := newLocalQueue(q)
	m.localQueues[key] = qImpl
	// Iterate through existing workloads, as workloads corresponding to this
	// queue might have been added earlier.
	var workloads kueue.WorkloadList
	if err := m.client.List(ctx, &workloads, client.MatchingFields{utilindexer.WorkloadQueueKey: q.Name}, client.InNamespace(q.Namespace)); err != nil {
		return fmt.Errorf("listing workloads that match the queue: %w", err)
	}
	for _, w := range workloads.Items {
		if workload.HasQuotaReservation(&w) {
			continue
		}
		workload.AdjustResources(ctx, m.client, &w)
		qImpl.AddOrUpdate(workload.NewInfo(&w, m.workloadInfoOptions...))
	}
	cq := m.hm.ClusterQueues[qImpl.ClusterQueue]
	if cq != nil && cq.AddFromLocalQueue(qImpl) {
		m.Broadcast()
	}
	return nil
}

func (m *Manager) UpdateLocalQueue(q *kueue.LocalQueue) error {
	m.Lock()
	defer m.Unlock()
	qImpl, ok := m.localQueues[Key(q)]
	if !ok {
		return ErrQueueDoesNotExist
	}
	if qImpl.ClusterQueue != string(q.Spec.ClusterQueue) {
		oldCQ := m.hm.ClusterQueues[qImpl.ClusterQueue]
		if oldCQ != nil {
			oldCQ.DeleteFromLocalQueue(qImpl)
		}
		newCQ := m.hm.ClusterQueues[string(q.Spec.ClusterQueue)]
		if newCQ != nil && newCQ.AddFromLocalQueue(qImpl) {
			m.Broadcast()
		}
	}
	qImpl.update(q)
	return nil
}

func (m *Manager) DeleteLocalQueue(q *kueue.LocalQueue) {
	var cqToCancel kueue.ClusterQueueReference
	func() {
		m.Lock()
		defer m.Unlock()
		key := Key(q)
		qImpl := m.localQueues[key]
		if qImpl == nil {
			return
		}
		cq := m.hm.ClusterQueues[qImpl.ClusterQueue]
		if cq != nil {
			hadInadmissible := cq.PendingInadmissible() > 0
			cq.DeleteFromLocalQueue(qImpl)
			if hadInadmissible && cq.PendingInadmissible() == 0 {
				cqToCancel = kueue.ClusterQueueReference(qImpl.ClusterQueue)
			}
		}
		delete(m.localQueues, key)
	}()
	if cqToCancel != "" {
		m.CancelInFlightBurnDownForClusterQueue(cqToCancel)
	}
}

func (m *Manager) PendingWorkloads(q *kueue.LocalQueue) (int32, error) {
	m.RLock()
	defer m.RUnlock()

	qImpl, ok := m.localQueues[Key(q)]
	if !ok {
		return 0, ErrQueueDoesNotExist
	}

	return int32(len(qImpl.items)), nil
}

func (m *Manager) Pending(cq *kueue.ClusterQueue) (int, error) {
	m.RLock()
	defer m.RUnlock()

	cqImpl, ok := m.hm.ClusterQueues[cq.Name]
	if !ok {
		return 0, ErrClusterQueueDoesNotExist
	}

	return cqImpl.Pending(), nil
}

func (m *Manager) QueueForWorkloadExists(wl *kueue.Workload) bool {
	m.RLock()
	defer m.RUnlock()
	_, ok := m.localQueues[workload.QueueKey(wl)]
	return ok
}

// ClusterQueueForWorkload returns the name of the ClusterQueue where the
// workload should be queued and whether it exists.
// Returns empty string if the queue doesn't exist.
func (m *Manager) ClusterQueueForWorkload(wl *kueue.Workload) (string, bool) {
	m.RLock()
	defer m.RUnlock()
	q, ok := m.localQueues[workload.QueueKey(wl)]
	if !ok {
		return "", false
	}
	_, ok = m.hm.ClusterQueues[q.ClusterQueue]
	return q.ClusterQueue, ok
}

// AddOrUpdateWorkload adds or updates workload to the corresponding queue.
// Returns whether the queue existed.
func (m *Manager) AddOrUpdateWorkload(w *kueue.Workload) bool {
	m.Lock()
	defer m.Unlock()
	return m.AddOrUpdateWorkloadWithoutLock(w)
}

func (m *Manager) AddOrUpdateWorkloadWithoutLock(w *kueue.Workload) bool {
	qKey := workload.QueueKey(w)
	q := m.localQueues[qKey]
	if q == nil {
		return false
	}
	wInfo := workload.NewInfo(w, m.workloadInfoOptions...)
	q.AddOrUpdate(wInfo)
	cq := m.hm.ClusterQueues[q.ClusterQueue]
	if cq == nil {
		return false
	}
	cq.PushOrUpdate(wInfo)
	m.reportPendingWorkloads(q.ClusterQueue, cq)
	m.Broadcast()
	return true
}

// RequeueWorkload requeues the workload ensuring that the queue and the
// workload still exist in the client cache and not admitted. It won't
// requeue if the workload is already in the queue (possible if the workload was updated).
func (m *Manager) RequeueWorkload(ctx context.Context, info *workload.Info, reason RequeueReason) bool {
	m.Lock()
	defer m.Unlock()

	var w kueue.Workload
	// Always get the newest workload to avoid requeuing the out-of-date obj.
	err := m.client.Get(ctx, client.ObjectKeyFromObject(info.Obj), &w)
	// Since the client is cached, the only possible error is NotFound
	if apierrors.IsNotFound(err) || workload.HasQuotaReservation(&w) {
		return false
	}

	q := m.localQueues[workload.QueueKey(&w)]
	if q == nil {
		return false
	}
	info.Update(&w)
	q.AddOrUpdate(info)
	cq := m.hm.ClusterQueues[q.ClusterQueue]
	if cq == nil {
		return false
	}

	added := cq.RequeueIfNotPresent(info, reason)
	m.reportPendingWorkloads(q.ClusterQueue, cq)
	if added {
		m.Broadcast()
	}
	return added
}

func (m *Manager) DeleteWorkload(w *kueue.Workload) {
	var cqToCancel kueue.ClusterQueueReference
	func() {
		m.Lock()
		defer m.Unlock()
		qKey := workload.QueueKey(w)
		q := m.localQueues[qKey]
		var cq *ClusterQueue
		if q != nil {
			cq = m.hm.ClusterQueues[q.ClusterQueue]
		}
		hadInadmissible := cq != nil && cq.PendingInadmissible() > 0
		m.deleteWorkloadFromQueueAndClusterQueue(w, qKey)
		// Only cancel burn-down timers here if removing this workload left the
		// ClusterQueue with zero inadmissible workloads to wake. Quota-holding
		// deletions/completions/evictions wake and cancel via
		// QueueAssociatedInadmissibleWorkloadsAfter.
		if hadInadmissible && cq.PendingInadmissible() == 0 {
			cqToCancel = kueue.ClusterQueueReference(q.ClusterQueue)
		}
	}()
	if cqToCancel != "" {
		m.CancelInFlightBurnDownForClusterQueue(cqToCancel)
	}
}

func (m *Manager) deleteWorkloadFromQueueAndClusterQueue(w *kueue.Workload, qKey string) {
	q := m.localQueues[qKey]
	if q == nil {
		return
	}
	delete(q.items, workload.Key(w))
	cq := m.hm.ClusterQueues[q.ClusterQueue]
	if cq != nil {
		cq.Delete(w)
		m.reportPendingWorkloads(q.ClusterQueue, cq)
	}
}

// QueueAssociatedInadmissibleWorkloadsAfter requeues into the heaps all
// previously inadmissible workloads in the same ClusterQueue and cohort (if
// they exist) as the provided admitted workload to the heaps.
// An optional action can be executed at the beginning of the function,
// while holding the lock, to provide atomicity with the operations in the
// queues.
func (m *Manager) QueueAssociatedInadmissibleWorkloadsAfter(ctx context.Context, w *kueue.Workload, action func()) {
	var cqsToCancel sets.Set[kueue.ClusterQueueReference]
	func() {
		m.Lock()
		defer m.Unlock()
		if action != nil {
			action()
		}

		var cq *ClusterQueue
		if q := m.localQueues[workload.QueueKey(w)]; q != nil {
			cq = m.hm.ClusterQueues[q.ClusterQueue]
		}
		if cq == nil && w.Status.Admission != nil && w.Status.Admission.ClusterQueue != "" {
			cq = m.hm.ClusterQueues[string(w.Status.Admission.ClusterQueue)]
		}
		if cq == nil {
			return
		}

		cqsToCancel = m.collectRequeueClusterQueuesLocked(cq)
		if m.requeueWorkloadsCQ(ctx, cq) {
			m.Broadcast()
		}
	}()
	for cqName := range cqsToCancel {
		m.CancelInFlightBurnDownForClusterQueue(cqName)
	}
}

// QueueInadmissibleWorkloads moves all inadmissibleWorkloads in
// corresponding ClusterQueues to heap. If at least one workload queued,
// we will broadcast the event.
func (m *Manager) QueueInadmissibleWorkloads(ctx context.Context, cqNames sets.Set[string]) {
	m.Lock()
	defer m.Unlock()
	if len(cqNames) == 0 {
		return
	}

	var queued bool
	for name := range cqNames {
		cq, exists := m.hm.ClusterQueues[name]
		if !exists {
			continue
		}
		if m.requeueWorkloadsCQ(ctx, cq) {
			queued = true
		}
	}

	if queued {
		m.Broadcast()
	}
}

// requeueWorkloadsCQ moves all workloads in the same
// cohort with this ClusterQueue from inadmissibleWorkloads to heap. If the
// cohort of this ClusterQueue is empty, it just moves all workloads in this
// ClusterQueue. If at least one workload is moved, returns true, otherwise
// returns false.
// The events listed below could make workloads in the same cohort admissible.
// Then requeueWorkloadsCQ need to be invoked.
// 1. delete events for any admitted workload in the cohort.
// 2. add events of any cluster queue in the cohort.
// 3. update events of any cluster queue in the cohort.
// 4. update of cohort.
//
// WARNING: must hold a read-lock on the manager when calling,
// or otherwise risk encountering an infinite loop if a Cohort
// cycle is introduced.
func (m *Manager) requeueWorkloadsCQ(ctx context.Context, cq *ClusterQueue) bool {
	if cq.HasParent() {
		return m.requeueWorkloadsCohort(ctx, cq.Parent())
	}
	return cq.QueueInadmissibleWorkloads(ctx, m.client)
}

// moveWorkloadsCohorts checks for a cycle, the moves all inadmissible
// workloads in the Cohort tree. If a cycle exists, or no workloads were
// moved, it returns false.
//
// WARNING: must hold a read-lock on the manager when calling,
// or otherwise risk encountering an infinite loop if a Cohort
// cycle is introduced.
func (m *Manager) requeueWorkloadsCohort(ctx context.Context, cohort *cohort) bool {
	log := ctrl.LoggerFrom(ctx)

	if m.hm.CycleChecker.HasCycle(cohort) {
		log.V(2).Info("Attempted to move workloads from Cohort which has cycle", "cohort", cohort.GetName())
		return false
	}
	root := cohort.getRootUnsafe()
	log.V(2).Info("Attempting to move workloads", "cohort", cohort.Name, "root", root.Name)
	return requeueWorkloadsCohortSubtree(ctx, m, root)
}

func requeueWorkloadsCohortSubtree(ctx context.Context, m *Manager, cohort *cohort) bool {
	queued := false
	for _, clusterQueue := range cohort.ChildCQs() {
		queued = clusterQueue.QueueInadmissibleWorkloads(ctx, m.client) || queued
	}
	for _, childCohort := range cohort.ChildCohorts() {
		queued = requeueWorkloadsCohortSubtree(ctx, m, childCohort) || queued
	}
	return queued
}

// UpdateWorkload updates the workload to the corresponding queue or adds it if
// it didn't exist. Returns whether the queue existed.
func (m *Manager) UpdateWorkload(oldW, w *kueue.Workload) bool {
	var (
		updated    bool
		cqToCancel kueue.ClusterQueueReference
	)
	func() {
		m.Lock()
		defer m.Unlock()
		if oldW.Spec.QueueName != w.Spec.QueueName {
			oldQKey := workload.QueueKey(oldW)
			var oldCQ *ClusterQueue
			var oldCQName string
			if oldQ := m.localQueues[oldQKey]; oldQ != nil {
				oldCQName = oldQ.ClusterQueue
				oldCQ = m.hm.ClusterQueues[oldCQName]
			}
			hadInadmissible := oldCQ != nil && oldCQ.PendingInadmissible() > 0
			m.deleteWorkloadFromQueueAndClusterQueue(w, oldQKey)
			if hadInadmissible && oldCQ.PendingInadmissible() == 0 {
				cqToCancel = kueue.ClusterQueueReference(oldCQName)
			}
		}
		updated = m.AddOrUpdateWorkloadWithoutLock(w)
	}()
	if cqToCancel != "" {
		m.CancelInFlightBurnDownForClusterQueue(cqToCancel)
	}
	return updated
}

// ScheduleInFlightBurnDown schedules or coalesces a per-scope burn-down requeue
// timer for workloads held by WalltimePolicy.spec.inFlightLimit.
// The delay is clamped to max(minRequeueInterval, delta); multiple calls for the
// same scopeKey coalesce onto a single timer firing at the earliest deadline and
// aggregate all affected ClusterQueues.
func (m *Manager) ScheduleInFlightBurnDown(scopeKey string, cqName kueue.ClusterQueueReference, delta time.Duration) {
	if m.burnDown == nil {
		return
	}
	m.burnDown.schedule(scopeKey, cqName, delta)
}

// CancelInFlightBurnDownForClusterQueue removes cqName from pending burn-down
// scopes and cancels any scope timers that no longer reference a ClusterQueue.
func (m *Manager) CancelInFlightBurnDownForClusterQueue(cqName kueue.ClusterQueueReference) {
	if m.burnDown == nil {
		return
	}
	m.burnDown.cancelClusterQueue(cqName)
}

// CancelInFlightBurnDown cancels any pending burn-down timer for scopeKey.
func (m *Manager) CancelInFlightBurnDown(scopeKey string) {
	if m.burnDown == nil {
		return
	}
	m.burnDown.cancelScope(scopeKey)
}

func (m *Manager) collectRequeueClusterQueuesLocked(cq *ClusterQueue) sets.Set[kueue.ClusterQueueReference] {
	if !cq.HasParent() {
		return sets.New(kueue.ClusterQueueReference(cq.GetName()))
	}
	parent := cq.Parent()
	if m.hm.CycleChecker.HasCycle(parent) {
		return nil
	}
	cqs := sets.New[kueue.ClusterQueueReference]()
	collectCohortClusterQueuesLocked(parent.getRootUnsafe(), cqs)
	return cqs
}

func collectCohortClusterQueuesLocked(c *cohort, out sets.Set[kueue.ClusterQueueReference]) {
	for _, cq := range c.ChildCQs() {
		out.Insert(kueue.ClusterQueueReference(cq.GetName()))
	}
	for _, child := range c.ChildCohorts() {
		collectCohortClusterQueuesLocked(child, out)
	}
}

// CleanUpOnContext tracks the context. When closed, it stops active burn-down
// timers and wakes routines waiting on elements to be available. It should be
// called before doing any calls to Heads.
func (m *Manager) CleanUpOnContext(ctx context.Context) {
	if m.burnDown != nil {
		m.burnDown.setContext(ctx)
	}
	<-ctx.Done()
	if m.burnDown != nil {
		m.burnDown.stop()
	}
	m.Broadcast()
}

// Heads returns the heads of the queues, along with their associated ClusterQueue.
// It blocks if the queues empty until they have elements or the context terminates.
func (m *Manager) Heads(ctx context.Context) []workload.Info {
	m.Lock()
	defer m.Unlock()
	log := ctrl.LoggerFrom(ctx)
	for {
		workloads := m.heads()
		log.V(3).Info("Obtained ClusterQueue heads", "count", len(workloads))
		if len(workloads) != 0 {
			return workloads
		}
		select {
		case <-ctx.Done():
			return nil
		default:
			m.cond.Wait()
		}
	}
}

func (m *Manager) heads() []workload.Info {
	var workloads []workload.Info
	for cqName, cq := range m.hm.ClusterQueues {
		// Cache might be nil in tests, if cache is nil, we'll skip the check.
		if m.statusChecker != nil && !m.statusChecker.ClusterQueueActive(cqName) {
			continue
		}
		wl := cq.Pop()
		if wl == nil {
			continue
		}
		m.reportPendingWorkloads(cqName, cq)
		wlCopy := *wl
		wlCopy.ClusterQueue = cqName
		workloads = append(workloads, wlCopy)
		q := m.localQueues[workload.QueueKey(wl.Obj)]
		delete(q.items, workload.Key(wl.Obj))
	}
	return workloads
}

func (m *Manager) Broadcast() {
	m.cond.Broadcast()
}

func (m *Manager) reportPendingWorkloads(cqName string, cq *ClusterQueue) {
	active := cq.PendingActive()
	inadmissible := cq.PendingInadmissible()
	if m.statusChecker != nil && !m.statusChecker.ClusterQueueActive(cqName) {
		inadmissible += active
		active = 0
	}
	metrics.ReportPendingWorkloads(cqName, active, inadmissible)
}

func (m *Manager) GetClusterQueueNames() []string {
	m.RLock()
	defer m.RUnlock()
	clusterQueueNames := make([]string, 0, len(m.hm.ClusterQueues))
	for k := range m.hm.ClusterQueues {
		clusterQueueNames = append(clusterQueueNames, k)
	}
	return clusterQueueNames
}

func (m *Manager) getClusterQueue(cqName string) *ClusterQueue {
	m.RLock()
	defer m.RUnlock()
	return m.hm.ClusterQueues[cqName]
}

func (m *Manager) PendingWorkloadsInfo(cqName string) []*workload.Info {
	cq := m.getClusterQueue(cqName)
	if cq == nil {
		return nil
	}
	return cq.Snapshot()
}

// ClusterQueueFromLocalQueue returns ClusterQueue name and whether it's found,
// given a QueueKey(namespace/localQueueName) as the parameter
func (m *Manager) ClusterQueueFromLocalQueue(localQueueKey string) (string, bool) {
	m.RLock()
	defer m.RUnlock()
	if lq, ok := m.localQueues[localQueueKey]; ok {
		return lq.ClusterQueue, true
	}
	return "", false
}

func QueueKey(namespace, name string) string {
	return fmt.Sprintf("%s/%s", namespace, name)
}

// UpdateSnapshot computes the new snapshot and replaces if it differs from the
// previous version. It returns true if the snapshot was actually updated.
func (m *Manager) UpdateSnapshot(cqName string, maxCount int32) bool {
	cq := m.getClusterQueue(cqName)
	if cq == nil {
		return false
	}
	newSnapshot := make([]kueue.ClusterQueuePendingWorkload, 0)
	for index, info := range cq.Snapshot() {
		if int32(index) >= maxCount {
			break
		}
		if info == nil {
			continue
		}
		newSnapshot = append(newSnapshot, kueue.ClusterQueuePendingWorkload{
			Name:      info.Obj.Name,
			Namespace: info.Obj.Namespace,
		})
	}
	prevSnapshot := m.GetSnapshot(cqName)
	if !equality.Semantic.DeepEqual(prevSnapshot, newSnapshot) {
		m.setSnapshot(cqName, newSnapshot)
		return true
	}
	return false
}

func (m *Manager) setSnapshot(cqName string, workloads []kueue.ClusterQueuePendingWorkload) {
	m.snapshotsMutex.Lock()
	defer m.snapshotsMutex.Unlock()
	m.snapshots[cqName] = workloads
}

func (m *Manager) GetSnapshot(cqName string) []kueue.ClusterQueuePendingWorkload {
	m.snapshotsMutex.RLock()
	defer m.snapshotsMutex.RUnlock()
	return m.snapshots[cqName]
}

func (m *Manager) DeleteSnapshot(cq *kueue.ClusterQueue) {
	m.snapshotsMutex.Lock()
	defer m.snapshotsMutex.Unlock()
	delete(m.snapshots, cq.Name)
}
