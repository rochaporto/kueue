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

package inflight

import (
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/clock"
)

// DefaultMinRequeueInterval is the Alpha default minimum burn-down wake-up
// requeue interval used to coalesce scheduling re-evaluations.
const DefaultMinRequeueInterval = 30 * time.Second

// RequeueFunc is invoked when a scope's burn-down wake-up timer fires.
type RequeueFunc func(scope ScopeKey, cqNames sets.Set[string])

type scopeTimer struct {
	fireAt  time.Time
	timer   clock.Timer
	cqNames sets.Set[string]
	done    chan struct{}
}

// BurnDownManager schedules coalesced per-scope wake-up timers that requeue
// inadmissible workloads once active commitments burn down enough for a blocked
// candidate to fit. Timers are cancelled early when workloads complete or are
// evicted, and torn down cleanly on Stop().
type BurnDownManager struct {
	mu                 sync.Mutex
	clk                clock.WithTicker
	minRequeueInterval time.Duration
	onFire             RequeueFunc
	timers             map[ScopeKey]*scopeTimer
	stopped            bool
}

// NewBurnDownManager constructs a BurnDownManager using clk (defaulting to
// clock.RealClock) and minRequeueInterval (defaulting to DefaultMinRequeueInterval).
func NewBurnDownManager(clk clock.WithTicker, minRequeueInterval time.Duration, onFire RequeueFunc) *BurnDownManager {
	if clk == nil {
		clk = clock.RealClock{}
	}
	if minRequeueInterval <= 0 {
		minRequeueInterval = DefaultMinRequeueInterval
	}
	return &BurnDownManager{
		clk:                clk,
		minRequeueInterval: minRequeueInterval,
		onFire:             onFire,
		timers:             make(map[ScopeKey]*scopeTimer),
	}
}

// Schedule ensures a burn-down wake-up timer is armed for scope and cqName at
// max(minRequeueInterval, delta) from now.
//
// If a timer is already scheduled for scope with an earlier or equal fireAt,
// cqName is merged into the pending wake-up set without postponing the timer.
// If the new fireAt is strictly earlier, the existing timer is replaced.
// Returns the effective clamped delay, or 0 if the manager is stopped or delta <= 0.
func (m *BurnDownManager) Schedule(scope ScopeKey, cqName string, delta time.Duration) time.Duration {
	if m == nil || cqName == "" || delta <= 0 {
		return 0
	}

	delay := max(m.minRequeueInterval, delta)

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return 0
	}

	now := m.clk.Now()
	targetFireAt := now.Add(delay)

	if existing, ok := m.timers[scope]; ok {
		existing.cqNames.Insert(cqName)
		if !targetFireAt.Before(existing.fireAt) {
			return existing.fireAt.Sub(now)
		}
		// Replace with an earlier timer while preserving all accumulated cqNames.
		cqNames := existing.cqNames.Clone()
		stopScopeTimerLocked(existing)
		m.armTimerLocked(scope, targetFireAt, delay, cqNames)
		return delay
	}

	m.armTimerLocked(scope, targetFireAt, delay, sets.New(cqName))
	return delay
}

func (m *BurnDownManager) armTimerLocked(scope ScopeKey, fireAt time.Time, delay time.Duration, cqNames sets.Set[string]) {
	st := &scopeTimer{
		fireAt:  fireAt,
		timer:   m.clk.NewTimer(delay),
		cqNames: cqNames,
		done:    make(chan struct{}),
	}
	m.timers[scope] = st

	go func(s ScopeKey, entry *scopeTimer) {
		select {
		case <-entry.done:
			return
		case <-entry.timer.C():
		}

		var fireCQs sets.Set[string]
		m.mu.Lock()
		if !m.stopped && m.timers[s] == entry {
			delete(m.timers, s)
			fireCQs = entry.cqNames.Clone()
		}
		m.mu.Unlock()

		if len(fireCQs) > 0 && m.onFire != nil {
			m.onFire(s, fireCQs)
		}
	}(scope, st)
}

// CancelScope stops and removes any pending burn-down timer for scope.
func (m *BurnDownManager) CancelScope(scope ScopeKey) bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.timers[scope]
	if !ok {
		return false
	}
	stopScopeTimerLocked(st)
	delete(m.timers, scope)
	return true
}

// CancelScopes stops and removes any pending burn-down timers for all scopes.
func (m *BurnDownManager) CancelScopes(scopes ...ScopeKey) {
	if m == nil || len(scopes) == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, scope := range scopes {
		if st, ok := m.timers[scope]; ok {
			stopScopeTimerLocked(st)
			delete(m.timers, scope)
		}
	}
}

// PendingCount returns the number of currently armed scope timers.
func (m *BurnDownManager) PendingCount() int {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.timers)
}

// Stop cancels all pending timers and prevents future scheduling.
func (m *BurnDownManager) Stop() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return
	}
	m.stopped = true
	for scope, st := range m.timers {
		stopScopeTimerLocked(st)
		delete(m.timers, scope)
	}
}

func stopScopeTimerLocked(st *scopeTimer) {
	st.timer.Stop()
	select {
	case <-st.done:
	default:
		close(st.done)
	}
}
