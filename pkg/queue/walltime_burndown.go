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

package queue

import (
	"context"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/clock"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/constants"
)

type inFlightBurnDownEntry struct {
	deadline      time.Time
	clusterQueues sets.Set[string]
}

// inFlightBurnDownState stores pure, lock-free per-scope deadline-coalescing state.
// Each scope tracks the earliest wake-up deadline required and the set of affected
// ClusterQueues to requeue when that scope's burn-down deadline expires.
type inFlightBurnDownState struct {
	entries map[string]*inFlightBurnDownEntry
}

func clampBurnDownDelay(delta, minInterval time.Duration) time.Duration {
	if minInterval <= 0 {
		minInterval = constants.DefaultInFlightBurnDownMinRequeueInterval
	}
	if delta < minInterval {
		return minInterval
	}
	return delta
}

// schedule records or coalesces a burn-down deadline for scopeKey and aggregates cqName.
// It returns the effective deadline for scopeKey and whether the scope's deadline changed
// (newly created or moved earlier). Empty scopeKey or cqName is a no-op.
func (s *inFlightBurnDownState) schedule(scopeKey string, cqName kueue.ClusterQueueReference, now time.Time, delta, minInterval time.Duration) (time.Time, bool) {
	if scopeKey == "" || cqName == "" {
		return time.Time{}, false
	}
	if s.entries == nil {
		s.entries = make(map[string]*inFlightBurnDownEntry)
	}
	newDeadline := now.Add(clampBurnDownDelay(delta, minInterval))
	entry, exists := s.entries[scopeKey]
	if !exists {
		s.entries[scopeKey] = &inFlightBurnDownEntry{
			deadline:      newDeadline,
			clusterQueues: sets.New(string(cqName)),
		}
		return newDeadline, true
	}
	entry.clusterQueues.Insert(string(cqName))
	if newDeadline.Before(entry.deadline) {
		entry.deadline = newDeadline
		return entry.deadline, true
	}
	return entry.deadline, false
}

// cancelScope removes any pending burn-down entry for scopeKey.
func (s *inFlightBurnDownState) cancelScope(scopeKey string) bool {
	if scopeKey == "" || len(s.entries) == 0 {
		return false
	}
	if _, exists := s.entries[scopeKey]; !exists {
		return false
	}
	delete(s.entries, scopeKey)
	return true
}

// cancelClusterQueue removes cqName from all pending scope entries and deletes any
// scope whose affected ClusterQueue set becomes empty. It returns true if at least
// one scope entry was deleted.
func (s *inFlightBurnDownState) cancelClusterQueue(cqName kueue.ClusterQueueReference) bool {
	if cqName == "" || len(s.entries) == 0 {
		return false
	}
	name := string(cqName)
	removedScope := false
	for scopeKey, entry := range s.entries {
		if !entry.clusterQueues.Has(name) {
			continue
		}
		entry.clusterQueues.Delete(name)
		if entry.clusterQueues.Len() == 0 {
			delete(s.entries, scopeKey)
			removedScope = true
		}
	}
	return removedScope
}

// popExpired removes every scope whose deadline is at or before now and returns
// the union of their registered ClusterQueue names.
func (s *inFlightBurnDownState) popExpired(now time.Time) sets.Set[string] {
	if len(s.entries) == 0 {
		return nil
	}
	var expiredCQs sets.Set[string]
	for scopeKey, entry := range s.entries {
		if !entry.deadline.After(now) {
			if expiredCQs == nil {
				expiredCQs = sets.New[string]()
			}
			expiredCQs.Insert(entry.clusterQueues.UnsortedList()...)
			delete(s.entries, scopeKey)
		}
	}
	return expiredCQs
}

// earliestDeadline returns the earliest pending deadline across all scopes.
func (s *inFlightBurnDownState) earliestDeadline() (time.Time, bool) {
	if len(s.entries) == 0 {
		return time.Time{}, false
	}
	var earliest time.Time
	first := true
	for _, entry := range s.entries {
		if first || entry.deadline.Before(earliest) {
			earliest = entry.deadline
			first = false
		}
	}
	return earliest, true
}

func (s *inFlightBurnDownState) len() int {
	return len(s.entries)
}

func (s *inFlightBurnDownState) clear() {
	clear(s.entries)
}

// inFlightBurnDownController manages coalesced per-scope burn-down wake-up timers
// backed by a single lazily started worker goroutine and a single active clock.Timer
// tracking the earliest pending scope deadline.
type inFlightBurnDownController struct {
	mu          sync.Mutex
	clock       clock.Clock
	minInterval time.Duration
	onWake      func(ctx context.Context, cqNames sets.Set[string])

	state inFlightBurnDownState

	timer         clock.Timer
	timerDeadline time.Time
	timerGen      uint64

	wakeCh  chan struct{}
	stopCh  chan struct{}
	ctx     context.Context
	stopped bool
	running bool
	wg      sync.WaitGroup
}

func newInFlightBurnDownController(
	clk clock.Clock,
	minInterval time.Duration,
	onWake func(ctx context.Context, cqNames sets.Set[string]),
) *inFlightBurnDownController {
	if clk == nil {
		clk = realClock
	}
	if minInterval <= 0 {
		minInterval = constants.DefaultInFlightBurnDownMinRequeueInterval
	}
	return &inFlightBurnDownController{
		clock:       clk,
		minInterval: minInterval,
		onWake:      onWake,
		wakeCh:      make(chan struct{}, 1),
		stopCh:      make(chan struct{}),
	}
}

func (c *inFlightBurnDownController) setContext(ctx context.Context) {
	c.mu.Lock()
	c.ctx = ctx
	c.mu.Unlock()
}

func (c *inFlightBurnDownController) schedule(scopeKey string, cqName kueue.ClusterQueueReference, delta time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped || scopeKey == "" || cqName == "" {
		return
	}
	now := c.clock.Now()
	c.state.schedule(scopeKey, cqName, now, delta, c.minInterval)
	c.rearmLocked(now)
}

func (c *inFlightBurnDownController) cancelScope(scopeKey string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped {
		return
	}
	if !c.state.cancelScope(scopeKey) {
		return
	}
	c.rearmLocked(c.clock.Now())
}

func (c *inFlightBurnDownController) cancelClusterQueue(cqName kueue.ClusterQueueReference) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped {
		return
	}
	if !c.state.cancelClusterQueue(cqName) {
		return
	}
	c.rearmLocked(c.clock.Now())
}

func (c *inFlightBurnDownController) stop() {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		c.wg.Wait()
		return
	}
	c.stopped = true
	c.stopTimerLocked()
	c.state.clear()
	close(c.stopCh)
	c.mu.Unlock()
	c.wg.Wait()
}

func (c *inFlightBurnDownController) rearmLocked(now time.Time) {
	earliest, ok := c.state.earliestDeadline()
	if !ok {
		if c.timer != nil {
			c.stopTimerLocked()
			c.signalWakeLocked()
		}
		return
	}
	if c.timer != nil && c.timerDeadline.Equal(earliest) {
		return
	}
	c.stopTimerLocked()
	delay := earliest.Sub(now)
	if delay < 0 {
		delay = 0
	}
	c.timer = c.clock.NewTimer(delay)
	c.timerDeadline = earliest
	c.timerGen++
	if !c.running {
		c.running = true
		c.wg.Add(1)
		go c.run()
	}
	c.signalWakeLocked()
}

func (c *inFlightBurnDownController) stopTimerLocked() {
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
		c.timerDeadline = time.Time{}
		c.timerGen++
	}
}

func (c *inFlightBurnDownController) signalWakeLocked() {
	select {
	case c.wakeCh <- struct{}{}:
	default:
	}
}

func (c *inFlightBurnDownController) run() {
	defer c.wg.Done()
	for {
		c.mu.Lock()
		if c.stopped || c.timer == nil {
			c.running = false
			c.mu.Unlock()
			return
		}
		timer := c.timer
		gen := c.timerGen
		stopCh := c.stopCh
		c.mu.Unlock()

		select {
		case <-stopCh:
			c.mu.Lock()
			c.running = false
			c.mu.Unlock()
			return
		case <-c.wakeCh:
			continue
		case <-timer.C():
			c.fireExpired(gen)
		}
	}
}

func (c *inFlightBurnDownController) fireExpired(firedGen uint64) {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	if c.timerGen == firedGen {
		c.timer = nil
		c.timerDeadline = time.Time{}
	}
	now := c.clock.Now()
	cqs := c.state.popExpired(now)
	c.rearmLocked(now)
	ctx := c.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Unlock()

	if len(cqs) > 0 && ctx.Err() == nil && c.onWake != nil {
		c.onWake(ctx, cqs)
	}
}

func (c *inFlightBurnDownController) pendingScopeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state.len()
}

func (c *inFlightBurnDownController) isRunning() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.running
}
