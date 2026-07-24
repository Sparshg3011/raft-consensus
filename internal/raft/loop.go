package raft

import "time"

// Start launches the node's background loop. It returns immediately.
func (n *Node) Start() {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.resetElectionTimer()
	n.spawn(n.run)
	n.spawn(n.applyLoop)
}

// Stop shuts the node down and waits for its goroutines to finish. It is safe
// to call more than once, and safe to call while requests are in flight.
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		// Setting the flag under the lock is what makes the wait below safe.
		// Every goroutine is launched through spawn, also under the lock, so
		// once this returns no new one can start — and sync.WaitGroup requires
		// exactly that: no Add may race with a Wait.
		n.mu.Lock()
		n.stopping = true
		n.mu.Unlock()

		close(n.stopped)
	})
	n.wg.Wait()
}

// spawn runs fn in the background, unless the node is already shutting down.
//
// Caller must hold mu.
func (n *Node) spawn(fn func()) {
	if n.stopping {
		return
	}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		fn()
	}()
}

// tickInterval is how often the node wakes up to look at its clocks. It has to
// be a good bit finer than the heartbeat, otherwise timers fire late and
// followers start elections against a healthy leader.
func (n *Node) tickInterval() time.Duration {
	d := n.cfg.HeartbeatInterval / 4
	if d < time.Millisecond {
		d = time.Millisecond
	}
	return d
}

func (n *Node) run() {
	ticker := time.NewTicker(n.tickInterval())
	defer ticker.Stop()

	for {
		select {
		case <-n.stopped:
			return
		case <-ticker.C:
			n.tick()
		}
	}
}

// tick is one pass of the state machine's clock.
func (n *Node) tick() {
	n.mu.Lock()
	defer n.mu.Unlock()

	now := time.Now()

	if n.role == Leader {
		if now.After(n.heartbeatDue) {
			n.heartbeatDue = now.Add(n.cfg.HeartbeatInterval)
			n.broadcastAppendEntries()
		}
		return
	}
	// No word from a leader in a while, so assume there isn't one and run.
	if now.After(n.electionDeadline) {
		n.preCampaign()
	}
}
