package raft

// signalApply nudges the apply loop. The notify channel is buffered with room
// for one, so a burst of commits collapses into a single wakeup and the sender
// never blocks.
//
// Caller must hold mu.
func (n *Node) signalApply() {
	select {
	case n.applyNotify <- struct{}{}:
	default:
	}
}

func (n *Node) applyLoop() {
	defer n.wg.Done()

	for {
		select {
		case <-n.stopped:
			return
		case <-n.applyNotify:
			n.applyCommitted()
			n.maybeSnapshot()
		}
	}
}

// applyCommitted feeds every newly committed entry to the state machine, in
// order. Only this goroutine advances lastApplied, so the sequence can never be
// interleaved or replayed.
func (n *Node) applyCommitted() {
	n.smMu.Lock()
	defer n.smMu.Unlock()

	for {
		n.mu.Lock()
		if n.lastApplied >= n.commitIndex {
			n.mu.Unlock()
			return
		}
		next := n.lastApplied + 1
		entry, ok := n.rlog.at(next)
		if !ok {
			// Compacted out from under us — a snapshot install covered it.
			n.mu.Unlock()
			return
		}
		n.mu.Unlock()

		// Applied outside the lock: a slow state machine must not stall
		// heartbeats or elections.
		var result any
		if entry.Command != nil {
			result = n.sm.Apply(entry.Command)
		}

		n.mu.Lock()
		n.lastApplied = next
		n.mu.Unlock()

		n.resolveProposal(next, entry.Term, result)
	}
}
