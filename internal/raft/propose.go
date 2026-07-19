package raft

import "context"

// proposal is a client waiting for its command to be committed and applied.
type proposal struct {
	term Term
	done chan proposalResult
}

type proposalResult struct {
	value any
	err   error
}

// Propose submits a command to the cluster and waits for it to be applied.
//
// It only works on the leader. On success it returns whatever the state machine
// returned for that command, which means the caller is reading a value that a
// majority of the cluster has durably agreed on.
func (n *Node) Propose(ctx context.Context, cmd []byte) (any, error) {
	n.mu.Lock()
	if n.role != Leader {
		leader := n.leaderID
		n.mu.Unlock()
		return nil, NotLeaderError{Leader: leader}
	}

	entry := Entry{
		Term:    n.currentTerm,
		Index:   n.rlog.lastIndex() + 1,
		Command: cmd,
	}
	n.rlog.append(entry)
	n.persistEntries([]Entry{entry})

	done := make(chan proposalResult, 1)
	n.pending[entry.Index] = &proposal{term: entry.Term, done: done}

	// In a single-node cluster our own copy is already a majority.
	n.advanceCommitIndex()
	// Push the entry out now rather than waiting for the next heartbeat tick.
	n.broadcastAppendEntries()
	n.mu.Unlock()

	select {
	case res := <-done:
		return res.value, res.err
	case <-ctx.Done():
		n.dropProposal(entry.Index)
		return nil, ctx.Err()
	case <-n.stopped:
		return nil, ErrStopped
	}
}

// resolveProposal hands an applied entry's result back to whoever is waiting.
func (n *Node) resolveProposal(index Index, term Term, value any) {
	n.mu.Lock()
	p, ok := n.pending[index]
	delete(n.pending, index)
	n.mu.Unlock()

	if !ok {
		return // nobody waiting: a follower applying, or the client gave up
	}
	if p.term != term {
		// Something else committed at our index, so our entry was overwritten
		// by a leader that outlived us.
		p.done <- proposalResult{err: ErrLostLeadership}
		return
	}
	p.done <- proposalResult{value: value}
}

func (n *Node) dropProposal(index Index) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.pending, index)
}

// failPending aborts everything still waiting. Called when we stop leading, so
// clients find out promptly instead of blocking until their deadline.
//
// Caller must hold mu.
func (n *Node) failPending(err error) {
	for index, p := range n.pending {
		p.done <- proposalResult{err: err}
		delete(n.pending, index)
	}
}
