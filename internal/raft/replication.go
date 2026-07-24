package raft

import (
	"context"
	"time"
)

// broadcastAppendEntries pushes the log out to every peer. With no new entries
// to send this is just a heartbeat, which is what keeps followers from starting
// elections.
//
// Caller must hold mu.
func (n *Node) broadcastAppendEntries() {
	for _, peer := range n.peers {
		n.replicateTo(peer)
	}
}

// replicateTo sends one peer whatever the leader thinks it is missing.
//
// nextIndex is only a guess. It starts optimistically at the end of our log and
// walks backwards each time the follower rejects, until the two logs line up.
//
// Caller must hold mu.
func (n *Node) replicateTo(peer NodeID) {
	next := n.nextIndex[peer]
	if next < 1 {
		next = 1
	}

	prevIndex := next - 1
	prevTerm, ok := n.rlog.term(prevIndex)
	if !ok {
		// The entry this peer needs to check against has been compacted away,
		// so there is nothing in the log to send. Ship the snapshot that
		// replaced it instead.
		n.sendSnapshot(peer)
		return
	}

	term := n.currentTerm
	args := &AppendEntriesArgs{
		Term:         term,
		LeaderID:     n.id,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  prevTerm,
		Entries:      n.rlog.from(next),
		LeaderCommit: n.commitIndex,
	}

	n.spawn(func() {
		ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ElectionTimeout)
		defer cancel()

		reply, err := n.transport.AppendEntries(ctx, peer, args)
		if err != nil {
			return // retried on the next heartbeat
		}

		n.mu.Lock()
		defer n.mu.Unlock()
		n.handleAppendReply(peer, args, reply)
	})
}

// handleAppendReply folds one follower's answer back into leader state.
//
// Caller must hold mu.
func (n *Node) handleAppendReply(peer NodeID, args *AppendEntriesArgs, reply *AppendEntriesReply) {
	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term, "")
		return
	}
	// A reply to a request we sent in an earlier term, or before we were
	// deposed. It says nothing about the present, so drop it.
	if n.role != Leader || n.currentTerm != args.Term {
		return
	}

	if reply.Success {
		// Derive the match point from what we sent, not from the log as it
		// stands now — it may have grown while this request was in flight.
		match := args.PrevLogIndex + Index(len(args.Entries))
		if match > n.matchIndex[peer] {
			n.matchIndex[peer] = match
			n.nextIndex[peer] = match + 1
			n.advanceCommitIndex()
		}
		return
	}

	n.nextIndex[peer] = n.backoffIndex(reply)
}

// backoffIndex turns a rejection into the next index worth trying. The naive
// version steps back one index per round trip; the conflict hint lets us skip a
// whole term at a time, which matters when a follower has been away for a while.
//
// Caller must hold mu.
func (n *Node) backoffIndex(reply *AppendEntriesReply) Index {
	if reply.ConflictIndex == 0 {
		return 1
	}
	// No conflicting term reported: the follower's log is simply too short, so
	// resume from where it ends.
	if reply.ConflictTerm == 0 {
		return reply.ConflictIndex
	}
	// We do have entries in that term. Everything up to our last one is common
	// ground, so retry from just after it.
	if last, ok := n.lastIndexOfTerm(reply.ConflictTerm); ok {
		return last + 1
	}
	// We never held that term at all, so skip the follower's entire run of it.
	return reply.ConflictIndex
}

// advanceCommitIndex moves the commit point up to the highest index that a
// majority of the cluster has stored.
//
// The catch — Figure 8 in the paper — is that "a majority has it" is not
// enough on its own. An entry left over from an earlier term can sit on most
// nodes and still be overwritten by a future leader, so committing it would be
// wrong. A leader may only commit entries from its *own* term directly;
// everything before them is then committed along with them by the Log Matching
// Property.
//
// Caller must hold mu.
func (n *Node) advanceCommitIndex() {
	for i := n.rlog.lastIndex(); i > n.commitIndex; i-- {
		term, ok := n.rlog.term(i)
		if !ok {
			break
		}
		if term != n.currentTerm {
			// Terms only get older as we walk back, so nothing below here is
			// safe to commit directly either.
			break
		}

		stored := 1 // the leader itself
		for _, peer := range n.peers {
			if n.matchIndex[peer] >= i {
				stored++
			}
		}
		if stored >= n.quorum() {
			n.commitIndex = i
			n.signalApply()
			n.logger.Debug("advanced commit index", "index", i, "term", term)
			return
		}
	}
}

// lastIndexOfTerm finds our final entry in a given term.
//
// Caller must hold mu.
func (n *Node) lastIndexOfTerm(term Term) (Index, bool) {
	for i := n.rlog.lastIndex(); i >= n.rlog.firstIndex(); i-- {
		t, ok := n.rlog.term(i)
		if !ok {
			break
		}
		if t == term {
			return i, true
		}
		if t < term {
			break // terms only decrease going backwards, so it isn't here
		}
	}
	return 0, false
}

// HandleAppendEntries is the follower side of replication. It is also the
// heartbeat: a request with no entries still proves a leader is alive.
//
// The consistency check is the heart of it. The leader names the entry it
// believes comes immediately before the ones it is sending; if we don't have
// that exact entry, our logs have diverged and we reject. That single rule is
// what makes the Log Matching Property hold — if two logs agree on an entry,
// they agree on everything before it.
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	// A leader from an old term has been deposed and doesn't know it yet.
	if args.Term < n.currentTerm {
		return &AppendEntriesReply{Term: n.currentTerm}
	}

	// Anything at our term or newer means there is a live leader, so a
	// candidate gives up and everyone holds off on starting an election.
	n.becomeFollower(args.Term, args.LeaderID)
	n.resetElectionTimer()
	n.lastLeaderContact = time.Now()

	reply := &AppendEntriesReply{Term: n.currentTerm}
	if !n.checkPrevEntry(args, reply) {
		return reply
	}

	n.mergeEntries(args.Entries)

	// The leader's commit index is authoritative, but we can only apply as far
	// as our own log actually reaches.
	if args.LeaderCommit > n.commitIndex {
		n.commitIndex = min(args.LeaderCommit, n.rlog.lastIndex())
		n.signalApply()
	}

	reply.Success = true
	return reply
}

// checkPrevEntry verifies we hold the entry the leader named. On a mismatch it
// fills in the conflict hint so the leader can skip an entire term in one round
// trip instead of backing up one index at a time.
//
// Caller must hold mu.
func (n *Node) checkPrevEntry(args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	// Our log is too short. Point the leader straight at our end.
	if args.PrevLogIndex > n.rlog.lastIndex() {
		reply.ConflictIndex = n.rlog.lastIndex() + 1
		return false
	}

	// The leader is behind our snapshot. Everything up to there is committed,
	// so it cannot conflict — just ask for what comes after.
	if args.PrevLogIndex < n.rlog.snapshotIndex() {
		reply.ConflictIndex = n.rlog.snapshotIndex() + 1
		return false
	}

	term, ok := n.rlog.term(args.PrevLogIndex)
	if !ok || term != args.PrevLogTerm {
		reply.ConflictTerm = term
		reply.ConflictIndex = n.firstIndexOfTerm(args.PrevLogIndex, term)
		return false
	}
	return true
}

// mergeEntries writes the leader's entries into our log.
//
// It deliberately does not truncate up front. A delayed or duplicated request
// can carry entries we already have plus older ones; blindly cutting the log at
// PrevLogIndex would throw away good entries that a later request had already
// delivered. Instead we skip the matching prefix and only truncate at the first
// real disagreement.
//
// Caller must hold mu.
func (n *Node) mergeEntries(entries []Entry) {
	for i, e := range entries {
		existing, ok := n.rlog.at(e.Index)
		if ok && existing.Term == e.Term {
			continue // already have this one
		}
		if ok {
			// Same index, different term: this entry and everything after it
			// belongs to a leader that lost. Drop it.
			n.rlog.truncateFrom(e.Index)
			n.persistTruncate(e.Index)
		}
		rest := entries[i:]
		n.rlog.append(rest...)
		n.persistEntries(rest)
		return
	}
}

// firstIndexOfTerm walks back from a conflicting index to the start of that
// term's run, so the leader can retry from before the whole bad stretch.
//
// Caller must hold mu.
func (n *Node) firstIndexOfTerm(from Index, term Term) Index {
	i := from
	for i > n.rlog.firstIndex() {
		t, ok := n.rlog.term(i - 1)
		if !ok || t != term {
			break
		}
		i--
	}
	return i
}
