package raft

import "time"

// resetElectionTimer picks a new deadline uniformly from
// [ElectionTimeout, 2*ElectionTimeout). The randomness is what stops every
// follower from campaigning at the same instant and splitting the vote forever.
//
// Caller must hold mu.
func (n *Node) resetElectionTimer() {
	base := n.cfg.ElectionTimeout
	n.electionDeadline = time.Now().Add(base + time.Duration(n.rng.Int63n(int64(base))))
}

// becomeFollower steps down. If term is newer than ours we adopt it and forget
// who we voted for, since a vote only applies to the term it was cast in.
//
// Caller must hold mu.
func (n *Node) becomeFollower(term Term, leader NodeID) {
	stale := term > n.currentTerm
	if stale {
		n.currentTerm = term
		n.votedFor = ""
	}
	if n.role != Follower {
		n.logger.Info("stepping down", "was", n.role, "term", term)
		n.role = Follower
		// Anything we accepted but never committed is now in doubt. Tell those
		// clients instead of leaving them to time out.
		n.failPending(ErrLostLeadership)
	}
	n.leaderID = leader
	if stale {
		n.persist()
	}
}

// becomeCandidate bumps the term and votes for itself.
//
// Caller must hold mu.
func (n *Node) becomeCandidate() {
	n.role = Candidate
	n.currentTerm++
	n.votedFor = n.id
	n.leaderID = ""
	n.persist()
	n.resetElectionTimer()
	n.logger.Info("starting election", "term", n.currentTerm)
}

// becomeLeader takes over after winning a majority. nextIndex starts optimistic
// (just past our own log) and walks backwards as followers reject; matchIndex
// starts at zero because nothing is confirmed yet.
//
// Caller must hold mu.
func (n *Node) becomeLeader() {
	n.role = Leader
	n.leaderID = n.id
	next := n.rlog.lastIndex() + 1
	for _, p := range n.peers {
		n.nextIndex[p] = next
		n.matchIndex[p] = 0
	}
	n.logger.Info("elected leader", "term", n.currentTerm, "last_index", n.rlog.lastIndex())

	// Append a no-op (an entry with no command) as the first act of the term.
	//
	// A leader may only commit entries from its own term, so entries inherited
	// from the previous leader stay stuck in limbo until something of ours
	// commits. Without this they would sit uncommitted — and therefore unread —
	// until the next client write happened along. The no-op forces the issue
	// immediately, and the apply loop skips it since it carries no command.
	noop := Entry{Term: n.currentTerm, Index: next}
	n.rlog.append(noop)
	n.persistEntries([]Entry{noop})

	// With no peers we are already a majority, so this commits right away.
	n.advanceCommitIndex()

	// Announce immediately rather than waiting for the next tick, so followers
	// stop their election timers as soon as possible.
	n.heartbeatDue = time.Now().Add(n.cfg.HeartbeatInterval)
	n.broadcastAppendEntries()
}
