package raft

// HandleRequestVote decides whether to vote for a candidate.
//
// Two rules keep elections safe. A node casts at most one vote per term, and it
// only votes for a candidate whose log is at least as up to date as its own.
// Together they guarantee that any node which wins an election already holds
// every entry that was committed in earlier terms.
func (n *Node) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	// A candidate from an old term is behind; the term in our reply tells it so.
	if args.Term < n.currentTerm {
		return &RequestVoteReply{Term: n.currentTerm}
	}
	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term, "")
	}

	reply := &RequestVoteReply{Term: n.currentTerm}

	// Already promised this term to somebody else. Re-asking is fine: repeating
	// the same answer to the same candidate makes a dropped reply harmless.
	if n.votedFor != "" && n.votedFor != args.CandidateID {
		return reply
	}
	if !n.logIsUpToDate(args.LastLogIndex, args.LastLogTerm) {
		n.logger.Debug("rejecting vote, candidate log is behind",
			"candidate", args.CandidateID, "term", args.Term)
		return reply
	}

	n.votedFor = args.CandidateID
	n.persist()
	// Granting a vote means somebody credible is campaigning, so back off and
	// give them a chance instead of immediately starting a rival election.
	n.resetElectionTimer()

	reply.VoteGranted = true
	n.logger.Info("granted vote", "to", args.CandidateID, "term", args.Term)
	return reply
}

// logIsUpToDate compares a candidate's log against ours: the later final term
// wins, and if the terms match the longer log wins.
//
// Caller must hold mu.
func (n *Node) logIsUpToDate(lastIndex Index, lastTerm Term) bool {
	myIndex, myTerm := n.rlog.lastIndex(), n.rlog.lastTerm()
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIndex >= myIndex
}
