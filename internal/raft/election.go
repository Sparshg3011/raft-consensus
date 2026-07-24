package raft

import (
	"context"
	"time"
)

// preCampaign runs a straw poll before committing to a real election.
//
// The problem it solves: a node that was away for a while comes back with a
// stale log, times out, and increments its term. That higher term is enough to
// make a perfectly healthy leader step down, even though the returning node
// cannot possibly win — its log is behind. The cluster then has to elect
// somebody all over again. One restart can cost several elections.
//
// So we ask first: "if I campaigned at the next term, would you vote for me?"
// Nobody records a vote or moves their term to answer, and anyone who has heard
// from a leader recently says no. Only on a majority of yeses do we increment
// the term for real. A node that cannot win never disturbs anyone.
//
// From §9.6 of the Raft dissertation.
//
// Caller must hold mu.
func (n *Node) preCampaign() {
	if n.cfg.DisablePreVote {
		n.campaign()
		return
	}

	// Back off before polling, so a node that keeps losing straw polls asks at
	// the election-timeout rate rather than on every tick.
	n.resetElectionTimer()

	term := n.currentTerm
	args := &RequestVoteArgs{
		PreVote: true,
		// The term we *would* campaign in. Ours stays where it is.
		Term:         term + 1,
		CandidateID:  n.id,
		LastLogIndex: n.rlog.lastIndex(),
		LastLogTerm:  n.rlog.lastTerm(),
	}

	votes := 1
	if votes >= n.quorum() {
		n.campaign()
		return
	}

	for _, peer := range n.peers {
		peer := peer
		n.spawn(func() {
			ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ElectionTimeout)
			defer cancel()

			reply, err := n.transport.RequestVote(ctx, peer, args)
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()
			n.countPreVote(term, reply, &votes)
		})
	}
}

// countPreVote folds one straw-poll reply in, and starts a real election once
// enough peers have said they would vote for us.
//
// Caller must hold mu.
func (n *Node) countPreVote(term Term, reply *RequestVoteReply, votes *int) {
	// Somebody is on a newer term, so we are behind and definitely should not
	// be campaigning.
	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term, "")
		return
	}
	// We have moved on since asking — already leading, or already campaigning
	// at a later term.
	if n.role == Leader || n.currentTerm != term {
		return
	}
	if !reply.VoteGranted {
		return
	}

	*votes++
	if *votes >= n.quorum() {
		n.campaign()
	}
}

// handlePreVote answers a straw poll. Nothing is recorded and no term moves —
// that is the whole point.
//
// Caller must hold mu.
func (n *Node) handlePreVote(args *RequestVoteArgs) *RequestVoteReply {
	reply := &RequestVoteReply{Term: n.currentTerm}

	switch {
	case args.Term < n.currentTerm:
		// Campaigning at that term would be a step backwards.
	case n.hasRecentLeader():
		// There is a working leader. No election is needed, whatever this
		// candidate's timer thinks.
	case !n.logIsUpToDate(args.LastLogIndex, args.LastLogTerm):
		// It could not win a real election, so let it not start one.
	default:
		reply.VoteGranted = true
	}
	return reply
}

// hasRecentLeader reports whether we have heard from a leader recently enough
// that starting an election would be pointless.
//
// Caller must hold mu.
func (n *Node) hasRecentLeader() bool {
	return !n.lastLeaderContact.IsZero() &&
		time.Since(n.lastLeaderContact) < n.cfg.ElectionTimeout
}

// campaign starts an election for the next term and asks every peer for a vote.
// The RPCs go out concurrently, and each reply is folded into the tally as it
// lands, so a slow or dead peer never holds up a winnable election.
//
// Caller must hold mu.
func (n *Node) campaign() {
	n.becomeCandidate()

	term := n.currentTerm
	args := &RequestVoteArgs{
		Term:         term,
		CandidateID:  n.id,
		LastLogIndex: n.rlog.lastIndex(),
		LastLogTerm:  n.rlog.lastTerm(),
	}

	// We vote for ourselves. In a one-node cluster that is already a majority.
	votes := 1
	if votes >= n.quorum() {
		n.becomeLeader()
		return
	}

	for _, peer := range n.peers {
		peer := peer
		n.spawn(func() {
			ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ElectionTimeout)
			defer cancel()

			reply, err := n.transport.RequestVote(ctx, peer, args)
			if err != nil {
				return // unreachable peer; the next election will try again
			}

			n.mu.Lock()
			defer n.mu.Unlock()
			n.countVote(term, reply, &votes)
		})
	}
}

// countVote folds one reply into the tally for the election we started in term.
//
// Caller must hold mu.
func (n *Node) countVote(term Term, reply *RequestVoteReply, votes *int) {
	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term, "")
		return
	}
	// A reply from an election we have already left — we won, lost, or moved on
	// to a later term. Either way it says nothing about now.
	if n.role != Candidate || n.currentTerm != term {
		return
	}
	if !reply.VoteGranted {
		return
	}

	*votes++
	if *votes >= n.quorum() {
		n.becomeLeader()
	}
}

// HandleRequestVote decides whether to vote for a candidate.
//
// Two rules keep elections safe. A node casts at most one vote per term, and it
// only votes for a candidate whose log is at least as up to date as its own.
// Together they guarantee that any node which wins an election already holds
// every entry that was committed in earlier terms.
func (n *Node) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	// A straw poll is answered without touching any state, so it has to be
	// handled before the term-adoption rule below.
	if args.PreVote {
		return n.handlePreVote(args)
	}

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
