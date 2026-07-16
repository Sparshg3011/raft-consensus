package raft

// The two RPCs from the Raft paper. Every request and reply carries a term so
// that a node which has fallen behind learns about it and steps down.

type RequestVoteArgs struct {
	Term         Term
	CandidateID  NodeID
	LastLogIndex Index
	LastLogTerm  Term
}

type RequestVoteReply struct {
	Term        Term
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         Term
	LeaderID     NodeID
	PrevLogIndex Index
	PrevLogTerm  Term
	Entries      []Entry
	LeaderCommit Index
}

type AppendEntriesReply struct {
	Term    Term
	Success bool

	// When Success is false the follower reports where its log diverges, so the
	// leader can back up by a whole term instead of one index per round trip.
	ConflictTerm  Term
	ConflictIndex Index
}
