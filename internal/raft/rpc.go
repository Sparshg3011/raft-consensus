package raft

// The two RPCs from the Raft paper. Every request and reply carries a term so
// that a node which has fallen behind learns about it and steps down.

type RequestVoteArgs struct {
	Term         Term
	CandidateID  NodeID
	LastLogIndex Index
	LastLogTerm  Term

	// PreVote marks this as a straw poll rather than a real request. The
	// responder answers whether it *would* vote, without recording anything or
	// moving its own term. See Node.preCampaign for why that matters.
	PreVote bool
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

// InstallSnapshot replaces a follower's state wholesale. A leader falls back to
// it when the follower needs entries that have already been compacted away, so
// there is no longer anything in the log to send.
type InstallSnapshotArgs struct {
	Term     Term
	LeaderID NodeID

	// LastIncludedIndex and LastIncludedTerm describe the last entry the
	// snapshot accounts for. They become the follower's new log floor.
	LastIncludedIndex Index
	LastIncludedTerm  Term

	Data []byte
}

type InstallSnapshotReply struct {
	Term Term
}
