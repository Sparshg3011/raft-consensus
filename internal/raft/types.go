package raft

import "fmt"

// NodeID identifies a member of the cluster. It stays stable across restarts.
type NodeID string

// Term is a logical clock. It only ever moves forward, and a node that sees a
// higher term than its own immediately steps down to follower.
type Term uint64

// Index is a position in the replicated log. The first real entry is at index 1,
// so index 0 means "no entry".
type Index uint64

// Role is what a node currently thinks it is.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return fmt.Sprintf("role(%d)", int(r))
	}
}

// Entry is one command in the replicated log. Command is opaque to Raft: the
// state machine is the only thing that knows how to read it.
type Entry struct {
	Term    Term
	Index   Index
	Command []byte
}
