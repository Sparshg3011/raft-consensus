package raft

import (
	"errors"
	"fmt"
)

var (
	// ErrNotLeader means the write reached a node that isn't leading. Match it
	// with errors.Is; the concrete NotLeaderError carries a redirect hint.
	ErrNotLeader = errors.New("raft: not the leader")

	// ErrLostLeadership means we accepted a command but were deposed before it
	// committed. The write may or may not have made it — a later leader could
	// still commit the entry — so clients must be able to retry safely.
	ErrLostLeadership = errors.New("raft: lost leadership before commit")

	// ErrStopped means the node shut down while the request was in flight.
	ErrStopped = errors.New("raft: node stopped")
)

// NotLeaderError names the node the client should try instead, when we know it.
type NotLeaderError struct {
	Leader NodeID
}

func (e NotLeaderError) Error() string {
	if e.Leader == "" {
		return "raft: not the leader (no leader known yet)"
	}
	return fmt.Sprintf("raft: not the leader (try %s)", e.Leader)
}

// Is lets errors.Is(err, ErrNotLeader) succeed without losing the hint.
func (e NotLeaderError) Is(target error) bool { return target == ErrNotLeader }
