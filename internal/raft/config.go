package raft

import (
	"errors"
	"log/slog"
	"time"
)

// Config describes one node in the cluster.
type Config struct {
	// ID is this node's identity. Peers is every *other* member.
	ID    NodeID
	Peers []NodeID

	// HeartbeatInterval is how often a leader pings its followers. It should be
	// comfortably shorter than ElectionTimeout, or followers will start
	// elections against a leader that is perfectly healthy.
	HeartbeatInterval time.Duration

	// ElectionTimeout is the base timeout for followers. The real deadline is
	// picked uniformly from [ElectionTimeout, 2*ElectionTimeout) so that nodes
	// rarely campaign at the same moment and split the vote.
	ElectionTimeout time.Duration

	Storage   Storage
	Transport Transport
	Logger    *slog.Logger

	// StateMachine receives committed commands. Leaving it nil runs consensus
	// with nothing attached, which is only useful in tests.
	StateMachine StateMachine

	// SnapshotThreshold is how many entries may pile up past the last snapshot
	// before a new one is taken. Zero disables snapshotting, and the log then
	// grows without bound. It only has an effect if the state machine
	// implements Snapshotter.
	SnapshotThreshold int

	// DisablePreVote turns off the pre-vote round. It exists so a test can
	// show what the disruption looks like without it; leave it alone in
	// production, where the default (pre-vote on) is what you want.
	DisablePreVote bool

	// Seed makes the randomized election timeouts reproducible. Zero means
	// "derive one", which is what you want outside of tests.
	Seed int64
}

// DefaultConfig returns timings that work well on a LAN or a local cluster.
func DefaultConfig(id NodeID, peers []NodeID) Config {
	return Config{
		ID:                id,
		Peers:             peers,
		HeartbeatInterval: 50 * time.Millisecond,
		ElectionTimeout:   300 * time.Millisecond,
		Logger:            slog.Default(),
	}
}

func (c *Config) validate() error {
	if c.ID == "" {
		return errors.New("raft: node ID is required")
	}
	if c.Storage == nil {
		return errors.New("raft: storage is required")
	}
	if c.Transport == nil {
		return errors.New("raft: transport is required")
	}
	if c.HeartbeatInterval <= 0 {
		return errors.New("raft: heartbeat interval must be positive")
	}
	if c.ElectionTimeout <= c.HeartbeatInterval {
		return errors.New("raft: election timeout must exceed the heartbeat interval")
	}
	for _, p := range c.Peers {
		if p == c.ID {
			return errors.New("raft: peers must not include this node")
		}
	}
	return nil
}
