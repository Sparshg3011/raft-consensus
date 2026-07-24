package raft

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
)

// Test clusters run on a much faster clock than production so that a whole
// election fits comfortably inside a test.
const (
	testHeartbeat = 20 * time.Millisecond
	testElection  = 120 * time.Millisecond
	testPatience  = 5 * time.Second
)

// cluster is a set of Raft nodes wired together over the in-memory network.
type cluster struct {
	t        *testing.T
	net      *MemoryNetwork
	ids      []NodeID
	nodes    map[NodeID]*Node
	stores   map[NodeID]*MemoryStorage
	machines map[NodeID]*recorder
	seeds    map[NodeID]int64

	// snapshotThreshold is passed to every node; zero leaves snapshotting off.
	snapshotThreshold int

	// disablePreVote turns the straw-poll round off for every node.
	disablePreVote bool
}

func newCluster(t *testing.T, size int) *cluster {
	t.Helper()

	c := &cluster{
		t:        t,
		net:      NewMemoryNetwork(),
		nodes:    make(map[NodeID]*Node, size),
		stores:   make(map[NodeID]*MemoryStorage, size),
		machines: make(map[NodeID]*recorder, size),
		seeds:    make(map[NodeID]int64, size),
	}
	for i := 0; i < size; i++ {
		id := NodeID(fmt.Sprintf("n%d", i+1))
		c.ids = append(c.ids, id)
		c.stores[id] = NewMemoryStorage()
		// Distinct seeds so nodes don't all pick the same election timeout and
		// deadlock on split votes.
		c.seeds[id] = int64(i + 1)
	}
	for _, id := range c.ids {
		c.spawn(id)
	}

	t.Cleanup(c.stop)
	return c
}

// newSnapshottingCluster is a cluster that compacts its log every threshold
// entries, so snapshot behaviour actually gets exercised.
func newSnapshottingCluster(t *testing.T, size, threshold int) *cluster {
	t.Helper()

	c := &cluster{
		t:                 t,
		net:               NewMemoryNetwork(),
		nodes:             make(map[NodeID]*Node, size),
		stores:            make(map[NodeID]*MemoryStorage, size),
		machines:          make(map[NodeID]*recorder, size),
		seeds:             make(map[NodeID]int64, size),
		snapshotThreshold: threshold,
	}
	for i := 0; i < size; i++ {
		id := NodeID(fmt.Sprintf("n%d", i+1))
		c.ids = append(c.ids, id)
		c.stores[id] = NewMemoryStorage()
		c.seeds[id] = int64(i + 1)
	}
	for _, id := range c.ids {
		c.spawn(id)
	}

	t.Cleanup(c.stop)
	return c
}

// spawn builds a node against its existing storage. Calling it a second time
// for the same ID is a restart: the new node inherits the old one's disk.
//
// The state machine, on the other hand, starts empty. That is what a real
// restart looks like when there is no snapshot yet — the node rebuilds its
// state by replaying the log it kept.
func (c *cluster) spawn(id NodeID) {
	c.t.Helper()

	c.machines[id] = &recorder{}

	cfg := DefaultConfig(id, c.peersOf(id))
	cfg.HeartbeatInterval = testHeartbeat
	cfg.ElectionTimeout = testElection
	cfg.Storage = c.stores[id]
	cfg.Transport = c.net.TransportFor(id)
	cfg.StateMachine = c.machines[id]
	cfg.SnapshotThreshold = c.snapshotThreshold
	cfg.DisablePreVote = c.disablePreVote
	cfg.Logger = discardLogger()
	cfg.Seed = c.seeds[id]

	n, err := New(cfg)
	if err != nil {
		c.t.Fatalf("New(%s): %v", id, err)
	}
	c.nodes[id] = n
	c.net.Add(n.ID(), n)
}

func (c *cluster) peersOf(id NodeID) []NodeID {
	var peers []NodeID
	for _, other := range c.ids {
		if other != id {
			peers = append(peers, other)
		}
	}
	return peers
}

func (c *cluster) start() {
	for _, id := range c.ids {
		c.nodes[id].Start()
	}
}

func (c *cluster) stop() {
	for _, id := range c.ids {
		c.nodes[id].Stop()
	}
}

// crash takes a node offline and stops it, leaving its storage intact.
func (c *cluster) crash(id NodeID) {
	c.net.SetOffline(id, true)
	c.nodes[id].Stop()
}

// restart brings a crashed node back with the same storage it had before.
func (c *cluster) restart(id NodeID) {
	c.spawn(id)
	c.nodes[id].Start()
	c.net.SetOffline(id, false)
}

// leaderAmong returns the one leader among the given nodes, or nil if there is
// no leader yet. It fails the test outright if two nodes claim the same term,
// since that is a safety violation and not something to wait out.
func (c *cluster) leaderAmong(ids []NodeID) *Node {
	c.t.Helper()

	var leader *Node
	var best Term
	for _, id := range ids {
		s := c.nodes[id].Status()
		if s.Role != Leader {
			continue
		}
		switch {
		case s.Term > best:
			best, leader = s.Term, c.nodes[id]
		case s.Term == best && leader != nil:
			c.t.Fatalf("two leaders in term %d: %s and %s", s.Term, leader.ID(), id)
		}
	}
	return leader
}

// waitLeader blocks until exactly one of the given nodes (all of them, if none
// are named) is leading.
func (c *cluster) waitLeader(ids ...NodeID) *Node {
	c.t.Helper()

	if len(ids) == 0 {
		ids = c.ids
	}
	var leader *Node
	c.waitFor("a leader to be elected", func() bool {
		leader = c.leaderAmong(ids)
		return leader != nil
	})
	return leader
}

// waitFor polls until cond holds, or fails the test.
func (c *cluster) waitFor(what string, cond func() bool) {
	c.t.Helper()

	deadline := time.Now().Add(testPatience)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatalf("timed out after %v waiting for %s", testPatience, what)
}

// propose submits a command with a deadline, so a test never hangs on a node
// that has quietly stopped making progress.
func (c *cluster) propose(n *Node, cmd string) (any, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return n.Propose(ctx, []byte(cmd))
}

// waitApplied blocks until every named node has applied exactly want, in order.
func (c *cluster) waitApplied(want []string, ids ...NodeID) {
	c.t.Helper()

	if len(ids) == 0 {
		ids = c.ids
	}
	c.waitFor(fmt.Sprintf("%v to apply %d commands", ids, len(want)), func() bool {
		for _, id := range ids {
			if !slices.Equal(c.machines[id].commands(), want) {
				return false
			}
		}
		return true
	})
}

// appliedOn is what one node's state machine has seen so far.
func (c *cluster) appliedOn(id NodeID) []string { return c.machines[id].commands() }

// others returns every node ID except the ones named.
func (c *cluster) others(except ...NodeID) []NodeID {
	skip := make(map[NodeID]bool, len(except))
	for _, id := range except {
		skip[id] = true
	}
	var out []NodeID
	for _, id := range c.ids {
		if !skip[id] {
			out = append(out, id)
		}
	}
	return out
}
