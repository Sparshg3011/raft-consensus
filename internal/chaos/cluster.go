// Package chaos runs a Raft cluster under deliberate failure and records what
// the clients saw, so the history can be checked for linearizability.
//
// The cluster lives in one process and talks over raft.MemoryNetwork. That is
// what makes real network partitions possible without root, and it makes a run
// reproducible: the same seed produces the same failures in the same order.
package chaos

import (
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/Sparshg3011/raft-consensus/internal/kv"
	"github.com/Sparshg3011/raft-consensus/internal/raft"
)

// cluster is a set of in-process nodes that can be crashed, restarted and cut
// apart while clients are hammering it.
type cluster struct {
	cfg Config
	net *raft.MemoryNetwork
	ids []raft.NodeID

	// mu guards the maps below, which change when a node is restarted.
	mu      sync.RWMutex
	nodes   map[raft.NodeID]*raft.Node
	stores  map[raft.NodeID]*kv.Store
	storage map[raft.NodeID]*raft.MemoryStorage
	down    map[raft.NodeID]bool
}

func newCluster(cfg Config) (*cluster, error) {
	c := &cluster{
		cfg:     cfg,
		net:     raft.NewMemoryNetwork(),
		nodes:   make(map[raft.NodeID]*raft.Node, cfg.Nodes),
		stores:  make(map[raft.NodeID]*kv.Store, cfg.Nodes),
		storage: make(map[raft.NodeID]*raft.MemoryStorage, cfg.Nodes),
		down:    make(map[raft.NodeID]bool, cfg.Nodes),
	}

	for i := 0; i < cfg.Nodes; i++ {
		id := raft.NodeID(fmt.Sprintf("n%d", i+1))
		c.ids = append(c.ids, id)
		c.storage[id] = raft.NewMemoryStorage()
	}
	for _, id := range c.ids {
		if err := c.spawn(id); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// spawn builds a node against its existing storage. Called a second time for
// the same ID it is a restart: the disk survives, the state machine does not,
// exactly as it would after a process dies.
func (c *cluster) spawn(id raft.NodeID) error {
	store := kv.New()

	cfg := raft.DefaultConfig(id, c.peersOf(id))
	cfg.HeartbeatInterval = c.cfg.Heartbeat
	cfg.ElectionTimeout = c.cfg.ElectionTimeout
	cfg.Storage = c.storage[id]
	cfg.Transport = c.net.TransportFor(id)
	cfg.StateMachine = store
	cfg.SnapshotThreshold = c.cfg.SnapshotThreshold
	cfg.Logger = c.cfg.Logger
	// Derive each node's seed from the run's, so a whole run replays.
	cfg.Seed = c.cfg.Seed + int64(len(id)) + int64(id[len(id)-1])

	node, err := raft.New(cfg)
	if err != nil {
		return fmt.Errorf("chaos: build %s: %w", id, err)
	}

	c.mu.Lock()
	c.nodes[id] = node
	c.stores[id] = store
	c.mu.Unlock()

	c.net.Add(id, node)
	return nil
}

func (c *cluster) peersOf(id raft.NodeID) []raft.NodeID {
	var peers []raft.NodeID
	for _, other := range c.ids {
		if other != id {
			peers = append(peers, other)
		}
	}
	return peers
}

func (c *cluster) start() {
	for _, id := range c.ids {
		c.node(id).Start()
	}
}

func (c *cluster) stop() {
	for _, id := range c.ids {
		if n := c.node(id); n != nil {
			n.Stop()
		}
	}
}

func (c *cluster) node(id raft.NodeID) *raft.Node {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.nodes[id]
}

func (c *cluster) store(id raft.NodeID) *kv.Store {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.stores[id]
}

// crash stops a node and cuts it off, the way a killed process behaves.
func (c *cluster) crash(id raft.NodeID) {
	c.mu.Lock()
	if c.down[id] {
		c.mu.Unlock()
		return
	}
	c.down[id] = true
	node := c.nodes[id]
	c.mu.Unlock()

	c.net.SetOffline(id, true)
	node.Stop()
}

// restart brings a crashed node back with whatever it had persisted.
func (c *cluster) restart(id raft.NodeID) error {
	c.mu.Lock()
	if !c.down[id] {
		c.mu.Unlock()
		return nil
	}
	c.down[id] = false
	c.mu.Unlock()

	if err := c.spawn(id); err != nil {
		return err
	}
	c.node(id).Start()
	c.net.SetOffline(id, false)
	return nil
}

func (c *cluster) isDown(id raft.NodeID) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.down[id]
}

func (c *cluster) liveIDs() []raft.NodeID {
	var live []raft.NodeID
	for _, id := range c.ids {
		if !c.isDown(id) {
			live = append(live, id)
		}
	}
	return live
}

// leaders returns every node that currently believes it is leading.
//
// There can be more than one. A leader cut off from the cluster carries on
// thinking it is in charge until it hears otherwise, and a client has no way to
// tell the difference — which is exactly the situation worth testing.
func (c *cluster) leaders() []*raft.Node {
	var out []*raft.Node
	for _, id := range c.ids {
		if c.isDown(id) {
			continue
		}
		node := c.node(id)
		if node != nil && node.Status().Role == raft.Leader {
			out = append(out, node)
		}
	}
	return out
}

// waitForLeader blocks until somebody is leading, or the timeout passes.
func (c *cluster) waitForLeader(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if len(c.leaders()) > 0 {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

// converged reports whether every live node has applied the same log, which is
// what the cluster should settle into once the failures stop.
func (c *cluster) converged() (bool, string) {
	live := c.liveIDs()
	if len(live) == 0 {
		return false, "no live nodes"
	}

	first := c.store(live[0]).All()
	base := c.node(live[0]).Status()

	for _, id := range live[1:] {
		st := c.node(id).Status()
		if st.LastApplied != base.LastApplied {
			return false, fmt.Sprintf("%s applied through %d, %s through %d",
				live[0], base.LastApplied, id, st.LastApplied)
		}

		other := c.store(id).All()
		if len(other) != len(first) {
			return false, fmt.Sprintf("%s holds %d keys, %s holds %d",
				live[0], len(first), id, len(other))
		}
		for k, v := range first {
			if other[k] != v {
				return false, fmt.Sprintf("key %q is %q on %s but %q on %s",
					k, v, live[0], other[k], id)
			}
		}
	}
	return true, ""
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(discard{}, nil))
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }
