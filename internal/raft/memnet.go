package raft

import (
	"context"
	"errors"
	"sync"
)

// ErrUnreachable is what a MemoryNetwork returns when a message cannot be
// delivered. Raft treats it like any other failed RPC: no reply yet, try again.
var ErrUnreachable = errors.New("memnet: peer unreachable")

// MemoryNetwork wires nodes together inside one process, with a switch for
// cutting the cluster apart.
//
// It exists because the interesting failures in a consensus protocol are the
// ones that are awkward to arrange with real sockets. A true network partition
// needs firewall rules and root; here it is a map lookup. That makes partition
// testing fast and reproducible, which is the difference between checking
// correctness under failure occasionally and checking it on every commit.
//
// Nodes in the same group can reach each other; nodes in different groups
// cannot. Everyone starts in group 0, so a fresh network is fully connected.
type MemoryNetwork struct {
	mu       sync.Mutex
	handlers map[NodeID]Handler
	groups   map[NodeID]int
	offline  map[NodeID]bool
}

func NewMemoryNetwork() *MemoryNetwork {
	return &MemoryNetwork{
		handlers: make(map[NodeID]Handler),
		groups:   make(map[NodeID]int),
		offline:  make(map[NodeID]bool),
	}
}

// Add registers a node. Calling it again for the same ID replaces the handler,
// which is how a restarted node rejoins.
func (nw *MemoryNetwork) Add(id NodeID, h Handler) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	nw.handlers[id] = h
	if _, ok := nw.groups[id]; !ok {
		nw.groups[id] = 0
	}
}

// Partition splits the cluster into the given groups. Nodes not named keep
// whichever group they were already in.
func (nw *MemoryNetwork) Partition(groups ...[]NodeID) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	for i, group := range groups {
		for _, id := range group {
			nw.groups[id] = i
		}
	}
}

// Heal puts every node back into one group.
func (nw *MemoryNetwork) Heal() {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	for id := range nw.groups {
		nw.groups[id] = 0
	}
}

// SetOffline makes a node unreachable in both directions, the way a crashed
// process is until somebody restarts it.
func (nw *MemoryNetwork) SetOffline(id NodeID, down bool) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	nw.offline[id] = down
}

// TransportFor gives a node its own view of the network.
func (nw *MemoryNetwork) TransportFor(id NodeID) Transport {
	return &memLink{net: nw, from: id}
}

// route returns the receiving handler, or an error if the message cannot get
// through. The lock is dropped before the handler runs, so no node ever holds
// the network while doing its own work.
func (nw *MemoryNetwork) route(from, to NodeID) (Handler, error) {
	nw.mu.Lock()
	defer nw.mu.Unlock()

	if nw.offline[from] || nw.offline[to] {
		return nil, ErrUnreachable
	}
	if nw.groups[from] != nw.groups[to] {
		return nil, ErrUnreachable
	}
	target, ok := nw.handlers[to]
	if !ok {
		return nil, ErrUnreachable
	}
	return target, nil
}

type memLink struct {
	net  *MemoryNetwork
	from NodeID
}

// Each method below copies its arguments before delivery. A real transport
// serializes, so the receiver must never share memory with the sender — and an
// aliasing bug that only appears once the bytes go over a wire is a miserable
// one to track down.

func (l *memLink) RequestVote(_ context.Context, to NodeID, args *RequestVoteArgs) (*RequestVoteReply, error) {
	target, err := l.net.route(l.from, to)
	if err != nil {
		return nil, err
	}
	copied := *args
	return target.HandleRequestVote(&copied), nil
}

func (l *memLink) AppendEntries(_ context.Context, to NodeID, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	target, err := l.net.route(l.from, to)
	if err != nil {
		return nil, err
	}
	copied := *args
	copied.Entries = append([]Entry(nil), args.Entries...)
	return target.HandleAppendEntries(&copied), nil
}

func (l *memLink) InstallSnapshot(_ context.Context, to NodeID, args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	target, err := l.net.route(l.from, to)
	if err != nil {
		return nil, err
	}
	copied := *args
	copied.Data = append([]byte(nil), args.Data...)
	return target.HandleInstallSnapshot(&copied), nil
}
