package raft

import (
	"context"
	"errors"
	"sync"
)

var errUnreachable = errors.New("network: peer unreachable")

// network is an in-memory transport connecting a set of nodes. Tests use it to
// cut the cluster into partitions and to take nodes offline, without any real
// sockets or timing luck involved.
//
// Nodes in the same group can talk to each other; nodes in different groups
// cannot. Everyone starts in group 0, so by default the cluster is whole.
type network struct {
	mu      sync.Mutex
	nodes   map[NodeID]*Node
	groups  map[NodeID]int
	offline map[NodeID]bool
}

func newNetwork() *network {
	return &network{
		nodes:   make(map[NodeID]*Node),
		groups:  make(map[NodeID]int),
		offline: make(map[NodeID]bool),
	}
}

func (nw *network) add(n *Node) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	nw.nodes[n.ID()] = n
	nw.groups[n.ID()] = 0
}

// partition splits the cluster. Any node not named keeps its current group,
// which in practice means the caller lists every side it cares about.
func (nw *network) partition(groups ...[]NodeID) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	for i, group := range groups {
		for _, id := range group {
			nw.groups[id] = i
		}
	}
}

// heal puts everyone back in one group.
func (nw *network) heal() {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	for id := range nw.groups {
		nw.groups[id] = 0
	}
}

// setOffline makes a node unreachable in both directions, like a crashed
// process that hasn't been restarted yet.
func (nw *network) setOffline(id NodeID, down bool) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	nw.offline[id] = down
}

// route returns the receiving node, or an error if the message can't get there.
func (nw *network) route(from, to NodeID) (*Node, error) {
	nw.mu.Lock()
	defer nw.mu.Unlock()

	if nw.offline[from] || nw.offline[to] {
		return nil, errUnreachable
	}
	if nw.groups[from] != nw.groups[to] {
		return nil, errUnreachable
	}
	target, ok := nw.nodes[to]
	if !ok {
		return nil, errUnreachable
	}
	return target, nil
}

// transportFor gives a node its view of the network.
func (nw *network) transportFor(id NodeID) Transport { return &link{net: nw, from: id} }

type link struct {
	net  *network
	from NodeID
}

func (l *link) RequestVote(_ context.Context, to NodeID, args *RequestVoteArgs) (*RequestVoteReply, error) {
	target, err := l.net.route(l.from, to)
	if err != nil {
		return nil, err
	}
	copied := *args
	return target.HandleRequestVote(&copied), nil
}

func (l *link) AppendEntries(_ context.Context, to NodeID, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	target, err := l.net.route(l.from, to)
	if err != nil {
		return nil, err
	}
	// Copy the entries as well. A real transport serializes, so the receiver
	// must never end up sharing memory with the sender's log.
	copied := *args
	copied.Entries = append([]Entry(nil), args.Entries...)
	return target.HandleAppendEntries(&copied), nil
}

func (l *link) InstallSnapshot(_ context.Context, to NodeID, args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	target, err := l.net.route(l.from, to)
	if err != nil {
		return nil, err
	}
	copied := *args
	copied.Data = append([]byte(nil), args.Data...)
	return target.HandleInstallSnapshot(&copied), nil
}
