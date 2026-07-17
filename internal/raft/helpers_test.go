package raft

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
)

// discardLogger keeps test output readable. Swap in slog.Default() when you are
// debugging a failure and want to watch the protocol run.
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// offlineTransport behaves like a node with no reachable peers.
type offlineTransport struct{}

func (offlineTransport) RequestVote(context.Context, NodeID, *RequestVoteArgs) (*RequestVoteReply, error) {
	return nil, errors.New("unreachable")
}

func (offlineTransport) AppendEntries(context.Context, NodeID, *AppendEntriesArgs) (*AppendEntriesReply, error) {
	return nil, errors.New("unreachable")
}

// newTestNode builds a node that is not started, for testing handlers directly.
func newTestNode(t *testing.T, peers ...NodeID) *Node {
	t.Helper()
	cfg := DefaultConfig("n1", peers)
	cfg.Storage = NewMemoryStorage()
	cfg.Transport = offlineTransport{}
	cfg.Logger = discardLogger()
	cfg.Seed = 1

	n, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return n
}

// seedLog appends entries directly, bypassing the protocol, so a test can set
// up a node with a particular log shape. Terms are given one per entry.
func seedLog(n *Node, terms ...Term) {
	for _, term := range terms {
		n.rlog.append(Entry{Term: term, Index: n.rlog.lastIndex() + 1})
	}
}
