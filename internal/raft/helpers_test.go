package raft

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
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

func (offlineTransport) InstallSnapshot(context.Context, NodeID, *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	return nil, errors.New("unreachable")
}

// recorder is a state machine that just remembers what it was handed, so tests
// can check that every node applied the same commands in the same order.
type recorder struct {
	mu      sync.Mutex
	applied []string
}

func (r *recorder) Apply(cmd []byte) any {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.applied = append(r.applied, string(cmd))
	return len(r.applied)
}

func (r *recorder) commands() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.applied...)
}

// The recorder is a Snapshotter too, so the same harness can exercise log
// compaction and snapshot installs.

func (r *recorder) Snapshot() ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return json.Marshal(r.applied)
}

func (r *recorder) Restore(data []byte) error {
	var applied []string
	if err := json.Unmarshal(data, &applied); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.applied = applied
	return nil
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
