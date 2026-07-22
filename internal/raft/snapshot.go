package raft

import (
	"errors"
	"fmt"
)

// Snapshot is a state machine's entire state as of one point in the log.
//
// Once a snapshot exists, every entry up to LastIndex can be thrown away: the
// snapshot already accounts for them. LastIndex and LastTerm have to be kept
// alongside the data because AppendEntries still needs a term to check against
// at the boundary, even though the entry itself is gone.
type Snapshot struct {
	LastIndex Index
	LastTerm  Term
	Data      []byte
}

// Snapshotter is an optional extension of StateMachine. Implement it and Raft
// will compact the log; leave it out and the log grows forever, which is fine
// for a small or short-lived state machine.
//
// Snapshot is called from the apply goroutine, so it sees a consistent state
// with no extra locking. Restore replaces the state wholesale — it is what a
// node that has fallen too far behind gets instead of a stream of entries.
type Snapshotter interface {
	StateMachine

	Snapshot() ([]byte, error)
	Restore(data []byte) error
}

// snapshotter returns the state machine as a Snapshotter, if it is one.
func (n *Node) snapshotter() (Snapshotter, bool) {
	s, ok := n.sm.(Snapshotter)
	return s, ok
}

// restoreSnapshot loads a snapshot into the state machine and moves the log's
// floor up to match. Everything the snapshot covers is by definition already
// committed and applied, so both markers jump straight to its boundary.
//
// Not safe to call concurrently with the apply loop; used at startup and when
// a leader installs a snapshot.
func (n *Node) restoreSnapshot(snap Snapshot) error {
	sm, ok := n.snapshotter()
	if !ok {
		return errors.New("raft: found a snapshot but the state machine cannot restore one")
	}
	if err := sm.Restore(snap.Data); err != nil {
		return fmt.Errorf("raft: restore snapshot: %w", err)
	}

	n.rlog.compactTo(snap.LastIndex, snap.LastTerm)
	n.commitIndex = snap.LastIndex
	n.lastApplied = snap.LastIndex

	n.logger.Info("restored snapshot", "last_index", snap.LastIndex, "last_term", snap.LastTerm)
	return nil
}

// maybeSnapshot takes a snapshot once enough entries have piled up since the
// last one, then throws away the entries it covers.
//
// Called only from the apply goroutine, which is what makes it safe to ask the
// state machine to serialize itself: no command can be half applied.
func (n *Node) maybeSnapshot() {
	sm, ok := n.snapshotter()
	if !ok || n.cfg.SnapshotThreshold <= 0 {
		return
	}

	n.mu.Lock()
	applied := n.lastApplied
	behind := applied - n.rlog.snapshotIndex()
	term, haveTerm := n.rlog.term(applied)
	n.mu.Unlock()

	if !haveTerm || behind < Index(n.cfg.SnapshotThreshold) {
		return
	}

	data, err := sm.Snapshot()
	if err != nil {
		// Not fatal: the log just keeps growing until the next attempt works.
		n.logger.Error("could not take a snapshot", "err", err)
		return
	}

	snap := Snapshot{LastIndex: applied, LastTerm: term, Data: data}
	if err := n.storage.SaveSnapshot(snap); err != nil {
		n.mu.Lock()
		defer n.mu.Unlock()
		n.fatal("could not save snapshot", err)
	}

	n.mu.Lock()
	n.rlog.compactTo(applied, term)
	n.mu.Unlock()

	n.logger.Info("took snapshot", "last_index", applied, "bytes", len(data))
}

// compactTo drops every entry up to and including index, keeping it as the
// log's new sentinel so consistency checks at the boundary still work.
//
// Caller must hold mu.
func (l *Log) compactTo(index Index, term Term) {
	if index <= l.snapshotIndex() {
		return // already compacted this far
	}

	var kept []Entry
	if index < l.lastIndex() {
		kept = l.from(index + 1)
	}

	l.entries = append([]Entry{{Index: index, Term: term}}, kept...)
}
