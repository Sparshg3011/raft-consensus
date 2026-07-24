package raft

import (
	"context"
	"errors"
	"fmt"
	"time"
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

// sendSnapshot ships the current snapshot to a follower that has fallen off the
// back of the log.
//
// Only one transfer per follower is in flight at a time. Snapshots can take
// longer than a heartbeat interval, and without the guard every tick would
// start another copy of the same transfer.
//
// Caller must hold mu.
func (n *Node) sendSnapshot(peer NodeID) {
	if n.sendingSnapshot[peer] {
		return
	}
	n.sendingSnapshot[peer] = true
	term := n.currentTerm

	n.spawn(func() {
		defer func() {
			n.mu.Lock()
			delete(n.sendingSnapshot, peer)
			n.mu.Unlock()
		}()

		// Read the snapshot outside the lock. It can be large, and nothing else
		// should stall while it comes off disk.
		snap, err := n.storage.LoadSnapshot()
		if err != nil {
			n.logger.Error("could not read snapshot to send", "peer", peer, "err", err)
			return
		}
		if snap == nil {
			// Nothing to send. This happens if the log was compacted without a
			// snapshot behind it, which would be a bug.
			n.logger.Error("follower needs a snapshot but none exists", "peer", peer)
			return
		}

		args := &InstallSnapshotArgs{
			Term:              term,
			LeaderID:          n.id,
			LastIncludedIndex: snap.LastIndex,
			LastIncludedTerm:  snap.LastTerm,
			Data:              snap.Data,
		}

		ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ElectionTimeout)
		defer cancel()

		reply, err := n.transport.InstallSnapshot(ctx, peer, args)
		if err != nil {
			return // retried on the next heartbeat
		}

		n.mu.Lock()
		defer n.mu.Unlock()

		if reply.Term > n.currentTerm {
			n.becomeFollower(reply.Term, "")
			return
		}
		if n.role != Leader || n.currentTerm != term {
			return
		}

		// The follower now holds everything the snapshot covered.
		if snap.LastIndex > n.matchIndex[peer] {
			n.matchIndex[peer] = snap.LastIndex
			n.nextIndex[peer] = snap.LastIndex + 1
			n.advanceCommitIndex()
		}
		n.logger.Info("sent snapshot", "peer", peer, "last_index", snap.LastIndex)
	})
}

// HandleInstallSnapshot takes a snapshot from the leader and adopts it whole.
//
// This is the fallback for a follower that has fallen so far behind the leader
// no longer has the entries it needs — they were compacted away. Rather than
// replaying history that no longer exists, the follower throws its state away
// and copies the leader's.
func (n *Node) HandleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply {
	// Held for the whole call so the apply loop cannot be part-way through a
	// command while the state underneath it is being replaced.
	n.smMu.Lock()
	defer n.smMu.Unlock()

	n.mu.Lock()
	if args.Term < n.currentTerm {
		term := n.currentTerm
		n.mu.Unlock()
		return &InstallSnapshotReply{Term: term}
	}
	n.becomeFollower(args.Term, args.LeaderID)
	n.resetElectionTimer()
	n.lastLeaderContact = time.Now()

	reply := &InstallSnapshotReply{Term: n.currentTerm}
	// Already at or past this point, so there is nothing to learn from it.
	stale := args.LastIncludedIndex <= n.rlog.snapshotIndex()
	n.mu.Unlock()

	if stale {
		return reply
	}

	snap := Snapshot{
		LastIndex: args.LastIncludedIndex,
		LastTerm:  args.LastIncludedTerm,
		Data:      args.Data,
	}

	// Clear the old log before recording the snapshot, so the two can never
	// disagree about which entries are still live.
	if err := n.storage.TruncateFrom(1); err != nil {
		n.mu.Lock()
		defer n.mu.Unlock()
		n.fatal("could not clear log for snapshot install", err)
	}
	if err := n.storage.SaveSnapshot(snap); err != nil {
		n.mu.Lock()
		defer n.mu.Unlock()
		n.fatal("could not save installed snapshot", err)
	}
	if err := n.restoreSnapshot(snap); err != nil {
		n.logger.Error("could not install snapshot", "err", err)
	}
	return reply
}

// restoreSnapshot loads a snapshot into the state machine and resets the log to
// start at its boundary. Everything the snapshot covers is by definition
// already committed and applied, so both markers jump straight to it.
//
// The whole log goes, including any entries past the snapshot. Keeping a
// matching tail would save the leader re-sending a few entries, but a node
// far enough behind to need a snapshot rarely has a useful tail — and throwing
// it away removes any question of the two disagreeing.
//
// Caller must hold smMu and must not hold mu.
func (n *Node) restoreSnapshot(snap Snapshot) error {
	sm, ok := n.snapshotter()
	if !ok {
		return errors.New("raft: found a snapshot but the state machine cannot restore one")
	}
	if err := sm.Restore(snap.Data); err != nil {
		return fmt.Errorf("raft: restore snapshot: %w", err)
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	n.rlog.resetTo(snap.LastIndex, snap.LastTerm)
	if snap.LastIndex > n.commitIndex {
		n.commitIndex = snap.LastIndex
	}
	if snap.LastIndex > n.lastApplied {
		n.lastApplied = snap.LastIndex
	}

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

	n.smMu.Lock()
	defer n.smMu.Unlock()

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

// resetTo throws the log away entirely and restarts it at a snapshot boundary.
func (l *Log) resetTo(index Index, term Term) {
	l.entries = []Entry{{Index: index, Term: term}}
}
