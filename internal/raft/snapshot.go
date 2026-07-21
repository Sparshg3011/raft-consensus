package raft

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
