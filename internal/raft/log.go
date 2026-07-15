package raft

// Log is the replicated log. Entries are kept in memory; durability is handled
// separately by the Storage layer.
//
// entries[0] is a sentinel rather than a real entry. It carries the index and
// term of the last entry that was discarded by a snapshot, which is exactly the
// information AppendEntries needs for the entry *before* the first live one.
// Starting out it is {Index: 0, Term: 0}, matching Raft's "log starts at 1".
type Log struct {
	entries []Entry
}

func newLog() *Log {
	return &Log{entries: []Entry{{Index: 0, Term: 0}}}
}

// snapshotIndex is the last index covered by a snapshot, i.e. the last index
// this log can no longer serve entries for.
func (l *Log) snapshotIndex() Index { return l.entries[0].Index }

func (l *Log) snapshotTerm() Term { return l.entries[0].Term }

// firstIndex is the earliest index still held in memory.
func (l *Log) firstIndex() Index { return l.snapshotIndex() + 1 }

func (l *Log) lastIndex() Index { return l.entries[len(l.entries)-1].Index }

func (l *Log) lastTerm() Term { return l.entries[len(l.entries)-1].Term }

// offset converts a log index into a slot in the entries slice.
func (l *Log) offset(i Index) int { return int(i - l.snapshotIndex()) }

// has reports whether index i is in range and not compacted away.
func (l *Log) has(i Index) bool {
	return i >= l.snapshotIndex() && i <= l.lastIndex()
}

// term returns the term of the entry at index i. It also answers for the
// snapshot boundary, since that term is still needed for consistency checks.
func (l *Log) term(i Index) (Term, bool) {
	if !l.has(i) {
		return 0, false
	}
	return l.entries[l.offset(i)].Term, true
}

func (l *Log) at(i Index) (Entry, bool) {
	if i <= l.snapshotIndex() || i > l.lastIndex() {
		return Entry{}, false
	}
	return l.entries[l.offset(i)], true
}

// from returns a copy of every entry at index i and later.
func (l *Log) from(i Index) []Entry {
	if i < l.firstIndex() {
		i = l.firstIndex()
	}
	if i > l.lastIndex() {
		return nil
	}
	out := make([]Entry, l.lastIndex()-i+1)
	copy(out, l.entries[l.offset(i):])
	return out
}

// append adds entries to the end of the log. Callers are responsible for the
// indexes being contiguous with what is already there.
func (l *Log) append(entries ...Entry) {
	l.entries = append(l.entries, entries...)
}

// truncateFrom drops the entry at index i and everything after it. Followers do
// this when the leader tells them their tail conflicts.
func (l *Log) truncateFrom(i Index) {
	if i > l.lastIndex() {
		return
	}
	if i < l.firstIndex() {
		i = l.firstIndex()
	}
	// Re-slice into fresh backing memory so the dropped entries can be freed.
	kept := l.entries[:l.offset(i)]
	l.entries = append(make([]Entry, 0, len(kept)), kept...)
}
