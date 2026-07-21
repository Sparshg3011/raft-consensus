package raft

import "sync"

// HardState is the small piece of Raft state that must hit the disk before a
// node replies to an RPC. Losing it would let a node vote twice in one term.
type HardState struct {
	Term     Term
	VotedFor NodeID
}

// Storage is everything Raft needs to survive a restart. Implementations must
// be durable by the time they return: the protocol's safety argument assumes a
// node never forgets something it has already acted on.
type Storage interface {
	// SaveHardState records the current term and vote.
	SaveHardState(hs HardState) error

	// AppendEntries appends to the tail of the log.
	AppendEntries(entries []Entry) error

	// TruncateFrom removes the entry at index i and everything after it.
	TruncateFrom(i Index) error

	// Load returns the persisted state so a restarting node can rebuild itself.
	// The entries returned never include anything already covered by the
	// snapshot.
	Load() (HardState, []Entry, error)

	// SaveSnapshot records a snapshot and discards the log entries it covers.
	// The snapshot must be durable before the entries go away, or a crash in
	// between would lose both.
	SaveSnapshot(snap Snapshot) error

	// LoadSnapshot returns the most recent snapshot, or nil if there is none.
	LoadSnapshot() (*Snapshot, error)
}

// MemoryStorage keeps everything in RAM. Used by tests and by throwaway
// clusters; a restart with this storage looks like a node that lost its disk.
type MemoryStorage struct {
	mu      sync.Mutex
	hard    HardState
	entries []Entry
	snap    *Snapshot
}

func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

func (m *MemoryStorage) SaveHardState(hs HardState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hard = hs
	return nil
}

func (m *MemoryStorage) AppendEntries(entries []Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries = append(m.entries, entries...)
	return nil
}

func (m *MemoryStorage) TruncateFrom(i Index) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for pos, e := range m.entries {
		if e.Index >= i {
			m.entries = m.entries[:pos]
			return nil
		}
	}
	return nil
}

func (m *MemoryStorage) Load() (HardState, []Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entries := make([]Entry, len(m.entries))
	copy(entries, m.entries)
	return m.hard, entries, nil
}

func (m *MemoryStorage) SaveSnapshot(snap Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	stored := snap
	stored.Data = append([]byte(nil), snap.Data...)
	m.snap = &stored

	// Drop the entries the snapshot has made redundant.
	kept := m.entries[:0]
	for _, e := range m.entries {
		if e.Index > snap.LastIndex {
			kept = append(kept, e)
		}
	}
	m.entries = kept
	return nil
}

func (m *MemoryStorage) LoadSnapshot() (*Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.snap == nil {
		return nil, nil
	}
	copied := *m.snap
	copied.Data = append([]byte(nil), m.snap.Data...)
	return &copied, nil
}
