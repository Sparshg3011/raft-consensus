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
	Load() (HardState, []Entry, error)
}

// MemoryStorage keeps everything in RAM. Used by tests and by throwaway
// clusters; a restart with this storage looks like a node that lost its disk.
type MemoryStorage struct {
	mu      sync.Mutex
	hard    HardState
	entries []Entry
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
