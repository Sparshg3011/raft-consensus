package kv

import (
	"encoding/json"
	"fmt"
	"sync"
)

// Store is the replicated map.
//
// Raft calls Apply from one goroutine, so the lock is not there to order
// writes — it is there so that dashboards and stale reads can look at the map
// without racing the apply loop.
type Store struct {
	mu   sync.RWMutex
	data map[string]string
}

func New() *Store {
	return &Store{data: make(map[string]string)}
}

// Apply runs one committed command. The signature is what raft.StateMachine
// requires; the returned Result travels back to whichever client proposed it.
func (s *Store) Apply(cmd []byte) any {
	c, err := DecodeCommand(cmd)
	if err != nil {
		// A command that made it through consensus but cannot be decoded is a
		// bug, not a client error — but every node will hit it identically, so
		// the replicas stay consistent. Report it and move on.
		return Result{Err: err.Error()}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	switch c.Op {
	case OpGet:
		v, ok := s.data[c.Key]
		return Result{Value: v, Found: ok}

	case OpPut:
		s.data[c.Key] = c.Value
		return Result{Found: true}

	case OpDelete:
		_, ok := s.data[c.Key]
		delete(s.data, c.Key)
		return Result{Found: ok}

	case OpCAS:
		current, ok := s.data[c.Key]
		// An empty Expect means the caller believes the key is absent.
		if (!ok && c.Expect == "") || (ok && current == c.Expect) {
			s.data[c.Key] = c.Value
			return Result{Swapped: true, Value: c.Value}
		}
		return Result{Swapped: false, Value: current, Found: ok}

	default:
		return Result{Err: "kv: unknown op " + string(c.Op)}
	}
}

// Get reads directly from the local map without going through Raft.
//
// This is a *stale* read: this node may be a follower that has fallen behind,
// or a leader that was deposed seconds ago and hasn't noticed. It is here for
// dashboards and debugging. Anything that needs a linearizable answer must
// propose an OpGet.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}

// Len reports how many keys are held.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

// All returns a copy of the whole map, for dashboards and tests.
func (s *Store) All() map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.copyLocked()
}

// Snapshot serializes the store so Raft can discard the log entries that built
// it. Raft calls this from the apply goroutine, so no command can be half
// applied while we are reading.
func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return json.Marshal(s.data)
}

// Restore replaces the entire store with a snapshot's contents. A node that has
// fallen too far behind gets this instead of a replay of the log.
func (s *Store) Restore(data []byte) error {
	restored := make(map[string]string)
	if err := json.Unmarshal(data, &restored); err != nil {
		return fmt.Errorf("kv: restore snapshot: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = restored
	return nil
}

func (s *Store) copyLocked() map[string]string {
	out := make(map[string]string, len(s.data))
	for k, v := range s.data {
		out[k] = v
	}
	return out
}
