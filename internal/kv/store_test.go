package kv

import "testing"

// apply is a shorthand for encoding a command and running it.
func apply(t *testing.T, s *Store, c Command) Result {
	t.Helper()
	raw, err := c.Encode()
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	res, ok := s.Apply(raw).(Result)
	if !ok {
		t.Fatalf("Apply returned %T, want Result", res)
	}
	return res
}

func TestPutThenGet(t *testing.T) {
	s := New()
	apply(t, s, Command{Op: OpPut, Key: "colour", Value: "green"})

	got := apply(t, s, Command{Op: OpGet, Key: "colour"})
	if !got.Found || got.Value != "green" {
		t.Errorf("get = %+v, want green/found", got)
	}
}

func TestGetMissingKey(t *testing.T) {
	s := New()
	got := apply(t, s, Command{Op: OpGet, Key: "nothing"})
	if got.Found || got.Value != "" {
		t.Errorf("get on a missing key = %+v, want empty and not found", got)
	}
}

func TestPutOverwrites(t *testing.T) {
	s := New()
	apply(t, s, Command{Op: OpPut, Key: "k", Value: "first"})
	apply(t, s, Command{Op: OpPut, Key: "k", Value: "second"})

	if got := apply(t, s, Command{Op: OpGet, Key: "k"}); got.Value != "second" {
		t.Errorf("value = %q, want second", got.Value)
	}
}

func TestDelete(t *testing.T) {
	s := New()
	apply(t, s, Command{Op: OpPut, Key: "k", Value: "v"})

	if got := apply(t, s, Command{Op: OpDelete, Key: "k"}); !got.Found {
		t.Error("deleting an existing key should report it was found")
	}
	if got := apply(t, s, Command{Op: OpDelete, Key: "k"}); got.Found {
		t.Error("deleting twice should report not found the second time")
	}
	if got := apply(t, s, Command{Op: OpGet, Key: "k"}); got.Found {
		t.Error("key survived the delete")
	}
}

func TestCompareAndSwap(t *testing.T) {
	s := New()

	// Empty Expect means "the key should not exist yet".
	if got := apply(t, s, Command{Op: OpCAS, Key: "k", Value: "one"}); !got.Swapped {
		t.Fatal("CAS on an absent key with no expectation should succeed")
	}
	// Now the same command must fail: the key exists.
	if got := apply(t, s, Command{Op: OpCAS, Key: "k", Value: "two"}); got.Swapped {
		t.Error("CAS expecting absence should fail once the key exists")
	}
	// Matching the current value succeeds.
	if got := apply(t, s, Command{Op: OpCAS, Key: "k", Expect: "one", Value: "two"}); !got.Swapped {
		t.Error("CAS with the right expectation should succeed")
	}
	// Stale expectation fails, and reports what is actually there.
	got := apply(t, s, Command{Op: OpCAS, Key: "k", Expect: "one", Value: "three"})
	if got.Swapped {
		t.Error("CAS with a stale expectation should fail")
	}
	if got.Value != "two" {
		t.Errorf("failed CAS reported %q, want the current value two", got.Value)
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	s := New()
	apply(t, s, Command{Op: OpPut, Key: "a", Value: "1"})
	apply(t, s, Command{Op: OpPut, Key: "b", Value: "2"})

	blob, err := s.Snapshot()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	// A snapshot must be enough to rebuild the state from nothing.
	fresh := New()
	if err := fresh.Restore(blob); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if got := apply(t, fresh, Command{Op: OpGet, Key: "b"}); got.Value != "2" {
		t.Errorf("restored b = %q, want 2", got.Value)
	}
	if fresh.Len() != 2 {
		t.Errorf("restored store holds %d keys, want 2", fresh.Len())
	}
}

func TestRestoreReplacesEverything(t *testing.T) {
	s := New()
	apply(t, s, Command{Op: OpPut, Key: "stale", Value: "old"})

	other := New()
	apply(t, other, Command{Op: OpPut, Key: "fresh", Value: "new"})
	blob, err := other.Snapshot()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	if err := s.Restore(blob); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if _, ok := s.Get("stale"); ok {
		t.Error("restore should have dropped the pre-existing key")
	}
	if v, ok := s.Get("fresh"); !ok || v != "new" {
		t.Error("restore should have installed the snapshot's key")
	}
}

func TestBadCommandsDoNotPanic(t *testing.T) {
	s := New()

	if res := s.Apply([]byte("not json")).(Result); res.Err == "" {
		t.Error("malformed json should come back as an error result")
	}
	if res := apply(t, s, Command{Op: "explode", Key: "k"}); res.Err == "" {
		t.Error("unknown op should come back as an error result")
	}
}

// The same commands in the same order must produce the same state on every
// replica — that is the whole reason Raft can get away with shipping a log.
func TestApplyIsDeterministic(t *testing.T) {
	cmds := []Command{
		{Op: OpPut, Key: "a", Value: "1"},
		{Op: OpPut, Key: "b", Value: "2"},
		{Op: OpDelete, Key: "a"},
		{Op: OpCAS, Key: "b", Expect: "2", Value: "3"},
		{Op: OpPut, Key: "c", Value: "4"},
	}

	first, second := New(), New()
	for _, c := range cmds {
		apply(t, first, c)
		apply(t, second, c)
	}

	a, b := first.All(), second.All()
	if len(a) != len(b) {
		t.Fatalf("replicas hold %d and %d keys", len(a), len(b))
	}
	for k, v := range a {
		if b[k] != v {
			t.Errorf("replicas disagree on %q: %q vs %q", k, v, b[k])
		}
	}
}
