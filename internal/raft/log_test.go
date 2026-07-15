package raft

import "testing"

// fill appends n entries starting at index 1, all in the given term.
func fill(l *Log, n int, term Term) {
	for i := 1; i <= n; i++ {
		l.append(Entry{Term: term, Index: l.lastIndex() + 1})
	}
}

func TestEmptyLog(t *testing.T) {
	l := newLog()
	if got := l.lastIndex(); got != 0 {
		t.Errorf("lastIndex = %d, want 0", got)
	}
	if got := l.firstIndex(); got != 1 {
		t.Errorf("firstIndex = %d, want 1", got)
	}
	if _, ok := l.at(1); ok {
		t.Error("at(1) on an empty log should not be ok")
	}
	// Index 0 has no entry but does have a term, so consistency checks work.
	if term, ok := l.term(0); !ok || term != 0 {
		t.Errorf("term(0) = %d, %v; want 0, true", term, ok)
	}
}

func TestAppendAndRead(t *testing.T) {
	l := newLog()
	fill(l, 3, 1)

	if got := l.lastIndex(); got != 3 {
		t.Fatalf("lastIndex = %d, want 3", got)
	}
	for i := Index(1); i <= 3; i++ {
		e, ok := l.at(i)
		if !ok {
			t.Fatalf("at(%d) not found", i)
		}
		if e.Index != i || e.Term != 1 {
			t.Errorf("at(%d) = %+v, want index %d term 1", i, e, i)
		}
	}
	if _, ok := l.at(4); ok {
		t.Error("at(4) should be out of range")
	}
}

func TestFromReturnsTail(t *testing.T) {
	l := newLog()
	fill(l, 5, 2)

	tail := l.from(3)
	if len(tail) != 3 {
		t.Fatalf("from(3) returned %d entries, want 3", len(tail))
	}
	if tail[0].Index != 3 || tail[2].Index != 5 {
		t.Errorf("from(3) covers %d..%d, want 3..5", tail[0].Index, tail[2].Index)
	}
	if got := l.from(6); got != nil {
		t.Errorf("from(6) = %v, want nil", got)
	}

	// The caller must not be able to reach into the log through the slice.
	tail[0].Term = 99
	if e, _ := l.at(3); e.Term != 2 {
		t.Error("from() handed out a slice aliasing the log")
	}
}

func TestTruncateFrom(t *testing.T) {
	l := newLog()
	fill(l, 5, 1)

	l.truncateFrom(3)
	if got := l.lastIndex(); got != 2 {
		t.Fatalf("lastIndex after truncate = %d, want 2", got)
	}
	if _, ok := l.at(3); ok {
		t.Error("entry 3 should be gone")
	}

	// Truncating past the end is a no-op, not a panic.
	l.truncateFrom(9)
	if got := l.lastIndex(); got != 2 {
		t.Errorf("lastIndex = %d after no-op truncate, want 2", got)
	}
}

func TestTruncateEverything(t *testing.T) {
	l := newLog()
	fill(l, 3, 1)

	l.truncateFrom(1)
	if got := l.lastIndex(); got != 0 {
		t.Errorf("lastIndex = %d, want 0", got)
	}
	if got := l.lastTerm(); got != 0 {
		t.Errorf("lastTerm = %d, want 0", got)
	}
}

func TestTermLookup(t *testing.T) {
	l := newLog()
	fill(l, 2, 1)
	fill(l, 2, 4)

	cases := []struct {
		index Index
		want  Term
		ok    bool
	}{
		{0, 0, true},
		{1, 1, true},
		{2, 1, true},
		{3, 4, true},
		{4, 4, true},
		{5, 0, false},
	}
	for _, c := range cases {
		got, ok := l.term(c.index)
		if got != c.want || ok != c.ok {
			t.Errorf("term(%d) = %d, %v; want %d, %v", c.index, got, ok, c.want, c.ok)
		}
	}
}
