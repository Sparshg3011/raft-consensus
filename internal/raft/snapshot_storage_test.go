package raft

import "testing"

// Both storage implementations have to behave identically, so the same tests
// run against each of them.
func eachStorage(t *testing.T, run func(t *testing.T, open func() Storage)) {
	t.Run("memory", func(t *testing.T) {
		store := NewMemoryStorage()
		run(t, func() Storage { return store })
	})

	t.Run("file", func(t *testing.T) {
		dir := t.TempDir()
		var current *FileStorage
		run(t, func() Storage {
			// Reopening is how a restart is expressed.
			if current != nil {
				if err := current.Close(); err != nil {
					t.Fatalf("close: %v", err)
				}
			}
			fs, err := OpenFileStorage(dir)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			current = fs
			t.Cleanup(func() { fs.Close() })
			return fs
		})
	})
}

func TestSnapshotDiscardsCoveredEntries(t *testing.T) {
	eachStorage(t, func(t *testing.T, open func() Storage) {
		s := open()

		var entries []Entry
		for i := 1; i <= 5; i++ {
			entries = append(entries, Entry{Term: 1, Index: Index(i), Command: []byte{byte(i)}})
		}
		if err := s.AppendEntries(entries); err != nil {
			t.Fatalf("append: %v", err)
		}

		if err := s.SaveSnapshot(Snapshot{LastIndex: 3, LastTerm: 1, Data: []byte(`{"k":"v"}`)}); err != nil {
			t.Fatalf("save snapshot: %v", err)
		}

		_, got, err := s.Load()
		if err != nil {
			t.Fatalf("load: %v", err)
		}
		if len(got) != 2 || got[0].Index != 4 {
			t.Fatalf("kept %+v, want only entries 4 and 5", got)
		}
	})
}

func TestSnapshotSurvivesRestart(t *testing.T) {
	eachStorage(t, func(t *testing.T, open func() Storage) {
		s := open()

		if err := s.AppendEntries([]Entry{
			{Term: 1, Index: 1, Command: []byte("a")},
			{Term: 2, Index: 2, Command: []byte("b")},
		}); err != nil {
			t.Fatalf("append: %v", err)
		}
		want := Snapshot{LastIndex: 2, LastTerm: 2, Data: []byte(`{"a":"1"}`)}
		if err := s.SaveSnapshot(want); err != nil {
			t.Fatalf("save snapshot: %v", err)
		}

		s = open() // restart

		got, err := s.LoadSnapshot()
		if err != nil {
			t.Fatalf("load snapshot: %v", err)
		}
		if got == nil {
			t.Fatal("snapshot did not survive the restart")
		}
		if got.LastIndex != want.LastIndex || got.LastTerm != want.LastTerm {
			t.Errorf("snapshot boundary = %d/%d, want %d/%d",
				got.LastIndex, got.LastTerm, want.LastIndex, want.LastTerm)
		}
		if string(got.Data) != string(want.Data) {
			t.Errorf("snapshot data = %q, want %q", got.Data, want.Data)
		}

		_, entries, err := s.Load()
		if err != nil {
			t.Fatalf("load: %v", err)
		}
		if len(entries) != 0 {
			t.Errorf("entries = %+v, want none left after the snapshot covered them", entries)
		}
	})
}

func TestAppendContinuesAfterSnapshot(t *testing.T) {
	eachStorage(t, func(t *testing.T, open func() Storage) {
		s := open()

		if err := s.AppendEntries([]Entry{{Term: 1, Index: 1}, {Term: 1, Index: 2}}); err != nil {
			t.Fatalf("append: %v", err)
		}
		if err := s.SaveSnapshot(Snapshot{LastIndex: 2, LastTerm: 1, Data: []byte("{}")}); err != nil {
			t.Fatalf("save snapshot: %v", err)
		}
		if err := s.AppendEntries([]Entry{{Term: 3, Index: 3, Command: []byte("after")}}); err != nil {
			t.Fatalf("append after snapshot: %v", err)
		}

		s = open() // restart

		_, entries, err := s.Load()
		if err != nil {
			t.Fatalf("load: %v", err)
		}
		if len(entries) != 1 || entries[0].Index != 3 || string(entries[0].Command) != "after" {
			t.Fatalf("entries = %+v, want just the one appended after the snapshot", entries)
		}
	})
}

func TestNoSnapshotYet(t *testing.T) {
	eachStorage(t, func(t *testing.T, open func() Storage) {
		got, err := open().LoadSnapshot()
		if err != nil {
			t.Fatalf("load snapshot: %v", err)
		}
		if got != nil {
			t.Errorf("got %+v, want nil when nothing has been snapshotted", got)
		}
	})
}
