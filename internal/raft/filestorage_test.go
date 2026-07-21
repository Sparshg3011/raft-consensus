package raft

import (
	"os"
	"path/filepath"
	"testing"
)

// reopen closes a storage and opens the same directory again, which is what a
// process restart looks like from the disk's point of view.
func reopen(t *testing.T, fs *FileStorage, dir string) *FileStorage {
	t.Helper()
	if err := fs.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	next, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { next.Close() })
	return next
}

func openTempStorage(t *testing.T) (*FileStorage, string) {
	t.Helper()
	dir := t.TempDir()
	fs, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { fs.Close() })
	return fs, dir
}

func TestEmptyDirectoryStartsClean(t *testing.T) {
	fs, _ := openTempStorage(t)

	hard, entries, err := fs.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if hard.Term != 0 || hard.VotedFor != "" {
		t.Errorf("hard state = %+v, want zero", hard)
	}
	if len(entries) != 0 {
		t.Errorf("entries = %v, want none", entries)
	}
}

func TestStateSurvivesRestart(t *testing.T) {
	fs, dir := openTempStorage(t)

	if err := fs.SaveHardState(HardState{Term: 7, VotedFor: "n2"}); err != nil {
		t.Fatalf("save hard state: %v", err)
	}
	want := []Entry{
		{Term: 1, Index: 1, Command: []byte("first")},
		{Term: 1, Index: 2, Command: []byte("second")},
		{Term: 7, Index: 3, Command: []byte("third")},
	}
	if err := fs.AppendEntries(want); err != nil {
		t.Fatalf("append: %v", err)
	}

	fs = reopen(t, fs, dir)

	hard, got, err := fs.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if hard.Term != 7 || hard.VotedFor != "n2" {
		t.Errorf("hard state = %+v, want term 7 voted n2", hard)
	}
	if len(got) != len(want) {
		t.Fatalf("recovered %d entries, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Index != want[i].Index || got[i].Term != want[i].Term ||
			string(got[i].Command) != string(want[i].Command) {
			t.Errorf("entry %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestAppendAfterRestartContinues(t *testing.T) {
	fs, dir := openTempStorage(t)

	if err := fs.AppendEntries([]Entry{{Term: 1, Index: 1, Command: []byte("a")}}); err != nil {
		t.Fatalf("append: %v", err)
	}
	fs = reopen(t, fs, dir)
	if err := fs.AppendEntries([]Entry{{Term: 1, Index: 2, Command: []byte("b")}}); err != nil {
		t.Fatalf("append after restart: %v", err)
	}
	fs = reopen(t, fs, dir)

	_, got, err := fs.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(got) != 2 || string(got[1].Command) != "b" {
		t.Fatalf("recovered %+v, want both entries in order", got)
	}
}

func TestTruncateSurvivesRestart(t *testing.T) {
	fs, dir := openTempStorage(t)

	var entries []Entry
	for i := 1; i <= 5; i++ {
		entries = append(entries, Entry{Term: 1, Index: Index(i), Command: []byte{byte(i)}})
	}
	if err := fs.AppendEntries(entries); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := fs.TruncateFrom(3); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	// The truncated entries must not come back, and new ones must land in the
	// space they freed up.
	if err := fs.AppendEntries([]Entry{{Term: 2, Index: 3, Command: []byte("new")}}); err != nil {
		t.Fatalf("append after truncate: %v", err)
	}
	fs = reopen(t, fs, dir)

	_, got, err := fs.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("recovered %d entries, want 3", len(got))
	}
	if got[2].Term != 2 || string(got[2].Command) != "new" {
		t.Errorf("entry 3 = %+v, want the replacement", got[2])
	}
}

// A crash mid-write leaves a partial record at the end of the file. Everything
// before it is still good and must come back.
func TestPartialRecordAtTheEndIsDropped(t *testing.T) {
	fs, dir := openTempStorage(t)

	if err := fs.AppendEntries([]Entry{
		{Term: 1, Index: 1, Command: []byte("good")},
		{Term: 1, Index: 2, Command: []byte("also good")},
	}); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := fs.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Simulate the machine dying part-way through writing a third record.
	appendRaw(t, filepath.Join(dir, logFileName), []byte{0, 0, 0, 42, 1, 2})

	fs, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { fs.Close() })

	_, got, err := fs.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("recovered %d entries, want the 2 complete ones", len(got))
	}
	if string(got[1].Command) != "also good" {
		t.Errorf("entry 2 = %q, want 'also good'", got[1].Command)
	}

	// Recovery should have cut the junk off the file, not just skipped it.
	info, err := os.Stat(filepath.Join(dir, logFileName))
	if err != nil {
		t.Fatalf("stat log: %v", err)
	}
	if info.Size() != fs.size {
		t.Errorf("log file is %d bytes but only %d were recovered", info.Size(), fs.size)
	}
}

// A record whose bytes were mangled must not be handed back as if it were fine.
func TestCorruptRecordIsRejected(t *testing.T) {
	fs, dir := openTempStorage(t)

	if err := fs.AppendEntries([]Entry{
		{Term: 1, Index: 1, Command: []byte("keep")},
		{Term: 1, Index: 2, Command: []byte("mangle")},
	}); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := fs.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	path := filepath.Join(dir, logFileName)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	// Flip a byte somewhere inside the second record's payload.
	raw[len(raw)-3] ^= 0xff
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("write log: %v", err)
	}

	fs, err = OpenFileStorage(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { fs.Close() })

	_, got, err := fs.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(got) != 1 || string(got[0].Command) != "keep" {
		t.Fatalf("recovered %+v, want only the intact first entry", got)
	}
}

func appendRaw(t *testing.T, path string, data []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open for append: %v", err)
	}
	defer f.Close()
	if _, err := f.Write(data); err != nil {
		t.Fatalf("append raw: %v", err)
	}
}
