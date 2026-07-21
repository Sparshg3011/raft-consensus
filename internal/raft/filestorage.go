package raft

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// FileStorage keeps Raft's persistent state on disk.
//
// Two files live in the directory:
//
//	state.json  the current term and vote, rewritten atomically each time
//	log.bin     an append-only sequence of framed log entries
//
// Each log record is framed as a 4-byte payload length, a 4-byte CRC32 of the
// payload, then the JSON-encoded entry. The length lets recovery walk the file
// without parsing it, and the checksum catches a record that was half-written
// when the machine lost power. Recovery stops at the first bad record and
// truncates there — a torn tail is expected after a crash, not corruption.
type FileStorage struct {
	mu sync.Mutex

	dir  string
	file *os.File

	hard    HardState
	snap    *Snapshot
	entries []Entry
	offsets []int64 // offsets[k] is where entries[k]'s record starts
	size    int64
}

const (
	recordHeaderSize = 8        // 4 bytes length + 4 bytes CRC
	maxRecordSize    = 64 << 20 // sanity bound so a corrupt length can't allocate the heap away
	stateFileName    = "state.json"
	logFileName      = "log.bin"
	snapshotFileName = "snapshot.json"
)

// OpenFileStorage opens (or creates) a storage directory and replays whatever
// is already there.
func OpenFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("raft: create storage dir: %w", err)
	}

	fs := &FileStorage{dir: dir}
	if err := fs.loadHardState(); err != nil {
		return nil, err
	}
	if err := fs.loadSnapshot(); err != nil {
		return nil, err
	}
	if err := fs.replayLog(); err != nil {
		return nil, err
	}

	// A snapshot is written before the log is compacted, so a crash in between
	// leaves entries the snapshot already covers. Compacting again on startup
	// cleans that up and is harmless when there is nothing to do.
	if fs.snap != nil {
		if err := fs.compactLog(fs.snap.LastIndex); err != nil {
			return nil, err
		}
	}
	return fs, nil
}

func (f *FileStorage) statePath() string    { return filepath.Join(f.dir, stateFileName) }
func (f *FileStorage) logPath() string      { return filepath.Join(f.dir, logFileName) }
func (f *FileStorage) snapshotPath() string { return filepath.Join(f.dir, snapshotFileName) }

func (f *FileStorage) loadHardState() error {
	raw, err := os.ReadFile(f.statePath())
	if os.IsNotExist(err) {
		return nil // first run
	}
	if err != nil {
		return fmt.Errorf("raft: read hard state: %w", err)
	}
	if err := json.Unmarshal(raw, &f.hard); err != nil {
		return fmt.Errorf("raft: parse hard state: %w", err)
	}
	return nil
}

// replayLog reads every intact record and leaves the file open for appending.
func (f *FileStorage) replayLog() error {
	file, err := os.OpenFile(f.logPath(), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return fmt.Errorf("raft: open log: %w", err)
	}
	f.file = file

	for {
		entry, n, err := readRecord(file, f.size)
		if err != nil {
			// Either a clean end of file or a tail that was being written when
			// the machine died. Both mean the same thing: the last complete
			// record is at f.size, and nothing past it can be trusted.
			break
		}
		f.entries = append(f.entries, entry)
		f.offsets = append(f.offsets, f.size)
		f.size += n
	}

	// Cut off whatever is past the last good record, so the file on disk always
	// matches what we just replayed. Leaving the junk there would let a later
	// reader stumble over it.
	if err := file.Truncate(f.size); err != nil {
		return fmt.Errorf("raft: truncate torn log: %w", err)
	}
	if _, err := file.Seek(f.size, io.SeekStart); err != nil {
		return fmt.Errorf("raft: seek log: %w", err)
	}
	return nil
}

func (f *FileStorage) SaveHardState(hs HardState) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	raw, err := json.Marshal(hs)
	if err != nil {
		return err
	}
	if err := writeFileAtomic(f.statePath(), raw); err != nil {
		return err
	}
	f.hard = hs
	return nil
}

func (f *FileStorage) AppendEntries(entries []Entry) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	for _, e := range entries {
		n, err := writeRecord(f.file, e)
		if err != nil {
			return fmt.Errorf("raft: append entry %d: %w", e.Index, err)
		}
		f.entries = append(f.entries, e)
		f.offsets = append(f.offsets, f.size)
		f.size += n
	}

	// Nothing is durable until this returns. Raft promises a leader that an
	// entry is stored, so the promise has to outlive a power cut.
	if err := f.file.Sync(); err != nil {
		return fmt.Errorf("raft: sync log: %w", err)
	}
	return nil
}

func (f *FileStorage) TruncateFrom(i Index) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	for k, e := range f.entries {
		if e.Index < i {
			continue
		}
		at := f.offsets[k]
		if err := f.file.Truncate(at); err != nil {
			return fmt.Errorf("raft: truncate log: %w", err)
		}
		if _, err := f.file.Seek(at, io.SeekStart); err != nil {
			return fmt.Errorf("raft: seek after truncate: %w", err)
		}
		f.entries = f.entries[:k]
		f.offsets = f.offsets[:k]
		f.size = at
		return f.file.Sync()
	}
	return nil
}

func (f *FileStorage) Load() (HardState, []Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	entries := make([]Entry, len(f.entries))
	copy(entries, f.entries)
	return f.hard, entries, nil
}

func (f *FileStorage) loadSnapshot() error {
	raw, err := os.ReadFile(f.snapshotPath())
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("raft: read snapshot: %w", err)
	}

	var snap Snapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return fmt.Errorf("raft: parse snapshot: %w", err)
	}
	f.snap = &snap
	return nil
}

func (f *FileStorage) SaveSnapshot(snap Snapshot) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	raw, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	// The snapshot has to be on disk before the log entries behind it go away.
	// Do it the other way round and a crash in between loses both copies.
	if err := writeFileAtomic(f.snapshotPath(), raw); err != nil {
		return fmt.Errorf("raft: write snapshot: %w", err)
	}
	f.snap = &snap

	return f.compactLog(snap.LastIndex)
}

func (f *FileStorage) LoadSnapshot() (*Snapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.snap == nil {
		return nil, nil
	}
	copied := *f.snap
	copied.Data = append([]byte(nil), f.snap.Data...)
	return &copied, nil
}

// compactLog rewrites the log file with only the entries after upto. It goes
// through a temp file and a rename, so a crash mid-rewrite leaves the old
// complete log rather than a half-written one.
//
// Caller must hold mu (or be in the constructor, before anything is shared).
func (f *FileStorage) compactLog(upto Index) error {
	keep := 0
	for keep < len(f.entries) && f.entries[keep].Index <= upto {
		keep++
	}
	if keep == 0 {
		return nil // nothing to drop
	}

	remaining := f.entries[keep:]

	tmpPath := f.logPath() + ".tmp"
	tmp, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("raft: open compacted log: %w", err)
	}

	offsets := make([]int64, 0, len(remaining))
	var size int64
	for _, e := range remaining {
		n, err := writeRecord(tmp, e)
		if err != nil {
			tmp.Close()
			return fmt.Errorf("raft: write compacted log: %w", err)
		}
		offsets = append(offsets, size)
		size += n
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("raft: sync compacted log: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, f.logPath()); err != nil {
		return fmt.Errorf("raft: swap in compacted log: %w", err)
	}

	if f.file != nil {
		f.file.Close()
	}
	file, err := os.OpenFile(f.logPath(), os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("raft: reopen compacted log: %w", err)
	}
	if _, err := file.Seek(size, io.SeekStart); err != nil {
		file.Close()
		return fmt.Errorf("raft: seek compacted log: %w", err)
	}

	f.file = file
	f.entries = append([]Entry(nil), remaining...)
	f.offsets = offsets
	f.size = size
	return nil
}

func (f *FileStorage) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.file == nil {
		return nil
	}
	err := f.file.Close()
	f.file = nil
	return err
}

// writeRecord appends one framed entry and reports how many bytes it took.
func writeRecord(w io.Writer, e Entry) (int64, error) {
	payload, err := json.Marshal(e)
	if err != nil {
		return 0, err
	}
	buf := make([]byte, recordHeaderSize+len(payload))
	binary.BigEndian.PutUint32(buf[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(buf[4:8], crc32.ChecksumIEEE(payload))
	copy(buf[recordHeaderSize:], payload)

	n, err := w.Write(buf)
	return int64(n), err
}

// readRecord reads the record at a given offset.
func readRecord(r io.ReaderAt, at int64) (Entry, int64, error) {
	var header [recordHeaderSize]byte
	if _, err := r.ReadAt(header[:], at); err != nil {
		if err == io.ErrUnexpectedEOF {
			err = io.EOF
		}
		return Entry{}, 0, err
	}

	length := binary.BigEndian.Uint32(header[0:4])
	want := binary.BigEndian.Uint32(header[4:8])
	if length == 0 || length > maxRecordSize {
		return Entry{}, 0, fmt.Errorf("raft: implausible record length %d", length)
	}

	payload := make([]byte, length)
	if _, err := r.ReadAt(payload, at+recordHeaderSize); err != nil {
		return Entry{}, 0, fmt.Errorf("raft: short record: %w", err)
	}
	if crc32.ChecksumIEEE(payload) != want {
		return Entry{}, 0, fmt.Errorf("raft: checksum mismatch at offset %d", at)
	}

	var e Entry
	if err := json.Unmarshal(payload, &e); err != nil {
		return Entry{}, 0, fmt.Errorf("raft: decode record: %w", err)
	}
	return e, recordHeaderSize + int64(length), nil
}

// writeFileAtomic replaces a file in one step: write a temp file, flush it,
// then rename over the target. A crash leaves either the old file or the new
// one, never a half-written mixture.
func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
