package workflow

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/secacy/agent-harness/internal/writer"
)

const journalFileName = "events.journal"

// JournalPath returns the journal file path inside rootDir.
func JournalPath(rootDir string) string { return filepath.Join(rootDir, journalFileName) }

var (
	ErrJournalCorrupt  = errors.New("workflow journal corrupt")
	ErrJournalPoisoned = errors.New("workflow journal writer poisoned after write/fsync failure")
)

// Journal persists the ordered event stream of a ChangeSet.
type Journal interface {
	Append(ctx context.Context, ev Event) (Event, error)
	Load(ctx context.Context) ([]Event, error)
	Close() error
}

// FileJournal is an exclusive single-writer, append-only framed journal on the
// local filesystem:
//   - Protected by internal/writer flock-v1 lock (rejects concurrent writers).
//   - Each record is framed as "<hex_len> <hex_crc32> <json>\n" and fsync'd.
//   - On open/Load, a truncated or corrupt trailing record (e.g. mid-write
//     SIGKILL / power loss) is cleanly truncated back to the last valid record
//     boundary; corruption in any non-final record fails closed with ErrJournalCorrupt.
type FileJournal struct {
	mu       sync.Mutex
	rootDir  string
	path     string
	lease    *writer.Lease
	file     *os.File
	lastSeq  uint64
	closed   bool
	poisoned bool
	syncFn   func(*os.File) error // defaults to (*os.File).Sync; overridable in tests
}

// OpenFileJournal creates (if new) or opens (if existing) a FileJournal inside
// rootDir while holding an exclusive flock writer lease.
func OpenFileJournal(rootDir string) (*FileJournal, error) {
	if strings.TrimSpace(rootDir) == "" {
		return nil, errors.New("journal root directory is required")
	}
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		return nil, fmt.Errorf("create journal dir: %w", err)
	}
	lockPath := filepath.Join(rootDir, writer.FileName)
	var (
		lease *writer.Lease
		err   error
	)
	if _, statErr := os.Stat(lockPath); errors.Is(statErr, os.ErrNotExist) {
		lease, err = writer.Create(rootDir)
		if errors.Is(err, os.ErrExist) {
			lease, err = writer.Open(rootDir)
		}
	} else {
		lease, err = writer.Open(rootDir)
	}
	if err != nil {
		return nil, fmt.Errorf("acquire journal writer lock: %w", err)
	}

	path := filepath.Join(rootDir, journalFileName)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		_ = lease.Close()
		return nil, fmt.Errorf("open journal file: %w", err)
	}
	if err := syncDir(rootDir); err != nil {
		_ = f.Close()
		_ = lease.Close()
		return nil, fmt.Errorf("sync journal dir: %w", err)
	}

	j := &FileJournal{
		rootDir: rootDir,
		path:    path,
		lease:   lease,
		file:    f,
		syncFn:  func(file *os.File) error { return file.Sync() },
	}
	events, err := j.loadAndRecoverLocked()
	if err != nil {
		_ = f.Close()
		_ = lease.Close()
		return nil, err
	}
	if len(events) > 0 {
		j.lastSeq = events[len(events)-1].Seq
	}
	return j, nil
}

// Path returns the absolute path of the underlying journal file.
func (j *FileJournal) Path() string { return j.path }

// Append assigns the next monotonic sequence number, writes a CRC32-framed
// record, and fsyncs before returning.
func (j *FileJournal) Append(ctx context.Context, ev Event) (Event, error) {
	if err := ctx.Err(); err != nil {
		return Event{}, err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return Event{}, errors.New("journal is closed")
	}
	if j.poisoned {
		return Event{}, ErrJournalPoisoned
	}
	if err := j.lease.Verify(); err != nil {
		return Event{}, fmt.Errorf("verify journal writer lock: %w", err)
	}
	if ev.Version == 0 {
		ev.Version = SchemaVersion
	}
	nextSeq := j.lastSeq + 1
	if ev.Seq != 0 && ev.Seq != nextSeq {
		return Event{}, fmt.Errorf("event seq %d does not match expected %d", ev.Seq, nextSeq)
	}
	ev.Seq = nextSeq

	payload, err := json.Marshal(ev)
	if err != nil {
		return Event{}, fmt.Errorf("marshal event %d: %w", ev.Seq, err)
	}
	crc := crc32.ChecksumIEEE(payload)
	line := fmt.Sprintf("%08x %08x %s\n", len(payload), crc, payload)

	prevOffset, err := j.file.Seek(0, io.SeekEnd)
	if err != nil {
		return Event{}, fmt.Errorf("seek journal end: %w", err)
	}
	if _, err := j.file.WriteString(line); err != nil {
		_ = j.file.Truncate(prevOffset)
		j.poisoned = true
		return Event{}, fmt.Errorf("write journal record: %w", err)
	}
	syncFn := j.syncFn
	if syncFn == nil {
		syncFn = func(file *os.File) error { return file.Sync() }
	}
	if err := syncFn(j.file); err != nil {
		// Roll back uncommitted bytes and poison this writer so a subsequent
		// Append can NEVER reuse the same seq over on-disk bytes!
		_ = j.file.Truncate(prevOffset)
		j.poisoned = true
		return Event{}, fmt.Errorf("fsync journal: %w", err)
	}
	j.lastSeq = ev.Seq
	return ev, nil
}

// Load returns all committed events in sequence order.
func (j *FileJournal) Load(ctx context.Context) ([]Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil, errors.New("journal is closed")
	}
	return j.loadAndRecoverLocked()
}

// Close flushes the journal file and releases the exclusive writer lock.
func (j *FileJournal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil
	}
	j.closed = true
	err1 := j.file.Close()
	err2 := j.lease.Close()
	return errors.Join(err1, err2)
}

func (j *FileJournal) loadAndRecoverLocked() ([]Event, error) {
	if _, err := j.file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("seek journal start: %w", err)
	}
	events, validOffset, tornTail, err := scanJournal(j.file)
	if err != nil {
		return nil, err
	}
	if tornTail {
		// Only the exclusive writer may repair: truncate the torn tail back to
		// the last valid record boundary.
		if err := j.file.Truncate(validOffset); err != nil {
			return nil, fmt.Errorf("truncate torn journal tail to %d: %w", validOffset, err)
		}
		if err := j.file.Sync(); err != nil {
			return nil, fmt.Errorf("fsync truncated journal: %w", err)
		}
	}
	if _, err := j.file.Seek(0, io.SeekEnd); err != nil {
		return nil, fmt.Errorf("seek journal end after load: %w", err)
	}
	return events, nil
}

// ReadJournalSnapshot reads the committed prefix of the journal in rootDir
// WITHOUT taking the writer lock and without modifying anything on disk, so
// observers (e.g. `harness status`) can run while a coordinator is live.
//
// A torn or partially written final record is ignored rather than truncated:
// it is either an append still in flight or crash debris that the next writer
// will repair. Corruption before the final record still fails closed with
// ErrJournalCorrupt. A missing journal returns an error wrapping os.ErrNotExist.
func ReadJournalSnapshot(rootDir string) ([]Event, error) {
	f, err := os.Open(filepath.Join(rootDir, journalFileName))
	if err != nil {
		return nil, fmt.Errorf("open journal for read: %w", err)
	}
	defer f.Close()
	events, _, _, err := scanJournal(f)
	return events, err
}

// scanJournal parses framed records from r and returns the valid events, the
// byte offset just past the last valid record, and whether a torn/corrupt
// final record follows it. It never writes.
func scanJournal(r io.Reader) (events []Event, validOffset int64, tornTail bool, err error) {
	reader := bufio.NewReader(r)
	expectedSeq := uint64(1)
	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) == 0 && errors.Is(readErr, io.EOF) {
			break
		}
		isEOF := errors.Is(readErr, io.EOF)
		if readErr != nil && !isEOF {
			return nil, 0, false, fmt.Errorf("read journal at offset %d: %w", validOffset, readErr)
		}
		if isEOF && !bytes.HasSuffix(line, []byte("\n")) {
			// Torn tail without newline.
			return events, validOffset, true, nil
		}
		ev, parseErr := parseJournalLine(bytes.TrimSuffix(line, []byte("\n")))
		if parseErr != nil {
			if _, peekErr := reader.Peek(1); errors.Is(peekErr, io.EOF) {
				// Corrupt trailing record (power loss during write).
				return events, validOffset, true, nil
			}
			return nil, 0, false, fmt.Errorf("%w at offset %d: %v", ErrJournalCorrupt, validOffset, parseErr)
		}
		if ev.Seq != expectedSeq {
			return nil, 0, false, fmt.Errorf("%w: seq %d expected %d at offset %d", ErrJournalCorrupt, ev.Seq, expectedSeq, validOffset)
		}
		events = append(events, ev)
		expectedSeq++
		validOffset += int64(len(line))
		if isEOF {
			break
		}
	}
	return events, validOffset, false, nil
}

func parseJournalLine(line []byte) (Event, error) {
	// Format: "<8-hex-len> <8-hex-crc> <json>"
	parts := bytes.SplitN(line, []byte(" "), 3)
	if len(parts) != 3 {
		return Event{}, errors.New("malformed record header")
	}
	wantLen, err := strconv.ParseInt(string(parts[0]), 16, 64)
	if err != nil || wantLen <= 0 {
		return Event{}, errors.New("invalid length header")
	}
	wantCRC, err := strconv.ParseUint(string(parts[1]), 16, 32)
	if err != nil {
		return Event{}, errors.New("invalid crc header")
	}
	payload := parts[2]
	if int64(len(payload)) != wantLen {
		return Event{}, fmt.Errorf("payload length %d != header %d", len(payload), wantLen)
	}
	gotCRC := crc32.ChecksumIEEE(payload)
	if uint64(gotCRC) != wantCRC {
		return Event{}, fmt.Errorf("crc mismatch %08x != %08x", gotCRC, wantCRC)
	}
	var ev Event
	if err := json.Unmarshal(payload, &ev); err != nil {
		return Event{}, fmt.Errorf("unmarshal json: %w", err)
	}
	return ev, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
