// Package journal implements the durable write-ahead log. Records are framed
// as length | crc32c | JSON payload; intents are synced before provider calls,
// and a background group commit syncs batched appends on a fixed interval.
package journal

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/metrics"
)

// RecordType identifies the kind of journal record.
type RecordType string

// Record types.
const (
	TypeIntent    RecordType = "intent"
	TypeResult    RecordType = "result"
	TypeAdmission RecordType = "admission"
	TypeDefer     RecordType = "defer"
	TypeRescue    RecordType = "rescue"
	TypeReject    RecordType = "reject"
)

// Record is one journal entry. The JSON encoding escapes newlines and pipes, so
// arbitrary client IDs and reasons round-trip safely.
type Record struct {
	Type           RecordType     `json:"type"`
	Seq            uint64         `json:"seq"`
	At             int64          `json:"at_unix_nano"`
	IdempotencyKey string         `json:"idempotency_key,omitempty"`
	ClientID       string         `json:"client_id,omitempty"`
	TaskID         string         `json:"task_id,omitempty"`
	Tenant         string         `json:"tenant,omitempty"`
	Mode           string         `json:"mode,omitempty"`
	Provider       string         `json:"provider,omitempty"`
	Reason         string         `json:"reason,omitempty"`
	Cost           float64        `json:"cost,omitempty"`
	Latency        int64          `json:"latency_ns,omitempty"`
	Payload        map[string]any `json:"payload,omitempty"`
}

// Errors returned by the journal.
var (
	ErrClosed      = errors.New("journal: closed")
	ErrCorrupt     = errors.New("journal: corrupt record")
	ErrSyncFailed  = errors.New("journal: sync failed")
	ErrRecordLarge = errors.New("journal: record exceeds max size")
)

// MaxRecordSize bounds a single payload so a corrupt length cannot allocate
// unbounded memory during reads.
const MaxRecordSize = 16 << 20

// frameHeader is length(4) + crc32c(4).
const frameHeader = 8

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Options configures a Journal.
type Options struct {
	// GroupInterval is the group-commit sync interval. Zero means 2ms.
	GroupInterval time.Duration
	// Clock drives the group-commit ticker. Zero means the real clock.
	Clock clock.Clock
	// Metrics, when set, records journal_fsync_failures_total.
	Metrics *metrics.Registry
}

// Journal is an append-only framed WAL.
type Journal struct {
	mu        sync.Mutex
	f         *os.File
	path      string
	seq       uint64
	closed    bool
	dirty     bool
	wg        sync.WaitGroup
	stop      chan struct{}
	closeDone chan struct{}
	closeErr  error
	interval  time.Duration
	syncFn    func(*os.File) error
	syncs     int
	syncErr   error
	metrics   *metrics.Registry
}

// Open opens (creating if needed) the journal at path, continues sequence
// numbers from the last intact record of an existing file, and starts the
// group commit goroutine. Existing bytes are never truncated.
func Open(path string, opts Options) (*Journal, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("journal open: %w", err)
	}
	seq, err := lastSequence(path)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("journal open scan: %w", err)
	}
	if opts.GroupInterval <= 0 {
		opts.GroupInterval = 2 * time.Millisecond
	}
	clk := opts.Clock
	if clk == nil {
		clk = clock.NewReal()
	}
	j := &Journal{
		f:         f,
		path:      path,
		seq:       seq,
		stop:      make(chan struct{}),
		closeDone: make(chan struct{}),
		interval:  opts.GroupInterval,
		syncFn:    platformSync,
		metrics:   opts.Metrics,
	}
	j.wg.Add(1)
	go j.groupCommitLoop(clk)
	return j, nil
}

// lastSequence scans intact frames and returns the highest sequence number.
// A torn tail is ignored; corruption before the tail is reported.
func lastSequence(path string) (uint64, error) {
	recs, _, err := ReadAll(path)
	if err != nil {
		return 0, err
	}
	var seq uint64
	for _, r := range recs {
		if r.Seq > seq {
			seq = r.Seq
		}
	}
	return seq, nil
}

// Path returns the journal file path.
func (j *Journal) Path() string { return j.path }

// Append writes a record without syncing. It returns the assigned sequence.
// Callers that need durability before an external side effect use AppendSync.
func (j *Journal) Append(rec Record) (uint64, error) {
	return j.append(rec, false)
}

// AppendSync writes a record and syncs it before returning.
func (j *Journal) AppendSync(rec Record) (uint64, error) {
	return j.append(rec, true)
}

func (j *Journal) append(rec Record, syncNow bool) (uint64, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return 0, ErrClosed
	}
	j.seq++
	rec.Seq = j.seq
	rec = Redact(rec)
	payload, err := json.Marshal(rec)
	if err != nil {
		return 0, fmt.Errorf("journal marshal: %w", err)
	}
	if len(payload) > MaxRecordSize {
		return 0, ErrRecordLarge
	}
	frame := make([]byte, frameHeader+len(payload))
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(payload))) //nolint:gosec // length is capped at MaxRecordSize (16 MiB)
	binary.BigEndian.PutUint32(frame[4:8], crc32.Checksum(payload, crcTable))
	copy(frame[frameHeader:], payload)
	if _, err := j.f.Write(frame); err != nil {
		return 0, fmt.Errorf("journal write: %w", err)
	}
	j.dirty = true
	if syncNow {
		if err := j.syncLocked(); err != nil {
			return rec.Seq, err
		}
	}
	return rec.Seq, nil
}

func (j *Journal) syncLocked() error {
	j.syncs++
	if err := j.syncFn(j.f); err != nil {
		j.syncErr = err
		if j.metrics != nil {
			j.metrics.CounterVec("journal_fsync_failures_total", "Journal fsync failures.").Add("", 1)
		}
		return fmt.Errorf("%w: %w", ErrSyncFailed, err)
	}
	j.dirty = false
	return nil
}

// Sync forces a group commit now.
func (j *Journal) Sync() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return ErrClosed
	}
	if !j.dirty {
		return nil
	}
	return j.syncLocked()
}

// SetSyncFunc replaces the platform sync function. It exists so chaos tests and
// fault injectors can simulate ENOSPC or EIO without touching the filesystem.
func (j *Journal) SetSyncFunc(fn func(*os.File) error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if fn == nil {
		j.syncFn = platformSync
		return
	}
	j.syncFn = fn
}

// SyncCount returns how many syncs were issued (used by tests and metrics).
func (j *Journal) SyncCount() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.syncs
}

func (j *Journal) groupCommitLoop(clk clock.Clock) {
	defer j.wg.Done()
	timer := clk.NewTimer(j.interval)
	for {
		select {
		case <-timer.C():
			j.mu.Lock()
			if j.dirty && !j.closed {
				_ = j.syncLocked()
			}
			j.mu.Unlock()
			timer.Reset(j.interval)
		case <-j.stop:
			timer.Stop()
			return
		}
	}
}

// Close stops the group-commit goroutine, syncs pending records and closes the
// file. It is safe to call more than once, concurrently or sequentially, and
// returns the same result to every caller.
func (j *Journal) Close() error {
	j.mu.Lock()
	if j.closed {
		done := j.closeDone
		j.mu.Unlock()
		<-done
		j.mu.Lock()
		defer j.mu.Unlock()
		return j.closeErr
	}
	j.closed = true
	close(j.stop)
	j.mu.Unlock()

	j.wg.Wait()

	j.mu.Lock()
	defer j.mu.Unlock()
	var errs []error
	if j.dirty {
		if err := j.syncLocked(); err != nil {
			errs = append(errs, err)
		}
	}
	if err := j.f.Close(); err != nil {
		errs = append(errs, err)
	}
	j.closeErr = errors.Join(errs...)
	close(j.closeDone)
	return j.closeErr
}

// sensitiveKeyNames are payload keys whose values are never persisted.
var sensitiveKeyNames = []string{"token", "secret", "password", "passwd", "authorization", "api_key", "apikey", "cookie", "credential"}

// Redact returns a copy of rec with sensitive payload fields replaced by
// "[redacted]". Journal writes always pass records through Redact.
func Redact(rec Record) Record {
	if len(rec.Payload) == 0 {
		return rec
	}
	clone := make(map[string]any, len(rec.Payload))
	for k, v := range rec.Payload {
		if isSensitiveKey(k) {
			clone[k] = "[redacted]"
			continue
		}
		if m, ok := v.(map[string]any); ok {
			nested := Redact(Record{Payload: m})
			clone[k] = nested.Payload
			continue
		}
		clone[k] = v
	}
	rec.Payload = clone
	return rec
}

func isSensitiveKey(k string) bool {
	lk := strings.ToLower(k)
	for _, s := range sensitiveKeyNames {
		if strings.Contains(lk, s) {
			return true
		}
	}
	return false
}

// ReadAll parses every intact record from path. A torn or truncated final
// frame is discarded and counted in truncated; corruption followed by more
// data returns ErrCorrupt.
func ReadAll(path string) (records []Record, truncated int, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()

	var offset int64
	info, statErr := f.Stat()
	var size int64
	if statErr == nil {
		size = info.Size()
	}
	header := make([]byte, frameHeader)
	for {
		if _, err := io.ReadFull(f, header); err != nil {
			if errors.Is(err, io.EOF) {
				return records, truncated, nil
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return records, truncated + 1, nil
			}
			return records, truncated, err
		}
		length := binary.BigEndian.Uint32(header[0:4])
		sum := binary.BigEndian.Uint32(header[4:8])
		if length > MaxRecordSize {
			if offset+frameHeader >= size {
				return records, truncated + 1, nil
			}
			return records, truncated, fmt.Errorf("%w: length %d at offset %d", ErrCorrupt, length, offset)
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(f, payload); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return records, truncated + 1, nil
			}
			return records, truncated, err
		}
		offset += int64(frameHeader) + int64(length)
		if crc32.Checksum(payload, crcTable) != sum {
			if offset >= size {
				return records, truncated + 1, nil
			}
			return records, truncated, fmt.Errorf("%w: crc mismatch at offset %d", ErrCorrupt, offset)
		}
		var rec Record
		if err := json.Unmarshal(payload, &rec); err != nil {
			if offset >= size {
				return records, truncated + 1, nil
			}
			return records, truncated, fmt.Errorf("%w: %w", ErrCorrupt, err)
		}
		records = append(records, rec)
	}
}
