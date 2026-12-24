package journal

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
)

// JournalRecord represents a single journal entry.
// Every shed, defer, rescue, or rejection writes a journal record with its reason.
type JournalRecord struct {
	RecordType string
	ClientID   string
	Reason     string
	Timestamp  int64
	Payload    map[string]interface{}
}

// Journal manages durable intent recording with group commit.
// Every provider call intent is recorded before execution;
// recovery after kill -9 reconciles by client ID.
type Journal struct {
	mu      sync.Mutex
	file    *os.File
	encoder *bufio.Writer
	path    string
	closed  bool
	clock   clock.Clock
	done    chan struct{}
}

// RecordType constants
const (
	RecordTypeShed   = "shed"
	RecordTypeDefer  = "defer"
	RecordTypeRescue = "rescue"
	RecordTypeReject = "reject"
	RecordTypeCall   = "call"
)

// New creates a new Journal at the given path.
func New(path string) (*Journal, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("open journal: %w", err)
	}
	j := &Journal{
		file:    f,
		encoder: bufio.NewWriterSize(f, 256),
		path:    path,
		clock:   clock.NewReal(),
		done:    make(chan struct{}),
	}
	// Start background group-commit goroutine
	go j.groupCommitLoop()
	return j, nil
}

// Record writes a journal record atomically.
// It is safe for concurrent use.
func (j *Journal) Record(rec *JournalRecord) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return errors.New("journal is closed")
	}
	n, err := j.encoder.WriteString(fmt.Sprintf("%s|%s|%s|%d\n",
		rec.RecordType, rec.ClientID, rec.Reason, rec.Timestamp))
	if err != nil {
		return fmt.Errorf("write journal: %w", err)
	}
	_ = n // length of written string
	// Flush every record for durability on crash
	if err := j.encoder.Flush(); err != nil {
		return fmt.Errorf("flush journal: %w", err)
	}
	return nil
}

// Close stops the journal and flushes any pending records.
// After Close, no more records may be written.
func (j *Journal) Close() error {
	j.mu.Lock()
	if j.closed {
		j.mu.Unlock()
		return nil
	}
	j.closed = true
	close(j.done)
	j.mu.Unlock()
	// Stop group-commit goroutine by closing the file
	// Flush and close
	if err := j.encoder.Flush(); err != nil {
		return fmt.Errorf("final flush: %w", err)
	}
	return j.file.Close()
}

// Path returns the path to the journal file.
func (j *Journal) Path() string {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.path
}

// groupCommit writes a batched fsync of all pending records.
// Called periodically by the background goroutine.
func (j *Journal) groupCommit() error {
	j.mu.Lock()
	if j.closed {
		j.mu.Unlock()
		return nil
	}
	if err := j.encoder.Flush(); err != nil {
		j.mu.Unlock()
		return err
	}
	// Group fsync: fsync the entire file for maximum durability
	if err := j.file.Sync(); err != nil {
		j.mu.Unlock()
		return err
	}
	j.mu.Unlock()
	return nil
}

// groupCommitLoop periodically group-commits the journal.
// This runs in a separate goroutine.
func (j *Journal) groupCommitLoop() {
	timer := j.clock.NewTimer(2 * time.Second)
	for {
		select {
		case <-timer.C():
			if err := j.groupCommit(); err != nil {
				_ = err
			}
			timer.Reset(2 * time.Second)
		case <-j.done:
			timer.Stop()
			return
		}
	}
}
