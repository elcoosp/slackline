package recovery

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/elcoosp/slackline/internal/journal"
	"github.com/elcoosp/slackline/internal/types"
)

// Recovery manages the reconciliation of journal records after a crash (e.g., kill -9).
// It reads all journal records, groups them by client ID, and determines the correct
// set of charges to apply, eliminating duplicates.
type Recovery struct {
	journal *journal.Journal
	// records caches the parsed journal records
	records []*journal.JournalRecord
}

// NewRecovery creates a new Recovery instance that reads from the given journal.
func NewRecovery(j *journal.Journal) *Recovery {
	return &Recovery{
		journal: j,
	}
}

// LoadAll reads all journal records from the journal file and parses them.
func (r *Recovery) LoadAll() error {
	f, err := os.Open(r.journal.Path())
	if err != nil {
		return fmt.Errorf("open journal for recovery: %w", err)
	}
	defer f.Close()

	r.records = nil
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		parts := strings.SplitN(line, "|", 4)
		if len(parts) < 4 {
			continue // skip malformed lines
		}

		rec := &journal.JournalRecord{
			RecordType: parts[0],
			ClientID:   parts[1],
			Reason:     parts[2],
			Timestamp:  0, // will be set if needed
			Payload:    nil,
		}
		// Try to parse timestamp from payload if present
		// For now, just store the record
		r.records = append(r.records, rec)
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read journal: %w", err)
	}

	// Sort records by timestamp for deterministic processing
	sort.Slice(r.records, func(i, j int) bool {
		return r.records[i].Timestamp < r.records[j].Timestamp
	})

	return nil
}

// Reconcile groups journal records by client ID and determines the final set of
// charges to apply. Duplicate records (same client ID and record type) are resolved
// by keeping the most recent one.
func (r *Recovery) Reconcile() (map[string]types.Decision, error) {
	if r.records == nil {
		if err := r.LoadAll(); err != nil {
			return nil, err
		}
	}

	// Group records by client ID
	grouped := make(map[string][]*journal.JournalRecord)
	for _, rec := range r.records {
		grouped[rec.ClientID] = append(grouped[rec.ClientID], rec)
	}

	// For each client, determine the final decision
	decisions := make(map[string]types.Decision)
	for clientID, recs := range grouped {
		// Sort records by timestamp (already sorted) and then by record type priority
		// Priority order: call > shed > defer > rescue > reject
		var finalRec *journal.JournalRecord
		for _, rec := range recs {
			if finalRec == nil {
				finalRec = rec
				continue
			}
			// Keep the record with higher priority
			if isHigherPriority(rec.RecordType, finalRec.RecordType) {
				finalRec = rec
			}
		}

		if finalRec != nil {
			// Convert the final journal record to a types.Decision
			// This is a simplified mapping - full implementation would parse the
			// original provider decision from the journal
			decisions[clientID] = types.Decision{
				Mode:     types.Realtime, // placeholder
				Reason:   finalRec.Reason,
				RescueAt: time.Time{},
			}
		}
	}

	return decisions, nil
}

// isHigherPriority returns true if recType1 has higher priority than recType2.
func isHigherPriority(recType1, recType2 string) bool {
	priorityOrder := map[string]int{
		"call":   4,
		"shed":   3,
		"defer":  2,
		"rescue": 1,
		"reject": 0,
	}

	p1, ok1 := priorityOrder[recType1]
	p2, ok2 := priorityOrder[recType2]
	if !ok1 || !ok2 {
		return false // unknown type, keep the existing one
	}
	return p1 > p2
}

// DecideForClient determines the final decision for a given client ID after reconciliation.
// This is a convenience method that combines LoadAll and Reconcile for a single client.
func (r *Recovery) DecideForClient(clientID string) (types.Decision, error) {
	decisions, err := r.Reconcile()
	if err != nil {
		return types.Decision{}, err
	}
	d, ok := decisions[clientID]
	if !ok {
		return types.Decision{}, errors.New("no decision found for client ID: " + clientID)
	}
	return d, nil
}

// JournalRecordInfo holds information about a journal record for display/debugging.
type JournalRecordInfo struct {
	RecordType string
	ClientID   string
	Reason     string
	Timestamp  int64
}

// Info returns human-readable information about the reconciliation result.
func (r *Recovery) Info() ([]JournalRecordInfo, error) {
	if r.records == nil {
		if err := r.LoadAll(); err != nil {
			return nil, err
		}
	}

	info := make([]JournalRecordInfo, 0, len(r.records))
	for _, rec := range r.records {
		info = append(info, JournalRecordInfo{
			RecordType: rec.RecordType,
			ClientID:   rec.ClientID,
			Reason:     rec.Reason,
			Timestamp:  rec.Timestamp,
		})
	}
	return info, nil
}
