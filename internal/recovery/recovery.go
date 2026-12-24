package recovery

import (
	"errors"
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
	records []journal.Record
}

// NewRecovery creates a new Recovery instance that reads from the given journal.
func NewRecovery(j *journal.Journal) *Recovery {
	return &Recovery{
		journal: j,
	}
}

// LoadAll reads all journal records from the journal file and parses them.
func (r *Recovery) LoadAll() error {
	records, _, err := journal.ReadAll(r.journal.Path())
	if err != nil {
		return err
	}
	r.records = records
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
	grouped := make(map[string][]journal.Record)
	for _, rec := range r.records {
		grouped[rec.ClientID] = append(grouped[rec.ClientID], rec)
	}

	// For each client, determine the final decision
	decisions := make(map[string]types.Decision)
	for clientID, recs := range grouped {
		// Sort records by timestamp (already sorted) and then by record type priority
		// Priority order: call > shed > defer > rescue > reject
		var finalRec *journal.Record
		for i := range recs {
			rec := &recs[i]
			if finalRec == nil {
				finalRec = rec
				continue
			}
			// Keep the record with higher priority
			if isHigherPriority(string(rec.Type), string(finalRec.Type)) {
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
			RecordType: string(rec.Type),
			ClientID:   rec.ClientID,
			Reason:     rec.Reason,
			Timestamp:  rec.At,
		})
	}
	return info, nil
}
