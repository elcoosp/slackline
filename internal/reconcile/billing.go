package reconcile

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Format selects the billing export encoding.
type Format string

// Billing export formats.
const (
	// FormatAuto detects CSV by file extension or content sniffing.
	FormatAuto Format = ""
	// FormatJSON reads a JSON array, a wrapped array (entries/charges/rows/items) or one row.
	FormatJSON Format = "json"
	// FormatCSV reads a CSV file with a header row.
	FormatCSV Format = "csv"
)

type rawCharge struct {
	key      string
	chargeID string
	amount   float64
	provider string
	tenant   string
	taskID   string
}

type billingData struct {
	format Format
	rows   []rawCharge
}

func loadBilling(path string, forced Format) (billingData, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return billingData{}, fmt.Errorf("read billing export: %w", err)
	}
	format := detectFormat(path, forced, data)
	var rows []rawCharge
	switch format {
	case FormatCSV:
		rows, err = parseBillingCSV(data)
	case FormatJSON:
		rows, err = parseBillingJSON(data)
	default:
		err = fmt.Errorf("unsupported billing format %q", format)
	}
	if err != nil {
		return billingData{}, fmt.Errorf("billing %s: %w", path, err)
	}
	return billingData{format: format, rows: rows}, nil
}

func detectFormat(path string, forced Format, data []byte) Format {
	if forced == FormatCSV || forced == FormatJSON {
		return forced
	}
	if strings.EqualFold(filepath.Ext(path), ".csv") {
		return FormatCSV
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) > 0 && trimmed[0] != '[' && trimmed[0] != '{' {
		return FormatCSV
	}
	return FormatJSON
}

func parseBillingJSON(data []byte) ([]rawCharge, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, nil
	}
	var items []json.RawMessage
	if trimmed[0] == '[' {
		if err := json.Unmarshal(trimmed, &items); err != nil {
			return nil, fmt.Errorf("decode JSON array: %w", err)
		}
	} else {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &obj); err != nil {
			return nil, fmt.Errorf("decode JSON object: %w", err)
		}
		found := false
		for _, name := range []string{"entries", "charges", "rows", "items"} {
			raw, ok := obj[name]
			if !ok {
				continue
			}
			if err := json.Unmarshal(raw, &items); err != nil {
				return nil, fmt.Errorf("decode %q: %w", name, err)
			}
			found = true
			break
		}
		if !found {
			items = []json.RawMessage{trimmed}
		}
	}
	charges := make([]rawCharge, 0, len(items))
	for i, raw := range items {
		c, err := parseChargeJSON(raw)
		if err != nil {
			return nil, fmt.Errorf("row %d: %w", i+1, err)
		}
		charges = append(charges, c)
	}
	return charges, nil
}

func parseChargeJSON(raw json.RawMessage) (rawCharge, error) {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return rawCharge{}, err
	}
	fields := make(map[string]any, len(obj))
	for k, v := range obj {
		fields[normKey(k)] = v
	}
	if meta, ok := fields["metadata"].(map[string]any); ok {
		for k, v := range meta {
			nk := normKey(k)
			if _, exists := fields[nk]; !exists {
				fields[nk] = v
			}
		}
	}
	key, ok := stringField(fields, "idempotencykey", "key")
	if !ok || key == "" {
		return rawCharge{}, fmt.Errorf("missing idempotency_key")
	}
	amount, ok, err := amountField(fields, "amount", "cost", "billed", "chargeamount", "total")
	if err != nil {
		return rawCharge{}, err
	}
	if !ok {
		return rawCharge{}, fmt.Errorf("missing amount")
	}
	chargeID, _ := stringField(fields, "chargeid", "transactionid", "id")
	provider, _ := stringField(fields, "provider")
	tenant, _ := stringField(fields, "tenant")
	taskID, _ := stringField(fields, "taskid")
	return rawCharge{
		key:      key,
		chargeID: chargeID,
		amount:   amount,
		provider: provider,
		tenant:   tenant,
		taskID:   taskID,
	}, nil
}

func parseBillingCSV(data []byte) ([]rawCharge, error) {
	data = bytes.TrimPrefix(data, []byte("\xef\xbb\xbf"))
	r := csv.NewReader(bytes.NewReader(data))
	r.FieldsPerRecord = -1
	r.TrimLeadingSpace = true
	records, err := r.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("read CSV: %w", err)
	}
	if len(records) == 0 {
		return nil, nil
	}
	idx := make(map[string]int, len(records[0]))
	for i, h := range records[0] {
		idx[normKey(h)] = i
	}
	keyIdx := firstIndex(idx, "idempotencykey", "key")
	amtIdx := firstIndex(idx, "amount", "cost", "billed", "chargeamount", "total")
	idIdx := firstIndex(idx, "chargeid", "transactionid", "id")
	providerIdx := firstIndex(idx, "provider")
	tenantIdx := firstIndex(idx, "tenant")
	taskIdx := firstIndex(idx, "taskid")
	if keyIdx < 0 {
		return nil, fmt.Errorf("CSV missing idempotency_key column")
	}
	if amtIdx < 0 {
		return nil, fmt.Errorf("CSV missing amount column")
	}
	charges := make([]rawCharge, 0, len(records)-1)
	for rowNum := 1; rowNum < len(records); rowNum++ {
		rec := records[rowNum]
		if blankRecord(rec) {
			continue
		}
		field := func(i int) string {
			if i < 0 || i >= len(rec) {
				return ""
			}
			return strings.TrimSpace(rec[i])
		}
		key := field(keyIdx)
		if key == "" {
			return nil, fmt.Errorf("CSV row %d: missing idempotency_key", rowNum+1)
		}
		amountText := field(amtIdx)
		if amountText == "" {
			return nil, fmt.Errorf("CSV row %d: missing amount", rowNum+1)
		}
		amount, err := strconv.ParseFloat(amountText, 64)
		if err != nil || math.IsNaN(amount) || math.IsInf(amount, 0) {
			return nil, fmt.Errorf("CSV row %d: invalid amount %q", rowNum+1, amountText)
		}
		charges = append(charges, rawCharge{
			key:      key,
			chargeID: field(idIdx),
			amount:   amount,
			provider: field(providerIdx),
			tenant:   field(tenantIdx),
			taskID:   field(taskIdx),
		})
	}
	return charges, nil
}

func normKey(s string) string {
	s = strings.TrimSpace(strings.TrimPrefix(s, "\xef\xbb\xbf"))
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range strings.ToLower(s) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func firstIndex(idx map[string]int, names ...string) int {
	for _, name := range names {
		if i, ok := idx[name]; ok {
			return i
		}
	}
	return -1
}

func blankRecord(rec []string) bool {
	for _, v := range rec {
		if strings.TrimSpace(v) != "" {
			return false
		}
	}
	return true
}

func stringField(fields map[string]any, names ...string) (string, bool) {
	for _, name := range names {
		v, ok := fields[name]
		if !ok {
			continue
		}
		switch x := v.(type) {
		case string:
			return strings.TrimSpace(x), true
		case float64:
			if x == math.Trunc(x) {
				return strconv.FormatInt(int64(x), 10), true
			}
		}
	}
	return "", false
}

func amountField(fields map[string]any, names ...string) (float64, bool, error) {
	for _, name := range names {
		v, ok := fields[name]
		if !ok {
			continue
		}
		switch x := v.(type) {
		case float64:
			if math.IsNaN(x) || math.IsInf(x, 0) {
				return 0, true, fmt.Errorf("amount is not finite")
			}
			return x, true, nil
		case string:
			f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
			if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
				return 0, true, fmt.Errorf("invalid amount %q", x)
			}
			return f, true, nil
		case json.Number:
			f, err := x.Float64()
			if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
				return 0, true, fmt.Errorf("invalid amount %q", x.String())
			}
			return f, true, nil
		}
	}
	return 0, false, nil
}
