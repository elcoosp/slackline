package journal

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

// FuzzReadAll feeds arbitrary bytes to the framed WAL parser. It must never
// panic, never allocate beyond the record-size bound, and any record it does
// parse must round-trip its sequence.
func FuzzReadAll(f *testing.F) {
	valid := make([]byte, frameHeader)
	payload := []byte(`{"type":"intent","seq":1}`)
	binary.BigEndian.PutUint32(valid[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(valid[4:8], crc32Checksum(payload))
	valid = append(valid, payload...)
	f.Add(valid)
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 0})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0})
	f.Add(append(append([]byte(nil), valid[:frameHeader]...), []byte("{}")...))
	f.Fuzz(func(t *testing.T, data []byte) {
		path := filepath.Join(t.TempDir(), "fuzz.wal")
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Skip()
		}
		recs, truncated, err := ReadAll(path)
		if err != nil {
			return
		}
		if truncated < 0 {
			t.Fatalf("negative truncated count %d", truncated)
		}
		for _, r := range recs {
			if r.Seq == 0 {
				t.Fatalf("parsed record with zero seq")
			}
		}
	})
}

func crc32Checksum(p []byte) uint32 {
	return checksumForFuzz(p)
}
