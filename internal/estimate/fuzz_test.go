package estimate

import (
	"testing"
	"time"
)

// FuzzDecodeSketch checks the sketch decoder never panics on arbitrary input
// and that any accepted sketch can be queried and re-encoded.
func FuzzDecodeSketch(f *testing.F) {
	sk, _ := NewSketch(0.01)
	for i := 1; i <= 20; i++ {
		sk.Observe(time.Duration(i) * time.Millisecond)
	}
	f.Add(sk.Encode())
	f.Add([]byte{})
	f.Add([]byte{1, 2, 3})
	f.Add(make([]byte, 16))
	f.Add(make([]byte, 40))
	f.Fuzz(func(t *testing.T, data []byte) {
		got, err := DecodeSketch(data)
		if err != nil {
			return
		}
		if got.Count() < 0 {
			t.Fatalf("negative count %d", got.Count())
		}
		_ = got.Quantile(0.9)
		_ = got.Encode()
	})
}
