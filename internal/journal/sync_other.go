//go:build !darwin

package journal

import "os"

func platformSync(f *os.File) error {
	return f.Sync()
}
