//go:build darwin

package journal

import (
	"os"
	"syscall"
)

// fFullFSync is F_FULLFSYNC from <fcntl.h> on Darwin: it asks the drive to
// flush its write cache. Go's os.File.Sync calls fsync(2), which on macOS does
// not guarantee the platter write on power loss, so we issue F_FULLFSYNC and
// fall back to Sync if the filesystem rejects it (e.g. some network mounts).
const fFullFSync = 51

func platformSync(f *os.File) error {
	_, _, errno := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), uintptr(fFullFSync), 0)
	if errno != 0 {
		return f.Sync()
	}
	return nil
}
