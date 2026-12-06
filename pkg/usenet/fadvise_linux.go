//go:build linux

package usenet

import (
	"os"

	"golang.org/x/sys/unix"
)

// dropFileCache tells the kernel it can drop the file's pages from its page
// cache. Clean pages go at once; it changes nothing on disk.
func dropFileCache(f *os.File) {
	if f == nil {
		return
	}
	_ = unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED)
}
