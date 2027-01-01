//go:build darwin || linux

package storage

import "golang.org/x/sys/unix"

// allocated counts blocks charged to an unshared name, not a device-level
// free-space delta. Reflinks, snapshots and open descriptors outside this
// process can delay actual space recovery.
func (OSFS) allocated(path string) (uint64, bool) {
	var stat unix.Stat_t
	if unix.Lstat(path, &stat) != nil || stat.Mode&unix.S_IFMT != unix.S_IFREG ||
		stat.Nlink != 1 || stat.Blocks < 0 || uint64(stat.Blocks) > ^uint64(0)/512 {
		return 0, false
	}
	return uint64(stat.Blocks) * 512, true
}
