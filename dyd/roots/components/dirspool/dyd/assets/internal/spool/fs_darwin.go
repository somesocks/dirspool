package spool

import (
	"fmt"
	"time"

	"golang.org/x/sys/unix"
)

func birthTime(path string) (time.Time, error) {
	var stat unix.Stat_t
	if err := unix.Lstat(path, &stat); err != nil {
		return time.Time{}, fmt.Errorf("read birth time of %s: %w", path, err)
	}
	if stat.Btim.Sec == 0 && stat.Btim.Nsec == 0 {
		return time.Time{}, fmt.Errorf("birth time unavailable for %s", path)
	}
	return time.Unix(stat.Btim.Sec, stat.Btim.Nsec), nil
}

func mountIdentity(path string) (uint64, error) {
	var info unix.Stat_t
	if err := unix.Lstat(path, &info); err != nil {
		return 0, err
	}
	return uint64(info.Dev), nil
}

func renameNoReplace(source, destination string) error {
	return unix.RenameatxNp(unix.AT_FDCWD, source, unix.AT_FDCWD, destination, unix.RENAME_EXCL)
}
