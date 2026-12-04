package spool

import "golang.org/x/sys/unix"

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
