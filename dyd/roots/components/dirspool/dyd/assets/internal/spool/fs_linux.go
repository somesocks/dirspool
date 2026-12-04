package spool

import "golang.org/x/sys/unix"

func mountIdentity(path string) (uint64, error) {
	var info unix.Statx_t
	if err := unix.Statx(unix.AT_FDCWD, path, unix.AT_SYMLINK_NOFOLLOW, unix.STATX_MNT_ID, &info); err != nil {
		return 0, err
	}
	if info.Mask&unix.STATX_MNT_ID != 0 {
		return info.Mnt_id, nil
	}
	return uint64(info.Dev_major)<<32 | uint64(info.Dev_minor), nil
}

func renameNoReplace(source, destination string) error {
	return unix.Renameat2(unix.AT_FDCWD, source, unix.AT_FDCWD, destination, unix.RENAME_NOREPLACE)
}
