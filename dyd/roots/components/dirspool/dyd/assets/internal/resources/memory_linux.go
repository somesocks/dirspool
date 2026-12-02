package resources

import (
	"errors"
	"math"

	"golang.org/x/sys/unix"
)

func physicalMemory() (uint64, error) {
	var info unix.Sysinfo_t
	if err := unix.Sysinfo(&info); err != nil {
		return 0, err
	}
	unit := uint64(info.Unit)
	if unit == 0 || uint64(info.Totalram) > math.MaxUint64/unit {
		return 0, errors.New("invalid sysinfo memory size")
	}
	return uint64(info.Totalram) * unit, nil
}
