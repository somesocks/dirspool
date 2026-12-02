package resources

import (
	"math"
	"testing"
)

func TestParseMemory(t *testing.T) {
	for input, want := range map[string]uint64{
		"42": 42, "42B": 42, "1KiB": 1024, "2MiB": 2 << 20,
		"3GiB": 3 << 30, "4TiB": 4 << 40, "18446744073709551615B": math.MaxUint64,
	} {
		if got, err := ParseMemory(input); err != nil || got != want {
			t.Errorf("ParseMemory(%q) = %d, %v; want %d", input, got, err, want)
		}
	}
	for _, input := range []string{"", "0B", "-1", "1.5GiB", "1GB", "18446744073709551616", "16777216TiB"} {
		if got, err := ParseMemory(input); err == nil {
			t.Errorf("ParseMemory(%q) = %d; want error", input, got)
		}
	}
}
