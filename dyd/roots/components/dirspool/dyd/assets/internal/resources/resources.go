// Package resources defines declared POSIX reservations and worker capacity.
package resources

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

const GiB uint64 = 1 << 30

type Request struct {
	CPU    int    `json:"cpu"`
	Memory uint64 `json:"memory_bytes"`
}

func DefaultRequest() Request { return Request{CPU: 1, Memory: GiB} }

func (r Request) Validate() error {
	if r.CPU <= 0 {
		return errors.New("CPU must be positive")
	}
	if r.Memory == 0 {
		return errors.New("memory must be positive")
	}
	return nil
}

func (r Request) String() string {
	return fmt.Sprintf("CPU=%d memory=%dB", r.CPU, r.Memory)
}

type Limits struct {
	Tasks int
	Request
}

func (l Limits) Validate() error {
	if l.Tasks <= 0 {
		return errors.New("task limit must be positive")
	}
	return l.Request.Validate()
}

func (l Limits) Fits(r Request) bool {
	return l.Tasks > 0 && r.CPU <= l.CPU && r.Memory <= l.Memory
}

func (l Limits) String() string {
	return fmt.Sprintf("tasks=%d %s", l.Tasks, l.Request)
}

// JobLimits are aggregate job caps. A zero field means it was omitted and
// does not add a cap beyond the worker's limits.
type JobLimits struct {
	Concurrency int    `json:"concurrency,omitempty"`
	CPU         int    `json:"cpu,omitempty"`
	Memory      uint64 `json:"memory_bytes,omitempty"`
}

// ValidateRequest checks that at least one task can run within the job caps.
func (l JobLimits) ValidateRequest(r Request) error {
	if l.Concurrency < 0 || l.CPU < 0 {
		return errors.New("job limits cannot be negative")
	}
	if l.CPU != 0 && r.CPU > l.CPU {
		return fmt.Errorf("task CPU request (%d) exceeds job limits.cpu (%d)", r.CPU, l.CPU)
	}
	if l.Memory != 0 && r.Memory > l.Memory {
		return fmt.Errorf("task memory request (%dB) exceeds job limits.memory (%dB)", r.Memory, l.Memory)
	}
	return nil
}

// Within gives the effective per-job capacity under these worker limits.
func (l JobLimits) Within(worker Limits) Limits {
	if l.Concurrency != 0 {
		worker.Tasks = min(worker.Tasks, l.Concurrency)
	}
	if l.CPU != 0 {
		worker.CPU = min(worker.CPU, l.CPU)
	}
	if l.Memory != 0 {
		worker.Memory = min(worker.Memory, l.Memory)
	}
	return worker
}

// ParseMemory parses a positive integer number of bytes, optionally followed
// by B, KiB, MiB, GiB, or TiB. The result is checked before multiplying.
func ParseMemory(value string) (uint64, error) {
	s := strings.TrimSpace(value)
	digits := 0
	for digits < len(s) && s[digits] >= '0' && s[digits] <= '9' {
		digits++
	}
	amount, err := strconv.ParseUint(s[:digits], 10, 64)
	if err != nil || amount == 0 {
		return 0, fmt.Errorf("invalid memory %q: expected a positive integer with optional B, KiB, MiB, GiB or TiB", value)
	}
	var scale uint64
	switch s[digits:] {
	case "", "B":
		scale = 1
	case "KiB":
		scale = 1 << 10
	case "MiB":
		scale = 1 << 20
	case "GiB":
		scale = GiB
	case "TiB":
		scale = 1 << 40
	default:
		return 0, fmt.Errorf("invalid memory unit in %q: use B, KiB, MiB, GiB or TiB", value)
	}
	if amount > math.MaxUint64/scale {
		return 0, fmt.Errorf("memory %q overflows a byte count", value)
	}
	return amount * scale, nil
}

func DefaultMemoryLimit() (uint64, error) {
	physical, err := physicalMemory()
	if err != nil {
		return 0, fmt.Errorf("detect physical memory: %w (specify --max-memory explicitly)", err)
	}
	if physical < 2 {
		return 0, errors.New("no usable memory size detected; specify --max-memory explicitly")
	}
	return physical/5*4 + physical%5*4/5, nil // Floor(0.8*physical), without overflow.
}
