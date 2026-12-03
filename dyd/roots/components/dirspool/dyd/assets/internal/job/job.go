package job

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"dirspool/internal/job/jobschema"
	"dirspool/internal/resources"

	"go.yaml.in/yaml/v3"
)

const maxDefinitionSize = 64 << 10

type Definition struct {
	Command   []string
	Resources resources.Request
	Limits    resources.JobLimits
	Retry     RetryPolicy
	Timeout   time.Duration
	Env       map[string]string
	Variants  []Variant
}

type RetryPolicy struct {
	Retries int           `json:"retries"`
	Delay   time.Duration `json:"delay_ns"`
}

func (r RetryPolicy) Validate() error {
	// Leave room for the first attempt, which is not a retry.
	if r.Retries < 0 || r.Retries == math.MaxInt {
		return errors.New("retries must be a nonnegative integer with room for the first attempt")
	}
	if r.Delay < 0 {
		return errors.New("retry_delay must be a nonnegative duration")
	}
	return nil
}

// Load validates a job definition and resolves its tasks.
func Load(path string) (Definition, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return Definition{}, err
	}
	if !info.Mode().IsRegular() {
		return Definition{}, errors.New("job.yaml must be a regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return Definition{}, err
	}
	defer file.Close()
	return decode(file)
}

func decode(r io.Reader) (Definition, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxDefinitionSize+1))
	if err != nil {
		return Definition{}, err
	}
	if len(data) > maxDefinitionSize {
		return Definition{}, errors.New("job.yaml exceeds 64 KiB")
	}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	var input any
	if err := decoder.Decode(&input); err != nil {
		return Definition{}, fmt.Errorf("decode job.yaml: %w", err)
	}
	var extra yaml.Node
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return Definition{}, fmt.Errorf("decode job.yaml: %w", err)
		}
		return Definition{}, errors.New("job.yaml must contain exactly one document")
	}
	err, parsed := jobschema.DecodeJob(input)
	if err != nil {
		return Definition{}, fmt.Errorf("job.yaml: %w", err)
	}
	return resolve(parsed)
}

func resolve(input jobschema.Job) (Definition, error) {
	def := Definition{Command: input.Command, Resources: resources.DefaultRequest()}
	if input.Env != nil {
		def.Env = *input.Env
	}
	if err := ValidateCommand(def.Command); err != nil {
		return Definition{}, err
	}
	if err := ValidateEnv(def.Env); err != nil {
		return Definition{}, err
	}
	if err := def.resolveResources(input.Resources, input.Limits); err != nil {
		return Definition{}, err
	}
	if input.Retries != nil {
		def.Retry.Retries = *input.Retries
	}
	var err error
	if def.Retry.Delay, err = nonnegativeDuration(input.RetryDelay, "retry_delay"); err != nil {
		return Definition{}, err
	}
	if err := def.Retry.Validate(); err != nil {
		return Definition{}, err
	}
	if def.Timeout, err = nonnegativeDuration(input.Timeout, "timeout"); err != nil {
		return Definition{}, err
	}
	if input.Matrix == nil {
		def.Variants = []Variant{{ID: SingleTaskID, Values: map[string]string{}}}
		return def, nil
	}
	def.Variants, err = expandMatrix(*input.Matrix, def.Env)
	return def, err
}

func (def *Definition) resolveResources(request *jobschema.Resources, limits *jobschema.Limits) error {
	var err error
	if request != nil {
		if def.Resources.CPU, err = positiveInt(request.Cpu, def.Resources.CPU, "resources.cpu"); err != nil {
			return err
		}
		if def.Resources.Memory, err = memoryQuantity(request.Memory, def.Resources.Memory, "resources.memory"); err != nil {
			return err
		}
	}
	if limits != nil {
		if def.Limits.Concurrency, err = positiveInt(limits.Concurrency, 0, "limits.concurrency"); err != nil {
			return err
		}
		if def.Limits.CPU, err = positiveInt(limits.Cpu, 0, "limits.cpu"); err != nil {
			return err
		}
		if def.Limits.Memory, err = memoryQuantity(limits.Memory, 0, "limits.memory"); err != nil {
			return err
		}
	}
	return def.Limits.ValidateRequest(def.Resources)
}

func positiveInt(value *int, fallback int, field string) (int, error) {
	if value == nil {
		return fallback, nil
	}
	if *value <= 0 {
		return 0, fmt.Errorf("%s must be a positive whole number", field)
	}
	return *value, nil
}

func nonnegativeDuration(value *jobschema.Quantity, field string) (time.Duration, error) {
	if value == nil {
		return 0, nil
	}
	d, err := time.ParseDuration(quantityText(*value))
	if err != nil || d < 0 {
		return 0, fmt.Errorf("%s must be a nonnegative duration, e.g. 30s", field)
	}
	return d, nil
}

func memoryQuantity(value *jobschema.Quantity, fallback uint64, field string) (uint64, error) {
	if value == nil {
		return fallback, nil
	}
	n, err := resources.ParseMemory(quantityText(*value))
	if err != nil {
		return 0, fmt.Errorf("%s: %w", field, err)
	}
	return n, nil
}

// Quantities accept a YAML integer or a string with units.
func quantityText(value jobschema.Quantity) string {
	if value.Option1 != nil {
		return strconv.Itoa(*value.Option1)
	}
	if value.Option2 != nil {
		return *value.Option2
	}
	return ""
}

func ValidateEnv(env map[string]string) error {
	for key, value := range env {
		if err := validateEnvName(key); err != nil {
			return err
		}
		if strings.ContainsRune(value, 0) {
			return fmt.Errorf("environment value %q contains a NUL byte", key)
		}
	}
	return nil
}

func validateEnvName(name string) error {
	if name == "" {
		return errors.New("environment name must not be empty")
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c == '_' || i > 0 && c >= '0' && c <= '9') {
			return fmt.Errorf("invalid environment name %q", name)
		}
	}
	if strings.HasPrefix(name, "DIRSPOOL_") {
		return fmt.Errorf("environment name %q is reserved", name)
	}
	return nil
}

func ValidateCommand(argv []string) error {
	if len(argv) == 0 || strings.TrimSpace(argv[0]) == "" {
		return errors.New("command must have a nonempty executable")
	}
	for _, arg := range argv {
		if strings.ContainsRune(arg, 0) {
			return errors.New("command arguments must not contain NUL bytes")
		}
	}
	return nil
}
