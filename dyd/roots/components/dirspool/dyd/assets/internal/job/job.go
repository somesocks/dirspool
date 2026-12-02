package job

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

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
	decoder := yaml.NewDecoder(strings.NewReader(string(data)))
	var doc yaml.Node
	if err := decoder.Decode(&doc); err != nil {
		return Definition{}, fmt.Errorf("decode job.yaml: %w", err)
	}
	var extra yaml.Node
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return Definition{}, fmt.Errorf("decode job.yaml: %w", err)
		}
		return Definition{}, errors.New("job.yaml must contain exactly one document")
	}
	if len(doc.Content) != 1 {
		return Definition{}, errors.New("job.yaml must contain a mapping")
	}
	def := Definition{Resources: resources.DefaultRequest()}
	var matrix *yaml.Node
	err = mapping(doc.Content[0], "job.yaml", func(key string, value *yaml.Node) error {
		switch key {
		case "command":
			if value.Kind != yaml.SequenceNode || value.Tag != "!!seq" {
				return errors.New("command must be an argv array of strings")
			}
			def.Command = make([]string, 0, len(value.Content))
			for _, arg := range value.Content {
				if arg.Kind != yaml.ScalarNode || arg.Tag != "!!str" {
					return errors.New("command must be an argv array of strings")
				}
				def.Command = append(def.Command, arg.Value)
			}
		case "resources":
			return decodeResources(value, &def.Resources)
		case "limits":
			return decodeLimits(value, &def.Limits)
		case "retries":
			n, err := strconv.Atoi(value.Value)
			if value.Kind != yaml.ScalarNode || value.Tag != "!!int" || err != nil {
				return errors.New("retries must be a nonnegative integer")
			}
			def.Retry.Retries = n
		case "retry_delay":
			delay, err := nonnegativeDuration(value, "retry_delay")
			def.Retry.Delay = delay
			return err
		case "timeout":
			timeout, err := nonnegativeDuration(value, "timeout")
			def.Timeout = timeout
			return err
		case "env":
			def.Env = make(map[string]string)
			return mapping(value, "env", func(key string, value *yaml.Node) error {
				if value.Kind != yaml.ScalarNode || value.Tag != "!!str" {
					return fmt.Errorf("env.%s must be a string", key)
				}
				def.Env[key] = value.Value
				return nil
			})
		case "matrix":
			matrix = value
		default:
			return fmt.Errorf("unknown job.yaml key %q", key)
		}
		return nil
	})
	if err != nil {
		return Definition{}, err
	}
	if err := ValidateCommand(def.Command); err != nil {
		return Definition{}, err
	}
	if err := ValidateEnv(def.Env); err != nil {
		return Definition{}, err
	}
	if err := def.Limits.ValidateRequest(def.Resources); err != nil {
		return Definition{}, err
	}
	if err := def.Retry.Validate(); err != nil {
		return Definition{}, err
	}
	if matrix == nil {
		def.Variants = []Variant{{ID: SingleTaskID, Values: map[string]string{}}}
		return def, nil
	}
	def.Variants, err = expandMatrix(matrix, def.Env)
	return def, err
}

func mapping(node *yaml.Node, name string, field func(string, *yaml.Node) error) error {
	if node.Kind != yaml.MappingNode || node.Tag != "!!map" {
		return fmt.Errorf("%s must be a mapping", name)
	}
	seen := make(map[string]bool)
	for fields := node.Content; len(fields) > 0; fields = fields[2:] {
		key, value := fields[0], fields[1]
		if key.Kind != yaml.ScalarNode || key.Tag != "!!str" {
			return fmt.Errorf("%s keys must be strings (line %d)", name, key.Line)
		}
		if seen[key.Value] {
			return fmt.Errorf("duplicate %s key %q (line %d)", name, key.Value, key.Line)
		}
		seen[key.Value] = true
		if err := field(key.Value, value); err != nil {
			return err
		}
	}
	return nil
}

func decodeResources(node *yaml.Node, request *resources.Request) error {
	return mapping(node, "resources", func(key string, value *yaml.Node) error {
		var err error
		switch key {
		case "cpu":
			request.CPU, err = positiveInt(value, "resources.cpu")
		case "memory":
			request.Memory, err = memoryQuantity(value, "resources.memory")
		default:
			return fmt.Errorf("unknown resources key %q", key)
		}
		return err
	})
}

func decodeLimits(node *yaml.Node, limits *resources.JobLimits) error {
	return mapping(node, "limits", func(key string, value *yaml.Node) error {
		var err error
		switch key {
		case "concurrency":
			limits.Concurrency, err = positiveInt(value, "limits.concurrency")
		case "cpu":
			limits.CPU, err = positiveInt(value, "limits.cpu")
		case "memory":
			limits.Memory, err = memoryQuantity(value, "limits.memory")
		default:
			return fmt.Errorf("unknown limits key %q", key)
		}
		return err
	})
}

func positiveInt(node *yaml.Node, field string) (int, error) {
	n, err := strconv.Atoi(node.Value)
	if node.Kind != yaml.ScalarNode || node.Tag != "!!int" || err != nil || n <= 0 {
		return 0, fmt.Errorf("%s must be a positive whole number", field)
	}
	return n, nil
}

func nonnegativeDuration(node *yaml.Node, field string) (time.Duration, error) {
	d, err := time.ParseDuration(node.Value)
	if node.Kind != yaml.ScalarNode || (node.Tag != "!!str" && node.Tag != "!!int") || err != nil || d < 0 {
		return 0, fmt.Errorf("%s must be a nonnegative duration, e.g. 30s", field)
	}
	return d, nil
}

func memoryQuantity(node *yaml.Node, field string) (uint64, error) {
	if node.Kind != yaml.ScalarNode || (node.Tag != "!!int" && node.Tag != "!!str") {
		return 0, fmt.Errorf("%s must be a positive byte quantity", field)
	}
	n, err := resources.ParseMemory(node.Value)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", field, err)
	}
	return n, nil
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
