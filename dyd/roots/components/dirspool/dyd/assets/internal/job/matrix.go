package job

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

const (
	SingleTaskID        = "default"
	MaxMatrixCandidates = 4096
	maxMatrixDimensions = 32
	maxMatrixSelectors  = 256
	maxVariantBytes     = 4 << 20 // Sum of all selected variant key/value bytes.
	maxTaskIDBytes      = 255
)

type Variant struct {
	ID     string
	Values map[string]string
}

// A dimension maps each canonical environment value to its YAML scalar tag.
// This also distinguishes a number or boolean from a string of the same text.
type dimension map[string]string

type selector map[string]map[string]bool

func expandMatrix(node *yaml.Node, env map[string]string) ([]Variant, error) {
	dimensions := make(map[string]dimension)
	var includeNode, excludeNode *yaml.Node
	if err := mapping(node, "matrix", func(key string, value *yaml.Node) error {
		switch key {
		case "dimensions":
			return mapping(value, "matrix.dimensions", func(name string, values *yaml.Node) error {
				if err := validateEnvName(name); err != nil {
					return fmt.Errorf("matrix dimension: %w", err)
				}
				if _, present := env[name]; present {
					return fmt.Errorf("matrix dimension %q conflicts with env", name)
				}
				if values.Kind != yaml.SequenceNode || values.Tag != "!!seq" || len(values.Content) == 0 {
					return fmt.Errorf("matrix dimension %q must have a nonempty value list", name)
				}
				d := make(dimension)
				for _, v := range values.Content {
					canonical, err := canonicalScalar(v)
					if err != nil {
						return fmt.Errorf("matrix dimension %q: %w", name, err)
					}
					if old, present := d[canonical]; present && old != v.Tag {
						return fmt.Errorf("matrix dimension %q has an ambiguous string representation %q (%s and %s)", name, canonical, old, v.Tag)
					}
					d[canonical] = v.Tag
				}
				dimensions[name] = d
				return nil
			})
		case "include":
			includeNode = value
		case "exclude":
			excludeNode = value
		default:
			return fmt.Errorf("unknown matrix key %q", key)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if len(dimensions) == 0 || len(dimensions) > maxMatrixDimensions {
		return nil, fmt.Errorf("matrix must declare 1 to %d dimensions", maxMatrixDimensions)
	}
	keys := slices.Sorted(maps.Keys(dimensions))
	axes := make([][]string, len(keys))
	count := 1
	for i, key := range keys {
		axes[i] = slices.Sorted(maps.Keys(dimensions[key]))
		if count > MaxMatrixCandidates/len(axes[i]) {
			return nil, fmt.Errorf("matrix exceeds %d Cartesian candidates before filtering", MaxMatrixCandidates)
		}
		count *= len(axes[i])
	}
	include, err := parseSelectors(includeNode, "matrix.include", dimensions)
	if err != nil {
		return nil, err
	}
	exclude, err := parseSelectors(excludeNode, "matrix.exclude", dimensions)
	if err != nil {
		return nil, err
	}
	var out []Variant
	variant := make(map[string]string, len(keys))
	selectedBytes := 0
	var visit func(index, size int) error
	visit = func(index, size int) error {
		if index == len(keys) {
			if (len(include) == 0 || anyMatch(include, variant)) && !anyMatch(exclude, variant) {
				selectedBytes += size
				if selectedBytes > maxVariantBytes {
					return errors.New("matrix exceeds 4 MiB of resolved variant keys and values")
				}
				out = append(out, Variant{ID: TaskID(variant), Values: maps.Clone(variant)})
			}
			return nil
		}
		key := keys[index]
		for _, value := range axes[index] {
			variant[key] = value
			if err := visit(index+1, size+len(key)+len(value)); err != nil {
				return err
			}
		}
		return nil
	}
	if err := visit(0, 0); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, errors.New("matrix selects zero tasks")
	}
	slices.SortFunc(out, func(a, b Variant) int { return strings.Compare(a.ID, b.ID) })
	for i := 1; i < len(out); i++ {
		if out[i-1].ID == out[i].ID {
			return nil, fmt.Errorf("matrix task ID collision: %s", out[i].ID)
		}
	}
	return out, nil
}

func parseSelectors(node *yaml.Node, name string, dimensions map[string]dimension) ([]selector, error) {
	if node == nil {
		return nil, nil
	}
	if node.Kind != yaml.SequenceNode || node.Tag != "!!seq" || len(node.Content) > maxMatrixSelectors {
		return nil, fmt.Errorf("%s must be a list of up to %d selectors", name, maxMatrixSelectors)
	}
	var selectors []selector
	for i, rule := range node.Content {
		s := make(selector)
		if err := mapping(rule, fmt.Sprintf("%s[%d]", name, i), func(key string, value *yaml.Node) error {
			d, ok := dimensions[key]
			if !ok {
				return fmt.Errorf("unknown dimension %q", key)
			}
			values := []*yaml.Node{value}
			if value.Kind == yaml.SequenceNode && value.Tag == "!!seq" {
				values = value.Content
			}
			if len(values) == 0 {
				return fmt.Errorf("selector for %q has no values", key)
			}
			s[key] = make(map[string]bool)
			for _, v := range values {
				canonical, err := canonicalScalar(v)
				if err != nil {
					return err
				}
				if d[canonical] != v.Tag {
					return fmt.Errorf("unknown value %q (%s) for dimension %q", canonical, v.Tag, key)
				}
				s[key][canonical] = true
			}
			return nil
		}); err != nil {
			return nil, fmt.Errorf("%s selector %d: %w", name, i+1, err)
		}
		selectors = append(selectors, s)
	}
	return selectors, nil
}

func anyMatch(selectors []selector, variant map[string]string) bool {
	for _, s := range selectors {
		matched := true
		for key, allowed := range s {
			if !allowed[variant[key]] {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

func canonicalScalar(node *yaml.Node) (string, error) {
	if node.Kind != yaml.ScalarNode {
		return "", errors.New("matrix values must be scalars")
	}
	switch node.Tag {
	case "!!str":
		if strings.ContainsRune(node.Value, 0) {
			return "", errors.New("matrix value contains a NUL byte")
		}
		return node.Value, nil
	case "!!bool":
		var value bool
		if err := node.Decode(&value); err != nil {
			return "", err
		}
		return strconv.FormatBool(value), nil
	case "!!int":
		var value any
		if err := node.Decode(&value); err != nil {
			return "", err
		}
		switch n := value.(type) {
		case int:
			return strconv.Itoa(n), nil
		case int64:
			return strconv.FormatInt(n, 10), nil
		case uint64:
			return strconv.FormatUint(n, 10), nil
		}
		return "", fmt.Errorf("invalid matrix integer %q", node.Value)
	case "!!float":
		var value float64
		if err := node.Decode(&value); err != nil {
			return "", err
		}
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return "", errors.New("matrix floats must be finite")
		}
		if value == 0 {
			return "0", nil
		}
		return strconv.FormatFloat(value, 'g', -1, 64), nil
	case "!!null":
		return "null", nil
	case "!!timestamp":
		var value time.Time
		if err := node.Decode(&value); err != nil {
			return "", err
		}
		return value.UTC().Format(time.RFC3339Nano), nil
	default:
		return "", fmt.Errorf("unsupported matrix scalar type %q", node.Tag)
	}
}

// TaskID is canonical for validated variants. Escape upper-case bytes as well
// as delimiters so case-insensitive filesystems don't conflate distinct values.
func TaskID(variant map[string]string) string {
	if len(variant) == 0 {
		return SingleTaskID
	}
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	for _, key := range slices.Sorted(maps.Keys(variant)) {
		if b.Len() > 0 {
			b.WriteByte('+')
		}
		b.WriteString(key)
		b.WriteByte('=')
		for _, c := range []byte(variant[key]) {
			if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-' {
				b.WriteByte(c)
			} else {
				b.WriteByte('%')
				b.WriteByte(hex[c>>4])
				b.WriteByte(hex[c&15])
			}
		}
	}
	id := b.String()
	if len(id) > maxTaskIDBytes {
		return fmt.Sprintf("sha256-%x", sha256.Sum256([]byte(id)))
	}
	return id
}
