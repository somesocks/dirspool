package job

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"dirspool/internal/job/jobschema"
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

type values map[string]bool

type selector map[string]values

func expandMatrix(matrix jobschema.Matrix, env map[string]string) ([]Variant, error) {
	if len(matrix.Dimensions) == 0 || len(matrix.Dimensions) > maxMatrixDimensions {
		return nil, fmt.Errorf("matrix must declare 1 to %d dimensions", maxMatrixDimensions)
	}
	keys := slices.Sorted(maps.Keys(matrix.Dimensions))
	dimensions := make(map[string]values, len(keys))
	for _, name := range keys {
		if err := validateEnvName(name); err != nil {
			return nil, fmt.Errorf("matrix dimension: %w", err)
		}
		if _, present := env[name]; present {
			return nil, fmt.Errorf("matrix dimension %q conflicts with env", name)
		}
		axis := matrix.Dimensions[name]
		if len(axis) == 0 {
			return nil, fmt.Errorf("matrix dimension %q must have a nonempty value list", name)
		}
		d := make(values)
		for _, v := range axis {
			if strings.ContainsRune(v, 0) {
				return nil, fmt.Errorf("matrix dimension %q has a value containing a NUL byte", name)
			}
			d[v] = true
		}
		dimensions[name] = d
	}
	axes := make([][]string, len(keys))
	count := 1
	for i, key := range keys {
		axes[i] = slices.Sorted(maps.Keys(dimensions[key]))
		if count > MaxMatrixCandidates/len(axes[i]) {
			return nil, fmt.Errorf("matrix exceeds %d Cartesian candidates before filtering", MaxMatrixCandidates)
		}
		count *= len(axes[i])
	}
	include, err := parseSelectors(matrix.Include, "matrix.include", dimensions)
	if err != nil {
		return nil, err
	}
	exclude, err := parseSelectors(matrix.Exclude, "matrix.exclude", dimensions)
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

func parseSelectors(rules *[]map[string]jobschema.SelectorValue, name string, dimensions map[string]values) ([]selector, error) {
	if rules == nil {
		return nil, nil
	}
	if len(*rules) > maxMatrixSelectors {
		return nil, fmt.Errorf("%s must be a list of up to %d selectors", name, maxMatrixSelectors)
	}
	selectors := make([]selector, 0, len(*rules))
	for i, rule := range *rules {
		s := make(selector)
		for _, key := range slices.Sorted(maps.Keys(rule)) {
			d, ok := dimensions[key]
			if !ok {
				return nil, fmt.Errorf("%s selector %d: unknown dimension %q", name, i+1, key)
			}
			choice := rule[key]
			var requested []string
			if choice.Option1 != nil {
				requested = []string{*choice.Option1}
			} else if choice.Option2 != nil {
				requested = *choice.Option2
			}
			if len(requested) == 0 {
				return nil, fmt.Errorf("%s selector %d: selector for %q has no values", name, i+1, key)
			}
			s[key] = make(values)
			for _, v := range requested {
				if !d[v] {
					return nil, fmt.Errorf("%s selector %d: unknown value %q for dimension %q", name, i+1, v, key)
				}
				s[key][v] = true
			}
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
