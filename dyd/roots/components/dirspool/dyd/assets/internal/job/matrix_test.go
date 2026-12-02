package job

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

func TestMatrixSpecificationExample(t *testing.T) {
	def, err := decode(strings.NewReader(`command: [echo]
matrix:
  dimensions:
    TEMPERATURE: [100, 200, 300, 400]
    PRESSURE: [1, 2, 3]
    SOLVER: [explicit, implicit]
  include:
    - {TEMPERATURE: [100, 200]}
    - {SOLVER: implicit}
  exclude:
    - {TEMPERATURE: 400, PRESSURE: 3}
`))
	if err != nil || len(def.Variants) != 17 {
		t.Fatalf("expanded %d variants, err = %v; want 17", len(def.Variants), err)
	}
	ids := variantIDs(def.Variants)
	if slices.Contains(ids, "PRESSURE=3+SOLVER=implicit+TEMPERATURE=400") || !slices.Contains(ids, "PRESSURE=3+SOLVER=explicit+TEMPERATURE=200") {
		t.Fatalf("unexpected variant IDs %v", ids)
	}
}

func TestMatrixFiltersAndDeduplication(t *testing.T) {
	for _, tc := range []struct {
		name, rules string
		want        []string
	}{
		{"no selectors", "", []string{"A=a+B=1", "A=a+B=2", "A=b+B=1", "A=b+B=2", "A=c+B=1", "A=c+B=2"}},
		{"empty include", "  include: []\n  exclude: [{B: 1}]\n", []string{"A=a+B=2", "A=b+B=2", "A=c+B=2"}},
		{"wildcard", "  include: [{}]\n  exclude: [{A: [a, b]}]\n", []string{"A=c+B=1", "A=c+B=2"}},
		{"and/or/exclusion", "  include: [{A: [a, b], B: 1}, {A: c, B: [1, 2]}, {A: a, B: 1}]\n  exclude: [{A: b}, {A: c, B: 1}]\n", []string{"A=a+B=1", "A=c+B=2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			def, err := decode(strings.NewReader("command: [echo]\nmatrix:\n  dimensions: {B: [2, 1, 1], A: [c, a, b]}\n" + tc.rules))
			if ids := variantIDs(def.Variants); err != nil || !slices.Equal(ids, tc.want) {
				t.Fatalf("IDs = %v, %v; want %v", ids, err, tc.want)
			}
		})
	}
}

func TestMatrixScalarRepresentations(t *testing.T) {
	def, err := decode(strings.NewReader("command: [echo]\nmatrix:\n  dimensions: {X: [TRUE, true, 0x11, 17, 1.25, null, 2026-01-02, 18446744073709551615, '']}\n"))
	want := []string{"", "1.25", "17", "18446744073709551615", "2026-01-02T00:00:00Z", "null", "true"}
	var values []string
	for _, v := range def.Variants {
		values = append(values, v.Values["X"])
	}
	if err != nil || !slices.Equal(values, want) {
		t.Fatalf("values = %q, %v; want %q", values, err, want)
	}
}

func TestRejectInvalidMatrices(t *testing.T) {
	for _, tc := range []struct{ name, fields, want string }{
		{"missing dimensions", "matrix: {}", "declare 1 to"},
		{"bad axis name", "matrix: {dimensions: {a-b: [1]}}", "invalid environment name"},
		{"reserved axis", "matrix: {dimensions: {DIRSPOOL_ATTEMPT: [1]}}", "reserved"},
		{"env collision", "env: {X: custom}\nmatrix: {dimensions: {X: [1]}}", "conflicts with env"},
		{"reserved env", "env: {DIRSPOOL_JOB_ID: custom}", "reserved"},
		{"empty axis", "matrix: {dimensions: {X: []}}", "nonempty value list"},
		{"non-scalar", "matrix: {dimensions: {X: [[1]]}}", "must be scalars"},
		{"ambiguous quoted", `matrix: {dimensions: {X: [1, "1"]}}`, "ambiguous string representation"},
		{"ambiguous numeric", "matrix: {dimensions: {X: [1, 1.0]}}", "ambiguous string representation"},
		{"unsupported scalar", "matrix: {dimensions: {X: [.inf]}}", "must be finite"},
		{"unknown axis", "matrix: {dimensions: {X: [1]}, include: [{Y: 1}]}", "unknown dimension"},
		{"unknown value", `matrix: {dimensions: {X: [1]}, exclude: [{X: "1"}]}`, "unknown value"},
		{"empty selector values", "matrix: {dimensions: {X: [1]}, exclude: [{X: []}]}", "has no values"},
		{"duplicate dimension", "matrix: {dimensions: {X: [1], X: [2]}}", "duplicate matrix.dimensions"},
		{"duplicate selector key", "matrix: {dimensions: {X: [1, 2]}, include: [{X: 1, X: 2}]}", "duplicate matrix.include"},
		{"zero selection", "matrix: {dimensions: {X: [1]}, exclude: [{}]}", "selects zero tasks"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := decode(strings.NewReader("command: [echo]\n" + tc.fields))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("decode error = %v; want %q", err, tc.want)
			}
		})
	}
}

func TestMatrixCapsCandidatesBeforeFiltering(t *testing.T) {
	var definition strings.Builder
	definition.WriteString("command: [echo]\nmatrix:\n  dimensions:\n")
	for i := 0; i < 13; i++ {
		fmt.Fprintf(&definition, "    AXIS_%d: [a, b]\n", i)
	}
	definition.WriteString("  include: [{AXIS_0: a}]\n")
	_, err := decode(strings.NewReader(definition.String()))
	if err == nil || !strings.Contains(err.Error(), "4096 Cartesian candidates") {
		t.Fatalf("decode error = %v; want candidate limit", err)
	}
}

func TestTaskIDs(t *testing.T) {
	if def, err := decode(strings.NewReader("command: [echo]")); err != nil || !slices.Equal(variantIDs(def.Variants), []string{"default"}) {
		t.Fatalf("no-matrix decode = %+v, %v; want single default task", def, err)
	}
	if got := TaskID(map[string]string{"Z": "lower._-9", "A": "/=%+ Zé"}); got != "A=%2F%3D%25%2B%20%5A%C3%A9+Z=lower._-9" {
		t.Fatalf("escaped task ID = %q", got)
	}
	if a, b := TaskID(map[string]string{"X": "a"}), TaskID(map[string]string{"X": "A"}); strings.EqualFold(a, b) {
		t.Fatalf("task IDs %q and %q collide on case-insensitive filesystems", a, b)
	}
	if id := TaskID(map[string]string{"X": strings.Repeat("a", 253)}); len(id) != 255 || !strings.HasPrefix(id, "X=") {
		t.Fatalf("task ID at limit = %q", id)
	}
	long := map[string]string{"X": strings.Repeat("a", 254)}
	id := TaskID(long)
	if len(id) != 71 || !strings.HasPrefix(id, "sha256-") || TaskID(long) != id || TaskID(map[string]string{"X": long["X"] + "b"}) == id {
		t.Fatalf("long task ID is not a stable, distinct digest: %q", id)
	}
}

func variantIDs(variants []Variant) []string {
	var ids []string
	for _, v := range variants {
		ids = append(ids, v.ID)
	}
	return ids
}
