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
    TEMPERATURE: ["100", "200", "300", "400"]
    PRESSURE: ["1", "2", "3"]
    SOLVER: [explicit, implicit]
  include:
    - {TEMPERATURE: ["100", "200"]}
    - {SOLVER: implicit}
  exclude:
    - {TEMPERATURE: "400", PRESSURE: "3"}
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
		{"empty include", "  include: []\n  exclude: [{B: '1'}]\n", []string{"A=a+B=2", "A=b+B=2", "A=c+B=2"}},
		{"wildcard", "  include: [{}]\n  exclude: [{A: [a, b]}]\n", []string{"A=c+B=1", "A=c+B=2"}},
		{"and/or/exclusion", "  include: [{A: [a, b], B: '1'}, {A: c, B: ['1', '2']}, {A: a, B: '1'}]\n  exclude: [{A: b}, {A: c, B: '1'}]\n", []string{"A=a+B=1", "A=c+B=2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			def, err := decode(strings.NewReader("command: [echo]\nmatrix:\n  dimensions: {B: ['2', '1', '1'], A: [c, a, b]}\n" + tc.rules))
			if ids := variantIDs(def.Variants); err != nil || !slices.Equal(ids, tc.want) {
				t.Fatalf("IDs = %v, %v; want %v", ids, err, tc.want)
			}
		})
	}
}

func TestMatrixStringsPassThroughUnchanged(t *testing.T) {
	def, err := decode(strings.NewReader("command: [echo]\nmatrix: {dimensions: {X: ['TRUE', '01', '2026-01-02', 'null', '']}}\n"))
	want := []string{"", "01", "2026-01-02", "TRUE", "null"}
	var values []string
	for _, v := range def.Variants {
		values = append(values, v.Values["X"])
	}
	slices.Sort(values)
	if err != nil || !slices.Equal(values, want) {
		t.Fatalf("values = %q, %v; want %q", values, err, want)
	}
}

func TestRejectInvalidMatrices(t *testing.T) {
	for _, tc := range []struct{ name, fields, want string }{
		{"missing dimensions", "matrix: {}", "$.matrix.dimensions: missing required field"},
		{"empty dimensions", "matrix: {dimensions: {}}", "declare 1 to"},
		{"bad axis name", "matrix: {dimensions: {a-b: [one]}}", "invalid environment name"},
		{"reserved axis", "matrix: {dimensions: {DIRSPOOL_ATTEMPT: [one]}}", "reserved"},
		{"env collision", "env: {X: custom}\nmatrix: {dimensions: {X: [one]}}", "conflicts with env"},
		{"reserved env", "env: {DIRSPOOL_JOB_ID: custom}", "reserved"},
		{"empty axis", "matrix: {dimensions: {X: []}}", "nonempty value list"},
		{"nested axis value", "matrix: {dimensions: {X: [[one]]}}", "$.matrix.dimensions.X[0]: expected string"},
		{"numeric value", "matrix: {dimensions: {X: [1]}}", "$.matrix.dimensions.X[0]: expected string"},
		{"boolean value", "matrix: {dimensions: {X: [true]}}", "$.matrix.dimensions.X[0]: expected string"},
		{"null value", "matrix: {dimensions: {X: [null]}}", "$.matrix.dimensions.X[0]: expected string"},
		{"nul value", `matrix: {dimensions: {X: ["bad\0value"]}}`, "NUL byte"},
		{"numeric selector", "matrix: {dimensions: {X: ['1']}, include: [{X: 1}]}", "$.matrix.include[0].X:"},
		{"mixed selector list", "matrix: {dimensions: {X: ['1', '2']}, include: [{X: ['1', 2]}]}", "$.matrix.include[0].X:"},
		{"unknown axis", "matrix: {dimensions: {X: [one]}, include: [{Y: one}]}", "unknown dimension"},
		{"unknown value", "matrix: {dimensions: {X: [one]}, exclude: [{X: two}]}", "unknown value"},
		{"empty selector values", "matrix: {dimensions: {X: [one]}, exclude: [{X: []}]}", "has no values"},
		{"duplicate dimension", "matrix: {dimensions: {X: [one], X: [two]}}", `mapping key "X" already defined`},
		{"duplicate selector key", "matrix: {dimensions: {X: [one, two]}, include: [{X: one, X: two}]}", `mapping key "X" already defined`},
		{"zero selection", "matrix: {dimensions: {X: [one]}, exclude: [{}]}", "selects zero tasks"},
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
