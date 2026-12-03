package job

import (
	"slices"
	"strings"
	"testing"
	"time"

	"dirspool/internal/resources"
)

func TestDecodeCommand(t *testing.T) {
	def, err := decode(strings.NewReader(`command: [sh, -c, 'exec sh "$DIRSPOOL_PROJECT_DIR/run.sh"', '']`))
	want := []string{"sh", "-c", `exec sh "$DIRSPOOL_PROJECT_DIR/run.sh"`, ""}
	if err != nil || !slices.Equal(def.Command, want) || def.Resources != resources.DefaultRequest() {
		t.Fatalf("decode = %+v, %v; want command %q and default resources", def, err, want)
	}
}

func TestDecodeResources(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  resources.Request
	}{
		{"{cpu: 2}", resources.Request{CPU: 2, Memory: resources.GiB}},
		{"{memory: 3MiB}", resources.Request{CPU: 1, Memory: 3 << 20}},
		{"{cpu: +3, memory: 1024}", resources.Request{CPU: 3, Memory: 1024}},
		{`{memory: "18446744073709551615"}`, resources.Request{CPU: 1, Memory: ^uint64(0)}},
	} {
		def, err := decode(strings.NewReader("command: [echo]\nresources: " + tc.input))
		if err != nil || def.Resources != tc.want {
			t.Errorf("resources %s = %+v, %v; want %+v", tc.input, def.Resources, err, tc.want)
		}
	}
}

func TestDecodeJobLimits(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  resources.JobLimits
	}{
		{"", resources.JobLimits{}},
		{"limits: {}", resources.JobLimits{}},
		{"limits: {concurrency: 2}", resources.JobLimits{Concurrency: 2}},
		{"limits: {concurrency: 3, cpu: 4, memory: 8GiB}", resources.JobLimits{Concurrency: 3, CPU: 4, Memory: 8 * resources.GiB}},
	} {
		def, err := decode(strings.NewReader("command: [echo]\n" + tc.input))
		if err != nil || def.Limits != tc.want {
			t.Errorf("%q = %+v, %v; want %+v", tc.input, def.Limits, err, tc.want)
		}
	}
}

func TestDecodeRetries(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  RetryPolicy
	}{
		{"", RetryPolicy{}},
		{"retries: 2\nretry_delay: 30s", RetryPolicy{Retries: 2, Delay: 30 * time.Second}},
		{"retries: 1\nretry_delay: 0", RetryPolicy{Retries: 1}},
	} {
		def, err := decode(strings.NewReader("command: [echo]\n" + tc.input))
		if err != nil || def.Retry != tc.want {
			t.Errorf("%q = %+v, %v; want %+v", tc.input, def.Retry, err, tc.want)
		}
	}
}

func TestDecodeTimeout(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  time.Duration
	}{
		{"", 0},
		{"timeout: 0", 0},
		{"timeout: 0s", 0},
		{"timeout: 12h", 12 * time.Hour},
	} {
		def, err := decode(strings.NewReader("command: [echo]\n" + tc.input))
		if err != nil || def.Timeout != tc.want {
			t.Errorf("%q = %s, %v; want %s", tc.input, def.Timeout, err, tc.want)
		}
	}
}

func TestDecodeYAMLValuesDirectly(t *testing.T) {
	def, err := decode(strings.NewReader(`command: [&word echo, *word]
resources: {cpu: 2, extra: ignored}
unknown: {arbitrary: [nested, values]}
`))
	if err != nil || !slices.Equal(def.Command, []string{"echo", "echo"}) || def.Resources.CPU != 2 {
		t.Fatalf("decode = %+v, %v; want expanded YAML alias and known fields", def, err)
	}
}

func TestRejectInvalidDefinition(t *testing.T) {
	for _, tc := range []struct{ name, yaml, want string }{
		{"missing", "{}", "$.command: missing required field"},
		{"empty", "command: []", "nonempty executable"},
		{"scalar", "command: 'echo hello'", "$.command: expected array"},
		{"non-string", "command: [echo, 42]", "$.command[1]: expected string"},
		{"nul", `command: [echo, "a\0b"]`, "NUL"},
		{"duplicate", "command: [echo]\ncommand: [false]", `mapping key "command" already defined`},
		{"non-string env", "command: [echo]\nenv: {MODE: true}", "$.env.MODE: expected string"},
		{"duplicate env", "command: [echo]\nenv: {MODE: one, MODE: two}", `mapping key "MODE" already defined`},
		{"negative retries", "command: [echo]\nretries: -1", "retries must be a nonnegative integer"},
		{"fractional retries", "command: [echo]\nretries: 1.5", "$.retries: expected integer"},
		{"quoted retries", "command: [echo]\nretries: '1'", "$.retries: expected number"},
		{"negative retry delay", "command: [echo]\nretry_delay: -1s", "retry_delay must be a nonnegative duration"},
		{"unitless retry delay", "command: [echo]\nretry_delay: 30", "retry_delay must be a nonnegative duration"},
		{"negative timeout", "command: [echo]\ntimeout: -1s", "timeout must be a nonnegative duration"},
		{"unitless timeout", "command: [echo]\ntimeout: 30", "timeout must be a nonnegative duration"},
		{"duplicate timeout", "command: [echo]\ntimeout: 1s\ntimeout: 2s", `mapping key "timeout" already defined`},
		{"duplicate limit", "command: [echo]\nlimits: {concurrency: 1, concurrency: 2}", `mapping key "concurrency" already defined`},
		{"invalid limit mapping", "command: [echo]\nlimits: []", "$.limits: expected object"},
		{"zero concurrency limit", "command: [echo]\nlimits: {concurrency: 0}", "limits.concurrency"},
		{"fractional CPU limit", "command: [echo]\nlimits: {cpu: 1.5}", "limits.cpu"},
		{"negative memory limit", "command: [echo]\nlimits: {memory: -1}", "limits.memory"},
		{"task exceeds job CPU limit", "command: [echo]\nlimits: {cpu: 1}\nresources: {cpu: 2}", "exceeds job limits.cpu"},
		{"default exceeds job memory limit", "command: [echo]\nlimits: {memory: 512MiB}", "exceeds job limits.memory"},
		{"duplicate resources", "command: [echo]\nresources: {cpu: 1, cpu: 2}", `mapping key "cpu" already defined`},
		{"zero CPU", "command: [echo]\nresources: {cpu: 0}", "resources.cpu"},
		{"fractional CPU", "command: [echo]\nresources: {cpu: 1.5}", "resources.cpu"},
		{"negative memory", "command: [echo]\nresources: {memory: -1}", "resources.memory"},
		{"second document", "command: [echo]\n---\ncommand: [echo]", "one document"},
		{"oversized", strings.Repeat(" ", maxDefinitionSize+1), "64 KiB"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := decode(strings.NewReader(tc.yaml)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("decode error = %v; want %q", err, tc.want)
			}
		})
	}
}
