package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"

	"dirspool/internal/backend"
	"dirspool/internal/resources"
	"dirspool/internal/spool"
)

// Set by the Dryad build from the component's version trait.
var version = "dev"

const usage = `Dirspool - a filesystem-native local compute spooler

Usage: dirspool [--help | --version]
       dirspool run SPOOL [OPTIONS]
       dirspool validate PROJECT
       dirspool status SPOOL
       dirspool cancel SPOOL JOB_ID
       dirspool retry SPOOL JOB_ID

Options:
  -h, --help  Show this help.
  --version   Show the build version.
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		fmt.Fprint(stdout, usage)
		return 0
	}
	if len(args) == 1 && args[0] == "--version" {
		fmt.Fprintf(stdout, "dirspool %s\n", version)
		return 0
	}

	switch args[0] {
	case "run":
		return runWorker(args[1:], stdout, stderr)
	case "validate":
		return runValidate(args[1:], stdout, stderr)
	case "status":
		return runStatus(args[1:], stdout, stderr)
	case "cancel":
		return runCancel(args[1:], stdout, stderr)
	case "retry":
		return runRetry(args[1:], stdout, stderr)
	}

	fmt.Fprintf(stderr, "dirspool: unexpected arguments: %q\n\n", args)
	fmt.Fprint(stderr, usage)
	return 2
}

func runValidate(args []string, stdout, stderr io.Writer) int {
	const validateUsage = "Usage: dirspool validate PROJECT\n"
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		fmt.Fprint(stdout, validateUsage)
		return 0
	}
	if len(args) != 1 || args[0] == "" {
		fmt.Fprint(stderr, validateUsage)
		return 2
	}
	def, err := spool.LoadSubmission(args[0])
	if err != nil {
		fmt.Fprintf(stderr, "dirspool: validate %q: %v\n", args[0], err)
		return 1
	}
	tasks := len(def.Variants)
	unit := "tasks"
	if tasks == 1 {
		unit = "task"
	}
	fmt.Fprintf(stdout, "Valid project: %d %s. Worker limits are checked at intake.\n", tasks, unit)
	return 0
}

func runStatus(args []string, stdout, stderr io.Writer) int {
	const statusUsage = "Usage: dirspool status SPOOL\n"
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		fmt.Fprint(stdout, statusUsage)
		return 0
	}
	if len(args) != 1 || args[0] == "" {
		fmt.Fprint(stderr, statusUsage)
		return 2
	}
	if err := spool.WriteStatus(args[0], stdout); err != nil {
		fmt.Fprintf(stderr, "dirspool: %v\n", err)
		return 1
	}
	return 0
}

func runCancel(args []string, stdout, stderr io.Writer) int {
	const cancelUsage = "Usage: dirspool cancel SPOOL JOB_ID\n"
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		fmt.Fprint(stdout, cancelUsage)
		return 0
	}
	if len(args) != 2 || args[0] == "" {
		fmt.Fprint(stderr, cancelUsage)
		return 2
	}
	id := args[1]
	saved, err := spool.RequestCancellation(args[0], id)
	if err != nil {
		fmt.Fprintf(stderr, "dirspool: %v\n", err)
		return 1
	}
	if saved {
		fmt.Fprintf(stdout, "Cancellation request saved for %q.\n", id)
	} else {
		fmt.Fprintf(stdout, "Job %q already completed.\n", id)
	}
	return 0
}

func runRetry(args []string, stdout, stderr io.Writer) int {
	const retryUsage = "Usage: dirspool retry SPOOL JOB_ID\n"
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		fmt.Fprint(stdout, retryUsage)
		return 0
	}
	if len(args) != 2 || args[0] == "" {
		fmt.Fprint(stderr, retryUsage)
		return 2
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	name, err := spool.Retry(ctx, args[0], args[1])
	if err != nil {
		fmt.Fprintf(stderr, "dirspool: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "Submitted retry of %q to %q.\n", args[1], "inbox/"+name)
	return 0
}

func runWorker(args []string, stdout, stderr io.Writer) int {
	const runUsage = `Usage: dirspool run SPOOL [OPTIONS]

Wait for new submissions when idle unless --until-empty is set.

  --until-empty        Exit after draining outstanding work
  --backend NAME       cgroupv2 (default on Linux) or posix (default on macOS)
  --cgroup-parent DIR  Parent cgroup directory (cgroupv2 only; default: current cgroup)
  --max-tasks N        Concurrent task slots (default: logical CPU count)
  --max-cpu N          Total CPU reservation (default: logical CPU count)
  --max-memory N       Total reserved bytes, e.g. 8GiB (default: 80% of physical RAM)
`
	var path string
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		path, args = args[0], args[1:]
	}
	flags := flag.NewFlagSet("run", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.Usage = func() {} // Print help on stdout, and diagnostics on stderr.
	untilEmpty := flags.Bool("until-empty", false, "")
	var config backend.Config
	flags.StringVar(&config.Name, "backend", backend.DefaultName(), "")
	flags.StringVar(&config.CgroupParent, "cgroup-parent", "", "")
	limits := resources.Limits{}
	cpus := runtime.NumCPU()
	flags.IntVar(&limits.Tasks, "max-tasks", cpus, "")
	flags.IntVar(&limits.CPU, "max-cpu", cpus, "")
	flags.Func("max-memory", "", func(value string) error {
		memory, err := resources.ParseMemory(value)
		limits.Memory = memory
		return err
	})
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(stdout, runUsage)
			return 0
		}
		fmt.Fprint(stderr, runUsage)
		return 2
	}
	if path == "" && flags.NArg() == 1 {
		path = flags.Arg(0)
	} else if flags.NArg() != 0 {
		fmt.Fprint(stderr, runUsage)
		return 2
	}
	if path == "" {
		fmt.Fprint(stderr, runUsage)
		return 2
	}
	if err := config.Validate(); err != nil {
		fmt.Fprintf(stderr, "dirspool: %v\n", err)
		return 2
	}
	if limits.Memory == 0 {
		memory, err := resources.DefaultMemoryLimit()
		if err != nil {
			fmt.Fprintf(stderr, "dirspool: %v\n", err)
			return 1
		}
		limits.Memory = memory
	}
	if err := limits.Validate(); err != nil {
		fmt.Fprintf(stderr, "dirspool: %v\n", err)
		return 2
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := spool.Run(ctx, path, stderr, limits, *untilEmpty, config); err != nil {
		fmt.Fprintf(stderr, "dirspool: %v\n", err)
		return 1
	}
	return 0
}
