package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/WillBeebe/fabrica"
)

const usageText = `fabrica - local compute cooperative scheduler

Usage:
  fabrica demo
  fabrica simulate --inventory <file> --trace <file> [--packing best_fit|least_allocated|lowest_cost] [--strict]
  fabrica validate --inventory <file> [--trace <file>]
  fabrica pack     --inventory <file> --request <file> [--packing best_fit|least_allocated|lowest_cost]
  fabrica help

Exit codes:
  0  Success
  1  Validation, scheduling, or I/O error
  2  CLI usage or flag error
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usageText)
		return 2
	}

	switch args[0] {
	case "demo":
		return runDemo(args[1:], stdout, stderr)
	case "simulate":
		return runSimulate(args[1:], stdout, stderr)
	case "validate":
		return runValidate(args[1:], stdout, stderr)
	case "pack":
		return runPack(args[1:], stdout, stderr)
	case "help", "-h", "--help":
		fmt.Fprint(stdout, usageText)
		return 0
	default:
		fmt.Fprintf(stderr, "unknown command %q\n\n%s", args[0], usageText)
		return 2
	}
}

func runDemo(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("demo", flag.ContinueOnError)
	fs.SetOutput(stderr)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "demo takes no positional arguments\n")
		return 2
	}

	inv, tr := fabrica.DemoScenario()
	res, err := fabrica.RunTrace(inv, tr)
	if err != nil {
		return emitErrorReport(stdout, stderr, "Demo simulation failed: "+err.Error(), err)
	}

	if res.Metrics.OvercommitDetected {
		return emitErrorReport(stdout, stderr, "Demo simulation detected capacity overcommit.", fabrica.ErrInsufficientCapacity)
	}

	summary := fmt.Sprintf(
		"Simulated %d events across %d machines: %d granted, %d idempotent replay, %d conflict rejected, %d contention denial blocked, %d released, %d expired and reused with zero overcommit.",
		res.Metrics.EventsProcessed,
		len(res.FinalSnapshot.Machines),
		res.Metrics.Granted,
		res.Metrics.Replayed,
		res.Metrics.Conflicts,
		res.Metrics.Denied,
		res.Metrics.Released,
		res.Metrics.Expired,
	)

	report := fabrica.NewReport(fabrica.ReportStatusOK, summary, res)
	if err := fabrica.WriteReport(stdout, report); err != nil {
		fmt.Fprintf(stderr, "failed to encode report: %v\n", err)
		return 1
	}
	return 0
}

func runSimulate(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("simulate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	invPath := fs.String("inventory", "", "path to JSON inventory file (required)")
	tracePath := fs.String("trace", "", "path to JSON request trace file (required)")
	packingFlag := fs.String("packing", "", "optional packing override: best_fit, least_allocated, or lowest_cost")
	strict := fs.Bool("strict", false, "exit 1 if any reservation or release event is denied or conflicts")

	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "simulate takes flags only, got unexpected arguments: %s\n", strings.Join(fs.Args(), " "))
		return 2
	}
	if strings.TrimSpace(*invPath) == "" || strings.TrimSpace(*tracePath) == "" {
		fmt.Fprintf(stderr, "simulate requires both --inventory and --trace\n")
		return 2
	}
	policy := fabrica.PackingPolicy(*packingFlag)
	if !policy.Valid() {
		fmt.Fprintf(stderr, "invalid --packing %q (want best_fit, least_allocated, or lowest_cost)\n", *packingFlag)
		return 2
	}

	inv, err := fabrica.LoadInventoryFile(*invPath)
	if err != nil {
		return emitErrorReport(stdout, stderr, "Failed to load inventory: "+err.Error(), err)
	}
	tr, err := fabrica.LoadTraceFile(*tracePath)
	if err != nil {
		return emitErrorReport(stdout, stderr, "Failed to load trace: "+err.Error(), err)
	}
	if policy != "" {
		inv.DefaultPacking = policy
		tr.DefaultPacking = policy
	}

	res, err := fabrica.RunTrace(inv, tr)
	if err != nil {
		return emitErrorReport(stdout, stderr, "Trace simulation failed: "+err.Error(), err)
	}

	status := fabrica.ReportStatusOK
	exitCode := 0
	if res.Metrics.OvercommitDetected {
		status = fabrica.ReportStatusError
		exitCode = 1
	} else if res.Metrics.Denied > 0 || res.Metrics.Conflicts > 0 {
		status = fabrica.ReportStatusAttention
		if *strict {
			exitCode = 1
		}
	}

	summary := fmt.Sprintf(
		"Simulated %d trace events across %d machines (%s): %d granted, %d replayed, %d denied, %d conflicts, %d released, %d expired.",
		res.Metrics.EventsProcessed,
		len(res.FinalSnapshot.Machines),
		res.Packing,
		res.Metrics.Granted,
		res.Metrics.Replayed,
		res.Metrics.Denied,
		res.Metrics.Conflicts,
		res.Metrics.Released,
		res.Metrics.Expired,
	)

	report := fabrica.NewReport(status, summary, res)
	if err := fabrica.WriteReport(stdout, report); err != nil {
		fmt.Fprintf(stderr, "failed to encode report: %v\n", err)
		return 1
	}
	return exitCode
}

func runValidate(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("validate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	invPath := fs.String("inventory", "", "path to JSON inventory file (required)")
	tracePath := fs.String("trace", "", "optional path to JSON trace file")

	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "validate takes flags only\n")
		return 2
	}
	if strings.TrimSpace(*invPath) == "" {
		fmt.Fprintf(stderr, "validate requires --inventory\n")
		return 2
	}

	inv, err := fabrica.LoadInventoryFile(*invPath)
	if err != nil {
		return emitErrorReport(stdout, stderr, "Inventory validation failed: "+err.Error(), err)
	}

	sched, err := fabrica.NewScheduler(inv)
	if err != nil {
		return emitErrorReport(stdout, stderr, "Inventory initialization failed: "+err.Error(), err)
	}
	snap := sched.Snapshot()

	result := map[string]any{
		"inventory_valid":    true,
		"machines":           len(snap.Machines),
		"total_cpu_milli":    snap.TotalCPUMilli,
		"total_memory_mib":   snap.TotalMemoryMiB,
		"total_accelerators": snap.TotalAccelerators,
		"total_budget":       snap.TotalBudget,
		"default_packing":    inv.DefaultPacking,
	}

	summary := fmt.Sprintf(
		"Validated inventory with %d machines (%d cpu_milli, %d memory_mib, %d accelerators).",
		len(snap.Machines), snap.TotalCPUMilli, snap.TotalMemoryMiB, snap.TotalAccelerators,
	)

	if strings.TrimSpace(*tracePath) != "" {
		tr, err := fabrica.LoadTraceFile(*tracePath)
		if err != nil {
			return emitErrorReport(stdout, stderr, "Trace validation failed: "+err.Error(), err)
		}
		result["trace_valid"] = true
		result["trace_events"] = len(tr.Events)
		summary = fmt.Sprintf(
			"Validated inventory (%d machines) and trace (%d events).",
			len(snap.Machines), len(tr.Events),
		)
	}

	report := fabrica.NewReport(fabrica.ReportStatusOK, summary, result)
	if err := fabrica.WriteReport(stdout, report); err != nil {
		fmt.Fprintf(stderr, "failed to encode report: %v\n", err)
		return 1
	}
	return 0
}

func runPack(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("pack", flag.ContinueOnError)
	fs.SetOutput(stderr)
	invPath := fs.String("inventory", "", "path to JSON inventory file (required)")
	reqPath := fs.String("request", "", "path to JSON reservation request file (required)")
	packingFlag := fs.String("packing", "", "optional packing override: best_fit, least_allocated, or lowest_cost")

	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "pack takes flags only\n")
		return 2
	}
	if strings.TrimSpace(*invPath) == "" || strings.TrimSpace(*reqPath) == "" {
		fmt.Fprintf(stderr, "pack requires both --inventory and --request\n")
		return 2
	}
	policy := fabrica.PackingPolicy(*packingFlag)
	if !policy.Valid() {
		fmt.Fprintf(stderr, "invalid --packing %q (want best_fit, least_allocated, or lowest_cost)\n", *packingFlag)
		return 2
	}

	inv, err := fabrica.LoadInventoryFile(*invPath)
	if err != nil {
		return emitErrorReport(stdout, stderr, "Failed to load inventory: "+err.Error(), err)
	}
	req, err := fabrica.LoadReserveRequestFile(*reqPath)
	if err != nil {
		return emitErrorReport(stdout, stderr, "Failed to load request: "+err.Error(), err)
	}
	if policy != "" {
		req.Packing = policy
	}

	sched, err := fabrica.NewScheduler(inv)
	if err != nil {
		return emitErrorReport(stdout, stderr, "Failed to construct scheduler: "+err.Error(), err)
	}

	plan, err := sched.Plan(req)
	if err != nil {
		code := fabrica.ErrorCode(err)
		status := fabrica.ReportStatusError
		if errors.Is(err, fabrica.ErrNoMatchingMachine) ||
			errors.Is(err, fabrica.ErrInsufficientCapacity) ||
			errors.Is(err, fabrica.ErrBudgetExceeded) {
			status = fabrica.ReportStatusAttention
		}
		report := fabrica.NewReport(status, "Placement rejected: "+err.Error(), map[string]any{
			"schedulable": false,
			"error_code":  code,
			"error":       err.Error(),
		})
		_ = fabrica.WriteReport(stdout, report)
		return 1
	}

	summary := fmt.Sprintf(
		"Selected machine %q for request %q using %s packing (estimated cost %d credits for %ds).",
		plan.MachineID, plan.RequestID, plan.Packing, plan.Cost, plan.DurationSeconds,
	)
	report := fabrica.NewReport(fabrica.ReportStatusOK, summary, map[string]any{
		"schedulable": true,
		"plan":        plan,
	})
	if err := fabrica.WriteReport(stdout, report); err != nil {
		fmt.Fprintf(stderr, "failed to encode report: %v\n", err)
		return 1
	}
	return 0
}

func emitErrorReport(stdout, stderr io.Writer, summary string, err error) int {
	fmt.Fprintf(stderr, "error: %s\n", summary)
	report := fabrica.NewReport(fabrica.ReportStatusError, summary, map[string]any{
		"error_code": fabrica.ErrorCode(err),
		"error":      err.Error(),
	})
	_ = fabrica.WriteReport(stdout, report)
	return 1
}
