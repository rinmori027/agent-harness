package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 && args[0] == "step" {
		return runStep(ctx, args[1:], stdout, stderr)
	}
	if len(args) > 0 && args[0] == "multirepo" {
		return runMultiRepo(ctx, args[1:], stdout, stderr)
	}
	if len(args) > 0 && (args[0] == "-h" || args[0] == "--help" || args[0] == "help") {
		printUsage(stdout)
		return 0
	}
	printUsage(stderr)
	return 2
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage:")
	fmt.Fprintln(w, "  harness step --config <file.json> [--check | --resume [--cleanup-resources] [--retry-model-error]]")
	fmt.Fprintln(w, "  harness multirepo analyze --repo id=dir [--repo id=dir ...] [--topology topology.json]")
}
