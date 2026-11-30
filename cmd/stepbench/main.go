package main

import (
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "p2-breakdown":
		err = runP2Breakdown(os.Args[2:])
	case "p3-breakdown":
		err = runP3Breakdown(os.Args[2:])
	case "checkpoint-replay":
		err = runCheckpointReplay(os.Args[2:])
	case "commit-profile":
		err = runCommitProfile(os.Args[2:])
	case "gate-mutation":
		err = runGateMutation(os.Args[2:])
	case "env":
		err = runEnv(os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "stepbench %s: %v\n", os.Args[1], err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: stepbench <p2-breakdown|p3-breakdown|checkpoint-replay|commit-profile|gate-mutation|env> [flags]")
}
