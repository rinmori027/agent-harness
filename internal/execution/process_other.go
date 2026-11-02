//go:build !darwin && !linux

package execution

import (
	"errors"
	"os/exec"
)

func configureProcess(*exec.Cmd) error {
	return errors.New("local Go checks require macOS or Linux process groups")
}

// Preserve Docker CLI behavior on platforms without the supported Unix group
// primitive; no process-tree containment is claimed there.
func configureDockerProcess(*exec.Cmd) error { return nil }

func terminateProcessGroup(*exec.Cmd) error { return nil }
