//go:build linux

package twitchtracker

import (
	"os/exec"
	"syscall"
)

func setXvfbDeathSignal(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Pdeathsig: syscall.SIGTERM,
	}
}
