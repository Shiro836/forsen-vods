//go:build !linux

package twitchtracker

import "os/exec"

func setXvfbDeathSignal(_ *exec.Cmd) {}
