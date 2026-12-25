//go:build !windows

package main

import (
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"testing"
)

func isolate(*exec.Cmd) {}

func runHelper() bool { return false }

func interrupt(process *os.Process, signal os.Signal) error { return process.Signal(signal) }

// freeze stops every thread of the server, or lets them go on.
func freeze(process *os.Process, frozen bool) error {
	if frozen {
		return process.Signal(syscall.SIGSTOP)
	}
	return process.Signal(syscall.SIGCONT)
}

// breakWrites makes every later write of the server fail.
func breakWrites(t *testing.T, s *server, _ string) {
	t.Helper()
	prlimit, err := exec.LookPath("prlimit")
	if err != nil {
		t.Skip("prlimit is needed to make writes fail")
	}
	if output, err := exec.Command(prlimit, "--pid", strconv.Itoa(s.cmd.Process.Pid), "--fsize=1").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, output)
	}
}
