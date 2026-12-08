package perf

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestSingleSmokeRequiresMeasuredResult(t *testing.T) {
	binDir := t.TempDir()
	uname := []byte("#!/usr/bin/env bash\nprintf '%s\\n' MINGW64_NT\n")
	if err := os.WriteFile(filepath.Join(binDir, "uname"), uname, 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("bash", "run_benchmarks.sh", "--smoke", "--pattern", "PAIR",
		"--transports", "ipc", "--msg-sizes", "64", "--duration", "1", "--runs", "1")
	cmd.Env = append(cmd.Environ(), "PATH="+binDir+string(os.PathListSeparator)+os.Getenv("PATH"), "ZLINK_CORE_SOURCE=local")
	output, err := cmd.CombinedOutput()
	exit, ok := err.(*exec.ExitError)
	if !ok || exit.ExitCode() != 1 || !strings.Contains(string(output), "| 64B | SKIP |") ||
		!strings.Contains(string(output), "- actual_result_lines: 0") ||
		!strings.Contains(string(output), "smoke requires at least one measured result") {
		t.Fatalf("all-skipped smoke should fail for lack of measurements, got %v\n%s", err, output)
	}
}
