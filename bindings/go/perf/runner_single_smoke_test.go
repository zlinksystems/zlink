package perf

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestSingleRendererRejectsAllSkippedRuns(t *testing.T) {
	binDir := t.TempDir()
	uname := []byte("#!/usr/bin/env bash\nprintf '%s\\n' MINGW64_NT\n")
	if err := os.WriteFile(filepath.Join(binDir, "uname"), uname, 0o700); err != nil {
		t.Fatal(err)
	}
	nativeDir := t.TempDir()
	// The plan skips every case, so this path supplies metadata only.
	runtimePath := filepath.Join(nativeDir, "zlink.dll")
	if err := os.WriteFile(runtimePath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	runtimePath, err := filepath.EvalSymlinks(runtimePath)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"report", "smoke"} {
		t.Run(mode, func(t *testing.T) {
			args := []string{"run_benchmarks.sh", "--pattern", "PAIR", "--transports", "ipc",
				"--msg-sizes", "64", "--duration", "1", "--results-dir", t.TempDir()}
			if mode == "smoke" {
				args = append(args, "--smoke")
			}
			cmd := exec.Command("bash", args...)
			cmd.Env = append(cmd.Environ(), "PATH="+binDir+string(os.PathListSeparator)+os.Getenv("PATH"),
				"ZLINK_CORE_SOURCE=local", "ZLINK_GO_NATIVE_DIR="+nativeDir, "PERF_CORE_RUNTIME=ignored")
			output, err := cmd.CombinedOutput()
			exit, ok := err.(*exec.ExitError)
			if !ok || exit.ExitCode() != 1 {
				t.Fatalf("runner exit = %v, want renderer rc 1\n%s", err, output)
			}
			for _, line := range []string{"META,core_runtime," + runtimePath, "| 64B | SKIP |",
				"- status: partial", "- actual_result_lines: 0", "- reason: no measured case"} {
				if !strings.Contains(string(output), line) {
					t.Errorf("missing %q in renderer output:\n%s", line, output)
				}
			}
		})
	}
}
