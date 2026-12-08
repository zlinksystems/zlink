package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	zlink "zlink.systems/zlink"
)

func TestRouterRouterTLSSinglePerfDoesNotAbort(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cmd := exec.CommandContext(
		ctx,
		"go",
		"run",
		".",
		"--pattern", "ROUTER_ROUTER",
		"--transport", "tls",
		"--msg-size", "64",
		"--duration", "1",
		"--batch", "7",
	)
	cmd.Env = append(cmd.Environ(),
		"PERF_SINGLE_BATCH=3",
		"PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=0",
		"PERF_ALLOW_MANUAL_SOCKET_OVERRIDES=1",
		"PERF_SINGLE_HWM=25",
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if ctx.Err() == context.DeadlineExceeded {
		t.Fatalf("router/router tls perf timed out: %s", stderr.String())
	}
	if err != nil {
		t.Fatalf("router/router tls perf failed: %v\n%s", err, stderr.String())
	}

	diagnostics := stderr.String()
	if strings.Contains(diagnostics, "SIGABRT") || strings.Contains(diagnostics, "Bad address") {
		t.Fatalf("router/router tls perf aborted:\n%s", diagnostics)
	}
	output := string(out)
	if !strings.Contains(output, "RESULT,current,ROUTER_ROUTER,tls,64,throughput,") {
		t.Fatalf("router/router tls perf did not produce result line:\n%s", output)
	}
	if strings.Contains(output, "SOCKET_OPTIONS,") {
		t.Fatalf("socket options appeared on stdout:\n%s", output)
	}
	for _, role := range []string{"sender", "receiver"} {
		line := "SOCKET_OPTIONS," + role + ",0,0,7\n"
		if strings.Count(diagnostics, line) != 1 {
			t.Errorf("expected one %q line on stderr, got:\n%s", strings.TrimSpace(line), diagnostics)
		}
	}
}

func TestBackpressuredSubmissionFails(t *testing.T) {
	const childEnv = "ZLINK_TEST_SINGLE_BACKPRESSURE"
	if os.Getenv(childEnv) == "1" {
		requireSubmitted(backpressuredSubmission{}, nil)
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestBackpressuredSubmissionFails$")
	cmd.Env = append(cmd.Environ(), childEnv+"=1")
	out, err := cmd.CombinedOutput()
	if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 1 {
		t.Fatalf("BACKPRESSURED exit = %v, want 1; output: %s", err, out)
	}
	if !strings.Contains(string(out), "single submission BACKPRESSURED") {
		t.Fatalf("missing BACKPRESSURED diagnostic: %s", out)
	}
}

type backpressuredSubmission struct{}

func (backpressuredSubmission) Result() zlink.SubmitResult { return zlink.SubmitBackpressured }

func TestSocketHWMReadback(t *testing.T) {
	cfg := benchmarkConfig{sndHWM: 40, rcvHWM: 50}
	if err := cfg.checkHWM(0, 0); err != nil {
		t.Fatalf("default readback: %v", err)
	}
	for _, hwm := range [][2]uint64{{40, 0}, {0, 50}, {40, 50}} {
		if err := cfg.checkHWM(hwm[0], hwm[1]); err == nil {
			t.Errorf("nonzero HWM readback %v succeeded without manual override", hwm)
		}
	}
	cfg.manualOverride = true
	if err := cfg.checkHWM(40, 50); err != nil {
		t.Fatalf("manual readback: %v", err)
	}
	if err := cfg.checkHWM(50, 40); err == nil {
		t.Fatal("readback succeeded for a different manual configuration")
	}
}
