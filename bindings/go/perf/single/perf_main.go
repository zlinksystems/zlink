package main

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"zlink.systems/zlink/perf/internal/perfcommon"
)

// doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3 defines warmup and one-way batching.
const (
	singleWarmupMS        = 1000
	singleBatchByteBudget = 4194304
	singleBatchMax        = 1024
)

// doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3 defines N_rr by message size.
const (
	singleReqRepBatchSmall = 1024
	singleReqRepBatch4KiB  = 466
	singleReqRepBatch16KiB = 7
	singleReqRepBatch64KiB = 1
)

// doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3 defines the supported REQREP sizes.
var singleReqRepBatch = map[int]int{
	64:    singleReqRepBatchSmall,
	256:   singleReqRepBatchSmall,
	1024:  singleReqRepBatchSmall,
	4096:  singleReqRepBatch4KiB,
	16384: singleReqRepBatch16KiB,
	65536: singleReqRepBatch64KiB,
}

// doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1 sets the minimum ws/wss to inproc wait.
const singleWsToInprocCooldownMS = 30000

// doc/perf/PERF_SINGLE_TEST_POLICY.md §7.2 sets the default SNDTIMEO and RCVTIMEO.
const singleSocketTimeoutMS = 200

type benchmarkConfig struct {
	perfcommon.SingleConfig
	batch          int
	manualOverride bool
	sndHWM         uint64
	rcvHWM         uint64
	sendTimeout    time.Duration
	receiveTimeout time.Duration
	cgoPhases      *cgoPhases
}

func main() {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	pattern := flag.String("pattern", "PAIR", "")
	transport := flag.String("transport", "tcp", "")
	msgSize := flag.Int("msg-size", 64, "")
	duration := flag.Int("duration", 0, "active seconds (default 5)")
	batch := flag.String("batch", os.Getenv("PERF_SINGLE_BATCH"), "messages per batch (overrides PERF_SINGLE_BATCH); see doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3 for defaults; actual batch in SOCKET_OPTIONS")
	flag.Parse()

	cfg := benchmarkConfig{
		SingleConfig: perfcommon.LoadSingleConfig(*pattern, *transport, *msgSize, *duration),
	}
	sendTimeout, err := readSocketTimeout("PERF_SINGLE_SNDTIMEO_MS", singleSocketTimeoutMS*time.Millisecond)
	perfcommon.Must(err)
	receiveTimeout, err := readSocketTimeout("PERF_SINGLE_RCVTIMEO_MS", singleSocketTimeoutMS*time.Millisecond)
	perfcommon.Must(err)
	pubSubReceiveTimeout, err := readSocketTimeout("PERF_SINGLE_PUBSUB_RCVTIMEO_MS", receiveTimeout)
	perfcommon.Must(err)
	cfg.sendTimeout = sendTimeout
	cfg.receiveTimeout = receiveTimeout
	if cfg.Pattern == "PUBSUB" {
		cfg.receiveTimeout = pubSubReceiveTimeout
	}
	switch cfg.Transport {
	case "tcp", "tls", "ws", "wss", "inproc":
	case "ipc":
		if runtime.GOOS == "windows" {
			fmt.Printf("SKIP,%s,%s,%d,Windows IPC\n", cfg.Pattern, cfg.Transport, cfg.MsgSize)
			return
		}
	default:
		perfcommon.Must(fmt.Errorf("unknown single benchmark transport: %s", cfg.Transport))
	}
	cfg.batch, err = resolveBatch(cfg.Pattern, cfg.MsgSize, *batch)
	perfcommon.Must(err)

	cfg.manualOverride = os.Getenv("PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES") == "1"
	if cfg.manualOverride {
		base := readHWM("PERF_SINGLE_HWM", 0)
		cfg.sndHWM = readHWM("PERF_SINGLE_SNDHWM", base)
		cfg.rcvHWM = readHWM("PERF_SINGLE_RCVHWM", base)
		for _, name := range []string{"PERF_SINGLE_SNDBUF", "PERF_SINGLE_RCVBUF"} {
			if value := os.Getenv(name); value != "" && value != "-1" {
				perfcommon.Must(fmt.Errorf("%s: Go has no public socket buffer size setter", name))
			}
		}
	}

	if os.Getenv("PERF_GO_CGO_PHASES") == "1" && !strings.HasSuffix(cfg.Pattern, "_REQREP") {
		cfg.cgoPhases = &cgoPhases{last: runtime.NumCgoCall()}
	}
	result := runBenchmark(cfg)
	if cfg.cgoPhases != nil {
		cfg.cgoPhases.print(perfcommon.MeasurementPartCount(), uint64(result.Count))
	}
	if !result.Valid {
		perfcommon.PrintFail(cfg.Pattern, cfg.Transport, cfg.MsgSize)
		os.Exit(1)
	}
	result = perfcommon.FinalizeResult(perfcommon.SuiteSingle, cfg.Pattern, cfg.MsgSize, result)
	perfcommon.PrintResult(cfg.Pattern, cfg.Transport, cfg.MsgSize, result)
}

func resolveBatch(pattern string, size int, override string) (int, error) {
	var batch int
	if strings.HasSuffix(pattern, "_REQREP") {
		var ok bool
		batch, ok = singleReqRepBatch[size]
		if !ok {
			return 0, fmt.Errorf("no single REQREP batch size for %d B", size)
		}
	} else {
		batch = min(singleBatchMax, max(1, singleBatchByteBudget/size))
	}
	if override != "" {
		value, err := strconv.Atoi(override)
		if err != nil || value < 1 {
			return 0, fmt.Errorf("single batch size must be a positive integer")
		}
		batch = value
	}
	return batch, nil
}

func readSocketTimeout(name string, fallback time.Duration) (time.Duration, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback, nil
	}
	millis, err := strconv.ParseUint(raw, 10, 31)
	if err != nil || millis == 0 {
		return 0, fmt.Errorf("%s must be a positive integer in milliseconds within the socket option range", name)
	}
	return time.Duration(millis) * time.Millisecond, nil
}

func readHWM(name string, fallback uint64) uint64 {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	hwm, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		perfcommon.Must(fmt.Errorf("%s must be a non-negative integer: %w", name, err))
	}
	return hwm
}

func runBenchmark(cfg benchmarkConfig) perfcommon.Result {
	ctx, err := perfcommon.NewSingleContext()
	perfcommon.Must(err)
	defer ctx.Close()

	switch cfg.Pattern {
	case "PAIR":
		return runDirect(cfg, ctx.PairSocket)
	case "DEALER_DEALER":
		return runDirect(cfg, ctx.DealerSocket)
	case "PUBSUB":
		return runPubSub(cfg, ctx)
	case "DEALER_ROUTER", "DEALER_ROUTER_REQREP", "ROUTER_ROUTER", "ROUTER_ROUTER_REQREP":
		return runRouted(cfg, ctx)
	default:
		perfcommon.Must(fmt.Errorf("unsupported single perf pattern: %s", cfg.Pattern))
		return perfcommon.Result{}
	}
}
