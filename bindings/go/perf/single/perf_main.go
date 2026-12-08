package main

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"

	"zlink.systems/zlink/perf/internal/perfcommon"
)

type benchmarkConfig struct {
	perfcommon.SingleConfig
	batch          int
	manualOverride bool
	sndHWM         uint64
	rcvHWM         uint64
}

func main() {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	pattern := flag.String("pattern", "PAIR", "")
	transport := flag.String("transport", "tcp", "")
	msgSize := flag.Int("msg-size", 64, "")
	duration := flag.Int("duration", 0, "active seconds (default 5)")
	batch := flag.String("batch", os.Getenv("PERF_SINGLE_BATCH"), "messages per batch (overrides PERF_SINGLE_BATCH); defaults: one-way min(1024, max(1, 4 MiB / size)), REQREP 64/256/1024 B=1024, 4096 B=466, 16384 B=7, 65536 B=1; actual batch in SOCKET_OPTIONS")
	flag.Parse()

	cfg := benchmarkConfig{
		SingleConfig: perfcommon.LoadSingleConfig(*pattern, *transport, *msgSize, *duration),
	}
	var err error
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

	result := runBenchmark(cfg)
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
		// Single policy §1.1.3, request-reply.
		switch size {
		case 64, 256, 1024:
			batch = 1024
		case 4096:
			batch = 466
		case 16384:
			batch = 7
		case 65536:
			batch = 1
		default:
			return 0, fmt.Errorf("no single REQREP batch size for %d B", size)
		}
	} else {
		batch = min(1024, max(1, (4<<20)/size))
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
