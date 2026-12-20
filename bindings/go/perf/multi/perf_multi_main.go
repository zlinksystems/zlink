package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"syscall"
	"time"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

type multiConfig struct {
	pattern   string
	transport string
	msgSize   int
	duration  time.Duration
	clients   int
}

func submitBlocked(err error) bool {
	var e *zlink.SubmitError
	return errors.As(err, &e) && e.Result == zlink.SubmitBackpressured &&
		(e.InternalErrno() == int(syscall.EAGAIN) || e.InternalErrno() == int(syscall.EWOULDBLOCK))
}

func multiSendDrainTimeout() time.Duration {
	value := 5000
	if parsed, err := strconv.Atoi(os.Getenv("PERF_MULTI_SEND_DRAIN_TIMEOUT_MS")); err == nil && parsed > 0 {
		value = parsed
	}
	return time.Duration(value) * time.Millisecond
}

// multiSendTurnCoordinator keeps one admission owner per socket. An
// immediately admitted send makes that socket available for the next round;
// a backpressured send remains unavailable until its exact WRITABLE retry
// completes through the harness-owned public completion poller.
type multiSendTurnCoordinator struct {
	pending  []zlink.SendSubmission
	count    int
	next     int
	burst    int
	schedule *multiSchedule
	accepted uint64
	stopAt   time.Time
}

func newMultiSendTurnCoordinator(socketCount int) *multiSendTurnCoordinator {
	return &multiSendTurnCoordinator{pending: make([]zlink.SendSubmission, socketCount)}
}

func (c *multiSendTurnCoordinator) submitRound(
	stopAt time.Time,
	submit func(int) (zlink.SendSubmission, error),
) (int, error) {
	if len(c.pending) == 0 {
		return 0, nil
	}
	c.stopAt = stopAt
	submitted := 0
	for visited := 0; visited < len(c.pending); {
		now := time.Now()
		if !now.Before(stopAt) || (c.schedule != nil && !c.schedule.due(now)) {
			break
		}
		index := c.next
		if c.pending[index] != nil || c.burst >= maxBurstPerSender {
			c.next = (index + 1) % len(c.pending)
			c.burst = 0
			visited++
			continue
		}
		if err := c.submitOne(index, submit); err != nil {
			return submitted, err
		}
		submitted++
		c.burst++
	}
	return submitted, nil
}

func (c *multiSendTurnCoordinator) submitOne(index int, submit func(int) (zlink.SendSubmission, error)) error {
	submission, err := submit(index)
	if err != nil {
		return err
	}
	if submission == nil {
		return fmt.Errorf("multi send returned no submission")
	}
	switch submission.Result() {
	case zlink.SubmitOK:
		c.recordAdmission()
	case zlink.SubmitBackpressured:
		c.pending[index] = submission
		c.count++
	default:
		return fmt.Errorf("multi send returned submit result %d", submission.Result())
	}
	return nil
}

func (c *multiSendTurnCoordinator) recordAdmission() {
	now := time.Now()
	if c.schedule != nil {
		c.schedule.admit(now)
	} else if now.Before(c.stopAt) {
		c.accepted++
	}
}

// resumeReady observes admission only after the public completion poller has
// had a turn. A canceled context makes the check nonblocking without canceling
// the submission retained by the binding.
func (c *multiSendTurnCoordinator) resumeReady() (bool, error) {
	progressed := false
	for index, submission := range c.pending {
		if submission == nil {
			continue
		}
		ready, err := multiSendAdmissionReady(submission)
		if !ready {
			continue
		}
		c.pending[index] = nil
		c.count--
		progressed = true
		if err != nil {
			return progressed, err
		}
		c.recordAdmission()
	}
	return progressed, nil
}

func multiSendAdmissionReady(submission zlink.SendSubmission) (bool, error) {
	readyContext, cancelReady := context.WithCancel(context.Background())
	cancelReady()
	err := submission.Admitted(readyContext)
	if errors.Is(err, context.Canceled) {
		return false, nil
	}
	return true, err
}

func waitMultiSendAdmission(
	poller *zlink.Poller,
	events []zlink.PollEvent,
	submission zlink.SendSubmission,
) error {
	if submission == nil {
		return fmt.Errorf("multi send returned no submission")
	}
	switch submission.Result() {
	case zlink.SubmitOK:
		return nil
	case zlink.SubmitBackpressured:
	default:
		return fmt.Errorf("multi send returned submit result %d", submission.Result())
	}
	for {
		ready, err := multiSendAdmissionReady(submission)
		if ready {
			return err
		}
		if _, err := poller.Wait(events, 50*time.Millisecond); err != nil &&
			!perfcommon.IsTransient(err) {
			return err
		}
	}
}

func runMultiSendTurns(
	socketCount int,
	window perfcommon.BenchmarkWindow,
	schedule *multiSchedule,
	label string,
	submit func(int) (zlink.SendSubmission, error),
	progress func(time.Duration, func() error) error,
	finish func(*multiSendTurnCoordinator) error,
) (uint64, error) {
	coordinator := newMultiSendTurnCoordinator(socketCount)
	coordinator.schedule = schedule
	submitDue := func() (bool, error) {
		_, err := coordinator.resumeReady()
		if err != nil {
			return false, err
		}
		blocked := coordinator.count
		n, err := coordinator.submitRound(window.StopAt, submit)
		return n > coordinator.count-blocked, err
	}
	interleave := func() error {
		_, err := submitDue()
		return err
	}
	for time.Now().Before(window.StopAt) {
		progressed, err := submitDue()
		if err != nil {
			return 0, err
		}
		now := time.Now()
		until := window.StopAt
		if schedule != nil && !schedule.due(now) && schedule.next().Before(until) {
			until = schedule.next()
		}
		wait := multiWait(now, until)
		if schedule != nil && finish == nil {
			if schedule.due(now) {
				wait = 0
			}
		} else if progressed {
			wait = 0
		}
		if err := progress(wait, interleave); err != nil {
			return 0, err
		}
	}
	if finish != nil {
		err := finish(coordinator)
		return coordinator.accepted, err
	}
	err := coordinator.drain(time.Now().Add(5*time.Second), label, progress, nil)
	return coordinator.accepted, err
}

func (c *multiSendTurnCoordinator) drain(
	deadline time.Time,
	label string,
	progress func(time.Duration, func() error) error,
	hasEchoes func() bool,
) error {
	for c.count > 0 || (hasEchoes != nil && hasEchoes()) {
		now := time.Now()
		if !now.Before(deadline) {
			return fmt.Errorf("%s send drain timed out", label)
		}
		if err := progress(multiWait(now, deadline), func() error { return nil }); err != nil {
			return err
		}
		if _, err := c.resumeReady(); err != nil {
			return err
		}
	}
	return nil
}

var (
	multiPattern   = flag.String("pattern", "PUBSUB", "")
	multiTransport = flag.String("transport", "tcp", "")
	multiSize      = flag.Int("msg-size", 64, "")
	multiDuration  = flag.Int("duration", 5, "")
	multiClients   = flag.Int("clients", 100, "")
	multiRole      = flag.String("role", "", "")
	multiEndpoint  = flag.String("endpoint", "", "")
)

func main() {
	flag.Parse()

	loaded := perfcommon.LoadMultiConfig(
		*multiPattern,
		*multiTransport,
		*multiSize,
		*multiDuration,
		*multiClients,
	)
	cfg := multiConfig{
		pattern:   loaded.Pattern,
		transport: loaded.Transport,
		msgSize:   loaded.MsgSize,
		duration:  loaded.Duration,
		clients:   loaded.Clients,
	}

	// PERF_MULTI_TEST_POLICY: multi benchmarks use the separate-process
	// (role-based) model exclusively, mirroring the C runner. There is
	// no in-process single-process variant.
	if *multiRole == "" {
		perfcommon.Must(fmt.Errorf("--role is required for multi perf (server|client)"))
	}
	runMultiRole(cfg, *multiRole, *multiEndpoint)
}

type unsupportedMultiPatternError struct {
	pattern string
}

func (e *unsupportedMultiPatternError) Error() string {
	return "unsupported multi perf pattern: " + e.pattern
}

func runMultiRole(cfg multiConfig, role, endpoint string) {
	switch role {
	case "server":
		runMultiServerRole(cfg)
	case "client":
		if endpoint == "" {
			perfcommon.Must(fmt.Errorf("--endpoint is required for multi client role"))
		}
		runMultiClientRole(cfg, endpoint)
	default:
		perfcommon.Must(fmt.Errorf("unsupported multi perf role: %s", role))
	}
}

func runMultiServerRole(cfg multiConfig) {
	switch cfg.pattern {
	case "PUBSUB":
		runMultiPubSubServer(cfg)
	case "DEALER_DEALER":
		runMultiDealerDealerServer(cfg)
	case "DEALER_ROUTER_SENDSEND":
		runMultiDealerRouterServer(cfg)
	case "DEALER_ROUTER_REQREP":
		runMultiDealerRouterReqRepServer(cfg)
	case "ROUTER_ROUTER_SENDSEND":
		runMultiRouterRouterServer(cfg)
	case "ROUTER_ROUTER_REQREP":
		runMultiRouterRouterReqRepServer(cfg)
	case "STREAM":
		runMultiStreamServer(cfg)
	default:
		perfcommon.Must(&unsupportedMultiPatternError{pattern: cfg.pattern})
	}
}

func runMultiClientRole(cfg multiConfig, endpoint string) {
	switch cfg.pattern {
	case "PUBSUB":
		result := runMultiPubSubClient(cfg, endpoint)
		printMultiResult(cfg, result)
		flushControlLine("CLIENT_DONE,%d", cfg.msgSize)
	case "DEALER_DEALER":
		runMultiDealerDealerClient(cfg, endpoint)
	case "DEALER_ROUTER_SENDSEND":
		result := runMultiDealerRouterClient(cfg, endpoint)
		printMultiResult(cfg, result)
	case "DEALER_ROUTER_REQREP":
		runMultiDealerRouterReqRepClient(cfg, endpoint)
	case "ROUTER_ROUTER_SENDSEND":
		result := runMultiRouterRouterClientRole(cfg, endpoint)
		printMultiResult(cfg, result)
	case "ROUTER_ROUTER_REQREP":
		runMultiRouterRouterReqRepClient(cfg, endpoint)
	// STREAM has no Go client role: the shared C
	// perf_stream_client binary is the reference client (spawned by
	// run_benchmarks_multi.sh).
	default:
		perfcommon.Must(&unsupportedMultiPatternError{pattern: cfg.pattern})
	}
}

func printMultiResult(cfg multiConfig, result perfcommon.Result) {
	if result.Throughput <= 0 {
		perfcommon.PrintFail(cfg.pattern, cfg.transport, cfg.msgSize)
		os.Exit(1)
	}
	if !result.Valid && result.LatencyInvalid == "" {
		result.LatencyInvalid = "no_latency_samples"
	}
	result = perfcommon.FinalizeResult(perfcommon.SuiteMulti, cfg.pattern, cfg.msgSize, result)
	perfcommon.PrintResult(cfg.pattern, cfg.transport, cfg.msgSize, result)
	if cfg.pattern == "PUBSUB" && result.LatencyInvalid == "" {
		flushControlLine("PUBSUB_LATENCY_DIAG,%d,latency_p50_ms,%.6f", cfg.msgSize, result.LatencyP50Ns/1e6)
	}
}

func flushControlLine(format string, args ...interface{}) {
	fmt.Printf(format+"\n", args...)
}
