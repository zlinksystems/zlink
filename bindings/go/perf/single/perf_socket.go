package main

import (
	"errors"
	"fmt"
	"os"
	"time"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

type singleSocket interface {
	zlink.SocketTarget
	Bind(string) error
	Connect(string) error
	LastEndpoint() (string, error)
	SetTLSServer(string, string, bool) error
	SetTLSClient(string, string, bool) error
	CommonOptions() *zlink.CommonSocketOptions
	Close() error
}

func connectSockets(cfg benchmarkConfig, binder, connector singleSocket, binderRole string, activity ...zlink.SocketTarget) {
	for _, socket := range []singleSocket{binder, connector} {
		options := socket.CommonOptions()
		perfcommon.Must(options.SetSendHighWaterMark(cfg.sndHWM))
		perfcommon.Must(options.SetReceiveHighWaterMark(cfg.rcvHWM))
		perfcommon.Must(options.SetLinger(0))
		perfcommon.Must(options.SetSendTimeout(cfg.sendTimeout))
		perfcommon.Must(options.SetReceiveTimeout(-1))
	}

	perfcommon.Must(perfcommon.ConfigureTLSServer(binder, cfg.Transport))
	perfcommon.Must(perfcommon.ConfigureTLSClient(connector, cfg.Transport))
	endpoint := perfcommon.BindAndResolveEndpoint(binder, cfg.Transport, "perf-single")
	boundMonitor := perfcommon.OpenMonitor(binder)
	defer boundMonitor.Close()
	connectedMonitor := perfcommon.OpenMonitor(connector)
	defer connectedMonitor.Close()

	perfcommon.Must(connector.Connect(endpoint))
	for index, monitor := range []*zlink.SocketMonitor{boundMonitor, connectedMonitor} {
		var socket zlink.SocketTarget
		if index < len(activity) {
			socket = activity[index]
		}
		perfcommon.Must(waitReady(monitor, socket))
	}

	connectorRole := "sender"
	if binderRole == "sender" {
		connectorRole = "receiver"
	}
	for _, endpoint := range [...]struct {
		socket singleSocket
		role   string
	}{{binder, binderRole}, {connector, connectorRole}} {
		options := endpoint.socket.CommonOptions()
		snd, err := options.SendHighWaterMark()
		perfcommon.Must(err)
		rcv, err := options.ReceiveHighWaterMark()
		perfcommon.Must(err)
		fmt.Fprintf(os.Stderr, "SOCKET_OPTIONS,%s,%d,%d,%d\n", endpoint.role, snd, rcv, cfg.batch)
		perfcommon.Must(cfg.checkHWM(snd, rcv))
	}
}

func (cfg benchmarkConfig) checkHWM(snd, rcv uint64) error {
	var wantSnd, wantRcv uint64
	if cfg.manualOverride {
		wantSnd, wantRcv = cfg.sndHWM, cfg.rcvHWM
	}
	if snd != wantSnd || rcv != wantRcv {
		return fmt.Errorf("socket HWM readback: SNDHWM=%d RCVHWM=%d, want SNDHWM=%d RCVHWM=%d", snd, rcv, wantSnd, wantRcv)
	}
	return nil
}

// Each side has a separate deadline. Poll the corresponding routed
// socket with its monitor to let Core process connection commands.
func waitReady(monitor *zlink.SocketMonitor, activity zlink.SocketTarget) error {
	deadline := time.Now().Add(perfcommon.SingleReadyTimeout())
	poller, err := zlink.NewPoller()
	if err != nil {
		return err
	}
	defer poller.Close()
	if err := poller.AddMonitor(monitor, zlink.PollIn, 0); err != nil {
		return err
	}
	if activity != nil {
		if err := poller.AddSocket(activity, zlink.PollIn, 1); err != nil {
			return err
		}
	}
	var events [1]zlink.PollEvent
	for time.Now().Before(deadline) {
		event, err := perfcommon.WaitPollerOne(poller, events[:], max(time.Millisecond, time.Until(deadline)))
		if err != nil {
			if perfcommon.IsTransient(err) {
				continue
			}
			return err
		}
		if event == nil || event.Slot != 0 {
			continue
		}
		info, err := monitor.Recv(zlink.RecvFlagsDontWait)
		if err != nil && !isNoData(err) {
			return err
		}
		if info != nil && info.IsConnectionReady() {
			return nil
		}
	}
	return fmt.Errorf("connection did not become ready")
}

func isNoData(err error) bool {
	var recvErr *zlink.RecvError
	return errors.As(err, &recvErr) && recvErr.Result == zlink.RecvNoData
}

func requireReceived(ok bool, err error) {
	perfcommon.Must(err)
	if !ok {
		perfcommon.Must(fmt.Errorf("single batch receive returned no data"))
	}
}

func requireSubmitted(submission interface{ Result() zlink.SubmitResult }, err error) {
	perfcommon.Must(err)
	switch submission.Result() {
	case zlink.SubmitOK:
	case zlink.SubmitBackpressured:
		perfcommon.Must(fmt.Errorf("single submission BACKPRESSURED"))
	default:
		perfcommon.Must(fmt.Errorf("single submission returned %v", submission.Result()))
	}
}
