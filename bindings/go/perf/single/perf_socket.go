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
		perfcommon.Must(options.SetSendTimeout(perfcommon.SingleSendTimeout()))
		perfcommon.Must(options.SetReceiveTimeout(-1))
	}

	perfcommon.Must(perfcommon.ConfigureTLSServer(binder, cfg.Transport))
	perfcommon.Must(perfcommon.ConfigureTLSClient(connector, cfg.Transport))
	boundMonitor := perfcommon.OpenMonitor(binder)
	defer boundMonitor.Close()
	connectedMonitor := perfcommon.OpenMonitor(connector)
	defer connectedMonitor.Close()

	endpoint := perfcommon.BindAndResolveEndpoint(binder, cfg.Transport, "perf-single")
	perfcommon.Must(connector.Connect(endpoint))
	perfcommon.Must(waitReady([2]*zlink.SocketMonitor{boundMonitor, connectedMonitor}, activity))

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

func waitReady(monitors [2]*zlink.SocketMonitor, activity []zlink.SocketTarget) error {
	poller, err := zlink.NewPoller()
	if err != nil {
		return err
	}
	defer poller.Close()
	for i, monitor := range monitors {
		perfcommon.Must(poller.AddMonitor(monitor, zlink.PollIn, uintptr(i)))
	}
	// Poll routed sockets alongside the monitors so Core processes the
	// connection commands that publish CONNECTION_READY.
	for _, socket := range activity {
		perfcommon.Must(poller.AddSocket(socket, zlink.PollIn, uintptr(len(monitors))))
	}

	deadline := time.Now().Add(perfcommon.SingleReadyTimeout())
	events := make([]zlink.PollEvent, len(monitors)+len(activity))
	remaining := len(monitors)
	for remaining > 0 {
		timeout := time.Until(deadline)
		if timeout <= 0 {
			return fmt.Errorf("connection did not become ready")
		}
		count, err := poller.Wait(events, timeout)
		if err != nil {
			return err
		}
		for _, ev := range events[:count] {
			if ev.Slot >= uintptr(len(monitors)) {
				continue
			}
			monitor := monitors[ev.Slot]
			event, err := monitor.Recv(zlink.RecvFlagsDontWait)
			if err != nil && !isNoData(err) {
				return err
			}
			if event != nil && event.IsConnectionReady() {
				perfcommon.Must(poller.RemoveMonitor(monitor))
				remaining--
			}
		}
	}
	return nil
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
