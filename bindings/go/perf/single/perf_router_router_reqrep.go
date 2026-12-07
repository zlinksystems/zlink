package main

import (
	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

func runRouterRouterReqRep(cfg benchmarkConfig) perfcommon.Result {
	ctx, err := perfcommon.NewSingleContext()
	perfcommon.Must(err)
	defer ctx.Close()

	replier, err := ctx.RouterSocket()
	perfcommon.Must(err)
	defer replier.Close()
	requester, err := ctx.RouterSocket()
	perfcommon.Must(err)
	defer requester.Close()
	replierMon := perfcommon.OpenMonitor(replier)
	defer replierMon.Close()
	requesterMon := perfcommon.OpenMonitor(requester)
	defer requesterMon.Close()

	replierID := zlink.NewRoutingID([]byte("SERVER"))
	requesterID := zlink.NewRoutingID([]byte("CLIENT"))
	perfcommon.Must(perfcommon.ConfigureTLSServer(replier, cfg.transport))
	perfcommon.Must(perfcommon.ConfigureTLSClient(requester, cfg.transport))
	perfcommon.ApplySingleHWM(replier)
	perfcommon.ApplySingleHWM(requester)
	endpoint := perfcommon.BindAndResolveEndpoint(replier, cfg.transport, "perf-router-router-reqrep")
	perfcommon.Must(replier.SetRoutingID(replierID))
	perfcommon.Must(requester.SetRoutingID(requesterID))
	perfcommon.Must(replier.SetMandatory(true))
	perfcommon.Must(requester.SetMandatory(true))
	perfcommon.Must(requester.SetConnectRoutingID(replierID))
	perfcommon.Must(requester.Connect(endpoint))
	perfcommon.ApplySingleBenchmarkSocketOptions(replier, cfg.transport)
	perfcommon.ApplySingleBenchmarkSocketOptions(requester, cfg.transport)
	perfcommon.WaitConnectedWithActivity(
		perfcommon.SingleReadyTimeout(), replier, replierMon, requesterMon)
	completionPoller := perfcommon.NewSocketPoller(requester, zlink.PollCompletion)
	completionEvents := make([]zlink.PollEvent, 1)
	targetID := waitRouterRouterRouteReady(replier, requester, replierID, completionPoller, completionEvents)
	completionPoller.Close()

	result := runSingleReqRep(
		cfg,
		requester,
		requesterMon,
		replier,
		func() zlink.RequestOp { return requester.Request(targetID) },
		func(poller *zlink.Poller, events []zlink.PollEvent, payload []byte) (bool, error) {
			err := perfcommon.SubmitSend(poller, events, requester.SendTo(targetID).Bytes(payload))
			return err == nil, err
		},
	)
	perfcommon.PrintSingleAutoHWMDetail(replierMon, cfg.pattern, cfg.transport, "replier", zlink.SocketTypeRouter, cfg.msgSize)
	perfcommon.PrintSingleAutoHWMDetail(requesterMon, cfg.pattern, cfg.transport, "requester", zlink.SocketTypeRouter, cfg.msgSize)
	return result
}
