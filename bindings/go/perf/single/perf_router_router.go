package main

import (
	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

var senderID = zlink.NewRoutingIDString("SENDER")

func runRouted(cfg benchmarkConfig, ctx *zlink.Context) perfcommon.Result {
	receiver, err := ctx.RouterSocket()
	perfcommon.Must(err)
	defer receiver.Close()

	if cfg.Pattern == "DEALER_ROUTER" || cfg.Pattern == "DEALER_ROUTER_REQREP" {
		dealer, err := ctx.DealerSocket()
		perfcommon.Must(err)
		defer dealer.Close()
		perfcommon.Must(dealer.SetRoutingID(senderID))
		connectSockets(cfg, receiver, dealer, "receiver", receiver)

		if cfg.Pattern == "DEALER_ROUTER_REQREP" {
			return runReqRep(cfg, dealer, receiver, dealer.Request)
		}
		return runSocketOneWay(cfg, dealer.Send, receiver)
	}

	router, err := ctx.RouterSocket()
	perfcommon.Must(err)
	defer router.Close()
	serverID := zlink.NewRoutingIDString("RECEIVER")
	perfcommon.Must(receiver.SetRoutingID(serverID))
	perfcommon.Must(router.SetRoutingID(senderID))
	perfcommon.Must(router.SetMandatory(true))
	connectSockets(cfg, receiver, router, "receiver", receiver, router)

	if cfg.Pattern == "ROUTER_ROUTER_REQREP" {
		return runReqRep(cfg, router, receiver, func() zlink.RequestOp { return router.Request(serverID) })
	}
	return runSocketOneWay(cfg, func() zlink.SendOp { return router.SendTo(serverID) }, receiver)
}
