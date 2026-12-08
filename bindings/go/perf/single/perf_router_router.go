package main

import (
	"context"
	"fmt"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

func runRouted(cfg benchmarkConfig, ctx *zlink.Context) perfcommon.Result {
	receiver, err := ctx.RouterSocket()
	perfcommon.Must(err)
	defer receiver.Close()

	clientID := zlink.NewRoutingIDString("CLIENT")
	if cfg.Pattern == "DEALER_ROUTER" || cfg.Pattern == "DEALER_ROUTER_REQREP" {
		dealer, err := ctx.DealerSocket()
		perfcommon.Must(err)
		defer dealer.Close()
		perfcommon.Must(dealer.SetRoutingID(clientID))
		connectSockets(cfg, receiver, dealer, "receiver", receiver)
		checkRoute(dealer.Send, receiver, clientID, "PING")
		if cfg.Pattern == "DEALER_ROUTER_REQREP" {
			return runReqRep(cfg, dealer, receiver, dealer.Request)
		}
		return runSocketOneWay(cfg, dealer.Send, receiver)
	}

	router, err := ctx.RouterSocket()
	perfcommon.Must(err)
	defer router.Close()
	serverID := zlink.NewRoutingIDString("SERVER")
	perfcommon.Must(receiver.SetRoutingID(serverID))
	perfcommon.Must(router.SetRoutingID(clientID))
	perfcommon.Must(receiver.SetMandatory(true))
	perfcommon.Must(router.SetMandatory(true))
	perfcommon.Must(router.SetConnectRoutingID(serverID))
	connectSockets(cfg, receiver, router, "receiver", receiver, router)

	checkRoute(func() zlink.SendOp { return router.SendTo(serverID) }, receiver, clientID, "PING")
	checkRoute(func() zlink.SendOp { return receiver.SendTo(clientID) }, router, serverID, "PONG")
	if cfg.Pattern == "ROUTER_ROUTER_REQREP" {
		return runReqRep(cfg, router, receiver, func() zlink.RequestOp { return router.Request(serverID) })
	}
	return runSocketOneWay(cfg, func() zlink.SendOp { return router.SendTo(serverID) }, receiver)
}

func checkRoute(send func() zlink.SendOp, receiver *zlink.RouterSocket, peer zlink.RoutingID, probe string) {
	requireSubmitted(send().Bytes([]byte(probe)).Submit(context.Background()))
	var received zlink.Received
	defer received.Close()
	ok, err := receiver.Recv(&received, zlink.RecvFlagsNone)
	perfcommon.Must(err)
	if !ok {
		perfcommon.Must(fmt.Errorf("single route probe %s timed out", probe))
	}
	part, err := received.SinglePartOrError()
	perfcommon.Must(err)
	if _, request := received.ReplyToken(); request || !received.RoutingID().Equal(peer) || string(part.Data()) != probe {
		perfcommon.Must(fmt.Errorf("unexpected single route probe %s from %s", probe, received.RoutingID().String()))
	}
}
