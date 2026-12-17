package main

import (
	"context"
	"fmt"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

const singlePubSubTopic = "bench"

func runPubSub(cfg benchmarkConfig, ctx *zlink.Context) perfcommon.Result {
	publisher, err := ctx.PubSocket()
	perfcommon.Must(err)
	defer publisher.Close()
	subscriber, err := ctx.SubSocket()
	perfcommon.Must(err)
	defer subscriber.Close()

	perfcommon.Must(publisher.SetNoDrop(perfcommon.EnvEnabled("PERF_SINGLE_PUBSUB_XPUB_NODROP", true)))
	perfcommon.Must(subscriber.SetSubscription(""))
	connectSockets(cfg, publisher, subscriber, "sender")
	perfcommon.PostReadySettle()

	var received zlink.TopicMessage
	defer received.Close()
	return runOneWay(cfg, subscriber.CommonOptions(), func(payload []byte) {
		ok, err := perfcommon.MeasurementParts(publisher.Publish(singlePubSubTopic), payload).Submit(context.Background())
		perfcommon.Must(err)
		if !ok {
			perfcommon.Must(fmt.Errorf("single publish BACKPRESSURED"))
		}
	}, func(flags zlink.RecvFlags) (bool, error) {
		ok, err := subscriber.Subscribe(&received, flags)
		if ok && (received.HasRoutingID() || received.Topic() != singlePubSubTopic) {
			return false, fmt.Errorf("invalid PUBSUB receive metadata")
		}
		return ok, err
	}, received.Parts)
}
