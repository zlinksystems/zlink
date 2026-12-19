using SampleCommon;
using Systems.Zlink;

internal static class Program
{
    private static void Main(string[] args)
    {
        // --8<-- [start:doc]
        if (!SampleSupport.IsNativeAvailable())
            return;

        const string topic = "prices";
        const string payload = "101.25";
        using var ctx = Zlink.CreateContext();
        using var publisher = ctx.CreateXPubSocket();
        using var subscriber = ctx.CreateSubSocket();
        string endpoint = SampleSupport.NewEndpoint("tcp", "sample");
        using var publisherMonitor = publisher.MonitorOpen(SocketEvent.ConnectionReady);
        using var subscriberMonitor = subscriber.MonitorOpen(SocketEvent.ConnectionReady);
        publisher.Bind(endpoint);
        subscriber.SetSubscription(topic);
        subscriber.Connect(endpoint);
        SampleSupport.WaitConnected(publisherMonitor, subscriberMonitor);

        var subscription = new SubscriptionEvent();
        if (!publisher.ReceiveSubscriptionEvent(subscription) ||
            !subscription.Subscribed || subscription.Topic != topic)
            throw new InvalidOperationException("Expected an XPUB subscribe event for " + topic);

        using (Message message = Message.From(payload))
            publisher.Publish(topic).Message(message).Submit();

        using var received = new TopicMessage();
        if (!subscriber.Subscribe(received))
            throw new InvalidOperationException("No pubsub delivery");
        string value = received.SinglePartOrThrow().GetString();
        SampleSupport.EnsureEqual(topic, received.Topic, "topic");
        SampleSupport.EnsureEqual(payload, value, "payload");
        Console.WriteLine(
            $"[pubsub/recv] publish: \"{topic}/{payload}\" -> subscribe: \"{received.Topic}/{value}\"");
        // --8<-- [end:doc]
    }
}
