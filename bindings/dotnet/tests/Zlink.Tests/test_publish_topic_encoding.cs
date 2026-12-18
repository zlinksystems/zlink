// SPDX-License-Identifier: MPL-2.0

using Xunit;

namespace Systems.Zlink.Tests;

public sealed class test_publish_topic_encoding
{
    [Theory]
    [InlineData(1, SendFlags.None)]
    [InlineData(2, SendFlags.DontWait)]
    public void publish_preserves_topic_and_part_bytes(int partCount, SendFlags flags)
    {
        using var context = Zlink.CreateContext();
        using var publisher = context.CreateXPubSocket();
        using var subscriber = context.CreateSubSocket();
        subscriber.Options.ReceiveTimeout = TimeSpan.FromSeconds(2);
        var endpoint = CoreTestSupport.NewEndpoint("inproc", "publish-topic-bytes");
        publisher.Bind(endpoint);
        subscriber.Connect(endpoint);
        subscriber.SetSubscription(string.Empty);
        var subscription = new SubscriptionEvent();
        Assert.True(CoreTestSupport.WaitUntil(
            () => publisher.ReceiveSubscriptionEvent(subscription, RecvFlags.DontWait),
            2000));
        Assert.True(subscription.Subscribed);

        using var received = new TopicMessage();
        foreach (string topic in new[]
        {
            "한글/🙂", new string('é', 127) + "a", new string('é', 128),
            new string('x', 256), string.Empty, "short",
        })
        {
            using var first = Message.From("header"u8);
            using var second = Message.From("body"u8);
            var operation = publisher.Publish(topic).Message(first).Flags(flags);
            if (partCount == 2)
                operation.Message(second);
            operation.Submit();

            Assert.True(subscriber.Subscribe(received));
            Assert.Equal(topic, received.Topic);
            Assert.Equal(partCount, received.Parts.Count);
            Assert.Equal("header", received.Parts[0].GetString());
            if (partCount == 2)
                Assert.Equal("body", received.Parts[1].GetString());
        }

        using var rejected = Message.From("retained"u8);
        using var tail = Message.From("tail"u8);
        var invalid = publisher.Publish("embedded\0nul").Message(rejected).Flags(flags);
        if (partCount == 2)
            invalid.Message(tail);
        Assert.Throws<ArgumentException>("topic", () => invalid.Submit());
        Assert.Equal("retained", rejected.GetString());
        Assert.Equal("tail", tail.GetString());
        Assert.False(subscriber.Subscribe(received, RecvFlags.DontWait));
    }

    [Theory]
    [InlineData(1, SendFlags.None)]
    [InlineData(1, SendFlags.DontWait)]
    [InlineData(2, SendFlags.None)]
    [InlineData(2, SendFlags.DontWait)]
    public void short_topic_submit_does_not_allocate_topic_array(int partCount,
        SendFlags flags)
    {
        using var context = Zlink.CreateContext();
        using var publisher = context.CreatePubSocket();
        publisher.Bind(CoreTestSupport.NewEndpoint("inproc", "publish-topic-alloc"));

        using var warmup = Message.From("warmup"u8);
        using var warmupTail = Message.From("tail"u8);
        var warmupOperation = publisher.Publish("bench").Message(warmup).Flags(flags);
        if (partCount == 2)
            warmupOperation.Message(warmupTail);
        warmupOperation.Submit();

        const int count = 32;
        var operations = new PublishSubmitOperation[count];
        var parts = new Message[count * partCount];
        for (int i = 0; i < count; i++)
        {
            var first = parts[i * partCount] = Message.From("payload"u8);
            var operation = publisher.Publish("bench").Message(first).Flags(flags);
            if (partCount == 2)
                operation.Message(parts[i * partCount + 1] = Message.From("tail"u8));
            operations[i] = operation;
        }

        try
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            foreach (var operation in operations)
                operation.Submit();
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

            // The two-part builder still allocates its list view and the
            // multipart boundary copies the two references to an array.
            long partAssemblyBytes = partCount == 2 ? 72L * count : 0;
            Assert.InRange(allocated, 0, partAssemblyBytes);
        }
        finally
        {
            Zlink.MultipartClose(parts);
        }
    }
}
