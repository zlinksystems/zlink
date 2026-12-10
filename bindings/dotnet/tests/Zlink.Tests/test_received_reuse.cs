using System.Linq;
using System.Text;
using System.Threading;
using Xunit;

namespace Systems.Zlink.Tests;

// #6848: a received part disposed through the public Dispose() while its
// Received envelope still references it must not be rented by another receive
// on the same thread. Cleaning up the old envelope would otherwise close the
// new owner's payload.
public sealed class test_received_reuse
{
    private const int TimeoutMs = 3000;

    [Theory]
    [InlineData(false, 1, 0, false)]
    [InlineData(false, 1, 0, true)]
    [InlineData(false, 3, 0, false)]
    [InlineData(false, 3, 255, true)]
    [InlineData(false, 1, 255, false)]
    [InlineData(true, 1, 0, false)]
    [InlineData(true, 1, 0, true)]
    [InlineData(true, 3, 0, false)]
    [InlineData(true, 3, 255, true)]
    [InlineData(true, 1, 255, false)]
    public void disposed_part_is_not_reused_before_its_envelope_is_cleaned(
        bool routed, int count, int prefill, bool cleanWithRecv)
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        Exception? failure = null;
        // A fresh thread starts with an empty thread-local wrapper pool.
        var thread = new Thread(() =>
        {
            try
            {
                Run(routed, count, prefill, cleanWithRecv);
            }
            catch (Exception ex)
            {
                failure = ex;
            }
        });
        thread.Start();
        thread.Join();
        if (failure != null)
            throw new Xunit.Sdk.XunitException(failure.ToString());
    }

    private static void Run(bool routed, int count, int prefill,
        bool cleanWithRecv)
    {
        using var context = Zlink.CreateContext();
        using var sender = context.CreateDealerSocket();
        sender.SetRoutingId(CoreTestSupport.RoutingIdUtf8("S"));
        using var receiverRouter = routed ? context.CreateRouterSocket() : null;
        using var receiverDealer = routed ? null : context.CreateDealerSocket();
        var endpoint = CoreTestSupport.NewEndpoint("inproc", "received-reuse");
        if (routed)
            receiverRouter!.Bind(endpoint);
        else
            receiverDealer!.Bind(endpoint);
        sender.Connect(endpoint);

        bool Recv(Received r, bool dontWait)
        {
            var flags = dontWait ? RecvFlags.DontWait : RecvFlags.None;
            return routed ? receiverRouter!.Recv(r, flags)
                : receiverDealer!.Recv(r, flags);
        }

        void Send(string tag, int parts)
        {
            var msgs = Enumerable.Range(0, parts).Select(i =>
                Message.From(Encoding.ASCII.GetBytes($"{tag}-{i}"))).ToList();
            var operation = sender.Send().Message(msgs[0]);
            for (var i = 1; i < parts; i++)
                operation.Message(msgs[i]);
            operation.Submit();
            foreach (var m in msgs)
                m.Dispose();
        }

        void RecvBlocking(Received r)
        {
            Assert.True(CoreTestSupport.WaitUntil(() => Recv(r, true),
                TimeoutMs));
        }

        if (prefill > 0)
        {
            using var filler = Received.Create();
            Send("F", prefill);
            RecvBlocking(filler);
            filler.Dispose(); // owner cleanup returns the wrappers to the pool
        }

        var a = Received.Create();
        Send("A", count);
        RecvBlocking(a);
        Assert.Equal(count, a.Parts.Count);
        a.Parts[count / 2].Dispose();

        using var b = Received.Create();
        Send("B", count);
        RecvBlocking(b);
        Assert.Equal(count, b.Parts.Count);

        if (cleanWithRecv)
            Assert.False(Recv(a, true));
        a.Dispose();

        for (var i = 0; i < count; i++)
            Assert.Equal($"B-{i}",
                Encoding.ASCII.GetString(b.Parts[i].ToArray()));
    }
}
