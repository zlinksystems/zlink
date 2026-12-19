using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.UnitTests;

public sealed class ReceiveClaimCostTests(Xunit.Abstractions.ITestOutputHelper output)
{
    [Theory]
    [InlineData(true, 1)]
    [InlineData(false, 1)]
    [InlineData(true, 64)]
    [InlineData(false, 64)]
    public async Task NodeClaimAllocatesOnlyItsRoutesAndClaimSizedList(bool request, int batchSize)
    {
        var node = DispatchProxy.Create<IMeshNode, ClaimedNode>();
        var source = (ClaimedNode)(object)node;
        using var frame = Message.From(Array.Empty<byte>());
        var replies = 0;
        Func<IReadOnlyList<Message>, SubmitResult>? reply = request
            ? _ =>
            {
                replies++;
                return SubmitResult.Ok;
            }
            : null;
        source.Record = new MeshReceiveRecord(
            request ? MeshRecordKind.NodeRequest : MeshRecordKind.NodeSend,
            MeshReadyDomains.Application,
            default,
            string.Empty,
            0,
            default,
            default,
            default,
            null,
            null,
            null,
            0,
            0,
            0,
            0,
            null,
            reply: reply,
            applicationPayloadView: new ZLinkMultipartPayloadView(frame, 0, default, default, null)
        );
        source.BatchSize = batchSize;
        await using var pump = new ZLinkMeshDispatchPump(node, new ZLinkMeshCompletionTable());
        TaskCompletionSource<(long Actual, long Baseline)>? completed = null;
        pump.SetNodeRouteHandler(
            (records, _) =>
            {
                var actual = GC.GetAllocatedBytesForCurrentThread() - source.StartBytes;
                var start = GC.GetAllocatedBytesForCurrentThread();
                var baseline = new List<ZLinkBackendRouteReceived>(batchSize);
                for (var index = 0; index < batchSize; index++)
                    baseline.Add(
                        new ZLinkBackendRouteReceived(
                            Array.Empty<Message>(),
                            default(RoutingId),
                            string.Empty,
                            null,
                            reply,
                            applicationPayloadView: source.Record.ApplicationPayloadView
                        )
                    );
                var expected = GC.GetAllocatedBytesForCurrentThread() - start;
                try
                {
                    Assert.Equal(source.ReceiveThread, Environment.CurrentManagedThreadId);
                    Assert.Equal(batchSize, records.Count);
                    foreach (var record in records)
                    {
                        Assert.Equal(request, record.CanReply);
                        if (request)
                            Assert.Equal(SubmitResult.Ok, record.Reply(Array.Empty<Message>()));
                        record.Dispose();
                    }
                    completed!.TrySetResult((actual, expected));
                }
                catch (Exception failure)
                {
                    completed!.TrySetException(failure);
                }
                GC.KeepAlive(baseline);
                return ValueTask.CompletedTask;
            }
        );
        pump.EnsureStarted();
        const int warmup = 128;
        const int iterations = 1000;
        var actualSamples = new List<long>();
        var baselineSamples = new List<long>();
        for (var index = 0; index < warmup; index++)
        {
            completed = new(TaskCreationOptions.RunContinuationsAsynchronously);
            source.Publish();
            await completed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        Assert.Equal(request ? batchSize * warmup : 0, replies);
        var beforeReplies = replies;
        for (var index = 0; index < iterations; index++)
        {
            completed = new(TaskCreationOptions.RunContinuationsAsynchronously);
            // A background GC can add per-thread allocation-counter noise to this sample.
            var collections = PerCallAllocation.CollectionCounts();
            source.Publish();
            var measured = await completed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            if (PerCallAllocation.CollectionCountsUnchanged(collections))
            {
                actualSamples.Add(measured.Actual);
                baselineSamples.Add(measured.Baseline);
            }
        }
        Assert.Equal(request ? batchSize * iterations : 0, replies - beforeReplies);
        var allocated = PerCallAllocation.MinWindow(actualSamples);
        var baselineBytes = PerCallAllocation.MinWindow(baselineSamples);
        output.WriteLine(
            $"request={request}, batchSize={batchSize}, claim={allocated}B, baseline={baselineBytes}B, excess={allocated - baselineBytes}B/window"
        );
        Assert.True(
            allocated == baselineBytes,
            $"claim={allocated}B, routes + claim-sized list={baselineBytes}B, excess={allocated - baselineBytes}B/window"
        );
    }

    [Fact]
    public async Task ClientServer_ServerRecv_UsesInlineRoutingIdWithoutExtraAllocation()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        router.Bind("tcp://127.0.0.1:0");
        var endpoint = router.Options.LastEndpoint!;

        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(endpoint)
        );
        await using var client = services.BuildServiceProvider();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            using var hello = await WaitForHelloAsync(router, TimeSpan.FromSeconds(5));
            var clientRid = hello.RoutingId;
            Assert.NotNull(clientRid);
            var admission = ZLinkClientServerControlProtocol.EncodeAdmission(
                new ZLinkClientServerControlProtocol.Admission(
                    "work",
                    RoutingId.From("inline-rid-server"),
                    1,
                    1,
                    100,
                    ZLinkFrameworkRuntimeState.Serving,
                    "plaintext",
                    1024 * 1024,
                    endpoint
                )
            );
            using (admission)
                hello.Reply().Message(admission).Submit();

            var transport = clientRuntime.GetClientServerClientRuntime("work");
            var readyDeadline = DateTime.UtcNow.AddSeconds(5);
            while (transport.ReadyCount == 0 && DateTime.UtcNow < readyDeadline)
                await Task.Delay(5);
            Assert.True(transport.ReadyCount > 0);

            using var baselineDealer = context.CreateDealerSocket();
            baselineDealer.SetRoutingId(RoutingId.From(Guid.NewGuid()));
            baselineDealer.Connect(endpoint);

            var pool = new ZLinkReceivedStoragePool();
            const int warmup = 16;
            const int measured = 256;
            var baselineMin = await MeasureRecvAsync(
                router,
                pool,
                async () =>
                {
                    using var msg = Message.From([1]);
                    await baselineDealer.Send().Message(msg).Async().EnsureAcceptedAsync();
                },
                warmup,
                measured
            );
            var routeClient = client.GetRequiredService<IZLinkRouteClient>();
            var clientMin = await MeasureRecvAsync(
                router,
                pool,
                () => routeClient.SendToChannel("work", new InlineRidPayload(1)).Async().AsTask(),
                warmup,
                measured
            );
            output.WriteLine(
                $"ClientServer RID size={clientRid!.Size}B, server recv min: baseline(16B)={baselineMin}B, client={clientMin}B, excess={clientMin - baselineMin}B"
            );
            Assert.True(
                clientMin == baselineMin,
                $"ClientServer RID size={clientRid.Size}B allocated {clientMin}B vs baseline 16B RID {baselineMin}B (excess={clientMin - baselineMin}B)."
            );
            Assert.InRange(clientRid.Size, 1, 16);
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
        }
    }

    private static async Task<Received> WaitForHelloAsync(IRouterSocket router, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            var received = Received.Create();
            if (router.Recv(received, RecvFlags.DontWait))
                return received;
            received.Dispose();
            await Task.Delay(5);
        }
        throw new TimeoutException("Did not receive ClientServer hello.");
    }

    private static async Task<long> MeasureRecvAsync(
        IRouterSocket router,
        ZLinkReceivedStoragePool pool,
        Func<Task> sendOne,
        int warmup,
        int measured
    )
    {
        var samples = new List<long>(measured);
        for (var i = 0; i < warmup + measured; i++)
        {
            await sendOne();
            var deadline = DateTime.UtcNow.AddSeconds(5);
            Received received;
            while (true)
            {
                received = pool.Rent();
                var collections = PerCallAllocation.CollectionCounts();
                var before = GC.GetAllocatedBytesForCurrentThread();
                if (router.Recv(received, RecvFlags.DontWait))
                {
                    _ = received.RoutingId;
                    var alloc = GC.GetAllocatedBytesForCurrentThread() - before;
                    if (i >= warmup && PerCallAllocation.CollectionCountsUnchanged(collections))
                        samples.Add(alloc);
                    pool.Return(received);
                    break;
                }
                pool.Return(received);
                if (DateTime.UtcNow >= deadline)
                    throw new TimeoutException("Did not receive expected record.");
                await Task.Delay(1);
            }
        }
        Assert.NotEmpty(samples);
        return samples.Min();
    }

    private sealed record InlineRidPayload(int Value);

    private class ClaimedNode : DispatchProxy
    {
        internal MeshReceiveRecord Record;
        internal int BatchSize;
        internal long StartBytes;
        internal int ReceiveThread;
        private int _pending;
        private Func<MeshReadyDomains, MeshReadyDomains>? _ready;

        internal void Publish()
        {
            Interlocked.Exchange(ref _pending, 1);
            _ready!(MeshReadyDomains.Application);
        }

        protected override object? Invoke(MethodInfo? method, object?[]? arguments)
        {
            switch (method!.Name)
            {
                case nameof(IMeshNode.SetReadyHandler):
                    _ready = (Func<MeshReadyDomains, MeshReadyDomains>?)arguments![0];
                    return null;
                case nameof(IMeshNode.DrainReadyAsync):
                    if (Interlocked.Exchange(ref _pending, 0) != 0)
                        ((MeshReadyBatch)arguments![1]!).Add(
                            new(
                                MeshOwnerKind.Node,
                                MeshReadyDomains.Application,
                                string.Empty,
                                default
                            ),
                            new MeshClaim { Receiver = Receive }
                        );
                    return ValueTask.FromResult(false);
                case nameof(IMeshNode.CloseSubmissions):
                    return null;
                default:
                    throw new NotSupportedException(method.Name);
            }
        }

        private ValueTask<bool> Receive(MeshReceiveBatch batch, RecvFlags flags)
        {
            for (var index = 0; index < BatchSize; index++)
                batch.Add(Record, Array.Empty<Message>());
            ReceiveThread = Environment.CurrentManagedThreadId;
            StartBytes = GC.GetAllocatedBytesForCurrentThread();
            return ValueTask.FromResult(true);
        }
    }
}
