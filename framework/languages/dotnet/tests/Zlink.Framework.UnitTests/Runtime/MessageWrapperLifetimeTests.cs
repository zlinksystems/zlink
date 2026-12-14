using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class MessageWrapperLifetimeTests(Xunit.Abstractions.ITestOutputHelper output)
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Finalizer_detector_distinguishes_leaked_and_closed_wrappers(bool dispose)
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                GetType(),
                nameof(Finalizer_detector_distinguishes_leaked_and_closed_wrappers)
            )
        )
            return;
        using var probe = new MessageFinalizerProbe();
        var count = await probe.CountAsync(() =>
        {
            MessageFinalizerProbe.CreateMessages(dispose);
            return Task.CompletedTask;
        });
        output.WriteLine($"dispose={dispose}; finalizers={count}");
        Assert.Equal(dispose ? 0 : 16, count);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public async Task Fallback_terminal_closes_wrapper(bool cancel, bool reject)
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                GetType(),
                nameof(Fallback_terminal_closes_wrapper)
            )
        )
            return;
        using var probe = new MessageFinalizerProbe();
        var count = await probe.CountAsync(async () =>
        {
            using var cancellation = new CancellationTokenSource();
            if (cancel)
                cancellation.Cancel();
            var stream = new FallbackStream(reject);
            for (var index = 0; index < 16; index++)
            {
                var submit = () =>
                    ZLinkSessionStreamTransport.SubmitAsync(
                        stream,
                        Message.From("fallback"),
                        cancellation.Token
                    );
                if (cancel)
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(submit);
                else if (reject)
                    await Assert.ThrowsAsync<ZlinkSubmitException>(submit);
                else
                    await submit();
            }
        });
        output.WriteLine($"cancel={cancel}; reject={reject}; finalizers={count}");
        Assert.Equal(0, count);
    }

    [Fact]
    public async Task Empty_actor_join_fallback_closes_its_wrapper()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                GetType(),
                nameof(Empty_actor_join_fallback_closes_its_wrapper)
            )
        )
            return;
        using var probe = new MessageFinalizerProbe();
        var count = await probe.CountAsync(() =>
        {
            for (var index = 0; index < 16; index++)
            {
                using var batch = new MeshReceiveBatch();
                batch.Add(
                    new MeshReceiveRecord(
                        MeshRecordKind.ActorRequest,
                        MeshReadyDomains.Application,
                        RoutingId.From("join-source"),
                        "spot",
                        1,
                        new ActorRef("actor", 1, "mesh", RoutingId.From("owner")),
                        new MeshOperationId(1, 1),
                        MeshOperationKind.ActorRequest,
                        channelName: null,
                        topic: null,
                        applicationMetadata: null,
                        partOffset: 0,
                        partCount: 0,
                        terminalResult: 0,
                        failureErrno: 0,
                        kindData: null
                    ),
                    Array.Empty<Message>()
                );
                using var request = ZLinkMeshRecordAdapters.ToActorJoinRequest(batch, 0, batch[0]);
                Assert.Same(request.Message, Assert.Single(request.Parts));
                Assert.True(request.Message.IsEmpty);
            }
            return Task.CompletedTask;
        });
        output.WriteLine($"empty actor join finalizers={count}");
        Assert.Equal(0, count);
    }

    [Fact]
    public async Task Partial_creation_failure_rolls_back_every_created_wrapper()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                GetType(),
                nameof(Partial_creation_failure_rolls_back_every_created_wrapper)
            )
        )
            return;
        using var probe = new MessageFinalizerProbe();
        var count = await probe.CountAsync(() =>
        {
            for (var attempt = 0; attempt < 16; attempt++)
            {
                var created = new List<Message>();
                var failure = new InvalidOperationException("partial-creation");
                Assert.Same(
                    failure,
                    Assert.Throws<InvalidOperationException>(() =>
                        ZLinkRawRouterServicePort.CreateMessages(
                            new[] { 0, 1, 2 },
                            index =>
                            {
                                if (index == 2)
                                    throw failure;
                                var part = Message.From("part");
                                created.Add(part);
                                return part;
                            }
                        )
                    )
                );
                Assert.Equal(2, created.Count);
                Assert.All(created, part => Assert.True(MessageTestAssertions.IsDisposed(part)));
            }
            return Task.CompletedTask;
        });
        output.WriteLine($"partial creation rollback finalizers={count}");
        Assert.Equal(0, count);
    }

    [Fact]
    public async Task Disposed_binding_receive_wrapper_is_finalized_when_its_pool_thread_exits()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                GetType(),
                nameof(Disposed_binding_receive_wrapper_is_finalized_when_its_pool_thread_exits)
            )
        )
            return;
        using var probe = new MessageFinalizerProbe();
        var count = await probe.CountAsync(() =>
        {
            Exception? failure = null;
            var receiver = new Thread(() =>
            {
                try
                {
                    using var context = Systems.Zlink.Zlink.CreateContext();
                    using var server = context.CreateRouterSocket();
                    using var client = context.CreateRouterSocket();
                    using var poller = Systems.Zlink.Zlink.CreatePoller();
                    var target = RoutingId.From("pool-target");
                    server.SetRoutingId(target);
                    client.SetRoutingId(RoutingId.From("pool-source"));
                    server.Options.ReceiveTimeout = TimeSpan.FromSeconds(5);
                    var endpoint = $"inproc://pool-control-{Guid.NewGuid():N}";
                    server.Bind(endpoint);
                    poller.Add(client, PollEventFlags.PollRoute, 1);
                    client.Connect(endpoint);
                    var events = new PollEvent[1];
                    while (client.RoutesSnapshot().Count == 0)
                        Assert.True(poller.Wait(events, TimeSpan.FromSeconds(5)) > 0);
                    using var sent = Message.From("pooled-receive");
                    client.Send(target).Message(sent).Submit();
                    using var received = Received.Create();
                    Assert.True(server.Recv(received));
                    Assert.Equal(
                        "pooled-receive",
                        System.Text.Encoding.UTF8.GetString(
                            received.SinglePartOrThrow().AsReadOnlySpan()
                        )
                    );
                }
                catch (Exception error)
                {
                    failure = error;
                }
            });
            receiver.Start();
            Assert.True(receiver.Join(TimeSpan.FromSeconds(10)));
            Assert.Null(failure);
            return Task.CompletedTask;
        });
        output.WriteLine($"disposed binding receive pool on thread exit finalizers={count}");
        Assert.Equal(1, count);
    }

    [Fact]
    public async Task Raw_request_terminal_closes_wrapper()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                GetType(),
                nameof(Raw_request_terminal_closes_wrapper)
            )
        )
            return;
        using var probe = new MessageFinalizerProbe();
        var count = await probe.CountAsync(() =>
            new DirectRequestWaitCostTests().Direct_request_only_awaits_for_reply_observation()
        );
        output.WriteLine($"raw request finalizers={count}");
        Assert.Equal(0, count);
    }

    private sealed class FallbackStream(bool reject) : IZLinkStream
    {
        public string SessionId => "fallback";
        public RoutingId? RoutingId => null;
        public string? LocalAddr => null;
        public string? RemoteAddr => null;

        public bool Write(ZLinkMessage payload, SendFlags flags = SendFlags.None) => !reject;

        public ValueTask CloseAsync() => ValueTask.CompletedTask;
    }
}

public sealed partial class EntrySpotActorDispatchTests
{
    [Fact]
    public async Task Durable_activation_metadata_failure_closes_wrappers()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                GetType(),
                nameof(Durable_activation_metadata_failure_closes_wrappers)
            )
        )
            return;
        // The golden recovery record was re-encoded with protoc to duplicate a
        // metadata key. The envelope length and CRC-32C were computed independently.
        var malformed = Convert.FromHexString(
            "5a4c4941020000000000b20a0673706f742d31120571756573741a046d61696e2206746172676574290700000000000000320c64657363726970746f722d39"
                + "3a06736f757263654103000000000000004a05656e74727950035a0b09000000000000000010096202080b6880d095ffbc31721f0a0c0a0574726163651203616263"
                + "0a0f0a05747261636512067365636f6e647a1f0a0b71756573742e737461727412106170706c69636174696f6e2f6a736f6e8201077b2278223a317dea61867f"
        );
        using var probe = new MessageFinalizerProbe();
        var count = await probe.CountAsync(() =>
        {
            for (var index = 0; index < 16; index++)
            {
                var error = Assert.Throws<InvalidDataException>(() =>
                    ZLinkInstanceActivationRecoveryCodec.Decode(malformed)
                );
                Assert.Contains(
                    "metadata-frame-items-order",
                    error.Message,
                    StringComparison.Ordinal
                );
            }
            return Task.CompletedTask;
        });
        Assert.Equal(0, count);
    }
}
