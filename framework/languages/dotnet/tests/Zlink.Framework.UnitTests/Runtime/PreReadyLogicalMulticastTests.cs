using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed class PreReadyLogicalMulticastTests
{
    private const string MeshName = "pre-ready";
    private const string Topic = "events";
    private const string SpotId = "pre-ready-spot";
    private const string PublishedMessage = "retained";
    private const string InitializationFailureMessage = "initialization failed";
    private const string ReadyStoreFailureMessage = "Ready store failed";
    private static readonly TimeSpan Hang = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(false, Outcome.Accept, ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(true, Outcome.Accept, ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(false, Outcome.Reject, ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(true, Outcome.InitializeFailure, ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(true, Outcome.StoreFailure, ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(false, Outcome.Accept, ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(true, Outcome.Accept, ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(false, Outcome.Reject, ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(true, Outcome.InitializeFailure, ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(true, Outcome.StoreFailure, ZLinkUserSpotExecutionMode.PerActor)]
    public async Task Matched_publish_waits_for_Ready_or_is_disposed(
        bool holdInitialize,
        Outcome outcome,
        ZLinkUserSpotExecutionMode executionMode
    )
    {
        var probe = new Probe(holdInitialize, outcome);
        var store = new ReadyStore(probe);
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(store);
            options.AddRelocationStore(new InMemoryRelocationStore());
            var mesh = options.AddRouteMesh(MeshName).Listen("tcp://127.0.0.1:0");
            mesh.Channel(MeshName).Server();
            mesh.Objects()
                .Server()
                .AddSpotFactory<CreatingSpot>(
                    "pre-ready-spot-type",
                    factory => factory.ExecutionMode(executionMode).RecreateOnRelocation()
                );
        });
        await using var provider = services.BuildServiceProvider();
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var node = Assert.IsType<ZLinkBackendSpotNodeWrapper>(
            runtime.GetSpotNodeRuntime(MeshName).Node
        );
        var creation = runtime.GetOrCreateAsync<CreatingSpot>(SpotId).AsTask();
        try
        {
            await probe.Entered.Task.WaitAsync(Hang);
            var mailbox = node.Pump.RegisterSpot(SpotId);
            await provider
                .GetRequiredService<IZLinkSpotPublisherClient>()
                .Publish(MeshName, Topic, PublishedMessage)
                .Async();
            Assert.True(SpinWait.SpinUntil(() => !mailbox.Subscriptions.IsEmpty, Hang));
            Assert.True(mailbox.Subscriptions.TryPeek(out var retained));
            var parts = retained!.Parts.ToArray();
            var admission = retained.ApplicationJobAdmission;
            Assert.NotNull(admission);
            Assert.NotEmpty(parts);
            Assert.Equal(0, probe.Handled);
            probe.Release.TrySetResult();

            if (outcome is Outcome.Accept or Outcome.StoreFailure)
            {
                await probe.StoreEntered.Task.WaitAsync(Hang);
                // Initialization has completed, but the Location Store has not committed Ready.
                Assert.Equal(0, probe.Handled);
                probe.StoreRelease.TrySetResult();
            }

            if (outcome == Outcome.InitializeFailure)
            {
                var failure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    creation.WaitAsync(Hang)
                );
                Assert.Equal(InitializationFailureMessage, failure.Message);
            }
            else if (outcome == Outcome.StoreFailure)
            {
                var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    creation.WaitAsync(Hang)
                );
                Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
                Assert.Contains(ReadyStoreFailureMessage, failure.ToString());
            }
            else
            {
                var result = await creation.WaitAsync(Hang);
                Assert.Equal(
                    outcome == Outcome.Accept
                        ? ZLinkSpotCreateState.Created
                        : ZLinkSpotCreateState.Rejected,
                    result.State
                );
            }

            if (outcome == Outcome.Accept)
            {
                Assert.Equal(PublishedMessage, await probe.Delivered.Task.WaitAsync(Hang));
                Assert.Equal(1, probe.Handled);
            }
            else
                Assert.Equal(0, probe.Handled);
            Assert.True(
                SpinWait.SpinUntil(
                    () => mailbox.Subscriptions.IsEmpty && admission.IsReleased,
                    Hang
                )
            );
            Assert.True(
                SpinWait.SpinUntil(() => parts.All(MessageTestAssertions.IsDisposed), Hang)
            );
            if (outcome == Outcome.Accept)
            {
                await provider
                    .GetRequiredService<IZLinkSpotPublisherClient>()
                    .Publish(MeshName, Topic, PublishedMessage)
                    .Async();
                Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref probe.Handled) == 2, Hang));
                Assert.Equal(2, probe.Handled);
            }
        }
        finally
        {
            probe.Release.TrySetResult();
            probe.StoreRelease.TrySetResult();
            try
            {
                await creation.WaitAsync(Hang);
            }
            catch (ZLinkFrameworkException) { }
            catch (InvalidOperationException) when (outcome == Outcome.InitializeFailure) { }
            await hosted.StopAsync(CancellationToken.None).WaitAsync(Hang);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Publish_metadata_reaches_the_subscriber(bool fromAnotherNode)
    {
        var probe = new Probe(holdInitialize: false, Outcome.Accept);
        probe.Release.TrySetResult();
        await using var subscriber = await SubscriberHost.StartAsync(probe);
        await subscriber.Runtime.GetOrCreateAsync<CreatingSpot>(SpotId).AsTask().WaitAsync(Hang);
        await using var otherNode = fromAnotherNode
            ? await SubscriberHost.StartAsync(probe, connectTo: subscriber)
            : null;
        if (otherNode is not null)
            Assert.True(
                SpinWait.SpinUntil(
                    () =>
                        otherNode.Node.MeshStatus().AdmittedPeerCount == 1
                        && subscriber.Node.MeshStatus().AdmittedPeerCount == 1,
                    Hang
                )
            );
        var publisher = (
            otherNode ?? subscriber
        ).Services.GetRequiredService<IZLinkSpotPublisherClient>();

        await PublishAsync(call => call.Metadata("tenant", "blue").Metadata("note", "파랑"));
        await PublishAsync(call =>
            call.Metadata(
                new ZLinkMessageMetadata(
                    new Dictionary<string, string> { ["tenant"] = "green", ["trace"] = "42" }
                )
            )
        );
        await PublishAsync(static call => call);

        Assert.Equal(
            new[] { "[note=파랑][tenant=blue]", "[tenant=green][trace=42]", "" },
            probe.Metadata.ToArray()
        );

        // The next publish starts after the handler ran, so the order of the results is fixed.
        async Task PublishAsync(Func<IZLinkPublishCall, IZLinkPublishCall> configure)
        {
            var handled = Volatile.Read(ref probe.Handled);
            await configure(publisher.Publish(MeshName, Topic, PublishedMessage)).Async();
            Assert.True(
                SpinWait.SpinUntil(() => Volatile.Read(ref probe.Handled) == handled + 1, Hang)
            );
        }
    }

    private sealed class SubscriberHost(ServiceProvider services) : IAsyncDisposable
    {
        internal IServiceProvider Services => services;

        internal ZLinkFrameworkRuntime Runtime =>
            services.GetRequiredService<ZLinkFrameworkRuntime>();

        internal IZLinkBackendSpotNode Node => Runtime.GetMeshNodeRuntime(MeshName).Node;

        private IHostedService Hosted =>
            services
                .GetServices<IHostedService>()
                .Single(service => service is ZLinkFrameworkHostedService);

        internal static async Task<SubscriberHost> StartAsync(
            Probe probe,
            SubscriberHost? connectTo = null
        )
        {
            var services = new ServiceCollection();
            services.AddSingleton(probe);
            services.AddZLinkFramework(options =>
            {
                options.AddLocationStore(new ZLinkInMemoryProviderLocationStore());
                options.AddRelocationStore(new InMemoryRelocationStore());
                var mesh = options.AddRouteMesh(MeshName).Listen("tcp://127.0.0.1:0");
                mesh.Channel(MeshName).Server();
                mesh.Objects()
                    .Server()
                    .AddSpotFactory<CreatingSpot>(
                        "pre-ready-spot-type",
                        static factory => factory.RecreateOnRelocation()
                    );
                if (connectTo is not null)
                    mesh.PeerConnections.Connect(
                        connectTo.Node.RoutingId,
                        Assert.IsType<string>(connectTo.Node.MeshStatus().LocalEndpoint)
                    );
            });
            var host = new SubscriberHost(services.BuildServiceProvider());
            await host.Hosted.StartAsync(CancellationToken.None);
            return host;
        }

        public async ValueTask DisposeAsync()
        {
            await Hosted.StopAsync(CancellationToken.None).WaitAsync(Hang);
            await services.DisposeAsync();
        }
    }

    public enum Outcome
    {
        Accept,
        Reject,
        InitializeFailure,
        StoreFailure,
    }

    private sealed class Probe(bool holdInitialize, Outcome outcome)
    {
        internal bool HoldInitialize => holdInitialize;
        internal Outcome Outcome => outcome;
        internal TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource StoreEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource StoreRelease { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource<string> Delivered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal ConcurrentQueue<string> Metadata { get; } = new();
        internal int Handled;

        internal async ValueTask HoldAsync()
        {
            Entered.TrySetResult();
            await Release.Task;
        }
    }

    private sealed class CreatingSpot(IZLinkSpotContext context, Probe probe) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure() =>
            Context.Handlers.AddSubscribe<SubscriptionHandler>(MeshName, Topic);

        public async ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            if (!probe.HoldInitialize)
                await probe.HoldAsync();
            return probe.Outcome == Outcome.Reject
                ? ZLinkSpotCreateResponse.Reject()
                : ZLinkSpotCreateResponse.Accept();
        }

        public async ValueTask OnInitializeAsync(CancellationToken cancellationToken)
        {
            if (probe.HoldInitialize)
                await probe.HoldAsync();
            if (probe.Outcome == Outcome.InitializeFailure)
                throw new InvalidOperationException(InitializationFailureMessage);
        }
    }

    private sealed class SubscriptionHandler(Probe probe)
        : IZLinkSpotSubscriptionHandler<CreatingSpot, string>
    {
        public ValueTask HandleAsync(
            CreatingSpot spot,
            string message,
            ZLinkPublishMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.Metadata.Enqueue(
                string.Concat(
                    context
                        .Metadata.Values.OrderBy(static pair => pair.Key, StringComparer.Ordinal)
                        .Select(static pair => $"[{pair.Key}={pair.Value}]")
                )
            );
            Interlocked.Increment(ref probe.Handled);
            probe.Delivered.TrySetResult(message);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class ReadyStore(Probe probe) : IZLinkLocationStore
    {
        private readonly IZLinkLocationStore _inner = new ZLinkInMemoryProviderLocationStore();
        private int _readyWrites;

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => _inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => _inner.ScanAsync(request, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (
                probe.Release.Task.IsCompleted
                && request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .Any(put => put.Key.Value.Contains(SpotId, StringComparison.Ordinal))
                && Interlocked.Increment(ref _readyWrites) == 1
            )
            {
                probe.StoreEntered.TrySetResult();
                await probe.StoreRelease.Task.WaitAsync(cancellationToken);
                // Location runtime §7: indeterminate write failures are verified and resubmitted.
                // Inject a terminal Store failure to exercise retained-publish disposal on failure.
                if (probe.Outcome == Outcome.StoreFailure)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.DataLost,
                        ReadyStoreFailureMessage
                    );
            }
            return await _inner.WriteAsync(request, cancellationToken);
        }
    }
}
