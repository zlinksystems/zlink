using System.Diagnostics;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Codecs;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class SendRequestCostTests(ITestOutputHelper output)
{
    private const int Iterations = 1000;
    private static readonly TimeSpan Budget = TimeSpan.FromSeconds(1);
    private static readonly Probe Payload = new();
    private static readonly byte[] Body = new byte[1024];
    private static readonly IReadOnlyDictionary<string, string> Metadata = new Dictionary<
        string,
        string
    >
    {
        ["key"] = "value",
    };
    private static readonly IReadOnlyList<Message> ReplyParts = [];
    private static readonly Task<IReadOnlyList<Message>> Reply = Task.FromResult(ReplyParts);

    [Fact]
    public async Task Channel_send_constructs_one_header_before_serialization()
    {
        var serializer = new PreambleSerializer();
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect("tcp://127.0.0.1:1")
        );
        await using var provider = services.BuildServiceProvider();
        var registration = provider.GetRequiredService<ZLinkFrameworkRegistration>();
        registration.Codecs.AddSerializer(
            "application/x-cost",
            serializer,
            static type => type == typeof(Probe)
        );
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var activation = new Activation(runtime.Flow, registration.Codecs);
        activation.OutboundEndpoint = new ZLinkSpotOutboundEndpoint(activation, null!, runtime);

        // Stop in the serializer so the measured interval contains only the
        // call's header preparation, without a transport or exception allocation.
        for (var index = 0; index < 128; index++)
            await ObservePreamble();
        var actualSamples = new List<long>();
        var baselineSamples = new List<long>();
        for (var index = 0; index < Iterations; index++)
        {
            var collection = Collections();
            var thread = Environment.CurrentManagedThreadId;
            var measured = await ObservePreamble();
            var started = GC.GetAllocatedBytesForCurrentThread();
            GC.KeepAlive(
                new ZLinkEnvelopeHeader(
                    ZLinkMessageKind.Command,
                    "work",
                    nameof(Probe),
                    ZLinkEnvelopeCodec.DefaultContentType,
                    null,
                    null,
                    null,
                    null,
                    null
                )
                {
                    Metadata = ZLinkMessageMetadata.Empty.Values,
                }
            );
            var control = GC.GetAllocatedBytesForCurrentThread() - started;
            if (collection != Collections() || thread != Environment.CurrentManagedThreadId)
                continue;
            actualSamples.Add(measured);
            baselineSamples.Add(control);
        }
        Assert.NotEmpty(actualSamples);
        var actual = PerCallAllocation.MinWindow(actualSamples);
        var baseline = PerCallAllocation.MinWindow(baselineSamples);
        output.WriteLine(
            $"channel send preamble {actual} B/window; single header {baseline} B/window; accepted {actualSamples.Count}"
        );
        Assert.Equal(baseline, actual);

        async ValueTask<long> ObservePreamble()
        {
            var call = new ZLinkCurrentSpotSendCall<Probe>(activation, "work", Payload);
            serializer.Started = GC.GetAllocatedBytesForCurrentThread();
            var pending = call.Async();
            var allocated = serializer.Allocated;
            await Assert.ThrowsAsync<ProbeEnd>(() => pending.AsTask());
            return allocated;
        }
    }

    [Theory]
    [InlineData("packet{literal}", "Node request failed for 'packet{literal}'.")]
    [InlineData(null, "literal {unformatted} error")]
    public void Reply_error_formats_only_an_explicit_argument(string? packet, string expected)
    {
        using var encoded = ZLinkEnvelopeCodec.EncodeHeader(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Error,
                "work",
                nameof(Probe),
                ZLinkEnvelopeCodec.DefaultContentType,
                "request",
                null,
                null,
                "protocol_error",
                null
            )
        );
        var error = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkEnvelopeReplyDecoder.Decode<Probe>(
                new ZLinkMultipartPayloadView([encoded]),
                "empty",
                packet is null ? expected : "Node request failed for '{0}'.",
                null,
                errorMessageArgument: packet
            )
        );
        Assert.Equal(expected, error.Message);
    }

    [Fact]
    public void Header_initialization_keeps_metadata_and_the_wire_payload()
    {
        var header = ZLinkClientCallCodec.CreateEnvelope(
            TimeProvider.System,
            ZLinkMessageKind.Command,
            "work",
            nameof(Probe),
            metadata: Metadata
        );
        Assert.Same(Metadata, header.Metadata);
        using var encoded = ZLinkEnvelopeCodec.EncodeHeader(header);
        var decoded = ZLinkEnvelopeCodec.DecodeHeader([encoded]);
        Assert.Equal("value", decoded.Metadata!["key"]);
    }

    [Fact]
    public async Task Successful_raw_submission_does_not_format_a_failure_or_allocate_a_callback()
    {
        for (var index = 0; index < 128; index++)
            await OptimizedRaw(42);
        var actual = await PerCallAllocation.MinWindowAsync(
            async () => Assert.Same(ReplyParts, await OptimizedRaw(42)),
            Iterations
        );
        var runtime = await PerCallAllocation.MinWindowAsync(
            async () => Assert.Same(ReplyParts, await ValueTask.FromResult(ReplyParts)),
            Iterations
        );
        Assert.Equal(runtime, actual);
    }

    [Theory]
    [InlineData(null, "Node request failed for 'Probe'.")]
    [InlineData("remote failure", "remote failure")]
    public void Lazy_reply_failure_keeps_remote_and_fallback_messages(
        string? remoteMessage,
        string expected
    )
    {
        using var encoded = ZLinkEnvelopeCodec.EncodeHeader(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Error,
                "work",
                nameof(Probe),
                ZLinkEnvelopeCodec.DefaultContentType,
                "request",
                null,
                null,
                "protocol_error",
                remoteMessage
            )
        );
        var error = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkEnvelopeReplyDecoder.Decode<Probe>(
                new ZLinkMultipartPayloadView([encoded]),
                "empty",
                "Node request failed for '{0}'.",
                null,
                errorMessageArgument: nameof(Probe)
            )
        );
        Assert.Equal(expected, error.Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Stateful_raw_submission_preserves_submit_and_completion_failures(
        bool completion
    )
    {
        var failure = new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected);
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await ZLinkRawRequestSubmitter.SubmitAsync(
                (Completion: completion, Failure: failure),
                Array.Empty<Message>(),
                static (state, _, _, _) =>
                    state.Completion
                        ? Task.FromException<IReadOnlyList<Message>>(state.Failure)
                        : throw state.Failure,
                Budget,
                static (_, result) => $"ClientServer request failed for 'work': {result}.",
                CancellationToken.None
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        Assert.Contains("ClientServer request failed for 'work': NotConnected.", error.Message);
        Assert.Same(failure, error.InnerException);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task Readiness_wait_observes_caller_and_shutdown_cancellation(
        bool shutdown,
        bool preCancelled
    )
    {
        using var caller = new CancellationTokenSource();
        using var stop = new CancellationTokenSource();
        var errors = new ZLinkRuntimeErrorSink();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            stop.Token,
            errors,
            new ZLinkRuntimeTaskRunner(errors, stop.Token)
        );
        var cancel = shutdown ? stop : caller;
        if (preCancelled)
            cancel.Cancel();
        var pending = client.RequestRecordAsync(new Message(0), Budget, caller.Token).AsTask();
        if (!preCancelled)
        {
            Assert.False(pending.IsCompleted);
            cancel.Cancel();
        }
        if (shutdown)
        {
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => pending);
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
        }
        else
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending);
        var send = client.SendRecordAsync(new Message(0), caller.Token);
        Assert.Equal(ZLinkOneWaySubmitStatus.Shutdown, (await send).Status);
    }

    [Fact]
    public void Alternating_send_request_microbench()
    {
        var codecs = new ZLinkCodecRegistryBuilder();
        codecs.AddSerializer(
            "application/x-cost",
            new PartSerializer(),
            static type => type == typeof(Probe)
        );
        var header = ZLinkClientCallCodec.CreateEnvelope(
            TimeProvider.System,
            ZLinkMessageKind.Request,
            "work",
            nameof(Probe),
            Budget
        );
        Action binding = () =>
        {
            using var body = Message.From(Body);
        };
        Action encode = () =>
            ZLinkMessageParts.DisposeAll(
                ZLinkClientCallCodec.EncodeEnvelopeParts(header, Payload, codecs)
            );
        Action retainedBody = () =>
        {
            using var body = ZLinkEnvelopeCodec.EncodeBody(
                Payload,
                typeof(Probe),
                codecs,
                out var contentType
            );
            var parts = ZLinkMessageParts.Create(
                ZLinkEnvelopeCodec.EncodeHeader(header, contentType),
                body.Copy()
            );
            ZLinkMessageParts.DisposeAll(parts);
        };
        Compare("channel request encode", retainedBody, encode, binding);
        Compare(
            "metadata header",
            () =>
                GC.KeepAlive(
                    ZLinkClientCallCodec.CreateEnvelope(
                        TimeProvider.System,
                        ZLinkMessageKind.Command,
                        "work",
                        nameof(Probe)
                    ) with
                    {
                        Metadata = Metadata,
                    }
                ),
            () =>
                GC.KeepAlive(
                    ZLinkClientCallCodec.CreateEnvelope(
                        TimeProvider.System,
                        ZLinkMessageKind.Command,
                        "work",
                        nameof(Probe),
                        metadata: Metadata
                    )
                )
        );
        var response = ZLinkClientCallCodec.EncodeEnvelopeParts(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Response,
                "work",
                nameof(Probe),
                "application/x-cost",
                "response",
                null,
                null,
                null,
                null
            ),
            Payload,
            codecs
        );
        try
        {
            var packet = nameof(Probe);
            Compare(
                "successful reply fallback",
                () =>
                    GC.KeepAlive(
                        ZLinkEnvelopeReplyDecoder.Decode<Probe>(
                            new ZLinkMultipartPayloadView(response),
                            "empty",
                            $"Node request failed for '{packet}'.",
                            codecs,
                            false
                        )
                    ),
                () =>
                    GC.KeepAlive(
                        ZLinkEnvelopeReplyDecoder.Decode<Probe>(
                            new ZLinkMultipartPayloadView(response),
                            "empty",
                            "Node request failed for '{0}'.",
                            codecs,
                            false,
                            errorMessageArgument: packet
                        )
                    )
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(response);
        }
        Compare(
            "ready wait callback scope",
            () => BaselineWaitScope(true).GetAwaiter().GetResult(),
            () => ScopedWaitScope(true).GetAwaiter().GetResult()
        );
        using var selection = new SelectionOwner();
        Compare("selector lane callback", () => selection.Bound(), () => selection.State());
        Compare(
            "raw submission",
            () => BaselineRaw(42).GetAwaiter().GetResult(),
            () => OptimizedRaw(42).GetAwaiter().GetResult()
        );
    }

    [Fact]
    public async Task Component_client_lookup_uses_the_lane_without_callback_storage()
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(_ => { });
        await using var provider = services.BuildServiceProvider();
        var host = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var state = await host.EnsureStartedStateAsync(CancellationToken.None);
        var errors = new ZLinkRuntimeErrorSink();
        await using var client = new ZLinkClientServerClientRuntime(
            "cost",
            state.Context,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );
        var manager = new ZLinkChannelRuntimeManager(
            null!,
            new ZLinkFrameworkRegistration(),
            null!,
            null!
        );
        await state.RunStateAsync(() => state.ClientServerClientRuntimes.Add("cost", client));
        try
        {
            // Prove lookup does not enter state._stateLane: hold the lane occupied
            // on another thread while calling GetClientServerClientRuntime synchronously.
            var laneEntered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var laneRelease = new ManualResetEventSlim(false);
            var laneHold = Task.Run(async () =>
                await state
                    .RunStateAsync(() =>
                    {
                        laneEntered.TrySetResult();
                        laneRelease.Wait(TimeSpan.FromSeconds(5));
                    })
                    .ConfigureAwait(false)
            );
            try
            {
                await laneEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                var resolved = await Task.Run(() =>
                        manager.GetClientServerClientRuntime(state, "cost")
                    )
                    .WaitAsync(TimeSpan.FromSeconds(2));
                Assert.Same(client, resolved);
            }
            finally
            {
                laneRelease.Set();
                await laneHold;
            }

            Action actual = () => GC.KeepAlive(manager.GetClientServerClientRuntime(state, "cost"));
            for (var index = 0; index < 128; index++)
                actual();
            var measured = PerCallAllocation.MinWindow(actual, Iterations);
            output.WriteLine($"component lookup {measured} B/window (0 lane entries)");
            Assert.Equal(0, measured);
            var missing = Assert.Throws<ZLinkConfigurationException>(() =>
                manager.GetClientServerClientRuntime(state, "missing")
            );
            Assert.Equal(
                "ClientServer client channel 'missing' is not initialized.",
                missing.Message
            );
            Compare(
                "component client lookup",
                () => GC.KeepAlive(BaselineLookup(state, "cost")),
                actual
            );
        }
        finally
        {
            await state.RunStateAsync(() => state.ClientServerClientRuntimes.Remove("cost"));
            await client.DisposeAsync();
            await host.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ClientServer_ImmediateSendAndRequest_UseZeroLaneEntriesZeroDeadlineRegistrationsAndMinimalAllocation()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(SendRequestCostTests),
                nameof(
                    ClientServer_ImmediateSendAndRequest_UseZeroLaneEntriesZeroDeadlineRegistrationsAndMinimalAllocation
                )
            )
        )
            return;

        await using var pollerLease = TestUnderlyingSocketPoller.CreateLease();
        var codecs = new ZLinkCodecRegistryBuilder();
        codecs.AddSerializer(
            "application/x-cost",
            new PartSerializer(),
            static type => type == typeof(Probe)
        );
        var probeHeader = ZLinkClientCallCodec.CreateEnvelope(
            TimeProvider.System,
            ZLinkMessageKind.Command,
            "cost",
            nameof(Probe)
        );
        Action encodeArray = () =>
            ZLinkMessageParts.DisposeAll(
                ZLinkEnvelopeCodec.EncodeChannelRecord(probeHeader, Payload, typeof(Probe), codecs)
            );
        Action encodeSingle = () =>
        {
            using var msg = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                probeHeader,
                Payload,
                typeof(Probe),
                codecs
            );
        };
        for (var i = 0; i < 128; i++)
        {
            encodeArray();
            encodeSingle();
        }
        var arrayAlloc = PerCallAllocation.MinWindow(encodeArray, Iterations);
        var singleAlloc = PerCallAllocation.MinWindow(encodeSingle, Iterations);
        output.WriteLine(
            $"client-server record encode: array {arrayAlloc} B/window -> single Message {singleAlloc} B/window"
        );
        Assert.True(singleAlloc < arrayAlloc);

        var noticeTracker = new CostNoticeTracker();
        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(noticeTracker);
        serverServices.AddZLinkFramework(options =>
            options
                .AddClientServerChannel("cost")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .AddSendHandler<CostNoticeHandler, CostNotice>()
                .AddRequestHandler<CostReqHandler, CostReq, CostRep>()
        );
        await using var serverProvider = serverServices.BuildServiceProvider();
        var serverRuntime = serverProvider.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var endpoint = serverRuntime
            .GetListenerStatus(ZLinkListenerKind.ClientServer, "cost")
            .Endpoint!;

        var holdClientLane = 0;
        var clientLaneEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var clientLaneRelease = new ManualResetEventSlim(false);
        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("cost").Client().Connect(endpoint)
        );
        clientServices.AddSingleton<IZLinkBackendAdapterFactory>(
            new SingleDealerClientTests.InterceptingDealerAdapterFactory(
                new ZLinkDotNetBackendAdapterFactory(),
                inner =>
                {
                    if (Volatile.Read(ref holdClientLane) != 0)
                    {
                        clientLaneEntered.TrySetResult();
                        clientLaneRelease.Wait(TimeSpan.FromSeconds(5));
                    }
                    return inner.ConnectionAttemptsSnapshot();
                }
            )
        );
        await using var clientProvider = clientServices.BuildServiceProvider();
        var clientRuntime = clientProvider.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var clientState = await clientRuntime.EnsureStartedStateAsync(CancellationToken.None);
            var transport = clientRuntime.GetClientServerClientRuntime("cost");
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (transport.ReadyCount != 1 && DateTime.UtcNow < deadline)
                await Task.Delay(5);
            Assert.Equal(1, transport.ReadyCount);

            var sentNotices = 0L;
            var route = clientProvider.GetRequiredService<IZLinkRouteClient>();

            // Hold BOTH clientState's lane and the client runtime's private lane occupied
            // (via SnapshotConnections) while running SendToChannel and RequestToChannel
            // to prove 0 Framework lane entries without exposing _lane.
            var stateEntered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var stateRelease = new ManualResetEventSlim(false);
            var stateHold = Task.Run(async () =>
                await clientState
                    .RunStateAsync(() =>
                    {
                        stateEntered.TrySetResult();
                        stateRelease.Wait(TimeSpan.FromSeconds(5));
                    })
                    .ConfigureAwait(false)
            );
            Volatile.Write(ref holdClientLane, 1);
            var clientLaneHold = Task.Run(() => _ = transport.SnapshotConnections());
            try
            {
                await stateEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await clientLaneEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                sentNotices++;
                await route
                    .SendToChannel("cost", new CostNotice("zero-lane"))
                    .Async()
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(3));
                var reply = await route
                    .RequestToChannel("cost", new CostReq("zero-lane"))
                    .Timeout(TimeSpan.FromSeconds(3))
                    .Async<CostRep>();
                Assert.Equal("ok:zero-lane", reply.Value);
                Assert.Equal(0, transport.DeadlineRegistrationCount);
            }
            finally
            {
                Volatile.Write(ref holdClientLane, 0);
                clientLaneRelease.Set();
                stateRelease.Set();
                await clientLaneHold;
                await stateHold;
            }

            // Warm up and measure steady-state per-call allocations for Send and Request.
            var notice = new CostNotice("bench");
            var req = new CostReq("bench");
            for (var i = 0; i < 64; i++)
            {
                sentNotices++;
                await route.SendToChannel("cost", notice).Async();
                _ = await route
                    .RequestToChannel("cost", req)
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<CostRep>();
            }
            var sendAlloc = await PerCallAllocation.MinWindowAsync(
                async () =>
                {
                    sentNotices++;
                    await route.SendToChannel("cost", notice).Async();
                },
                200
            );
            // Wait for the fire-and-forget send burst to drain on the server before the
            // request loop so the pipe is not left full and requests stay on Core's
            // immediate SubmitResult.Ok path.
            await noticeTracker.WaitForCountAsync(sentNotices, TimeSpan.FromSeconds(10));
            var totalBefore = GC.GetTotalAllocatedBytes(precise: true);
            for (var i = 0; i < 200; i++)
            {
                var r = await route
                    .RequestToChannel("cost", req)
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<CostRep>();
                Assert.Equal("ok:bench", r.Value);
            }
            var reqTotalAlloc = GC.GetTotalAllocatedBytes(precise: true) - totalBefore;
            output.WriteLine(
                $"client-server steady-state: send {sendAlloc} B/window ({sendAlloc / 200.0:F1} B/op); request(client+server total) {reqTotalAlloc} B/200 ({reqTotalAlloc / 200.0:F1} B/op); deadlineRegistrations={transport.DeadlineRegistrationCount}"
            );
            Assert.Equal(0, transport.DeadlineRegistrationCount);
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static ZLinkClientServerClientRuntime BaselineLookup(
        ZLinkFrameworkComponentState state,
        string channelName
    ) =>
        state
            .RunStateAsync(() =>
            {
                if (state.ClientServerClientRuntimes.TryGetValue(channelName, out var runtime))
                    return runtime;
                throw new ZLinkConfigurationException(
                    $"ClientServer client channel '{channelName}' is not initialized."
                );
            })
            .GetAwaiter()
            .GetResult();

    private void Compare(string name, Action baseline, Action optimized, Action? binding = null)
    {
        for (var index = 0; index < 1000; index++)
        {
            baseline();
            optimized();
            binding?.Invoke();
        }
        var a = new List<Sample>();
        var b = new List<Sample>();
        var native = new List<Sample>();
        for (var round = 0; round < 12; round++)
        {
            if ((round & 1) == 0)
            {
                Add(a, baseline);
                Add(b, optimized);
            }
            else
            {
                Add(b, optimized);
                Add(a, baseline);
            }
            if (binding is not null)
                Add(native, binding);
        }
        Assert.NotEmpty(a);
        Assert.NotEmpty(b);
        output.WriteLine(
            $"{name}: baseline {Median(a, true):F2} ns/op {Median(a, false):F2} B/op; optimized {Median(b, true):F2} ns/op {Median(b, false):F2} B/op; samples {a.Count}/{b.Count}"
        );
        if (binding is not null)
            output.WriteLine(
                $"binding body creation {Median(native, true):F2} ns/op {Median(native, false):F2} B/op; Framework/binding encode {Median(a, true) / Median(native, true):F3} -> {Median(b, true) / Median(native, true):F3}"
            );
        Assert.True(Median(b, false) < Median(a, false));

        static void Add(List<Sample> samples, Action action)
        {
            var gc0 = GC.CollectionCount(0);
            var gc1 = GC.CollectionCount(1);
            var gc2 = GC.CollectionCount(2);
            var before = GC.GetAllocatedBytesForCurrentThread();
            var started = Stopwatch.GetTimestamp();
            for (var index = 0; index < Iterations; index++)
                action();
            var elapsed = Stopwatch.GetElapsedTime(started).TotalNanoseconds;
            var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            if (
                gc0 == GC.CollectionCount(0)
                && gc1 == GC.CollectionCount(1)
                && gc2 == GC.CollectionCount(2)
            )
                samples.Add(new Sample(elapsed / Iterations, (double)allocated / Iterations));
        }
        static double Median(List<Sample> samples, bool elapsed) =>
            samples
                .Select(sample => elapsed ? sample.Nanoseconds : sample.Bytes)
                .Order()
                .ElementAt(samples.Count / 2);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static ValueTask<IReadOnlyList<Message>> BaselineRaw(int state) =>
        BaselineSubmitAsync(
            [],
            (_, _, _) => state == 42 ? Reply : throw new InvalidOperationException(),
            Budget,
            $"ClientServer request failed for '{state}': {{0}}.",
            CancellationToken.None
        );

    private static async ValueTask<IReadOnlyList<Message>> BaselineSubmitAsync(
        IReadOnlyList<Message> parts,
        Func<
            IReadOnlyList<Message>,
            TimeSpan,
            CancellationToken,
            Task<IReadOnlyList<Message>>
        > request,
        TimeSpan timeout,
        string failureMessage,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(parts);
        ArgumentNullException.ThrowIfNull(request);
        try
        {
            Task<IReadOnlyList<Message>> completion;
            try
            {
                completion = request(parts, timeout, cancellationToken);
            }
            catch (ZlinkSubmitException error)
            {
                throw ZLinkRequestFailureMapper.CreateSubmitException(
                    error,
                    string.Format(
                        System.Globalization.CultureInfo.InvariantCulture,
                        failureMessage,
                        error.Result
                    ),
                    completionFailure: false
                );
            }
            return await completion.ConfigureAwait(false);
        }
        catch (ZLinkRequestTerminalException terminal)
        {
            throw ZLinkRequestFailureMapper.CreateCompletionException(
                terminal.Result,
                terminal.FailureErrno,
                string.Format(
                    System.Globalization.CultureInfo.InvariantCulture,
                    failureMessage,
                    terminal.Result
                )
            );
        }
        catch (ZlinkRequestException error)
        {
            throw ZLinkRequestFailureMapper.CreateCompletionException(
                (RequestResult)(int)error.Result,
                string.Format(
                    System.Globalization.CultureInfo.InvariantCulture,
                    failureMessage,
                    error.Result
                )
            );
        }
        catch (ZlinkSubmitException error)
        {
            throw ZLinkRequestFailureMapper.CreateSubmitException(
                error,
                string.Format(
                    System.Globalization.CultureInfo.InvariantCulture,
                    failureMessage,
                    error.Result
                )
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    private static ValueTask<IReadOnlyList<Message>> OptimizedRaw(int state) =>
        ZLinkRawRequestSubmitter.SubmitAsync(
            state,
            [],
            static (state, _, _, _) => state == 42 ? Reply : throw new InvalidOperationException(),
            Budget,
            static (_, _) =>
                throw new InvalidOperationException("A successful request formatted a failure."),
            CancellationToken.None
        );

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async ValueTask BaselineWaitScope(bool ready)
    {
        if (ready)
            return;
        var changed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void OnStateChanged() => changed.TrySetResult();
        GC.KeepAlive((Action)OnStateChanged);
        OnStateChanged();
        await changed.Task;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async ValueTask ScopedWaitScope(bool ready)
    {
        if (ready)
            return;
        {
            var changed = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            void OnStateChanged() => changed.TrySetResult();
            GC.KeepAlive((Action)OnStateChanged);
            OnStateChanged();
            await changed.Task;
        }
    }

    private sealed class SelectionOwner : IDisposable
    {
        private readonly ZLinkStateLane _lane = new();
        private int _value;

        public void Dispose() => _lane.DisposeAsync().GetAwaiter().GetResult();

        [MethodImpl(MethodImplOptions.NoInlining)]
        internal int Bound() => _lane.RunAsync(() => ++_value).GetAwaiter().GetResult();

        [MethodImpl(MethodImplOptions.NoInlining)]
        internal int State() =>
            _lane.RunAsync(static owner => ++owner._value, this).GetAwaiter().GetResult();
    }

    private static (int Gen0, int Gen1, int Gen2) Collections() =>
        (GC.CollectionCount(0), GC.CollectionCount(1), GC.CollectionCount(2));

    private readonly record struct Sample(double Nanoseconds, double Bytes);

    private sealed class ProbeHandler : IZLinkSendHandler<Probe>
    {
        public ProbeHandler() { }

        public ValueTask HandleAsync(
            Probe message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    private sealed class Probe;

    public sealed record CostNotice(string Value);

    public sealed record CostReq(string Value);

    public sealed record CostRep(string Value);

    private sealed class CostNoticeTracker
    {
        private readonly object _gate = new();
        private long _received;
        private long _target = long.MaxValue;
        private TaskCompletionSource? _waiter;

        public void RecordReceived()
        {
            TaskCompletionSource? completed = null;
            lock (_gate)
            {
                if (++_received >= _target && _waiter is { } waiter)
                {
                    _waiter = null;
                    completed = waiter;
                }
            }
            completed?.TrySetResult();
        }

        public Task WaitForCountAsync(long target, TimeSpan timeout)
        {
            Task waiting;
            lock (_gate)
            {
                if (_received >= target)
                    return Task.CompletedTask;
                _target = target;
                _waiter ??= new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                waiting = _waiter.Task;
            }
            return waiting.WaitAsync(timeout);
        }
    }

    private sealed class CostNoticeHandler(CostNoticeTracker tracker)
        : IZLinkSendHandler<CostNotice>
    {
        public ValueTask HandleAsync(
            CostNotice message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            tracker.RecordReceived();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class CostReqHandler : IZLinkRequestHandler<CostReq, CostRep>
    {
        public ValueTask<CostRep> HandleAsync(
            CostReq request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new CostRep($"ok:{request.Value}"));
    }

    private sealed class ProbeEnd : Exception;

    private sealed class PreambleSerializer : IZLinkMessageSerializer
    {
        internal long Started;
        internal long Allocated;

        public ZLinkEncodedPayload Serialize(object value, Type type)
        {
            Allocated = GC.GetAllocatedBytesForCurrentThread() - Started;
            throw new ProbeEnd();
        }

        public object? Deserialize(ZLinkEncodedPayload payload, Type type) =>
            throw new NotSupportedException();
    }

    private sealed class PartSerializer : IZLinkMessageSerializer, IZLinkMessagePartSerializer
    {
        public Message SerializePart(object value, Type type) => Message.From(Body);

        public ZLinkEncodedPayload Serialize(object value, Type type) =>
            ZLinkEncodedPayload.From(Body);

        public object? Deserialize(ZLinkEncodedPayload payload, Type type) => Payload;
    }

    private sealed class Activation(ZLinkMessageFlowTracer flow, ZLinkCodecRegistryBuilder codecs)
        : IZLinkCurrentSpotActivation
    {
        public void EnsureOperationAllowed() { }

        public string ChannelName => "work";
        public string SpotId => "work";
        public ZLinkUserSpotExecutionMode ExecutionMode => default;
        public TimeSpan DefaultRequestTimeout => Budget;
        public TimeProvider TimeProvider => TimeProvider.System;
        public ZLinkCodecRegistryBuilder Codecs => codecs;
        public ZLinkMessageFlowTracer Flow => flow;
        public IZLinkRuntimeFailureReporter ErrorSink => null!;
        public IZLinkSpotOutbound Outbound => null!;
        public ZLinkSpotOutboundEndpoint OutboundEndpoint { get; set; } = null!;
    }
}
