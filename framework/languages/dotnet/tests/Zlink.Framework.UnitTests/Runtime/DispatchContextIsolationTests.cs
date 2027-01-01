using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Systems.Zlink;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Handlers;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests;

public sealed class DispatchContextIsolationTests
{
    private static readonly AsyncLocal<string?> AmbientUserTag = new();

    private sealed record IsolationCommand(string Mode, string Tag);

    private sealed record IsolationRequest(string Mode, string Tag);

    private sealed record IsolationReply(string ObservedTag);

    private sealed class IsolationProbe
    {
        public ConcurrentQueue<(
            string Mode,
            string? TagBeforeHandler,
            string? FlowIdBefore,
            string? FlowIdAfterAwait,
            bool IsActiveAfterAwait
        )> HandlerObservations { get; } = new();
        public ConcurrentQueue<(string EventName, string? AmbientTag)> LoggerObservations { get; } =
            new();
        public TaskCompletionSource<bool> AsyncHandlerStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<bool> ReleaseAsyncHandler { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<bool> AllDone { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _remaining;

        public void Expect(int count) => _remaining = count;

        public void SignalOne()
        {
            if (Interlocked.Decrement(ref _remaining) == 0)
                AllDone.TrySetResult(true);
        }
    }

    private sealed class IsolationSendHandler(IsolationProbe probe)
        : IZLinkSendHandler<IsolationCommand>
    {
        public async ValueTask HandleAsync(
            IsolationCommand message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            var tagBefore = AmbientUserTag.Value;
            var flowBefore = ZLinkFlowContext.Current?.FlowId;
            AmbientUserTag.Value = message.Tag;

            if (message.Mode == "sync")
            {
                probe.HandlerObservations.Enqueue(
                    (
                        message.Mode,
                        tagBefore,
                        flowBefore,
                        ZLinkFlowContext.Current?.FlowId,
                        ZLinkApplicationJobQueueInvocation.IsActive
                    )
                );
                probe.SignalOne();
                return;
            }

            if (message.Mode == "sync-throw")
            {
                probe.HandlerObservations.Enqueue(
                    (
                        message.Mode,
                        tagBefore,
                        flowBefore,
                        ZLinkFlowContext.Current?.FlowId,
                        ZLinkApplicationJobQueueInvocation.IsActive
                    )
                );
                probe.SignalOne();
                throw new InvalidOperationException("sync boom");
            }

            if (message.Mode == "async")
            {
                probe.AsyncHandlerStarted.TrySetResult(true);
                await probe.ReleaseAsyncHandler.Task.ConfigureAwait(false);
                probe.HandlerObservations.Enqueue(
                    (
                        message.Mode,
                        tagBefore,
                        flowBefore,
                        ZLinkFlowContext.Current?.FlowId,
                        ZLinkApplicationJobQueueInvocation.IsActive
                    )
                );
                probe.SignalOne();
                return;
            }

            probe.HandlerObservations.Enqueue(
                (
                    message.Mode,
                    tagBefore,
                    flowBefore,
                    ZLinkFlowContext.Current?.FlowId,
                    ZLinkApplicationJobQueueInvocation.IsActive
                )
            );
            probe.SignalOne();
        }
    }

    private sealed class IsolationRequestHandler(IsolationProbe probe)
        : IZLinkRequestHandler<IsolationRequest, IsolationReply>
    {
        public async ValueTask<IsolationReply> HandleAsync(
            IsolationRequest message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            var tagBefore = AmbientUserTag.Value;
            var flowBefore = ZLinkFlowContext.Current?.FlowId;
            AmbientUserTag.Value = message.Tag;

            if (message.Mode == "sync")
            {
                probe.HandlerObservations.Enqueue(
                    (
                        message.Mode,
                        tagBefore,
                        flowBefore,
                        ZLinkFlowContext.Current?.FlowId,
                        ZLinkApplicationJobQueueInvocation.IsActive
                    )
                );
                probe.SignalOne();
                return new IsolationReply(tagBefore ?? "null");
            }

            if (message.Mode == "sync-throw")
            {
                probe.HandlerObservations.Enqueue(
                    (
                        message.Mode,
                        tagBefore,
                        flowBefore,
                        ZLinkFlowContext.Current?.FlowId,
                        ZLinkApplicationJobQueueInvocation.IsActive
                    )
                );
                probe.SignalOne();
                throw new InvalidOperationException("sync req boom");
            }

            if (message.Mode == "async")
            {
                probe.AsyncHandlerStarted.TrySetResult(true);
                await probe.ReleaseAsyncHandler.Task.ConfigureAwait(false);
                probe.HandlerObservations.Enqueue(
                    (
                        message.Mode,
                        tagBefore,
                        flowBefore,
                        ZLinkFlowContext.Current?.FlowId,
                        ZLinkApplicationJobQueueInvocation.IsActive
                    )
                );
                probe.SignalOne();
                return new IsolationReply(tagBefore ?? "null");
            }

            probe.HandlerObservations.Enqueue(
                (
                    message.Mode,
                    tagBefore,
                    flowBefore,
                    ZLinkFlowContext.Current?.FlowId,
                    ZLinkApplicationJobQueueInvocation.IsActive
                )
            );
            probe.SignalOne();
            return new IsolationReply(tagBefore ?? "null");
        }
    }

    private sealed class CapturingLogger(IsolationProbe probe) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        )
        {
            probe.LoggerObservations.Enqueue(
                (eventId.Name ?? eventId.Id.ToString(), AmbientUserTag.Value)
            );
        }
    }

    [Fact]
    public async Task SameWorker_ConsecutiveSendMessages_IsolateHandlerAsyncLocal_AndKeepFlowAliveAcrossAsyncHandoff()
    {
        var probe = new IsolationProbe();
        probe.Expect(4);
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .AddSendHandler<IsolationSendHandler, IsolationCommand>();
        });

        await using var provider = services.BuildServiceProvider();
        var registration = provider.GetRequiredService<ZLinkFrameworkRegistration>();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Detailed);
        var handlerRegistry = provider.GetRequiredService<ZLinkHandlerRegistry>();
        var handlerDispatcher = provider.GetRequiredService<ZLinkHandlerDispatcher>();
        var dispatchErrors = new ZLinkDispatchErrorReporter(
            registration.DispatchOptions,
            new CapturingLogger(probe)
        );
        var commandPipeline = new ZLinkChannelCommandDispatchPipeline(
            null,
            handlerRegistry,
            handlerDispatcher,
            static _ => new HashSet<string>(StringComparer.Ordinal),
            dispatchErrors,
            registration.Codecs
        );
        var requestPipeline = new ZLinkChannelRequestDispatchPipeline(
            null,
            handlerRegistry,
            handlerDispatcher,
            static _ => new HashSet<string>(StringComparer.Ordinal),
            registration.Codecs,
            dispatchErrors
        );
        var dispatcher = new ZLinkClientServerDispatcher(
            commandPipeline,
            requestPipeline,
            registration.Codecs,
            static () => true,
            dispatchErrors
        );

        var jobQueue = new ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                16,
                1
            )
        );
        var identity = new ZLinkClientServerServerIdentity(
            "work",
            RoutingId.From("iso-server"),
            1,
            "plaintext",
            100,
            "inproc://iso-server"
        );
        var storagePool = new ZLinkReceivedStoragePool();
        var replyGate = new ZLinkChannelReplyGate();
        var dispatchContext = new ZLinkChannelReceiveLoop.ClientServerChannelDispatchContext(
            dispatcher,
            "work",
            null!,
            identity,
            new ConcurrentDictionary<RoutingId, ZLinkChannelReceiveLoop.PeerAddressEntry>(),
            storagePool,
            replyGate,
            static () => false
        );

        await using var dispatchQueue =
            new ZLinkChannelApplicationDispatchQueue<ZLinkChannelReceiveLoop.ClientServerDispatchWork>(
                "iso-send",
                new AuditRuntimeFailureReporter(),
                CancellationToken.None,
                CancellationToken.None,
                dispatchContext.DispatchAsync,
                dispatchContext.Reject,
                maximumConcurrentTurns: 1,
                replyGate: replyGate
            );

        var flowSync = ZlinkStreamFlowId.Create();
        var flowThrow = ZlinkStreamFlowId.Create();
        var flowAsync = ZlinkStreamFlowId.Create();
        var flowAfterAsync = ZlinkStreamFlowId.Create();
        var messagesToDispose = new List<Message>();

        void EnqueueCommand(string mode, string tag, string flowId)
        {
            var bodyMsg = ZLinkEnvelopeCodec.EncodeBody(
                new IsolationCommand(mode, tag),
                typeof(IsolationCommand),
                registration.Codecs,
                out _
            );
            messagesToDispose.Add(bodyMsg);
            var header = new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Command,
                "work",
                nameof(IsolationCommand),
                ZLinkEnvelopeCodec.DefaultContentType,
                null,
                null,
                null,
                null,
                null
            )
            {
                FlowId = flowId,
                FlowOrigin = ZLinkFlowOrigin.Inbound,
            };
            var lease = jobQueue.CountHeld(ZLinkApplicationJobOrigin.Remote, bodyMsg.Size);
            var received = storagePool.Rent();
            var view = new ZLinkMultipartPayloadView(bodyMsg, [0, 0, 0, bodyMsg.Size]);
            Assert.True(identity.TryBeginAcceptedWork());
            var work = new ZLinkChannelReceiveLoop.ClientServerDispatchWork(
                received,
                lease,
                (header, null, view),
                DateTimeOffset.UtcNow,
                Accepted: true,
                ReceivedTimestamp: 0
            );
            Assert.True(dispatchQueue.TryEnqueue(work, CancellationToken.None));
        }

        try
        {
            EnqueueCommand("sync", "leaked-from-sync", flowSync);
            EnqueueCommand("sync-throw", "leaked-from-throw", flowThrow);
            EnqueueCommand("async", "leaked-from-async", flowAsync);
            await probe.AsyncHandlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            EnqueueCommand("after-async", "leaked-from-after", flowAfterAsync);

            var deadline = Stopwatch.StartNew();
            while (
                probe.HandlerObservations.Count < 3 && deadline.Elapsed < TimeSpan.FromSeconds(5)
            )
                await Task.Delay(5);
            probe.ReleaseAsyncHandler.TrySetResult(true);

            await probe.AllDone.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await dispatchQueue.DisposeAsync();
        }
        finally
        {
            foreach (var msg in messagesToDispose)
                msg.Dispose();
        }

        var obs = probe.HandlerObservations.ToArray();
        Assert.Equal(4, obs.Length);
        foreach (var item in obs)
        {
            Assert.Null(item.TagBeforeHandler);
            Assert.True(item.IsActiveAfterAwait);
        }

        var asyncObs = Assert.Single(obs, x => x.Mode == "async");
        Assert.Equal(flowAsync, asyncObs.FlowIdBefore);
        Assert.Equal(flowAsync, asyncObs.FlowIdAfterAwait);

        var afterObs = Assert.Single(obs, x => x.Mode == "after-async");
        Assert.Equal(flowAfterAsync, afterObs.FlowIdBefore);

        Assert.NotEmpty(probe.LoggerObservations);
        foreach (var (_, ambientTag) in probe.LoggerObservations)
            Assert.Null(ambientTag);

        Assert.Equal(0UL, jobQueue.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task SameWorker_ConsecutiveRequestMessages_IsolateHandlerAsyncLocal_InReplyAndTrace()
    {
        var probe = new IsolationProbe();
        probe.Expect(4);
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .AddRequestHandler<IsolationRequestHandler, IsolationRequest, IsolationReply>();
        });

        await using var provider = services.BuildServiceProvider();
        var registration = provider.GetRequiredService<ZLinkFrameworkRegistration>();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Detailed);
        var handlerRegistry = provider.GetRequiredService<ZLinkHandlerRegistry>();
        var handlerDispatcher = provider.GetRequiredService<ZLinkHandlerDispatcher>();
        var dispatchErrors = new ZLinkDispatchErrorReporter(
            registration.DispatchOptions,
            new CapturingLogger(probe)
        );
        var requestPipeline = new ZLinkChannelRequestDispatchPipeline(
            null,
            handlerRegistry,
            handlerDispatcher,
            static _ => new HashSet<string>(StringComparer.Ordinal),
            registration.Codecs,
            dispatchErrors
        );

        var replyObservedTags = new ConcurrentQueue<string?>();
        var replyErrorObservedTags = new ConcurrentQueue<string?>();
        var jobQueue = new ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                16,
                1
            )
        );
        var messagesToDispose = new List<Message>();

        async ValueTask DispatchRequestItemAsync(
            (
                ZLinkEnvelopeHeader Header,
                ZLinkMultipartPayloadView View,
                ZLinkApplicationJobQueueLease Lease
            ) item,
            CancellationToken ct
        )
        {
            using var invocation = ZLinkApplicationJobQueueInvocation.Enter(item.Lease);
            using var flow = ZLinkFlowContext.Enter(
                item.Header.FlowId,
                item.Header.FlowOrigin,
                captureEnabled: true,
                ZLinkFlowOrigin.Inbound
            );
            await requestPipeline
                .DispatchAsync(
                    "work",
                    item.View,
                    item.Header,
                    (replyObservedTags, replyErrorObservedTags),
                    static (s, _, _, _) =>
                    {
                        s.replyObservedTags.Enqueue(AmbientUserTag.Value);
                        return ValueTask.CompletedTask;
                    },
                    static (s, _) =>
                    {
                        s.replyErrorObservedTags.Enqueue(AmbientUserTag.Value);
                        return ValueTask.CompletedTask;
                    },
                    ct
                )
                .ConfigureAwait(false);
        }

        await using var dispatchQueue = new ZLinkChannelApplicationDispatchQueue<(
            ZLinkEnvelopeHeader Header,
            ZLinkMultipartPayloadView View,
            ZLinkApplicationJobQueueLease Lease
        )>(
            "iso-req",
            new AuditRuntimeFailureReporter(),
            CancellationToken.None,
            CancellationToken.None,
            DispatchRequestItemAsync,
            static item => item.Lease.Dispose(),
            maximumConcurrentTurns: 1
        );

        var flowSync = ZlinkStreamFlowId.Create();
        var flowThrow = ZlinkStreamFlowId.Create();
        var flowAsync = ZlinkStreamFlowId.Create();
        var flowAfterAsync = ZlinkStreamFlowId.Create();

        void EnqueueRequest(string mode, string tag, string flowId)
        {
            var bodyMsg = ZLinkEnvelopeCodec.EncodeBody(
                new IsolationRequest(mode, tag),
                typeof(IsolationRequest),
                registration.Codecs,
                out _
            );
            messagesToDispose.Add(bodyMsg);
            var header = new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "work",
                nameof(IsolationRequest),
                ZLinkEnvelopeCodec.DefaultContentType,
                $"corr-{mode}",
                null,
                null,
                null,
                null
            )
            {
                FlowId = flowId,
                FlowOrigin = ZLinkFlowOrigin.Inbound,
            };
            var lease = jobQueue.CountHeld(ZLinkApplicationJobOrigin.Remote, bodyMsg.Size);
            var view = new ZLinkMultipartPayloadView(bodyMsg, [0, 0, 0, bodyMsg.Size]);
            Assert.True(dispatchQueue.TryEnqueue((header, view, lease), CancellationToken.None));
        }

        try
        {
            EnqueueRequest("sync", "req-sync-leak", flowSync);
            EnqueueRequest("sync-throw", "req-throw-leak", flowThrow);
            EnqueueRequest("async", "req-async-leak", flowAsync);
            await probe.AsyncHandlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            EnqueueRequest("after-async", "req-after-leak", flowAfterAsync);

            var deadline = Stopwatch.StartNew();
            while (
                probe.HandlerObservations.Count < 3 && deadline.Elapsed < TimeSpan.FromSeconds(5)
            )
                await Task.Delay(5);
            probe.ReleaseAsyncHandler.TrySetResult(true);

            await probe.AllDone.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await dispatchQueue.DisposeAsync();
        }
        finally
        {
            foreach (var msg in messagesToDispose)
                msg.Dispose();
        }

        var obs = probe.HandlerObservations.ToArray();
        Assert.Equal(4, obs.Length);
        foreach (var item in obs)
        {
            Assert.Null(item.TagBeforeHandler);
            Assert.True(item.IsActiveAfterAwait);
        }

        Assert.Equal(3, replyObservedTags.Count);
        Assert.All(replyObservedTags, Assert.Null);
        Assert.Single(replyErrorObservedTags);
        Assert.All(replyErrorObservedTags, Assert.Null);

        Assert.NotEmpty(probe.LoggerObservations);
        foreach (var (_, ambientTag) in probe.LoggerObservations)
            Assert.Null(ambientTag);

        Assert.Equal(0UL, jobQueue.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task MarkQueuedBatch_GenericSelector_MovesAllPermitsInOneTurn()
    {
        var jobQueue = new ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                16,
                1
            )
        );

        using var reservation = await jobQueue.AcquireBatchAsync(
            4,
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        var items = new List<(int Index, ZLinkApplicationJobQueueLease Lease)>(4);
        for (var i = 0; i < 4; i++)
            items.Add((i, reservation.Claim(16)!));

        jobQueue.MarkQueuedBatch(items, static x => x.Lease);
        var status = jobQueue.GetStatus();
        Assert.Equal(4UL, status.QueuedApplicationJobs);

        foreach (var item in items)
            item.Lease.Dispose();
        Assert.Equal(0UL, jobQueue.GetStatus().PermitsInUse);
    }
}
