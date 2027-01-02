using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Systems.Zlink;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Handlers;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Streams;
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
        public TaskCompletionSource<bool> AfterAsyncHandled { get; } =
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
            probe.AfterAsyncHandled.TrySetResult(true);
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
            probe.AfterAsyncHandled.TrySetResult(true);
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

            await probe.AfterAsyncHandled.Task.WaitAsync(TimeSpan.FromSeconds(5));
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
                    ZLinkDispatchHeader.From(item.Header),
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

            await probe.AfterAsyncHandled.Task.WaitAsync(TimeSpan.FromSeconds(5));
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
    public async Task MarkQueuedBatch_GenericSelector_TransitionsAllReservedPermitsToQueued()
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

    private sealed record SpawnedContextCommand(string Tag, bool AwaitGate);

    private sealed class SpawnedContextProbe
    {
        public TaskCompletionSource<bool> FirstHandlerAtAwait { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<bool> SecondHandlerDone { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<bool> ReleaseFirst { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int SyncCompletedCount;
        public TaskCompletionSource<bool> ThirdHandlerDone { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public ConcurrentQueue<(
            string Stage,
            string MessageTag,
            string? ObservedTag,
            string? FlowId,
            bool IsActive,
            ZLinkApplicationJobOrigin? Origin,
            ZLinkApplicationJobQueueInvocation.Scope? Scope
        )> Observations { get; } = new();
        public List<Task> SpawnedTasks { get; } = [];
        private readonly object _gate = new();

        public void Track(Task task)
        {
            lock (_gate)
                SpawnedTasks.Add(task);
        }
    }

    private sealed class SpawnedContextHandler(SpawnedContextProbe probe)
        : IZLinkSendHandler<SpawnedContextCommand>
    {
        public async ValueTask HandleAsync(
            SpawnedContextCommand message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            var tagBefore = AmbientUserTag.Value;
            var flowBefore = ZLinkFlowContext.Current?.FlowId;
            probe.Observations.Enqueue(
                (
                    "enter",
                    message.Tag,
                    tagBefore,
                    flowBefore,
                    ZLinkApplicationJobQueueInvocation.IsActive,
                    ZLinkApplicationJobQueueInvocation.CurrentOrigin,
                    ZLinkApplicationJobQueueInvocation.CurrentScope
                )
            );
            AmbientUserTag.Value = message.Tag;

            if (message.AwaitGate)
            {
                var spawned = Task.Run(async () =>
                {
                    await probe.ReleaseFirst.Task.ConfigureAwait(false);
                    probe.Observations.Enqueue(
                        (
                            "task-run",
                            message.Tag,
                            AmbientUserTag.Value,
                            ZLinkFlowContext.Current?.FlowId,
                            ZLinkApplicationJobQueueInvocation.IsActive,
                            ZLinkApplicationJobQueueInvocation.CurrentOrigin,
                            ZLinkApplicationJobQueueInvocation.CurrentScope
                        )
                    );
                });
                probe.Track(spawned);

                probe.FirstHandlerAtAwait.TrySetResult(true);
                await probe.ReleaseFirst.Task.ConfigureAwait(false);
                await spawned.ConfigureAwait(false);
                probe.Observations.Enqueue(
                    (
                        "after-await",
                        message.Tag,
                        AmbientUserTag.Value,
                        ZLinkFlowContext.Current?.FlowId,
                        ZLinkApplicationJobQueueInvocation.IsActive,
                        ZLinkApplicationJobQueueInvocation.CurrentOrigin,
                        ZLinkApplicationJobQueueInvocation.CurrentScope
                    )
                );
                return;
            }

            if (Interlocked.Increment(ref probe.SyncCompletedCount) == 1)
                probe.SecondHandlerDone.TrySetResult(true);
            else
                probe.ThirdHandlerDone.TrySetResult(true);
        }
    }

    private sealed record FailureControlCommand(string Mode);

    private sealed record FailureControlRequest(string Mode);

    private sealed record FailureControlReply(ulong PermitsInUseAtStart);

    private sealed class FailureControlProbe
    {
        public ZLinkApplicationJobQueue? JobQueue { get; set; }
        public TaskCompletionSource<ulong> CommandPermitsAtStart { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<ulong> RequestPermitsAtStart { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<bool> AsyncThrowStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<bool> ReleaseAsyncThrow { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<bool> CancelObserved { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public bool ObservedCanBeCanceled { get; set; }
    }

    private sealed class FailureControlHandler(FailureControlProbe probe)
        : IZLinkSendHandler<FailureControlCommand>,
            IZLinkRequestHandler<FailureControlRequest, FailureControlReply>
    {
        public async ValueTask HandleAsync(
            FailureControlCommand message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            var permitsAtStart = probe.JobQueue?.GetStatus().PermitsInUse ?? ulong.MaxValue;
            if (message.Mode == "permit-check")
            {
                probe.CommandPermitsAtStart.TrySetResult(permitsAtStart);
                return;
            }

            if (message.Mode == "sync-throw")
                throw new InvalidOperationException("sync failure");

            if (message.Mode == "async-throw")
            {
                probe.AsyncThrowStarted.TrySetResult(true);
                await probe.ReleaseAsyncThrow.Task.ConfigureAwait(false);
                throw new InvalidOperationException("async failure");
            }

            if (message.Mode == "cancel")
            {
                probe.ObservedCanBeCanceled = cancellationToken.CanBeCanceled;
                probe.CancelObserved.TrySetResult(true);
                throw new OperationCanceledException(cancellationToken);
            }
        }

        public ValueTask<FailureControlReply> HandleAsync(
            FailureControlRequest message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            var permitsAtStart = probe.JobQueue?.GetStatus().PermitsInUse ?? ulong.MaxValue;
            probe.RequestPermitsAtStart.TrySetResult(permitsAtStart);
            return ValueTask.FromResult(new FailureControlReply(permitsAtStart));
        }
    }

    private sealed class FilterProbe(ZLinkApplicationJobQueue jobQueue, bool reject = false)
    {
        public ZLinkApplicationJobQueue JobQueue { get; } = jobQueue;
        public bool Reject { get; } = reject;
        public ConcurrentQueue<(
            string Stage,
            bool IsActive,
            bool HasLease,
            ulong PermitsInUse
        )> Log { get; } = new();
        public TaskCompletionSource<bool> Done { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class AsyncInspectingFilter(FilterProbe probe) : IZLinkHandlerFilter
    {
        public async ValueTask InvokeAsync(
            IZLinkHandlerFilterContext context,
            ZLinkHandlerFilterNext next,
            CancellationToken cancellationToken
        )
        {
            probe.Log.Enqueue(
                (
                    "filter-before-await",
                    ZLinkApplicationJobQueueInvocation.IsActive,
                    ZLinkApplicationJobQueueInvocation.CurrentScope?.Lease is not null,
                    probe.JobQueue.GetStatus().PermitsInUse
                )
            );
            await Task.Yield();
            probe.Log.Enqueue(
                (
                    "filter-after-await",
                    ZLinkApplicationJobQueueInvocation.IsActive,
                    ZLinkApplicationJobQueueInvocation.CurrentScope?.Lease is not null,
                    probe.JobQueue.GetStatus().PermitsInUse
                )
            );
            if (!probe.Reject)
                await next().ConfigureAwait(false);
        }
    }

    private sealed record FilterCheckCommand(string Value);

    private sealed class FilterCheckHandler(FilterProbe probe)
        : IZLinkSendHandler<FilterCheckCommand>
    {
        public ValueTask HandleAsync(
            FilterCheckCommand message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.Log.Enqueue(
                (
                    "handler",
                    ZLinkApplicationJobQueueInvocation.IsActive,
                    ZLinkApplicationJobQueueInvocation.CurrentScope?.Lease is not null,
                    probe.JobQueue.GetStatus().PermitsInUse
                )
            );
            probe.Done.TrySetResult(true);
            return ValueTask.CompletedTask;
        }
    }

    private sealed record BoxingProbeCommand(int Value);

    private sealed class BoxingProbeState
    {
        public CancellationToken LastToken { get; set; }
        public int Count { get; set; }
    }

    private sealed class BoxingProbeHandler(BoxingProbeState state)
        : IZLinkSendHandler<BoxingProbeCommand>
    {
        public ValueTask HandleAsync(
            BoxingProbeCommand message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            state.LastToken = cancellationToken;
            state.Count += message.Value;
            return ValueTask.CompletedTask;
        }
    }

    private sealed class ObservingFailureReporter(
        ConcurrentQueue<(bool IsActive, bool BlockingSubmitAllowed)> observations
    ) : IZLinkRuntimeFailureReporter
    {
        public void ReportHandlerException(Exception exception) { }

        public void ReportUnhandledCallbackException(Exception exception) { }

        public void ReportRuntimeTaskException(string taskName, Exception exception)
        {
            var blockingAllowed = true;
            try
            {
                ZLinkApplicationExecutionContext.EnsureBlockingSubmitAllowed();
            }
            catch (ZLinkFrameworkException)
            {
                blockingAllowed = false;
            }
            observations.Enqueue((ZLinkApplicationJobQueueInvocation.IsActive, blockingAllowed));
        }
    }

    [Fact]
    public async Task SameWorker_UnfilteredClientServer_SpawnedTaskRunAndAwait_PreserveContext_WithoutCrossMessageLeak()
    {
        var probe = new SpawnedContextProbe();
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .AddSendHandler<SpawnedContextHandler, SpawnedContextCommand>();
        });

        await using var provider = services.BuildServiceProvider();
        var registration = provider.GetRequiredService<ZLinkFrameworkRegistration>();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Detailed);
        var handlerRegistry = provider.GetRequiredService<ZLinkHandlerRegistry>();
        var handlerDispatcher = provider.GetRequiredService<ZLinkHandlerDispatcher>();
        var dispatchErrors = new ZLinkDispatchErrorReporter(registration.DispatchOptions);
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
            RoutingId.From("iso-spawn-server"),
            1,
            "plaintext",
            100,
            "inproc://iso-spawn-server"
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
                "iso-spawn",
                new AuditRuntimeFailureReporter(),
                CancellationToken.None,
                CancellationToken.None,
                dispatchContext.DispatchAsync,
                dispatchContext.Reject,
                maximumConcurrentTurns: 1,
                replyGate: replyGate,
                sharedInvocationOrigin: ZLinkApplicationJobOrigin.Remote
            );

        var flow1 = ZlinkStreamFlowId.Create();
        var flow2 = ZlinkStreamFlowId.Create();
        var messagesToDispose = new List<Message>();

        void Enqueue(string tag, bool awaitGate, string flowId)
        {
            var bodyMsg = ZLinkEnvelopeCodec.EncodeBody(
                new SpawnedContextCommand(tag, awaitGate),
                typeof(SpawnedContextCommand),
                registration.Codecs,
                out _
            );
            messagesToDispose.Add(bodyMsg);
            var header = new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Command,
                "work",
                nameof(SpawnedContextCommand),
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
            Enqueue("msg-1", awaitGate: true, flow1);
            await probe.FirstHandlerAtAwait.Task.WaitAsync(TimeSpan.FromSeconds(5));

            var flow3 = ZlinkStreamFlowId.Create();
            Enqueue("msg-2", awaitGate: false, flow2);
            Enqueue("msg-3", awaitGate: false, flow3);
            await probe.SecondHandlerDone.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await probe.ThirdHandlerDone.Task.WaitAsync(TimeSpan.FromSeconds(5));

            probe.ReleaseFirst.TrySetResult(true);
            await Task.WhenAll(probe.SpawnedTasks).WaitAsync(TimeSpan.FromSeconds(5));
            await dispatchQueue.DisposeAsync();
        }
        finally
        {
            foreach (var msg in messagesToDispose)
                msg.Dispose();
        }

        var obs = probe.Observations.ToArray();
        var enter1 = Assert.Single(obs, x => x.Stage == "enter" && x.MessageTag == "msg-1");
        Assert.Null(enter1.ObservedTag);
        Assert.Equal(flow1, enter1.FlowId);
        Assert.True(enter1.IsActive);
        Assert.Equal(ZLinkApplicationJobOrigin.Remote, enter1.Origin);

        var enter2 = Assert.Single(obs, x => x.Stage == "enter" && x.MessageTag == "msg-2");
        Assert.Null(enter2.ObservedTag);
        Assert.Equal(flow2, enter2.FlowId);
        Assert.True(enter2.IsActive);
        Assert.Equal(ZLinkApplicationJobOrigin.Remote, enter2.Origin);

        var enter3 = Assert.Single(obs, x => x.Stage == "enter" && x.MessageTag == "msg-3");
        Assert.Null(enter3.ObservedTag);
        Assert.True(enter3.IsActive);
        Assert.Equal(ZLinkApplicationJobOrigin.Remote, enter3.Origin);
        Assert.NotNull(enter2.Scope);
        Assert.Same(enter2.Scope, enter3.Scope);

        var afterAwait1 = Assert.Single(
            obs,
            x => x.Stage == "after-await" && x.MessageTag == "msg-1"
        );
        Assert.Equal("msg-1", afterAwait1.ObservedTag);
        Assert.Equal(flow1, afterAwait1.FlowId);
        Assert.True(afterAwait1.IsActive);
        Assert.Equal(ZLinkApplicationJobOrigin.Remote, afterAwait1.Origin);

        var taskRun1 = Assert.Single(obs, x => x.Stage == "task-run" && x.MessageTag == "msg-1");
        Assert.Equal("msg-1", taskRun1.ObservedTag);
        Assert.Equal(flow1, taskRun1.FlowId);
        Assert.True(taskRun1.IsActive);
        Assert.Equal(ZLinkApplicationJobOrigin.Remote, taskRun1.Origin);

        Assert.Equal(0UL, jobQueue.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task UnfilteredClientServer_FailureCancelAndShutdown_ReleasePermitOnce_AndKeepRejectReportOutsideScope()
    {
        var probe = new FailureControlProbe();
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .AddSendHandler<FailureControlHandler, FailureControlCommand>()
                .AddRequestHandler<
                    FailureControlHandler,
                    FailureControlRequest,
                    FailureControlReply
                >();
        });

        await using var provider = services.BuildServiceProvider();
        var registration = provider.GetRequiredService<ZLinkFrameworkRegistration>();
        var handlerRegistry = provider.GetRequiredService<ZLinkHandlerRegistry>();
        var handlerDispatcher = provider.GetRequiredService<ZLinkHandlerDispatcher>();
        var dispatchErrors = new ZLinkDispatchErrorReporter(registration.DispatchOptions);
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
            static () => false,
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
            RoutingId.From("iso-fail-server"),
            1,
            "plaintext",
            100,
            "inproc://iso-fail-server"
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

        var messagesToDispose = new List<Message>();
        ZLinkChannelReceiveLoop.ClientServerDispatchWork MakeWork(
            string messageName,
            byte[] jsonBytes
        )
        {
            var bodyMsg = new Message(jsonBytes.AsSpan());
            messagesToDispose.Add(bodyMsg);
            var header = new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Command,
                "work",
                messageName,
                ZLinkEnvelopeCodec.DefaultContentType,
                null,
                null,
                null,
                null,
                null
            );
            var lease = jobQueue.CountHeld(ZLinkApplicationJobOrigin.Remote, bodyMsg.Size);
            var received = storagePool.Rent();
            var view = new ZLinkMultipartPayloadView(bodyMsg, [0, 0, 0, bodyMsg.Size]);
            Assert.True(identity.TryBeginAcceptedWork());
            return new ZLinkChannelReceiveLoop.ClientServerDispatchWork(
                received,
                lease,
                (header, null, view),
                DateTimeOffset.UtcNow,
                Accepted: true,
                ReceivedTimestamp: 0
            );
        }

        ZLinkChannelReceiveLoop.ClientServerDispatchWork MakeEncodedWork(string mode)
        {
            var bodyMsg = ZLinkEnvelopeCodec.EncodeBody(
                new FailureControlCommand(mode),
                typeof(FailureControlCommand),
                registration.Codecs,
                out _
            );
            messagesToDispose.Add(bodyMsg);
            var header = new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Command,
                "work",
                nameof(FailureControlCommand),
                ZLinkEnvelopeCodec.DefaultContentType,
                null,
                null,
                null,
                null,
                null
            );
            var lease = jobQueue.CountHeld(ZLinkApplicationJobOrigin.Remote, bodyMsg.Size);
            var received = storagePool.Rent();
            var view = new ZLinkMultipartPayloadView(bodyMsg, [0, 0, 0, bodyMsg.Size]);
            Assert.True(identity.TryBeginAcceptedWork());
            return new ZLinkChannelReceiveLoop.ClientServerDispatchWork(
                received,
                lease,
                (header, null, view),
                DateTimeOffset.UtcNow,
                Accepted: true,
                ReceivedTimestamp: 0
            );
        }

        try
        {
            await using var dispatchQueue =
                new ZLinkChannelApplicationDispatchQueue<ZLinkChannelReceiveLoop.ClientServerDispatchWork>(
                    "iso-fail",
                    new AuditRuntimeFailureReporter(),
                    CancellationToken.None,
                    CancellationToken.None,
                    dispatchContext.DispatchAsync,
                    dispatchContext.Reject,
                    maximumConcurrentTurns: 1,
                    replyGate: replyGate,
                    sharedInvocationOrigin: ZLinkApplicationJobOrigin.Remote
                );

            probe.JobQueue = jobQueue;
            // 0. Unfiltered Command and Request each release their permit BEFORE handler line 1
            Assert.True(
                dispatchQueue.TryEnqueue(MakeEncodedWork("permit-check"), CancellationToken.None)
            );
            Assert.Equal(
                0UL,
                await probe.CommandPermitsAtStart.Task.WaitAsync(TimeSpan.FromSeconds(5))
            );

            var reqBody = ZLinkEnvelopeCodec.EncodeBody(
                new FailureControlRequest("permit-check"),
                typeof(FailureControlRequest),
                registration.Codecs,
                out _
            );
            messagesToDispose.Add(reqBody);
            var reqHeader = new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "work",
                nameof(FailureControlRequest),
                ZLinkEnvelopeCodec.DefaultContentType,
                "corr-permit-check",
                null,
                null,
                null,
                null
            );
            var reqLease = jobQueue.CountHeld(ZLinkApplicationJobOrigin.Remote, reqBody.Size);
            var reqReceived = storagePool.Rent();
            var reqView = new ZLinkMultipartPayloadView(reqBody, [0, 0, 0, reqBody.Size]);
            Assert.True(identity.TryBeginAcceptedWork());
            using var reqCtx = Systems.Zlink.Zlink.CreateContext();
            using var reqRouter = reqCtx.CreateRouterSocket();
            using var reqDealer = reqCtx.CreateDealerSocket();
            using var reqPoller = Systems.Zlink.Zlink.CreatePoller();
            reqPoller.Add(reqDealer, PollEventFlags.PollCompletion, 1);
            var reqEndpoint = $"inproc://permit-check-{Guid.NewGuid():N}";
            reqRouter.Bind(reqEndpoint);
            reqDealer.Connect(reqEndpoint);
            using var reqProbeMsg = Message.From([1]);
            var reqPending = reqDealer
                .Request()
                .Message(reqProbeMsg)
                .Timeout(TimeSpan.FromSeconds(5))
                .Async()
                .Reply;
            _ = reqPending.ContinueWith(
                static t => _ = t.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted
                    | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );
            Assert.True(reqRouter.Recv(reqReceived));
            await replyGate.CloseAsync();
            Assert.True(
                dispatchQueue.TryEnqueue(
                    new ZLinkChannelReceiveLoop.ClientServerDispatchWork(
                        reqReceived,
                        reqLease,
                        (reqHeader, null, reqView),
                        DateTimeOffset.UtcNow,
                        Accepted: true,
                        ReceivedTimestamp: 0
                    ),
                    CancellationToken.None
                )
            );
            Assert.Equal(
                0UL,
                await probe.RequestPermitsAtStart.Task.WaitAsync(TimeSpan.FromSeconds(5))
            );

            Assert.True(
                dispatchQueue.TryEnqueue(
                    MakeWork(
                        nameof(FailureControlCommand),
                        System.Text.Encoding.UTF8.GetBytes("{not-json")
                    ),
                    CancellationToken.None
                )
            );
            Assert.True(
                dispatchQueue.TryEnqueue(
                    MakeWork("UnknownCommand", System.Text.Encoding.UTF8.GetBytes("{}")),
                    CancellationToken.None
                )
            );
            Assert.True(
                dispatchQueue.TryEnqueue(MakeEncodedWork("sync-throw"), CancellationToken.None)
            );
            Assert.True(
                dispatchQueue.TryEnqueue(MakeEncodedWork("async-throw"), CancellationToken.None)
            );
            try
            {
                Assert.True(
                    dispatchQueue.TryEnqueue(MakeEncodedWork("cancel"), CancellationToken.None)
                );
                await probe.AsyncThrowStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await probe.CancelObserved.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            finally
            {
                probe.ReleaseAsyncThrow.TrySetResult(true);
            }
            Assert.True(probe.ObservedCanBeCanceled);
            await dispatchQueue.DisposeAsync();
            Assert.Equal(0UL, jobQueue.GetStatus().PermitsInUse);

            var reportObs = new ConcurrentQueue<(bool IsActive, bool BlockingSubmitAllowed)>();
            var rejectObs = new ConcurrentQueue<(bool IsActive, bool BlockingSubmitAllowed)>();
            var syncFaultSeen = new TaskCompletionSource<bool>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var asyncFaultSeen = new TaskCompletionSource<bool>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var blockFirst = new TaskCompletionSource<bool>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var firstStarted = new TaskCompletionSource<bool>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );

            await using var errQueue = new ZLinkChannelApplicationDispatchQueue<string>(
                "iso-err-scope",
                new ObservingFailureReporter(reportObs),
                CancellationToken.None,
                CancellationToken.None,
                async (item, ct) =>
                {
                    if (item == "sync-fault")
                    {
                        syncFaultSeen.TrySetResult(true);
                        throw new InvalidOperationException("sync-escape");
                    }
                    if (item == "async-fault")
                    {
                        await Task.Yield();
                        asyncFaultSeen.TrySetResult(true);
                        throw new InvalidOperationException("async-escape");
                    }
                    if (item == "hold")
                    {
                        firstStarted.TrySetResult(true);
                        await blockFirst.Task.ConfigureAwait(false);
                    }
                },
                item =>
                {
                    var blockingAllowed = true;
                    try
                    {
                        ZLinkApplicationExecutionContext.EnsureBlockingSubmitAllowed();
                    }
                    catch (ZLinkFrameworkException)
                    {
                        blockingAllowed = false;
                    }
                    rejectObs.Enqueue(
                        (ZLinkApplicationJobQueueInvocation.IsActive, blockingAllowed)
                    );
                },
                maximumConcurrentTurns: 1,
                sharedInvocationOrigin: ZLinkApplicationJobOrigin.Remote
            );

            Assert.True(errQueue.TryEnqueue("sync-fault", CancellationToken.None));
            Assert.True(errQueue.TryEnqueue("async-fault", CancellationToken.None));
            await syncFaultSeen.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await asyncFaultSeen.Task.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.True(errQueue.TryEnqueue("hold", CancellationToken.None));
            await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(errQueue.TryEnqueue("queued-for-reject", CancellationToken.None));
            blockFirst.TrySetResult(true);
            await errQueue.DisposeAsync();

            var deadline = DateTime.UtcNow.AddSeconds(5);
            while (reportObs.Count < 2 && DateTime.UtcNow < deadline)
                await Task.Delay(10);

            Assert.True(reportObs.Count >= 2);
            foreach (var (isActive, blockingAllowed) in reportObs)
            {
                Assert.False(isActive);
                Assert.True(blockingAllowed);
            }
            foreach (var (isActive, blockingAllowed) in rejectObs)
            {
                Assert.False(isActive);
                Assert.True(blockingAllowed);
            }
        }
        finally
        {
            foreach (var msg in messagesToDispose)
                msg.Dispose();
        }
    }

    [Fact]
    public async Task FilteredClientServer_KeepsPerMessageInvocationScope_AndReleasesPermitBeforeHandler()
    {
        var jobQueue = new ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                16,
                1
            )
        );
        var filterProbe = new FilterProbe(jobQueue);
        var services = new ServiceCollection();
        services.AddSingleton(filterProbe);
        services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.UseFilter<AsyncInspectingFilter>();
            options
                .AddClientServerChannel("work")
                .Server()
                .AddSendHandler<FilterCheckHandler, FilterCheckCommand>();
        });

        await using var provider = services.BuildServiceProvider();
        var registration = provider.GetRequiredService<ZLinkFrameworkRegistration>();
        var handlerRegistry = provider.GetRequiredService<ZLinkHandlerRegistry>();
        var handlerDispatcher = provider.GetRequiredService<ZLinkHandlerDispatcher>();
        var dispatchErrors = new ZLinkDispatchErrorReporter(registration.DispatchOptions);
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
            static () => false,
            dispatchErrors
        );
        var identity = new ZLinkClientServerServerIdentity(
            "work",
            RoutingId.From("iso-filter-server"),
            1,
            "plaintext",
            100,
            "inproc://iso-filter-server"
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
                "iso-filter",
                new AuditRuntimeFailureReporter(),
                CancellationToken.None,
                CancellationToken.None,
                dispatchContext.DispatchAsync,
                dispatchContext.Reject,
                maximumConcurrentTurns: 1,
                replyGate: replyGate
            );

        using var bodyMsg = ZLinkEnvelopeCodec.EncodeBody(
            new FilterCheckCommand("ok"),
            typeof(FilterCheckCommand),
            registration.Codecs,
            out _
        );
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Command,
            "work",
            nameof(FilterCheckCommand),
            ZLinkEnvelopeCodec.DefaultContentType,
            null,
            null,
            null,
            null,
            null
        );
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

        await filterProbe.Done.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await dispatchQueue.DisposeAsync();

        var entries = filterProbe.Log.ToArray();
        var before = Assert.Single(entries, x => x.Stage == "filter-before-await");
        Assert.True(before.IsActive);
        Assert.True(before.HasLease);
        Assert.Equal(1UL, before.PermitsInUse);

        var after = Assert.Single(entries, x => x.Stage == "filter-after-await");
        Assert.True(after.IsActive);
        Assert.True(after.HasLease);
        Assert.Equal(1UL, after.PermitsInUse);

        var handler = Assert.Single(entries, x => x.Stage == "handler");
        Assert.True(handler.IsActive);
        Assert.False(handler.HasLease);
        Assert.Equal(0UL, handler.PermitsInUse);
        Assert.Equal(0UL, jobQueue.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task HandlerInvocation_CancelableCancellationToken_DoesNotBox()
    {
        var state = new BoxingProbeState();
        var services = new ServiceCollection();
        services.AddSingleton(state);
        services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .AddSendHandler<BoxingProbeHandler, BoxingProbeCommand>();
        });

        await using var provider = services.BuildServiceProvider();
        var registration = provider.GetRequiredService<ZLinkFrameworkRegistration>();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Off);
        var handlerRegistry = provider.GetRequiredService<ZLinkHandlerRegistry>();
        var handlerDispatcher = provider.GetRequiredService<ZLinkHandlerDispatcher>();
        var endpoint = handlerRegistry.GetCommand(
            "work",
            registration.Channels["work"].HandlerGroups,
            nameof(BoxingProbeCommand)
        );
        Assert.NotNull(endpoint.TypedInvoker);

        var message = new BoxingProbeCommand(1);
        var context = new ZLinkMessageContext(
            null,
            "work",
            nameof(BoxingProbeCommand),
            ZLinkEnvelopeCodec.DefaultContentType,
            null,
            null
        );
        using var cts = new CancellationTokenSource();
        var cancelableToken = cts.Token;

        ValueTask DispatchUncancelable() =>
            AsVoid(
                handlerDispatcher.DispatchAsync(
                    endpoint,
                    message,
                    context,
                    ZLinkHandlerDispatchKind.ChannelSend,
                    CancellationToken.None
                )
            );
        ValueTask DispatchCancelable() =>
            AsVoid(
                handlerDispatcher.DispatchAsync(
                    endpoint,
                    message,
                    context,
                    ZLinkHandlerDispatchKind.ChannelSend,
                    cancelableToken
                )
            );

        for (var i = 0; i < 64; i++)
        {
            await DispatchUncancelable();
            await DispatchCancelable();
        }

        // Dispatching through ZLinkHandlerDispatcher with a cancelable token must not
        // allocate more than CancellationToken.None (no 24-byte CancellationToken boxing).
        var uncancelableBytes = await PerCallAllocation.MinWindowAsync(DispatchUncancelable, 500);
        var cancelableBytes = await PerCallAllocation.MinWindowAsync(DispatchCancelable, 500);

        Assert.Equal(cancelableToken, state.LastToken);
        Assert.True(state.Count > 1000);
        Assert.Equal(uncancelableBytes, cancelableBytes);

        static async ValueTask AsVoid(ValueTask<ZLinkHandlerDispatchResult> task) =>
            await task.ConfigureAwait(false);
    }

    [Fact]
    public async Task SharedTurnScope_ThrowsClearErrorOnOwnerOperations_AndDoesNotFlowIntoSessionOrDetachedCallbacks()
    {
        using (
            var turn = ZLinkApplicationJobQueueInvocation.EnterActiveTurn(
                ZLinkApplicationJobOrigin.Remote
            )
        )
        {
            Assert.True(ZLinkApplicationJobQueueInvocation.IsActive);
            var scope = ZLinkApplicationJobQueueInvocation.CurrentScope;
            Assert.NotNull(scope);
            Assert.Null(scope!.Owner);

            var relayError = Assert.Throws<InvalidOperationException>(() => scope.EnterRelay());
            Assert.Contains("EnterRelay", relayError.Message, StringComparison.Ordinal);

            var countAgainError = Assert.Throws<InvalidOperationException>(() =>
                ZLinkApplicationJobQueueInvocation.EnsureQueuedPermit()
            );
            Assert.Contains("CountAgain", countAgainError.Message, StringComparison.Ordinal);

            var failureReporter = new ObservingFailureReporter(new());
            await using var serial = new ZLinkSessionSerialExecutor(new object(), failureReporter);

            // 1. Actor binding replacement path: ZLinkSessionSerialExecutor.ExecuteInfrastructure
            var infraDone = new TaskCompletionSource<bool>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            Assert.True(
                serial.ExecuteInfrastructure(() =>
                {
                    var active = ZLinkApplicationJobQueueInvocation.IsActive;
                    ZLinkApplicationJobQueueInvocation.EnsureQueuedPermit();
                    infraDone.TrySetResult(active);
                    return ValueTask.CompletedTask;
                })
            );
            Assert.False(await infraDone.Task.WaitAsync(TimeSpan.FromSeconds(5)));

            // 2. Session terminal callback path: SuppressFlow + ZLinkSessionSerialExecutor.ExecuteFinal
            var finalDone = new TaskCompletionSource<bool>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            bool postedFinal;
            using (ExecutionContext.SuppressFlow())
            {
                postedFinal = serial.ExecuteFinal(() =>
                {
                    var active = ZLinkApplicationJobQueueInvocation.IsActive;
                    ZLinkApplicationJobQueueInvocation.EnsureQueuedPermit();
                    finalDone.TrySetResult(active);
                    return ValueTask.CompletedTask;
                });
            }
            Assert.True(postedFinal);
            Assert.False(await finalDone.Task.WaitAsync(TimeSpan.FromSeconds(5)));

            // 3. Spot / EntrySpot dispatch pump detached startup path: WithoutExecutionContextFlow + TryRunDetached
            var runner = new ZLinkRuntimeTaskRunner(
                failureReporter,
                CancellationToken.None,
                new object()
            );
            try
            {
                var detachedDone = new TaskCompletionSource<bool>(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var started = ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(() =>
                    runner.TryRunDetached(
                        "shared-turn-isolation-check",
                        _ =>
                        {
                            var active = ZLinkApplicationJobQueueInvocation.IsActive;
                            ZLinkApplicationJobQueueInvocation.EnsureQueuedPermit();
                            detachedDone.TrySetResult(active);
                            return ValueTask.CompletedTask;
                        }
                    )
                );
                Assert.True(started);
                Assert.False(await detachedDone.Task.WaitAsync(TimeSpan.FromSeconds(5)));
            }
            finally
            {
                await runner.StopAsync();
            }
        }
    }
}
