using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Fact]
    public async Task Actor_create_deadline_aborts_reservation_before_target_handoff()
    {
        const string actorId = "deadline-before-target-handoff";
        const int timeoutMs = 250;
        ReservedActorCreationStore? store = null;
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            locationStoreWrapper: inner => store = new ReservedActorCreationStore(inner, actorId),
            defaultRequestTimeout: TimeSpan.FromMilliseconds(timeoutMs),
            objectClient: true,
            includeActorFactory: false,
            preseedActorOwnership: false
        );
        Assert.NotNull(store);
        try
        {
            AdmitAcceptingPeer(node);
            var locationStore = RequireLocationStore(runtime);
            await PublishAcceptingNodeAsync(runtime, locationStore);
            _ = HandleRemoteCreatesOnAcceptingNode(node, runtime, locationStore);
            var manager = new ZLinkActorManagerService(runtime);
            var create = manager.GetOrCreate(actorId, "probe").InMesh("entry").Async().AsTask();
            await store.ReservationEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await create.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, failure.Kind);
            store.ReleaseReservation.TrySetResult();
            await store.ReservationFinished.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await store.AbortWriteObserved.Task.WaitAsync(TimeSpan.FromSeconds(5));

            var authorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
            var authority = await locationStore.ReadAuthorityAsync(authorityKey);
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(authority);
        }
        finally
        {
            store.ReleaseReservation.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Actor_create_caller_deadline_does_not_wait_for_late_ready_store_reply()
    {
        const string actorId = "late-ready-store-reply";
        LateActorCreationStore? store = null;
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            locationStoreWrapper: inner => store = new LateActorCreationStore(inner),
            defaultRequestTimeout: TimeSpan.FromMilliseconds(250),
            objectClient: true,
            includeActorFactory: false,
            preseedActorOwnership: false
        );
        Assert.NotNull(store);
        var unobservedTaskException = 0;
        EventHandler<UnobservedTaskExceptionEventArgs> onUnobserved = (_, args) =>
        {
            if (
                args
                    .Exception.ToString()
                    .Contains("late Store reply failed", StringComparison.Ordinal)
            )
                Interlocked.Exchange(ref unobservedTaskException, 1);
        };
        TaskScheduler.UnobservedTaskException += onUnobserved;
        try
        {
            AdmitAcceptingPeer(node);
            var locationStore = RequireLocationStore(runtime);
            await PublishAcceptingNodeAsync(runtime, locationStore);
            _ = HandleRemoteCreatesOnAcceptingNode(node, runtime, locationStore);
            var manager = new ZLinkActorManagerService(runtime);
            var create = manager.GetOrCreate(actorId, "probe").InMesh("entry").Async().AsTask();
            var initial = await Task.WhenAny(
                store.CommitEntered.Task,
                create.WaitAsync(TimeSpan.FromSeconds(5))
            );
            if (initial != store.CommitEntered.Task)
                Assert.Fail(
                    $"Actor create completed before the Store commit: {await create}; writes={string.Join("|", store.ObservedKeys)}"
                );

            // The Store commit stays held until after the caller is observed to finish, so the
            // caller can only end by its deadline: any wait on the Store reply would hang here.
            ZLinkActorCreateResult? result = null;
            Exception? failure = null;
            try
            {
                result = await create.WaitAsync(TimeSpan.FromSeconds(2));
            }
            catch (Exception exception)
            {
                failure = exception;
            }
            finally
            {
                store.ReleaseCommit.TrySetResult();
            }

            Assert.Null(result);
            var deadline = Assert.IsType<ZLinkFrameworkException>(failure);
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, deadline.Kind);
            await store.CommitFinished.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Task.Delay(50);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Assert.Equal(0, Volatile.Read(ref unobservedTaskException));
            Assert.NotNull(store.TerminalKey);
            Assert.IsType<ZLinkStoreReadResult.Found>(
                await store.ReadAsync(store.TerminalKey!.Value)
            );

            var authority = await runtime
                .Registration.Locations.ResolveStore()!
                .ReadAuthorityAsync(ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId));
            var retainedAuthority = Assert.IsType<ZLinkAuthorityReadResult.Found>(authority);
            Assert.True(
                ZLinkActorAuthorityPayloadCodec.TryDecode(
                    retainedAuthority.Snapshot.Payload.Span,
                    out var readyAuthority
                )
            );
            Assert.Equal(ZLinkActorAuthorityState.Ready, readyAuthority.State);
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= onUnobserved;
            store.ReleaseCommit.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class ReservedActorCreationStore(IZLinkLocationStore inner, string actorId)
        : IZLinkLocationStore
    {
        internal TaskCompletionSource ReservationEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseReservation { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReservationFinished { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource AbortWriteObserved { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int reservationReleased;

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var isReservation = request
                .Mutations.OfType<ZLinkStoreMutation.Put>()
                .Any(mutation => mutation.Key.Value.Contains(actorId, StringComparison.Ordinal));
            var result = await inner.WriteAsync(request, cancellationToken).ConfigureAwait(false);
            if (isReservation)
            {
                ReservationEntered.TrySetResult();
                try
                {
                    await ReleaseReservation.Task.ConfigureAwait(false);
                }
                finally
                {
                    Interlocked.Exchange(ref reservationReleased, 1);
                    ReservationFinished.TrySetResult();
                }
            }
            else if (
                Volatile.Read(ref reservationReleased) != 0
                && request.Mutations.Any(mutation =>
                    mutation switch
                    {
                        ZLinkStoreMutation.Put put => put.Key.Value.Contains(
                            actorId,
                            StringComparison.Ordinal
                        ),
                        ZLinkStoreMutation.Delete delete => delete.Key.Value.Contains(
                            actorId,
                            StringComparison.Ordinal
                        ),
                        ZLinkStoreMutation.Add add => add.Key.Value.Contains(
                            actorId,
                            StringComparison.Ordinal
                        ),
                        _ => false,
                    }
                )
            )
            {
                AbortWriteObserved.TrySetResult();
            }
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    private sealed class LateActorCreationStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        internal TaskCompletionSource CommitEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseCommit { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource CommitFinished { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal ZLinkStoreKey? TerminalKey { get; private set; }
        internal List<string> ObservedKeys { get; } = [];

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            ObservedKeys.AddRange(
                request.Mutations.Select(mutation =>
                    mutation switch
                    {
                        ZLinkStoreMutation.Put put => put.Key.Value,
                        ZLinkStoreMutation.Delete delete => delete.Key.Value,
                        ZLinkStoreMutation.Add add => add.Key.Value,
                        _ => "unknown",
                    }
                )
            );
            var terminal = request
                .Mutations.OfType<ZLinkStoreMutation.Put>()
                .FirstOrDefault(mutation =>
                    mutation.Key.Value.Contains("creation-terminal\0", StringComparison.Ordinal)
                );
            if (terminal is not null)
            {
                TerminalKey = terminal.Key;
                _ = await inner.WriteAsync(request, CancellationToken.None).ConfigureAwait(false);
                CommitEntered.TrySetResult();
                await ReleaseCommit.Task.ConfigureAwait(false);
                try
                {
                    throw new InvalidOperationException(
                        "late Store reply failed after caller deadline"
                    );
                }
                finally
                {
                    CommitFinished.TrySetResult();
                }
            }
            return await inner.WriteAsync(request, cancellationToken).ConfigureAwait(false);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }
}
