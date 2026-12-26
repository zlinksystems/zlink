using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Zlink.Framework.Internal;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed partial class ProviderLocationRepositoryAuthorityTests
{
    [Theory]
    [InlineData("object-counter-missing", false)]
    [InlineData("owner-counter-missing", false)]
    [InlineData("object-generation", false)]
    [InlineData("owner-generation", false)]
    [InlineData("capacity", false)]
    [InlineData("request-length", false)]
    [InlineData("request-digest", false)]
    [InlineData("request-missing", true)]
    [InlineData("actor-reference", true)]
    [InlineData("spot-reference", true)]
    [InlineData("instance", true)]
    public async Task IsolationChecksReservationInputsBeforeReleasingCapacity(
        string scenario,
        bool eligible
    )
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryProviderLocationStore(time);
        var observed = new InspectAuthorityBatchLocationStore(store);
        var repository = new ZLinkProviderLocationRepository(observed, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var owner = runtime.OwnerToken;
        var kind = scenario switch
        {
            "spot-reference" => ZLinkPlacementObjectKind.UserSpot,
            "instance" => ZLinkPlacementObjectKind.InstanceSpot,
            _ => ZLinkPlacementObjectKind.Actor,
        };
        var spot = kind != ZLinkPlacementObjectKind.Actor;
        var node =
            kind == ZLinkPlacementObjectKind.InstanceSpot
                ? SpotReclaimDescriptor("reserved-node", owner, kind)
                : Descriptor("reserved-node", owner);
        await repository.UpdateMeshNodeAsync(node, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("reserved", node, owner, kind);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );
        var raw = ZLinkProviderLocationRepository.AuthorityMetaKey(request.Key);
        var creation = ZLinkProviderLocationRepository.CreationRequestKey(
            reserved.Reservation.ReservationVersion
        );
        var descriptor = ZLinkProviderLocationRepository.MeshKey(node.MeshName, node.Rid);
        var incarnation = ObjectCounterKey(request.Key);
        var generation = AuthorityOwnerCounterKey(request.Key);
        var pending = ZLinkProviderLocationRepository.CapacityCounterKey(
            node.MeshName,
            node.Rid.ToHex(),
            spot ? "spots" : "actors",
            true
        );
        var json = JsonNode.Parse((await ReadAsync(raw)).Bytes.Span)!.AsObject();
        json["payload"] = Convert.ToBase64String("ZLAU"u8);
        if (scenario is "actor-reference" or "spot-reference")
            json["pendingCreation"]!["requestContentReference"] = "";
        if (scenario == "capacity")
            json["allocation"]!["capacity"]!["actors"] = 2;
        var writes = new List<ZLinkStoreMutation>
        {
            new ZLinkStoreMutation.Put(raw, JsonSerializer.SerializeToUtf8Bytes(json), null),
        };
        if (scenario is "object-counter-missing" or "owner-counter-missing")
            writes.Add(
                new ZLinkStoreMutation.Delete(
                    scenario == "object-counter-missing" ? incarnation : generation
                )
            );
        if (scenario is "object-generation" or "owner-generation")
            writes.Add(
                new ZLinkStoreMutation.Put(
                    scenario == "object-generation" ? incarnation : generation,
                    "1"u8.ToArray(),
                    null
                )
            );
        if (scenario == "request-missing")
            writes.Add(new ZLinkStoreMutation.Delete(creation));
        if (scenario is "request-length" or "request-digest")
        {
            var bytes = (await ReadAsync(creation)).Bytes.ToArray();
            if (scenario == "request-length")
                bytes = bytes[1..];
            else
                bytes[0] ^= 1;
            writes.Add(new ZLinkStoreMutation.Put(creation, bytes, null));
        }
        var corrupt = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(new([], writes))
        );
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repository.ReadTypedAuthorityAsync(request.Key).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
        var before = await store.ReadAsync(creation);
        Assert.Equal("1", await ReadCounterAsync(store, pending));
        ZLinkStoreWriteRequest? release = null;
        observed.Inspect = batch =>
        {
            if (batch.Mutations.Contains(new ZLinkStoreMutation.Delete(raw)))
                release = batch;
            return Task.CompletedTask;
        };
        // The first renewal scans the leases, and every one of them has confirmed.
        var releaseAt = options.OwnerLeaseRenewInterval + ReleaseWaitTime;
        for (
            var elapsed = TimeSpan.Zero;
            elapsed < releaseAt;
            elapsed += options.OwnerLeaseRenewInterval
        )
        {
            time.Advance(options.OwnerLeaseRenewInterval);
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
            await AwaitIsolationCleanupAsync(repository);
        }
        if (!eligible)
        {
            Assert.Null(release);
            Assert.Equal(corrupt.PutVersions[raw], (await ReadAsync(raw)).Version);
            Assert.Single(await ScanKeysAsync(store, "authority-isolation\0"));
            Assert.Equal(
                Assert.IsType<ZLinkStoreReadResult.Found>(before).Value.Version,
                (await ReadAsync(creation)).Version
            );
            Assert.Equal("1", await ReadCounterAsync(store, pending));
            return;
        }
        Assert.NotNull(release);
        foreach (var key in new[] { descriptor, incarnation, generation })
            Assert.Contains(
                new ZLinkStoreCondition.Version(key, (await ReadAsync(key)).Version),
                release.Conditions
            );
        if (before is ZLinkStoreReadResult.Found found)
            Assert.Contains(
                new ZLinkStoreCondition.Version(creation, found.Value.Version),
                release.Conditions
            );
        else if (kind != ZLinkPlacementObjectKind.InstanceSpot)
            Assert.Contains(new ZLinkStoreCondition.Missing(creation), release.Conditions);
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(creation));
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(raw));
        Assert.Equal("0", await ReadCounterAsync(store, pending));
        async Task<ZLinkStoreValue> ReadAsync(ZLinkStoreKey key) =>
            Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(key)).Value;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task IsolationSurvivesExternalAuthorityReplacementOrRemoval(bool replace)
    {
        var (store, repository, request) = await SeedInventoryFixtureAsync(1);
        var key = request.Participants.Single().Key;
        var raw = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
        var healthy = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(raw));
        Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repository.ReadTypedAuthorityAsync(key)
        );
        await store.WriteAsync(new([], [new ZLinkStoreMutation.Put(raw, "{"u8.ToArray(), null)]));
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repository.ReadTypedAuthorityAsync(key).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
        var marker = Assert.Single(await ScanKeysAsync(store, "authority-isolation\0"));
        ZLinkStoreMutation change = replace
            ? new ZLinkStoreMutation.Put(raw, healthy.Value.Bytes, null)
            : new ZLinkStoreMutation.Delete(raw);
        await store.WriteAsync(new([], [change]));
        var fresh = new ZLinkProviderLocationRepository(store);
        var lookup = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            fresh.ReadTypedAuthorityAsync(key).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, lookup.Kind);
        var recovery = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            fresh.ReadAuthorityAsync(key).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, recovery.Kind);
        Assert.Equal(marker, Assert.Single(await ScanKeysAsync(store, "authority-isolation\0")));
    }

    [Theory]
    [InlineData(4, 40)]
    [InlineData(39, 75)]
    [InlineData(40, 75)]
    public async Task IsolationWaitsFromTheLastUnconfirmedLeaseExpiry(
        int leaseSeconds,
        int releaseSeconds
    )
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryProviderLocationStore(time);
        var observed = new InspectAuthorityBatchLocationStore(store);
        var options = new ZLinkLocationOptions();
        var interval = options.OwnerLeaseRenewInterval;
        var repository = new ZLinkProviderLocationRepository(observed, time);
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var old = await ClaimAsync(
            repository,
            "previous-owner",
            TimeSpan.FromSeconds(leaseSeconds)
        );
        var node = Descriptor("previous-node", old);
        await repository.UpdateMeshNodeAsync(node, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("prior", node, old);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(
                reserved.Reservation,
                ActorPayload("prior", node, old, ZLinkActorAuthorityState.Ready)
            )
        );
        var raw = ZLinkProviderLocationRepository.AuthorityMetaKey(request.Key);
        var initial = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(raw));
        var json = JsonNode.Parse(initial.Value.Bytes.Span)!.AsObject();
        json["payload"] = Convert.ToBase64String("ZLAU"u8);
        await store.WriteAsync(
            new(
                [],
                [new ZLinkStoreMutation.Put(raw, JsonSerializer.SerializeToUtf8Bytes(json), null)]
            )
        );
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repository.ReadTypedAuthorityAsync(request.Key).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
        ZLinkStoreWriteRequest? release = null;
        observed.Inspect = batch =>
        {
            if (batch.Mutations.Contains(new ZLinkStoreMutation.Delete(raw)))
                release = batch;
            return Task.CompletedTask;
        };
        var releaseAt = TimeSpan.FromSeconds(releaseSeconds);
        for (var elapsed = TimeSpan.Zero; elapsed < releaseAt; elapsed += interval)
        {
            Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(raw));
            Assert.Null(release);
            time.Advance(interval);
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
            await AwaitIsolationCleanupAsync(repository);
        }
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(raw));
        Assert.NotNull(release);
        // A claim that the last scan did not see advances this counter.
        Assert.Contains(
            release.Conditions,
            condition =>
                condition is ZLinkStoreCondition.Version version
                && version.Key == ZLinkProviderLocationRepository.OwnerCounterKey
        );
    }

    [Fact]
    public async Task ExpiredIsolationPageCannotExtendLeaseOrAcknowledgePartialScan()
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryProviderLocationStore(time);
        var observed = new InspectAuthorityBatchLocationStore(store);
        var repository = new ZLinkProviderLocationRepository(observed, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var owner = ZLinkProviderLocationRepository.OwnerKey(runtime.OwnerId);
        var before = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(owner));
        var spot = ZLinkAuthorityKeyCodec.EncodeSpot("expired");
        var raw = ZLinkProviderLocationRepository.AuthorityMetaKey(spot);
        await store.WriteAsync(new([], [new ZLinkStoreMutation.Put(raw, "{"u8.ToArray(), null)]));
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repository.ReadTypedAuthorityAsync(spot).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
        observed.ScanOverride = async request =>
        {
            if (request.Prefix != "authority-isolation\0")
                return await store.ScanAsync(request);
            if (request.Cursor is not null)
                return new ZLinkStoreScanResult.Expired();
            var first = Assert.IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(request));
            Assert.Single(first.Value.Items);
            return new ZLinkStoreScanResult.Page(
                first.Value with
                {
                    NextCursor = new ZLinkStoreScanCursor("expired"),
                }
            );
        };
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        var after = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(owner));
        Assert.Equal(before.Value.Version, after.Value.Version);
        Assert.Equal(before.Value.ExpiresAt, after.Value.ExpiresAt);
        Assert.Empty(await ScanKeysAsync(store, "authority-isolation-ack\0"));
        observed.ScanOverride = null;
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Single(await ScanKeysAsync(store, "authority-isolation-ack\0"));
    }

    [Theory]
    [InlineData(ZLinkLocationStoreLimits.MaximumUniqueKeys - 1)]
    [InlineData(ZLinkLocationStoreLimits.MaximumUniqueKeys)]
    [InlineData(ZLinkLocationStoreLimits.MaximumUniqueKeys + 1)]
    [InlineData(ZLinkLocationStoreLimits.MaximumUniqueKeys + 1, true)]
    public async Task RenewStagesIsolationAcknowledgmentsWithinProviderBatchLimit(
        int markerCount,
        bool changeRevisionDuringSplit = false
    )
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var observed = new InspectAuthorityBatchLocationStore(backing);
        var repository = new ZLinkProviderLocationRepository(observed, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var ownerKey = ZLinkProviderLocationRepository.OwnerKey(runtime.OwnerToken.OwnerId);
        var ownerBefore = Assert
            .IsType<ZLinkStoreReadResult.Found>(await backing.ReadAsync(ownerKey))
            .Value;

        var markerMutations = new List<ZLinkStoreMutation>();
        for (var index = 0; index < markerCount; index++)
        {
            var id = $"batch-{index}";
            var key = new ZLinkStoreKey($"authority-isolation\0actor\0{id}");
            var generation = index.ToString("x32", CultureInfo.InvariantCulture);
            var marker = JsonSerializer.SerializeToUtf8Bytes(
                new
                {
                    recordVersion = 1,
                    kind = "actor",
                    id,
                    isolationGeneration = generation,
                    brokenRawVersion = "17",
                    isolatedAtStoreMs = (long?)null,
                }
            );
            markerMutations.Add(new ZLinkStoreMutation.Put(key, marker, null));
        }
        foreach (var chunk in markerMutations.Chunk(128))
            Assert.IsType<ZLinkStoreWriteResult.Applied>(await backing.WriteAsync(new([], chunk)));

        var writes = new List<ZLinkStoreWriteRequest>();
        var acknowledgmentBatches = 0;
        var revisionChanged = false;
        observed.Inspect = async batch =>
        {
            writes.Add(batch);
            if (
                changeRevisionDuringSplit
                && batch
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .Any(put =>
                        put.Key.Value.StartsWith(
                            "authority-isolation-ack\0",
                            StringComparison.Ordinal
                        )
                    )
                && Interlocked.Increment(ref acknowledgmentBatches) == 2
                && !revisionChanged
            )
            {
                Assert.NotEmpty(await ScanKeysAsync(backing, "authority-isolation-ack\0"));
                var ownerDuringStaging = Assert
                    .IsType<ZLinkStoreReadResult.Found>(await backing.ReadAsync(ownerKey))
                    .Value;
                Assert.Equal(ownerBefore.Version, ownerDuringStaging.Version);
                Assert.Equal(ownerBefore.ExpiresAt, ownerDuringStaging.ExpiresAt);
                revisionChanged = true;
                await backing.WriteAsync(
                    new(
                        [new ZLinkStoreCondition.Missing(new("authority-isolation-revision"))],
                        [
                            new ZLinkStoreMutation.Put(
                                new("authority-isolation-revision"),
                                JsonSerializer.SerializeToUtf8Bytes(
                                    new { recordVersion = 1, revision = "1" }
                                ),
                                null
                            ),
                            new ZLinkStoreMutation.Put(
                                new("authority-isolation\0actor\0added-during-stage"),
                                JsonSerializer.SerializeToUtf8Bytes(
                                    new
                                    {
                                        recordVersion = 1,
                                        kind = "actor",
                                        id = "added-during-stage",
                                        isolationGeneration = "ffffffffffffffffffffffffffffffff",
                                        brokenRawVersion = "17",
                                        isolatedAtStoreMs = (long?)null,
                                    }
                                ),
                                null
                            ),
                        ]
                    )
                );
            }
        };
        time.Advance(options.OwnerLeaseRenewInterval);
        var renewed = await runtime.RenewOwnerLeaseOnceAsync();
        Assert.True(renewed, runtime.GetHealthSnapshot().LeaseError);
        Assert.Equal(
            markerCount + (changeRevisionDuringSplit ? 1 : 0),
            (await ScanKeysAsync(backing, "authority-isolation-ack\0")).Count
        );
        Assert.Equal(changeRevisionDuringSplit, revisionChanged);
        if (changeRevisionDuringSplit)
        {
            var ownerAfter = Assert
                .IsType<ZLinkStoreReadResult.Found>(await backing.ReadAsync(ownerKey))
                .Value;
            Assert.NotEqual(ownerBefore.Version, ownerAfter.Version);
            Assert.NotEqual(ownerBefore.ExpiresAt, ownerAfter.ExpiresAt);
        }
        var capturedWrites = writes.ToArray();
        Assert.Contains(
            capturedWrites,
            batch =>
                batch.Mutations.Any(mutation =>
                    mutation is ZLinkStoreMutation.Put put
                    && put.Key == ZLinkProviderLocationRepository.OwnerKey(runtime.OwnerId)
                )
                && batch.Conditions.Any(condition =>
                    changeRevisionDuringSplit
                        ? condition is ZLinkStoreCondition.Version version
                            && version.Key.Value == "authority-isolation-revision"
                        : condition is ZLinkStoreCondition.Missing missing
                            && missing.Key.Value == "authority-isolation-revision"
                )
        );
        Assert.All(
            capturedWrites,
            batch =>
                Assert.True(
                    batch
                        .Conditions.SelectMany(ZLinkStoreBatchKeys.ForCondition)
                        .Union(batch.Mutations.Select(ZLinkStoreBatchKeys.ForMutation))
                        .Distinct()
                        .Count() <= ZLinkLocationStoreLimits.MaximumUniqueKeys
                )
        );
    }

    [Fact]
    public async Task IsolationReleaseDelayAndStoreFailureDoNotFailOwnerRenewal()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var observed = new InspectAuthorityBatchLocationStore(backing);
        var repository = new ZLinkProviderLocationRepository(observed, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());

        var markerKey = new ZLinkStoreKey("authority-isolation\0actor\0delayed");
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await backing.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(
                            markerKey,
                            JsonSerializer.SerializeToUtf8Bytes(
                                new
                                {
                                    recordVersion = 1,
                                    kind = "actor",
                                    id = "delayed",
                                    isolationGeneration = "00112233445566778899aabbccddeeff",
                                    brokenRawVersion = "17",
                                    isolatedAtStoreMs = (long?)null,
                                }
                            ),
                            null
                        ),
                    ]
                )
            )
        );

        var renewalWritten = false;
        var releaseReadStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseGate = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseReadCount = 0;
        observed.Inspect = batch =>
        {
            renewalWritten = batch.Mutations.Any(mutation =>
                mutation is ZLinkStoreMutation.Put put
                && put.Key == ZLinkProviderLocationRepository.OwnerKey(runtime.OwnerId)
            );
            return Task.CompletedTask;
        };
        observed.BeforeRead = async (key, cancellationToken) =>
        {
            if (renewalWritten && key == markerKey)
            {
                Interlocked.Increment(ref releaseReadCount);
                releaseReadStarted.TrySetResult();
                await releaseGate.Task.WaitAsync(cancellationToken);
                throw new IOException("simulated isolation cleanup read failure");
            }
        };

        try
        {
            time.Advance(options.OwnerLeaseRenewInterval);
            Assert.True(
                await runtime.RenewOwnerLeaseOnceAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(2))
            );
            await releaseReadStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
            time.Advance(options.OwnerLeaseRenewInterval);
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
            Assert.Equal(1, Volatile.Read(ref releaseReadCount));
        }
        finally
        {
            releaseGate.TrySetResult();
            await AwaitIsolationCleanupAsync(repository);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ShutdownWaitsForBackgroundIsolationCleanup(bool dispose)
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var observed = new InspectAuthorityBatchLocationStore(backing);
        var repository = new ZLinkProviderLocationRepository(observed, time);
        await using var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions(),
            repository,
            time
        );
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());

        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var marker = new ZLinkStoreKey("authority-isolation\0actor\0pending");
        observed.BeforeRead = async (key, _) =>
        {
            if (key != marker)
                return;
            started.TrySetResult();
            await release.Task;
        };

        try
        {
            repository.ScheduleIsolatedAuthorityRelease(
                new(
                    new HashSet<ZLinkAuthorityKey> { ZLinkAuthorityKeyCodec.EncodeActor("pending") }
                ),
                CancellationToken.None
            );
            await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var cleanup = Assert.IsAssignableFrom<Task>(repository.IsolationCleanupTask);
            var shutdown = ObserveShutdownAsync(cleanup);

            // Give an early shutdown a chance to report its order while the Store is blocked.
            await Task.WhenAny(shutdown, Task.Delay(TimeSpan.FromSeconds(1)));
            release.TrySetResult();

            Assert.True(
                await shutdown.WaitAsync(TimeSpan.FromSeconds(5)),
                "Isolation cleanup must complete before shutdown returns."
            );
        }
        finally
        {
            release.TrySetResult();
        }

        async Task<bool> ObserveShutdownAsync(Task cleanup)
        {
            if (dispose)
                await runtime.DisposeAsync();
            else
                await runtime.StopAsync();
            return cleanup.IsCompletedSuccessfully;
        }
    }

    [Fact]
    public async Task FailedLocalCompletionPostponesAcknowledgmentUntilNextScanResolvesIt()
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryProviderLocationStore(time);
        var repository = new ZLinkProviderLocationRepository(store, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var actor = new ZLinkActorRuntimeState("failed-isolation-disposal");
        runtime.CaptureExecutions = () => new HashSet<object> { actor };
        runtime.ExecutionsDiscarded += executions =>
        {
            foreach (var execution in executions.OfType<ZLinkActorRuntimeState>())
                execution.FenceRuntimeGeneration();
        };
        runtime.DiscardExecutionsAsync = _ =>
            ValueTask.FromException(new IOException("simulated local disposal failure"));
        var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        runtime.DiscardExecutionFailed = _ => failed.TrySetResult();
        var key = ZLinkAuthorityKeyCodec.EncodeActor(actor.ActorId);
        var raw = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
        await store.WriteAsync(new([], [new ZLinkStoreMutation.Put(raw, "{"u8.ToArray(), null)]));
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repository.ReadTypedAuthorityAsync(key).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);

        var lease = ZLinkProviderLocationRepository.OwnerKey(runtime.OwnerId);
        var before = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(lease));
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var after = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(lease));
        Assert.True(before.Value.ExpiresAt < after.Value.ExpiresAt);
        await failed.Task.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.Empty(await ScanKeysAsync(store, "authority-isolation-ack\0"));

        runtime.CaptureExecutions = static () => new HashSet<object>();
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Single(await ScanKeysAsync(store, "authority-isolation-ack\0"));
    }

    [Fact]
    public async Task InvalidIsolationTimestampDoesNotBlockLeaseAcknowledgment()
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryProviderLocationStore(time);
        var repository = new ZLinkProviderLocationRepository(store, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var authority = ZLinkAuthorityKeyCodec.EncodeActor("bad-time");
        var rawKey = ZLinkProviderLocationRepository.AuthorityMetaKey(authority);
        await store.WriteAsync(
            new([], [new ZLinkStoreMutation.Put(rawKey, "{"u8.ToArray(), null)])
        );
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repository.ReadTypedAuthorityAsync(authority).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);

        var markerKey = new ZLinkStoreKey("authority-isolation\0actor\0bad-time");
        var marker = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(markerKey));
        var malformed = JsonNode.Parse(marker.Value.Bytes.Span)!.AsObject();
        malformed["isolatedAtStoreMs"] = "invalid";
        await store.WriteAsync(
            new(
                [new ZLinkStoreCondition.Version(markerKey, marker.Value.Version)],
                [
                    new ZLinkStoreMutation.Put(
                        markerKey,
                        JsonSerializer.SerializeToUtf8Bytes(malformed),
                        null
                    ),
                ]
            )
        );

        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        await AwaitIsolationCleanupAsync(repository);
        Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(markerKey));
        Assert.Single(await ScanKeysAsync(store, "authority-isolation-ack\0"));
    }

    [Theory]
    [InlineData("claim")]
    [InlineData("staging-abort")]
    [InlineData("commit")]
    [InlineData("abort")]
    public async Task IsolationFencesAggregateTransitions(string transition)
    {
        var (store, reader, request) = await SeedInventoryFixtureAsync(1);
        var participant = request.Participants.Single().Key;
        var raw = ZLinkProviderLocationRepository.AuthorityMetaKey(participant);
        var fence = new ZLinkAggregateFence(request.AggregateId, request.AggregateGeneration);
        var aggregate = new ZLinkStoreKey(AggregatePrefix(fence));
        if (transition is "commit" or "abort")
            Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
                await reader.PrepareAggregateAsync(request)
            );
        var trigger = transition == "staging-abort" ? raw : aggregate;
        ZLinkStoreReadResult? before = null;
        var observed = new InspectAuthorityBatchLocationStore(store)
        {
            Inspect = async batch =>
            {
                if (
                    before is not null
                    || !batch.Mutations.Any(mutation =>
                        ZLinkStoreBatchKeys.ForMutation(mutation) == trigger
                    )
                )
                    return;
                before = await store.ReadAsync(aggregate);
                await store.WriteAsync(
                    new([], [new ZLinkStoreMutation.Put(raw, "{"u8.ToArray(), null)])
                );
                var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    reader.ReadTypedAuthorityAsync(participant).AsTask()
                );
                Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
            },
        };
        var writer = new ZLinkProviderLocationRepository(observed);
        await ClaimAsync(writer, "aggregate-writer");
        try
        {
            if (transition == "commit")
                Assert.NotEqual(
                    ZLinkAggregateCommitResult.Committed,
                    await writer.CommitAggregateAsync(fence)
                );
            else if (transition == "abort")
                Assert.NotEqual(
                    ZLinkAggregateAbortResult.Aborted,
                    await writer.AbortAggregateAsync(fence)
                );
            else
                Assert.IsNotType<ZLinkAggregatePrepareResult.Prepared>(
                    await writer.PrepareAggregateAsync(request)
                );
        }
        catch (ZLinkFrameworkException error)
        {
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, error.Kind);
        }
        Assert.NotNull(before);
        var after = await store.ReadAsync(aggregate);
        if (before is ZLinkStoreReadResult.Found original)
            Assert.Equal(
                original.Value.Version,
                Assert.IsType<ZLinkStoreReadResult.Found>(after).Value.Version
            );
        else
            Assert.IsType<ZLinkStoreReadResult.Missing>(after);
    }

    [Theory]
    [InlineData("authority-changed")]
    [InlineData("commit-delay")]
    [InlineData("reply-lost")]
    [InlineData("read-failed")]
    public async Task IsolationRequiresExactAuthorityAndReconcilesLostReplies(string race)
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryProviderLocationStore(time);
        var key = ZLinkAuthorityKeyCodec.EncodeActor("race");
        var authority = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
        var marker = new ZLinkStoreKey("authority-isolation\0actor\0race");
        await store.WriteAsync(
            new([], [new ZLinkStoreMutation.Put(authority, "{"u8.ToArray(), null)])
        );
        var writes = 0;
        var expectedTime = 0L;
        ZLinkStoreVersion? firstVersion = null;
        var observed = new InspectAuthorityBatchLocationStore(store)
        {
            BeforeRead = (target, _) =>
                target == authority && race == "read-failed"
                    ? Task.FromException(new IOException("Provider read failed."))
                    : Task.CompletedTask,
            Inspect = async batch =>
            {
                writes++;
                if (writes == 2)
                {
                    firstVersion ??= Assert
                        .IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(marker))
                        .Value.Version;
                    Assert.Equal(
                        new ZLinkStoreCondition.Version(marker, firstVersion.Value),
                        Assert.Single(batch.Conditions)
                    );
                    var stamp = Assert.IsType<ZLinkStoreMutation.Put>(
                        Assert.Single(batch.Mutations)
                    );
                    Assert.Equal(marker, stamp.Key);
                    using var stamped = JsonDocument.Parse(stamp.Bytes);
                    Assert.Equal(
                        expectedTime,
                        stamped.RootElement.GetProperty("isolatedAtStoreMs").GetInt64()
                    );
                    return;
                }
                if (race == "authority-changed")
                    await store.WriteAsync(new([], [new ZLinkStoreMutation.Delete(authority)]));
                if (race is "reply-lost" or "commit-delay")
                {
                    time.Advance(TimeSpan.FromSeconds(5));
                    expectedTime = time.GetUtcNow().ToUnixTimeMilliseconds();
                    if (race == "reply-lost")
                    {
                        var applied = Assert.IsType<ZLinkStoreWriteResult.Applied>(
                            await store.WriteAsync(batch)
                        );
                        firstVersion = applied.PutVersions[marker];
                        time.Advance(TimeSpan.FromSeconds(7));
                        expectedTime = time.GetUtcNow().ToUnixTimeMilliseconds();
                        throw new IOException("Provider reply lost after commit.");
                    }
                }
            },
        };
        var repository = new ZLinkProviderLocationRepository(observed, time);
        if (race == "authority-changed")
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await repository.ReadTypedAuthorityAsync(key)
            );
        else
        {
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                repository.ReadTypedAuthorityAsync(key).AsTask()
            );
            Assert.Equal(
                race == "read-failed"
                    ? ZLinkFrameworkErrorKind.Unavailable
                    : ZLinkFrameworkErrorKind.DataLost,
                failure.Kind
            );
        }
        if (race is "reply-lost" or "commit-delay")
        {
            Assert.Equal(2, writes);
            var isolated = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(marker));
            using var record = JsonDocument.Parse(isolated.Value.Bytes);
            Assert.Equal(
                expectedTime,
                record.RootElement.GetProperty("isolatedAtStoreMs").GetInt64()
            );
        }
        else
        {
            Assert.Equal(race == "read-failed" ? 0 : 1, writes);
            Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(marker));
        }
    }

    [Fact]
    public async Task MissingIsolationTimeAllowsAcknowledgmentButPreventsRelease()
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryProviderLocationStore(time);
        var observed = new InspectAuthorityBatchLocationStore(store);
        var repository = new ZLinkProviderLocationRepository(observed, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var actor = ZLinkAuthorityKeyCodec.EncodeActor("unknown-time");
        var raw = ZLinkProviderLocationRepository.AuthorityMetaKey(actor);
        var marker = new ZLinkStoreKey("authority-isolation\0actor\0unknown-time");
        await store.WriteAsync(new([], [new ZLinkStoreMutation.Put(raw, "{"u8.ToArray(), null)]));
        observed.Inspect = batch =>
            batch.Mutations.OfType<ZLinkStoreMutation.Put>().Any(put => put.Key == marker)
            && batch
                .Conditions.OfType<ZLinkStoreCondition.Version>()
                .Any(version => version.Key == marker)
                ? Task.FromException(new IOException("Timestamp write unavailable."))
                : Task.CompletedTask;
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repository.ReadTypedAuthorityAsync(actor).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
        var releaseAt = options.OwnerLeaseRenewInterval + ReleaseWaitTime;
        for (
            var elapsed = TimeSpan.Zero;
            elapsed <= releaseAt;
            elapsed += options.OwnerLeaseRenewInterval
        )
        {
            time.Advance(options.OwnerLeaseRenewInterval);
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
            await AwaitIsolationCleanupAsync(repository);
        }
        var isolated = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(marker));
        using var provisional = JsonDocument.Parse(isolated.Value.Bytes);
        Assert.Equal(
            JsonValueKind.Null,
            provisional.RootElement.GetProperty("isolatedAtStoreMs").ValueKind
        );
        Assert.Single(await ScanKeysAsync(store, "authority-isolation-ack\0"));
        Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(raw));
        observed.Inspect = null;
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        await AwaitIsolationCleanupAsync(repository);
        var pinned = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(marker));
        using var stamped = JsonDocument.Parse(pinned.Value.Bytes);
        Assert.Equal(
            time.GetUtcNow().ToUnixTimeMilliseconds(),
            stamped.RootElement.GetProperty("isolatedAtStoreMs").GetInt64()
        );
        Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(raw));
    }

    [Theory]
    [InlineData("unallocated", true)]
    [InlineData("object-counter", false)]
    [InlineData("owner-counter", false)]
    [InlineData("payload", true)]
    [InlineData("checksum", true)]
    [InlineData("wrong-magic", true)]
    [InlineData("reserved", true)]
    [InlineData("reserved-request-changed", false)]
    [InlineData("unacknowledged-lease", false)]
    [InlineData("missing-allocation", false)]
    [InlineData("changed-version", false)]
    [InlineData("new-claim", false)]
    public async Task IsolationReleaseChecksTimeAndCleanupEvidence(string damage, bool eligible)
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryProviderLocationStore(time);
        var observed = new InspectAuthorityBatchLocationStore(store);
        var repository = new ZLinkProviderLocationRepository(observed, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var owner = runtime.OwnerToken;
        const string id = "release";
        var descriptor = Descriptor("release-node", owner);
        var request = Reservation(id, descriptor, owner);
        var authority = ZLinkProviderLocationRepository.AuthorityMetaKey(request.Key);
        var marker = new ZLinkStoreKey("authority-isolation\0actor\0release");
        var revision = new ZLinkStoreKey("authority-isolation-revision");
        var corrupt = "{"u8.ToArray();
        ZLinkStoreKey? creation = null;
        if (damage == "unacknowledged-lease")
            await ClaimAsync(repository, "silent-host", TimeSpan.FromMinutes(5));
        if (
            damage
            is "payload"
                or "checksum"
                or "wrong-magic"
                or "missing-allocation"
                or "reserved"
                or "reserved-request-changed"
        )
        {
            await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
            var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(request)
            );
            if (damage is "reserved" or "reserved-request-changed")
                creation = ZLinkProviderLocationRepository.CreationRequestKey(
                    reserved.Reservation.ReservationVersion
                );
            else
                Assert.IsType<ZLinkObjectCommitResult.Committed>(
                    await repository.CommitAsync(
                        reserved.Reservation,
                        ActorPayload(id, descriptor, owner, ZLinkActorAuthorityState.Ready)
                    )
                );
            var initial = Assert.IsType<ZLinkStoreReadResult.Found>(
                await store.ReadAsync(authority)
            );
            var json = JsonNode.Parse(initial.Value.Bytes.Span)!.AsObject();
            if (damage == "checksum")
            {
                var corruptedPayload = Convert.FromBase64String(
                    json["payload"]!.GetValue<string>()
                );
                Assert.Equal("ZLAU"u8.ToArray(), corruptedPayload[..4]);
                corruptedPayload[^1] ^= 1;
                json["payload"] = Convert.ToBase64String(corruptedPayload);
            }
            else
            {
                json["payload"] = Convert.ToBase64String(
                    damage == "wrong-magic" ? "BAD!"u8 : "ZLAU"u8
                );
            }
            if (damage == "missing-allocation")
                json.Remove("allocation");
            corrupt = JsonSerializer.SerializeToUtf8Bytes(json);
        }
        if (damage == "object-counter")
            await SeedCounterAsync(store, ObjectCounterKey(request.Key), "2");
        if (damage == "owner-counter")
            await SeedCounterAsync(store, AuthorityOwnerCounterKey(request.Key), "2");
        var put = new ZLinkStoreWriteRequest(
            [],
            [new ZLinkStoreMutation.Put(authority, corrupt, null)]
        );
        var broken = Assert.IsType<ZLinkStoreWriteResult.Applied>(await store.WriteAsync(put));
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repository.ReadTypedAuthorityAsync(request.Key).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
        if (damage == "wrong-magic")
        {
            var recovery = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                repository.ReadAuthorityAsync(request.Key).AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, recovery.Kind);
        }
        ZLinkStoreWriteRequest? release = null;
        observed.Inspect = async batch =>
        {
            if (!batch.Mutations.Contains(new ZLinkStoreMutation.Delete(authority)))
                return;
            release = batch;
            if (damage == "changed-version")
                await store.WriteAsync(put);
            if (damage == "reserved-request-changed")
                await store.WriteAsync(
                    new(
                        [],
                        [new ZLinkStoreMutation.Put(creation!.Value, "changed"u8.ToArray(), null)]
                    )
                );
            if (damage == "new-claim")
            {
                var claimant = new ZLinkProviderLocationRepository(store, time);
                await using var other = new ZLinkLocationRuntime(options, claimant, time);
                // Pause after the competing claim, before that host can run its own cleanup.
                await ClaimAsync(claimant, other.OwnerId, options.OwnerLeaseTtl);
            }
        };
        var releaseAt = options.OwnerLeaseRenewInterval + ReleaseWaitTime;
        for (var elapsed = TimeSpan.Zero; elapsed < releaseAt; )
        {
            Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(marker));
            Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(authority));
            Assert.Null(release);
            time.Advance(options.OwnerLeaseRenewInterval);
            elapsed += options.OwnerLeaseRenewInterval;
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
            await AwaitIsolationCleanupAsync(repository);
        }
        if (!eligible)
        {
            Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(marker));
            Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(authority));
            if (damage is "changed-version" or "new-claim" or "reserved-request-changed")
                Assert.NotNull(release);
            else
                Assert.Null(release);
            return;
        }
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(authority));
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(marker));
        Assert.NotNull(release);
        Assert.Contains(
            new ZLinkStoreCondition.Version(authority, broken.PutVersions[authority]),
            release.Conditions
        );
        Assert.Contains(
            release.Conditions,
            condition => condition is ZLinkStoreCondition.Version version && version.Key == marker
        );
        Assert.Contains(
            release.Conditions,
            condition =>
                condition is ZLinkStoreCondition.Version version
                && version.Key == ZLinkProviderLocationRepository.OwnerCounterKey
        );
        Assert.Contains(
            release.Mutations,
            mutation => mutation is ZLinkStoreMutation.Put write && write.Key == revision
        );
        if (damage == "unallocated")
        {
            Assert.DoesNotContain(
                release.Mutations,
                mutation => mutation is ZLinkStoreMutation.Add
            );
            Assert.Contains(
                new ZLinkStoreCondition.Missing(ObjectCounterKey(request.Key)),
                release.Conditions
            );
            Assert.Contains(
                new ZLinkStoreCondition.Missing(AuthorityOwnerCounterKey(request.Key)),
                release.Conditions
            );
        }
        else
        {
            var capacity = ZLinkProviderLocationRepository.CapacityCounterKey(
                descriptor.MeshName,
                descriptor.Rid.ToHex(),
                "actors",
                creation is not null
            );
            var row = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(capacity));
            Assert.Equal("0"u8.ToArray(), row.Value.Bytes.ToArray());
            if (creation is { } requestKey)
                Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(requestKey));
        }
    }

    [Fact]
    public async Task IsolationRevisionRaceClosesOnlyTheAffectedActorBeforeLeaseAcknowledgment()
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryProviderLocationStore(time);
        var observed = new InspectAuthorityBatchLocationStore(store);
        var repository = new ZLinkProviderLocationRepository(observed, time);
        await using var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions(),
            repository,
            time
        );
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var owner = runtime.OwnerToken;
        var leaseKey = ZLinkProviderLocationRepository.OwnerKey(owner.OwnerId);
        var actor = new ZLinkActorRuntimeState("isolated");
        var healthy = new ZLinkActorRuntimeState("healthy");
        var disposed = false;
        // The host tracks the Actor until its disposal ends.
        runtime.CaptureExecutions = () =>
            disposed ? new HashSet<object> { healthy } : new HashSet<object> { actor, healthy };
        runtime.ExecutionsDiscarded += executions =>
        {
            foreach (var execution in executions.OfType<ZLinkActorRuntimeState>())
                execution.FenceRuntimeGeneration();
        };
        runtime.DiscardExecutionsAsync = executions =>
        {
            disposed = executions.SetEquals(new object[] { actor });
            return ValueTask.CompletedTask;
        };
        var key = ZLinkAuthorityKeyCodec.EncodeActor(actor.ActorId);
        var raw = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
        var broken = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new([], [new ZLinkStoreMutation.Put(raw, "{"u8.ToArray(), null)])
            )
        );
        var raced = false;
        var fencedAtLeaseWrite = new List<bool>();
        observed.Inspect = async batch =>
        {
            if (!batch.Mutations.OfType<ZLinkStoreMutation.Put>().Any(put => put.Key == leaseKey))
                return;
            if (raced)
            {
                fencedAtLeaseWrite.Add(actor.ContextInvalidated);
                return;
            }
            raced = true;
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                new ZLinkProviderLocationRepository(store).ReadTypedAuthorityAsync(key).AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
        };
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(raced);
        Assert.Equal(owner, runtime.OwnerToken);
        // The lease was written once after the race, with the Actor already closed.
        Assert.Equal(new[] { true }, fencedAtLeaseWrite);
        Assert.True(actor.ContextInvalidated);
        Assert.False(healthy.ContextInvalidated);
        // The acknowledgment follows the end of the local disposal.
        await runtime.DrainDiscardedLocalExecutionsAsync(CancellationToken.None);
        Assert.True(disposed);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Equal(owner, runtime.OwnerToken);
        var marker = Assert.IsType<ZLinkStoreReadResult.Found>(
            await store.ReadAsync(new("authority-isolation\0actor\0isolated"))
        );
        using var json = JsonDocument.Parse(marker.Value.Bytes);
        var generation = json.RootElement.GetProperty("isolationGeneration").GetString();
        Assert.Matches("^[0-9a-f]{32}$", generation);
        var ack = Assert.IsType<ZLinkStoreReadResult.Found>(
            await store.ReadAsync(
                new(
                    $"authority-isolation-ack\0actor\0isolated\0{generation}\0{owner.OwnerId}\0{owner.LeaseGeneration}"
                )
            )
        );
        using var confirmation = JsonDocument.Parse(ack.Value.Bytes);
        Assert.Equal(
            generation,
            confirmation.RootElement.GetProperty("isolationGeneration").GetString()
        );
        Assert.Equal(
            broken.PutVersions[raw].Value,
            confirmation.RootElement.GetProperty("brokenRawVersion").GetString()
        );
        Assert.Equal(owner.OwnerId, confirmation.RootElement.GetProperty("ownerId").GetString());
    }

    [Fact]
    public async Task UnreadableAuthorityIsIsolatedOnceWithItsRawVersionAndDomainRevision()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(store);
        var owner = await ClaimAsync(repository, "isolation-owner");
        var descriptor = Descriptor("isolation-node", owner);
        await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);

        // The shared key is the domain revision. Each kind needs its own marker for this ID.
        var actor = await IsolateAsync(ZLinkPlacementObjectKind.Actor);
        var spot = await IsolateAsync(ZLinkPlacementObjectKind.UserSpot);
        var revision = Assert.Single(actor.Versions.Keys.Intersect(spot.Versions.Keys));
        Assert.NotEqual(actor.Versions[revision], spot.Versions[revision]);
        foreach (var (batch, versions) in new[] { actor, spot })
        {
            var marker = Assert.Single(versions.Keys, key => key != revision);
            Assert.Contains(new ZLinkStoreCondition.Missing(marker), batch.Conditions);
            Assert.Contains(
                batch.Mutations,
                item => item is ZLinkStoreMutation.Put put && put.Key == marker
            );
        }

        async Task<(
            ZLinkStoreWriteRequest Batch,
            Dictionary<ZLinkStoreKey, ZLinkStoreVersion> Versions
        )> IsolateAsync(ZLinkPlacementObjectKind kind)
        {
            var request = Reservation("same-id", descriptor, owner, kind);
            Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(request)
            );
            var key = ZLinkProviderLocationRepository.AuthorityMetaKey(request.Key);
            var original = await ReadAsync(key);
            var writes = new List<ZLinkStoreWriteRequest>();
            var observed = new InspectAuthorityBatchLocationStore(store)
            {
                Inspect = write =>
                {
                    writes.Add(write);
                    return Task.CompletedTask;
                },
            };
            var reader = new ZLinkProviderLocationRepository(observed);
            Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await reader.ReadTypedAuthorityAsync(request.Key)
            );
            Assert.Empty(writes);

            var corrupt = "{"u8.ToArray();
            var written = Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await store.WriteAsync(
                    new(
                        [new ZLinkStoreCondition.Version(key, original.Version)],
                        [new ZLinkStoreMutation.Put(key, corrupt, null)]
                    )
                )
            );
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                reader.ReadTypedAuthorityAsync(request.Key).AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
            Assert.Equal(2, writes.Count);
            var batch = Assert.Single(
                writes,
                write =>
                    write.Conditions.Contains(
                        new ZLinkStoreCondition.Version(key, written.PutVersions[key])
                    )
            );
            var markerPut = Assert.Single(
                batch.Mutations.OfType<ZLinkStoreMutation.Put>(),
                put =>
                    batch.Conditions.Contains(new ZLinkStoreCondition.Missing(put.Key))
                    && put.Key.Value.StartsWith("authority-isolation\0", StringComparison.Ordinal)
            );
            using var provisional = JsonDocument.Parse(markerPut.Bytes);
            Assert.Equal(
                JsonValueKind.Null,
                provisional.RootElement.GetProperty("isolatedAtStoreMs").ValueKind
            );
            Assert.Contains(
                new ZLinkStoreCondition.Version(key, written.PutVersions[key]),
                batch.Conditions
            );
            var versions = new Dictionary<ZLinkStoreKey, ZLinkStoreVersion>();
            foreach (var changed in batch.Mutations.Select(ZLinkStoreBatchKeys.ForMutation))
            {
                Assert.NotEqual(key, changed);
                versions.Add(changed, (await ReadAsync(changed)).Version);
            }
            var other = new ZLinkProviderLocationRepository(observed);
            var repeated = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                other.ReadTypedAuthorityAsync(request.Key).AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, repeated.Kind);
            Assert.Equal(2, writes.Count);
            foreach (var (changed, version) in versions)
                Assert.Equal(version, (await ReadAsync(changed)).Version);
            var retained = await ReadAsync(key);
            Assert.Equal(written.PutVersions[key], retained.Version);
            Assert.Equal(corrupt, retained.Bytes.ToArray());
            return (batch, versions);
        }

        async Task<ZLinkStoreValue> ReadAsync(ZLinkStoreKey key) =>
            Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(key)).Value;
    }

    [Fact]
    public async Task ConditionOnly_authority_batch_checks_isolation_marker_atomically()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var authorityKey = new ZLinkStoreKey("authority\0spot\0cond-only");
        var markerKey = new ZLinkStoreKey("authority-isolation\0spot\0cond-only");
        var targetKey = new ZLinkStoreKey("membership\0cond-only");
        var authorityBytes = "{"u8.ToArray();
        var markerBytes = "{}"u8.ToArray();

        var seeded = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [
                        new ZLinkStoreCondition.Missing(authorityKey),
                        new ZLinkStoreCondition.Missing(markerKey),
                    ],
                    [
                        new ZLinkStoreMutation.Put(authorityKey, authorityBytes, null),
                        new ZLinkStoreMutation.Put(markerKey, markerBytes, null),
                    ]
                )
            )
        );
        var authorityVersion = seeded.PutVersions[authorityKey];

        ZLinkStoreCondition[] conditions =
        [
            new ZLinkStoreCondition.Version(authorityKey, authorityVersion),
            new ZLinkStoreCondition.Value(authorityKey, authorityBytes),
        ];
        foreach (var condition in conditions)
        {
            var fenced = ZLinkProviderLocationRepository.FenceAuthorityMutations(
                new([condition], [new ZLinkStoreMutation.Put(targetKey, "ok"u8.ToArray(), null)])
            );
            Assert.IsType<ZLinkStoreWriteResult.Conflict>(await store.WriteAsync(fenced));
            Assert.Contains(new ZLinkStoreCondition.Missing(markerKey), fenced.Conditions);
            Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(targetKey));
        }

        var missingAuthority = new ZLinkStoreKey("authority\0spot\0cond-only-missing");
        var missingMarker = new ZLinkStoreKey("authority-isolation\0spot\0cond-only-missing");
        await store.WriteAsync(
            new(
                [new ZLinkStoreCondition.Missing(missingMarker)],
                [new ZLinkStoreMutation.Put(missingMarker, markerBytes, null)]
            )
        );
        var missingFenced = ZLinkProviderLocationRepository.FenceAuthorityMutations(
            new(
                [new ZLinkStoreCondition.Missing(missingAuthority)],
                [new ZLinkStoreMutation.Put(targetKey, "ok"u8.ToArray(), null)]
            )
        );
        Assert.IsType<ZLinkStoreWriteResult.Conflict>(await store.WriteAsync(missingFenced));
        Assert.Contains(new ZLinkStoreCondition.Missing(missingMarker), missingFenced.Conditions);
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(targetKey));
    }

    [Fact]
    public void FenceAuthorityMutations_respects_revision_marker_and_duplicate_rules()
    {
        var authorityKey = new ZLinkStoreKey("authority\0actor\0rules");
        var markerKey = new ZLinkStoreKey("authority-isolation\0actor\0rules");
        var revisionKey = new ZLinkStoreKey("authority-isolation-revision");
        var otherKey = new ZLinkStoreKey("index\0rules");
        var version = new ZLinkStoreVersion("1");
        var payload = "v"u8.ToArray();

        // Empty mutations are returned untouched.
        var readOnly = new ZLinkStoreWriteRequest(
            [new ZLinkStoreCondition.Version(authorityKey, version)],
            []
        );
        Assert.Equal(
            readOnly.Conditions,
            ZLinkProviderLocationRepository.FenceAuthorityMutations(readOnly).Conditions
        );

        // Isolation revision conditions cover the batch already.
        ZLinkStoreCondition[] revisionConditions =
        [
            new ZLinkStoreCondition.Version(revisionKey, version),
            new ZLinkStoreCondition.Missing(revisionKey),
            new ZLinkStoreCondition.Value(revisionKey, payload),
        ];
        foreach (var revisionCondition in revisionConditions)
        {
            var batch = new ZLinkStoreWriteRequest(
                [revisionCondition, new ZLinkStoreCondition.Version(authorityKey, version)],
                [new ZLinkStoreMutation.Put(otherKey, payload, null)]
            );
            var fenced = ZLinkProviderLocationRepository.FenceAuthorityMutations(batch);
            Assert.DoesNotContain(new ZLinkStoreCondition.Missing(markerKey), fenced.Conditions);
        }

        // Mutating the marker itself does not add Missing(marker).
        var markerWrite = new ZLinkStoreWriteRequest(
            [new ZLinkStoreCondition.Version(authorityKey, version)],
            [new ZLinkStoreMutation.Put(markerKey, payload, null)]
        );
        Assert.DoesNotContain(
            new ZLinkStoreCondition.Missing(markerKey),
            ZLinkProviderLocationRepository.FenceAuthorityMutations(markerWrite).Conditions
        );

        // Shared authority in both conditions and mutations adds Missing(marker) once.
        var both = new ZLinkStoreWriteRequest(
            [new ZLinkStoreCondition.Version(authorityKey, version)],
            [new ZLinkStoreMutation.Put(authorityKey, payload, null)]
        );
        Assert.Single(
            ZLinkProviderLocationRepository.FenceAuthorityMutations(both).Conditions,
            condition => condition == new ZLinkStoreCondition.Missing(markerKey)
        );

        // An existing Missing(marker) condition is not duplicated.
        var alreadyGuarded = new ZLinkStoreWriteRequest(
            [
                new ZLinkStoreCondition.Version(authorityKey, version),
                new ZLinkStoreCondition.Missing(markerKey),
            ],
            [new ZLinkStoreMutation.Put(otherKey, payload, null)]
        );
        Assert.Single(
            ZLinkProviderLocationRepository.FenceAuthorityMutations(alreadyGuarded).Conditions,
            condition => condition == new ZLinkStoreCondition.Missing(markerKey)
        );
    }

    private static async Task AwaitIsolationCleanupAsync(ZLinkProviderLocationRepository repository)
    {
        if (repository.IsolationCleanupTask is { } task)
            await task.WaitAsync(TimeSpan.FromSeconds(5));
    }
}
