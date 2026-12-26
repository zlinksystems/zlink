using System.Collections.Concurrent;
using System.Globalization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.LocationProvider;

// The test store reads only canonical fields needed by outage assertions.
internal sealed class OutageLocationStore(
    IZLinkLocationStore inner,
    TestHostOptions options,
    bool source
) : IZLinkLocationStore
{
    private readonly TaskCompletionSource _failed = Signal();
    private readonly TaskCompletionSource _claimed = Signal();
    private readonly TaskCompletionSource _descriptorHeld = Signal();
    private readonly TaskCompletionSource _descriptorRelease = Signal();
    private readonly TaskCompletionSource _commitRelease = Signal();
    private readonly TaskCompletionSource _commitHeld = Signal();
    internal readonly TaskCompletionSource SourceCreated = Signal();
    internal readonly TaskCompletionSource Relocate = Signal();
    internal readonly TaskCompletionSource JoinCompleted = Signal();
    private static readonly Lazy<Dictionary<string, string>> Profile = new(() =>
        File.ReadLines(
                Environment.GetEnvironmentVariable("ZLINK_OUTAGE_LEASE_PROFILE")
                    ?? throw new InvalidOperationException(
                        "ZLINK_OUTAGE_LEASE_PROFILE is required for outage tests."
                    )
            )
            .Where(line => !string.IsNullOrWhiteSpace(line) && !line.StartsWith('#'))
            .Select(line => line.Split('=', 2))
            .ToDictionary(fields => fields[0].Trim(), fields => fields[1].Trim())
    );

    private static double ProfileMs(string key) =>
        double.Parse(Profile.Value[key], CultureInfo.InvariantCulture);

    private readonly TaskCompletionSource _recoveryFailure = Signal();
    private readonly TaskCompletionSource _descriptorConfirmed = Signal();

    private Exception FailRecovery(string message)
    {
        var error = new InvalidOperationException(message);
        _recoveryFailure.TrySetException(error);
        return error;
    }

    private volatile bool _outage;
    private volatile bool _recovering;
    private ZLinkStoreKey _actorKey;
    private ZLinkStoreKey _meshKey;
    private ZLinkStoreKey _ownerKey;
    private OutageCanonicalStoreReader.Authority? _authorityBefore;
    private long _oldLease;
    private long _newLease;
    private OutageProbeRes? _identity;
    private int _expiredInstanceExecutions;
    private bool _expiredInstanceObserved;
    private string? _sourceRid;
    private bool _relocationFenceObserved;

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private void Require(bool condition, string message)
    {
        if (!condition)
            throw FailRecovery(message);
    }

    internal static IZLinkLocationStore Wrap(
        IServiceCollection services,
        IZLinkLocationStore store,
        TestHostOptions options,
        bool source
    )
    {
        if (options.OutageControlPrefix is null)
            return store;
        if (string.IsNullOrWhiteSpace(options.OutageRunId))
            throw new InvalidOperationException(
                "--outage-run-id is required with --outage-control-prefix."
            );
        if (options.OutageOrder is not ("before-expiry" or "after-expiry"))
            throw new InvalidOperationException(
                "--outage-order must be before-expiry or after-expiry."
            );
        var wrapper = new OutageLocationStore(store, options, source);
        services.AddSingleton(wrapper);
        services.AddHostedService(provider => new OutageCommandService(provider, wrapper, options));
        return wrapper;
    }

    internal static void ConfigureProfile(
        Zlink.Framework.Contracts.Locations.ZLinkLocationOptions location,
        TestHostOptions options
    )
    {
        if (options.OutageControlPrefix is null)
            return;
        location.OwnerLeaseTtl = TimeSpan.FromMilliseconds(ProfileMs("ttlMs"));
        location.OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(ProfileMs("renewIntervalMs"));
        location.OwnerLeaseFencingMargin = TimeSpan.FromMilliseconds(ProfileMs("fencingMarginMs"));
        location.OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(ProfileMs("renewTimeoutMs"));
        location.StoreFailureGrace = TimeSpan.FromMilliseconds(ProfileMs("storeFailureGraceMs"));
    }

    public ValueTask<ZLinkStoreReadResult> ReadAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken = default
    )
    {
        FailIfOutage();
        return inner.ReadAsync(key, cancellationToken);
    }

    public ValueTask<ZLinkStoreScanResult> ScanAsync(
        ZLinkStoreScanRequest request,
        CancellationToken cancellationToken = default
    )
    {
        FailIfOutage();
        return inner.ScanAsync(request, cancellationToken);
    }

    private void FailIfOutage()
    {
        if (!_outage)
            return;
        _failed.TrySetResult();
        throw new IOException("Injected cross-language Location Store outage.");
    }

    public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
        ZLinkStoreWriteRequest request,
        CancellationToken cancellationToken = default
    )
    {
        FailIfOutage();
        var actor = request
            .Mutations.OfType<ZLinkStoreMutation.Put>()
            .SingleOrDefault(put => put.Key == _actorKey);
        if (!source && actor is not null && !_commitRelease.Task.IsCompleted)
        {
            var before = await inner.ReadAsync(_actorKey, cancellationToken);
            Require(
                before is ZLinkStoreReadResult.Found,
                "Target NewOwner CAS lost source authority."
            );
            var previous = OutageCanonicalStoreReader.ReadAuthority(
                ((ZLinkStoreReadResult.Found)before).Value.Bytes
            );
            var proposed = OutageCanonicalStoreReader.ReadAuthority(actor.Bytes);
            // Preserve writes also touch actor metadata during prepare.
            if (previous.AuthorityOwnerGeneration == proposed.AuthorityOwnerGeneration)
                return await inner.WriteAsync(request, cancellationToken);
            Require(
                previous.ObjectGeneration == proposed.ObjectGeneration,
                "Relocation changed object generation."
            );
            Require(
                proposed.AuthorityOwnerGeneration > previous.AuthorityOwnerGeneration,
                "Target NewOwner generation did not advance."
            );
            _authorityBefore = previous;
            _commitHeld.TrySetResult();
            await _commitRelease.Task.WaitAsync(cancellationToken);
        }
        var result = await inner.WriteAsync(request, cancellationToken);
        if (result is not ZLinkStoreWriteResult.Applied)
            return result;
        if (_recovering && source)
        {
            try
            {
                var owner = request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .SingleOrDefault(put => put.Key == _ownerKey);
                if (owner is not null)
                {
                    var lease = OutageCanonicalStoreReader.ReadOwnerLease(owner.Bytes);
                    if (lease != _oldLease && _newLease == 0)
                    {
                        _newLease = lease;
                        _claimed.TrySetResult();
                    }
                }
                var descriptor = request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .SingleOrDefault(put => put.Key == _meshKey);
                if (descriptor is not null && !_descriptorConfirmed.Task.IsCompleted)
                {
                    var descriptorOwner = OutageCanonicalStoreReader.ReadDescriptorOwner(
                        descriptor.Bytes
                    );
                    Require(
                        descriptorOwner.LeaseGeneration == _newLease,
                        "Recovery descriptor did not use the recovered lease."
                    );
                    Require(
                        descriptorOwner.OwnerId == _authorityBefore!.OwnerId,
                        "Recovery descriptor changed owner identity."
                    );
                    _descriptorHeld.TrySetResult();
                    await _descriptorRelease.Task.WaitAsync(cancellationToken);
                    _descriptorConfirmed.TrySetResult();
                }
            }
            catch (Exception error) when (!_recoveryFailure.Task.IsCompleted)
            {
                // Observation faults must fail the run with their cause, not as a later deadline.
                throw FailRecovery(
                    $"wrapper-observation|{error.GetType().Name}:{(error.InnerException ?? error).Message}"
                );
            }
        }
        if (source && !_recovering && _newLease != 0 && actor is not null)
        {
            var relocation = OutageCanonicalStoreReader.ReadRelocation(actor.Bytes);
            if (relocation is not null)
            {
                var state = relocation;
                Require(
                    state.SourceOwnerId == _authorityBefore!.OwnerId,
                    "Relocation source changed owner identity."
                );
                Require(
                    state.CoordinatorOwnerId == _authorityBefore!.OwnerId,
                    "Relocation coordinator changed owner identity."
                );
                Require(
                    state.SourceOwnerLeaseGeneration == (ulong)_newLease,
                    "Relocation source reused the old lease."
                );
                Require(
                    state.CoordinatorLeaseGeneration == (ulong)_newLease,
                    "Relocation coordinator reused the old lease."
                );
                _relocationFenceObserved = true;
            }
        }
        return result;
    }

    private IZLinkActorManager? _actors;

    private async Task<ActorRef> RequireSourceAsync(CancellationToken cancellationToken) =>
        await _actors!.FindAsync(options.ActorId ?? "cross-lang-user-spot-actor", cancellationToken)
        ?? throw FailRecovery("Public Find lost the source owner before commit.");

    internal async Task RunCommandAsync(
        string command,
        IServiceProvider services,
        CancellationToken cancellationToken
    )
    {
        var commandTask = RunCommandCoreAsync(command, services, cancellationToken);
        await await Task.WhenAny(commandTask, _recoveryFailure.Task);
    }

    private async Task RunCommandCoreAsync(
        string command,
        IServiceProvider services,
        CancellationToken cancellationToken
    )
    {
        var actorId = options.ActorId ?? "cross-lang-user-spot-actor";
        _actors = services.GetRequiredService<IZLinkActorManager>();
        var client = services.GetRequiredService<IZLinkActorClient>();
        var health = services.GetRequiredService<IZLinkLocationRuntimeQuery>();
        switch (command)
        {
            case "steady":
                _actorKey = OutageCanonicalStoreReader.ActorKey(actorId);
                if (!source)
                {
                    // Public Find runs in the staged command, never inside a Store callback on the runtime path.
                    _sourceRid =
                        options.PeerRid
                        ?? throw new InvalidOperationException(
                            "--peer-rid is required for the outage target."
                        );
                    return;
                }
                await SourceCreated.Task.WaitAsync(cancellationToken);
                _identity = await ProbeAsync(client, "steady", cancellationToken);
                _sourceRid = _identity.NodeRid;
                var row = await inner.ReadAsync(_actorKey, cancellationToken);
                Require(row is ZLinkStoreReadResult.Found, "Steady actor authority is missing.");
                _authorityBefore = OutageCanonicalStoreReader.ReadAuthority(
                    ((ZLinkStoreReadResult.Found)row).Value.Bytes
                );
                Require(
                    OutageCanonicalStoreReader.IsSteadyReady(_authorityBefore.Payload),
                    "Initial actor authority is not steady Ready."
                );
                _oldLease = _authorityBefore.OwnerLeaseGeneration;
                _ownerKey = OutageCanonicalStoreReader.OwnerKey(_authorityBefore.OwnerId);
                _meshKey = OutageCanonicalStoreReader.MeshKey(
                    options.MeshName!,
                    RoutingId.From(_sourceRid)
                );
                services
                    .GetRequiredService<TestHostEventSink>()
                    .Append(
                        $"outage-identity|instance={_identity.InstanceId}|creations={_identity.CreationCount}|lease={_oldLease}|object={_authorityBefore.ObjectGeneration}|authority={_authorityBefore.AuthorityOwnerGeneration}"
                    );
                return;
            case "outage":
                Require(source, "Only the source may inject outage.");
                _outage = true;
                await _failed.Task.WaitAsync(cancellationToken);
                return;
            case "expired":
                while (
                    await inner.ReadAsync(_ownerKey, cancellationToken)
                        is not ZLinkStoreReadResult.Missing
                )
                    await Task.Delay(10, cancellationToken);
                _expiredInstanceExecutions = OutageActorObservations.CountInstance(
                    actorId,
                    _identity!.InstanceId
                );
                _expiredInstanceObserved = true;
                return;
            case "renew":
                var previousRenewal = (
                    await health.GetStatusAsync(cancellationToken)
                ).OwnerLeaseRenewedAt;
                _newLease = _oldLease;
                _outage = false;
                while (true)
                {
                    var status = await health.GetStatusAsync(cancellationToken);
                    if (
                        status.OwnerLeaseHealthy
                        && status.OwnerLeaseRenewedAt is not null
                        && status.OwnerLeaseRenewedAt != previousRenewal
                    )
                        break;
                    await Task.Delay(10, cancellationToken);
                }
                return;
            case "recover":
                _recovering = true;
                _outage = false;
                await _claimed.Task.WaitAsync(cancellationToken);
                services
                    .GetRequiredService<TestHostEventSink>()
                    .Append($"outage-lease|old={_oldLease}|new={_newLease}");
                return;
            case "release-descriptor":
                await _descriptorHeld.Task.WaitAsync(cancellationToken);
                _descriptorRelease.TrySetResult();
                return;
            case "partial":
                await _descriptorHeld.Task.WaitAsync(cancellationToken);
                var before = OutageActorObservations.Count(actorId);
                try
                {
                    await ProbeAsync(client, "partial", cancellationToken);
                    throw new InvalidOperationException(
                        "A partially confirmed recovery executed an operation."
                    );
                }
                catch (ZLinkFrameworkException error)
                    when (error.Kind == ZLinkFrameworkErrorKind.ShuttingDown) { }
                Require(
                    OutageActorObservations.Count(actorId) == before,
                    "Partial recovery entered the handler."
                );
                services
                    .GetRequiredService<TestHostEventSink>()
                    .Append("outage-partial|error=ShuttingDown|handlerDelta=0");
                return;
            case "resumed":
                var expired = _newLease != _oldLease;
                if (expired)
                    await _descriptorConfirmed.Task.WaitAsync(cancellationToken);
                await WaitForHealthAsync(health, healthy: true, cancellationToken);
                if (expired)
                {
                    while (
                        await inner.ReadAsync(_actorKey, cancellationToken)
                            is not ZLinkStoreReadResult.Missing
                    )
                        await Task.Delay(10, cancellationToken);
                    var created = await _actors!
                        .GetOrCreate(actorId, RelocationEntrySpot.ActorType)
                        .Request(new CrossLangActorCreateReq(7, 4))
                        .Timeout(TimeSpan.FromSeconds(15))
                        .Async(cancellationToken);
                    Require(
                        created is ZLinkActorCreateResult.Created,
                        "Expected a new actor after expiry."
                    );
                }
                var current = await ObserveResumedAsync(client, actorId, cancellationToken);
                Require(
                    (current.InstanceId != _identity!.InstanceId) == expired
                        && current.CreationCount == _identity.CreationCount + (expired ? 1 : 0),
                    "Unexpected recovered actor identity."
                );
                var recoveredRow = await inner.ReadAsync(_actorKey, cancellationToken);
                var recovered = OutageCanonicalStoreReader.ReadAuthority(
                    ((ZLinkStoreReadResult.Found)recoveredRow).Value.Bytes
                );
                Require(
                    recovered.OwnerId == _authorityBefore!.OwnerId
                        && recovered.OwnerLeaseGeneration == _newLease
                        && (recovered.ObjectGeneration != _authorityBefore.ObjectGeneration)
                            == expired
                        && (
                            expired
                            || recovered.AuthorityOwnerGeneration
                                == _authorityBefore.AuthorityOwnerGeneration
                        ),
                    "Unexpected actor generation or owner token."
                );
                _authorityBefore = recovered;
                _recovering = false;
                services
                    .GetRequiredService<TestHostEventSink>()
                    .Append(
                        $"outage-resumed|instance={current.InstanceId}|creations={current.CreationCount}"
                    );
                return;
            case "relocation":
                Relocate.TrySetResult();
                return;
            case "staged":
                Require(!source, "Staged observation belongs to the target.");
                await _commitHeld.Task.WaitAsync(cancellationToken);
                var owner = await RequireSourceAsync(cancellationToken);
                Require(
                    owner.NodeRid.ToString() == _sourceRid,
                    "Public Find published the target before NewOwner commit."
                );
                Require(
                    OutageActorObservations.Count(actorId) == 0,
                    "Staged target executed an actor handler."
                );
                var flow = services.GetRequiredService<TestHostMessageFlowListener>();
                Require(
                    flow.HasRelocationDetail(actorId, "target_restore_begin"),
                    "Staged target restore was not observed in message flow."
                );
                // AuthorityPublished is private. Find, handler count and restore flow are
                // the public observations of the held pre-commit stage.
                services
                    .GetRequiredService<TestHostEventSink>()
                    .Append(
                        $"outage-staged|find={_sourceRid}|handlerCount=0|fence=unobserved|AuthorityPublished=unavailable|fenceObservation=public-routing-and-handler"
                    );
                return;
            case "commit":
                Require(_commitHeld.Task.IsCompleted, "No staged NewOwner CAS was observed.");
                _commitRelease.TrySetResult();
                return;
            case "completed":
                if (source)
                {
                    await JoinCompleted.Task.WaitAsync(cancellationToken);
                    Require(
                        _relocationFenceObserved,
                        "Relocation source/coordinator lease was not observed."
                    );
                    services
                        .GetRequiredService<TestHostEventSink>()
                        .Append(
                            $"outage-fence|sourceLease={_newLease}|coordinatorLease={_newLease}"
                        );
                    for (var index = 0; index < 2; index++)
                    {
                        var marker =
                            index == 0 ? "outage-source-response" : "outage-source-followup";
                        var response = await client
                            .RequestToActor(actorId, new UserSpotProbeReq(marker))
                            .Timeout(TimeSpan.FromSeconds(5))
                            .Async<UserSpotProbeRes>(cancellationToken);
                        Require(
                            response.NodeRid != _sourceRid && response.Marker == marker,
                            "Post-commit source operation did not run on target."
                        );
                    }
                    if (_expiredInstanceObserved)
                        Require(
                            OutageActorObservations.CountInstance(actorId, _identity!.InstanceId)
                                == _expiredInstanceExecutions,
                            "Discarded actor executed after owner lease expiry."
                        );
                }
                else
                {
                    var found = await RequireSourceAsync(cancellationToken);
                    Require(
                        found.NodeRid.ToString() != _sourceRid,
                        "Public Find did not publish the target."
                    );
                    for (var index = 0; index < 2; index++)
                    {
                        var marker = $"outage-completed-{index}";
                        var response = await client
                            .RequestToActor(actorId, new UserSpotProbeReq(marker))
                            .Timeout(TimeSpan.FromSeconds(5))
                            .Async<UserSpotProbeRes>(cancellationToken);
                        Require(
                            response.NodeRid == found.NodeRid.ToString()
                                && response.Marker == marker,
                            "Post-commit operation did not run on target."
                        );
                        // Source host probes also reach this target; count this request only.
                        Require(
                            OutageActorObservations.Count(actorId, marker) == 1,
                            "Post-commit request did not execute exactly once on target."
                        );
                    }
                }
                return;
            default:
                throw new InvalidOperationException($"Unknown outage command '{command}'.");
        }
    }

    private Task<OutageProbeRes> ProbeAsync(
        IZLinkActorClient client,
        string marker,
        CancellationToken cancellationToken
    ) =>
        client
            .RequestToActor(
                options.ActorId ?? "cross-lang-user-spot-actor",
                new OutageProbeReq(marker)
            )
            .Timeout(TimeSpan.FromSeconds(1))
            .Async<OutageProbeRes>(cancellationToken)
            .AsTask();

    private static async Task WaitForHealthAsync(
        IZLinkLocationRuntimeQuery query,
        bool healthy,
        CancellationToken cancellationToken
    )
    {
        while (true)
        {
            var status = await query.GetStatusAsync(cancellationToken);
            if (
                healthy
                    ? status.StoreHealthy && status.OwnerLeaseHealthy
                    : !status.OwnerLeaseHealthy
            )
                return;
            await Task.Delay(10, cancellationToken);
        }
    }

    private async Task<OutageProbeRes> ObserveResumedAsync(
        IZLinkActorClient client,
        string actorId,
        CancellationToken cancellationToken
    )
    {
        // Public health does not expose per-actor recovery admission. Observe it
        // through successful dispatch; every closed-admission result must run no handler.
        while (true)
        {
            var before = OutageActorObservations.Count(actorId);
            try
            {
                return await ProbeAsync(client, "resumed", cancellationToken);
            }
            catch (ZLinkFrameworkException error)
                when (error.Kind == ZLinkFrameworkErrorKind.ShuttingDown)
            {
                Require(
                    OutageActorObservations.Count(actorId) == before,
                    "Closed recovery admission entered the handler."
                );
            }
            await Task.Delay(10, cancellationToken);
        }
    }
}

internal sealed class OutageCommandService(
    IServiceProvider services,
    OutageLocationStore store,
    TestHostOptions options
) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        long previous = 0;
        while (!stoppingToken.IsCancellationRequested)
        {
            var file = options.OutageControlPrefix + ".command";
            if (!File.Exists(file))
            {
                await Task.Delay(10, stoppingToken);
                continue;
            }
            var fields = (await File.ReadAllTextAsync(file, stoppingToken))
                .TrimEnd('\r', '\n')
                .Split('\t');
            if (
                fields.Length != 3
                || fields[0] != options.OutageRunId
                || !long.TryParse(fields[1], out var sequence)
                || sequence <= previous
            )
            {
                await Task.Delay(10, stoppingToken);
                continue;
            }
            if (sequence != previous + 1)
                throw new InvalidOperationException("Outage command sequence skipped a phase.");
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
            deadline.CancelAfter(TimeSpan.FromSeconds(60));
            try
            {
                await store.RunCommandAsync(fields[2], services, deadline.Token);
            }
            catch (Exception error)
            {
                var message = $"{error.GetType().Name}:{error.Message}";
                services
                    .GetRequiredService<TestHostEventSink>()
                    .Append(
                        $"outage-error|run={fields[0]}|seq={sequence}|phase={fields[2]}|error={message}"
                    );
                throw;
            }
            services
                .GetRequiredService<TestHostEventSink>()
                .Append($"outage-ack|run={fields[0]}|seq={sequence}|phase={fields[2]}");
            previous = sequence;
        }
    }
}

internal static class OutageActorObservations
{
    private static readonly ConcurrentDictionary<string, int> Creations = new();
    private static readonly ConcurrentDictionary<string, int> Handlers = new();
    private static readonly ConcurrentDictionary<(string ActorId, string Marker), int> Requests =
        new();
    private static readonly ConcurrentDictionary<
        (string ActorId, string InstanceId),
        int
    > InstanceHandlers = new();

    internal static int Created(string actorId) =>
        Creations.AddOrUpdate(actorId, 1, (_, count) => count + 1);

    internal static int Count(string actorId) => Handlers.GetValueOrDefault(actorId);

    internal static int Count(string actorId, string marker) =>
        Requests.GetValueOrDefault((actorId, marker));

    internal static int CountInstance(string actorId, string instanceId) =>
        InstanceHandlers.GetValueOrDefault((actorId, instanceId));

    internal static int Enter(string actorId, string instanceId, string marker)
    {
        Requests.AddOrUpdate((actorId, marker), 1, (_, count) => count + 1);
        InstanceHandlers.AddOrUpdate((actorId, instanceId), 1, (_, count) => count + 1);
        return Handlers.AddOrUpdate(actorId, 1, (_, count) => count + 1);
    }
}

internal sealed record OutageProbeReq(string Marker);

internal sealed record OutageProbeRes(
    string ActorId,
    string NodeRid,
    string InstanceId,
    int CreationCount,
    int HandlerCount,
    string Marker
);

internal sealed class OutageProbeHandler
    : IZLinkEntrySpotActorRequestHandler<
        RelocationEntrySpot,
        RelocationActor,
        OutageProbeReq,
        OutageProbeRes
    >
{
    public ValueTask<OutageProbeRes> HandleAsync(
        RelocationEntrySpot spot,
        RelocationActor actor,
        IZLinkMessageContext context,
        OutageProbeReq request,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(
            new OutageProbeRes(
                actor.ActorId,
                spot.Context.NodeRid.ToString(),
                actor.InstanceId,
                actor.CreationCount,
                OutageActorObservations.Enter(actor.ActorId, actor.InstanceId, request.Marker),
                request.Marker
            )
        );
    }
}
