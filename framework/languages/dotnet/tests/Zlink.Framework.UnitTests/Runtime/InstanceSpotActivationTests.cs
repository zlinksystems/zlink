using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Location runtime §7.1 and Spot messaging §4.1: the messages that arrive while an Instance Spot is
/// being created wait in memory, run in arrival order after Ready, and end together when the
/// activation fails.
/// </summary>
public sealed class InstanceSpotActivationTests
{
    private static readonly TimeSpan Short = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task Initial_authority_read_preserves_the_request_error()
    {
        await using var host = await ActivationHost.StartAsync();
        var reads = 0;
        host.Store.BeforeAuthorityRead = () =>
        {
            Interlocked.Increment(ref reads);
            return Task.FromException(
                new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, "Store unavailable")
            );
        };
        var failure = await Assert.ThrowsAsync<ZLinkInstanceSpotActivationTarget.MaterializationFailure>(
            () => host.Arrive("a").WaitAsync(TestTimeouts.Hang)
        );
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            Assert.IsType<ZLinkFrameworkException>(failure.InnerException).Kind
        );
        Assert.Equal(1, reads);
        host.Store.BeforeAuthorityRead = null;
        await AssertOkAsync(host.Arrive("b"));
        Assert.Equal(["b"], host.Handled);
    }

    [Theory]
    [InlineData(false, SpotCloseHost.InstanceType, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(false, "another-type", ZLinkFrameworkErrorKind.TypeMismatch)]
    [InlineData(true, SpotCloseHost.InstanceType, ZLinkFrameworkErrorKind.ShuttingDown)]
    public async Task Location_runtime_section_7_1_case_3(
        bool local,
        string type,
        ZLinkFrameworkErrorKind expected
    )
    {
        await using var owner = await ActivationHost.StartAsync();
        await using var peer = await owner.StartPeerAsync();
        var target = local ? owner : peer;
        var held = owner.HoldInitialization();
        var first = owner.Arrive("a");
        await held.Entered;
        var reservation = await owner.ReservationIdAsync();
        Assert.NotNull(reservation);
        target.BeginShutdown();
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            target.Arrive("b", stableType: type, independent: true).WaitAsync(TestTimeouts.Hang)
        );
        Assert.Equal(expected, failure.Kind);
        Assert.Equal(reservation, await owner.ReservationIdAsync());
        Assert.Empty(target.Handled);
        held.Release();
        if (local)
            await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                first.WaitAsync(TestTimeouts.Hang)
            );
        else
            await AssertOkAsync(first);
    }

    [Fact]
    public async Task Location_runtime_section_7_1()
    {
        await using var host = await ActivationHost.StartAsync();
        var submissions = 0;
        host.Store.OnReserve = (apply, _) =>
        {
            Interlocked.Increment(ref submissions);
            return apply();
        };
        var read = host.Hold();
        host.Store.BeforeAuthorityRead = read.PassAsync;
        var first = host.Arrive("a");
        await read.Entered;
        var second = host.Arrive("b");
        var last = host.Entering;
        host.BeginShutdown();
        read.Release();

        foreach (var request in new[] { first, second })
        {
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                request.WaitAsync(TestTimeouts.Hang)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        }
        await last!.WaitAsync(TestTimeouts.Hang);
        Assert.Null(host.Entering);
        Assert.Equal(0, submissions);
        Assert.Empty(host.State.InitializedGenerations);
        Assert.Empty(host.Handled);
        Assert.Equal("Missing", await host.AuthorityAsync());
    }

    [Fact]
    public async Task Location_runtime_section_7_1_case_2()
    {
        await using var owner = await ActivationHost.StartAsync();
        await using var other = await owner.StartPeerAsync();
        await AssertOkAsync(owner.Arrive("a"));
        var before = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            other.Arrive("b").WaitAsync(TestTimeouts.Hang)
        );
        other.BeginShutdown();
        var after = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            other.Arrive("c").WaitAsync(TestTimeouts.Hang)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, before.Kind);
        Assert.Equal(before.Kind, after.Kind);
        Assert.Empty(other.State.InitializedGenerations);
        Assert.Empty(other.Handled);
        Assert.Equal("Ready", await owner.AuthorityAsync());
    }

    [Fact]
    public async Task Messages_run_in_arrival_order_after_ready()
    {
        await using var host = await ActivationHost.StartAsync();
        var initialization = host.HoldInitialization();
        var first = host.Arrive("a", request: false);
        await initialization.Entered;
        var second = host.Arrive("b");
        var third = host.Arrive("c", request: false);
        Assert.Empty(host.Handled);

        initialization.Release();

        await AssertOkAsync(first, second, third);
        Assert.Equal(["a", "b", "c"], host.Handled);
        Assert.Single(host.State.InitializedGenerations);
    }

    [Fact]
    public async Task A_message_keeps_the_place_it_took_on_arrival()
    {
        await using var host = await ActivationHost.StartAsync();
        using var place = host.Enter();
        using var next = host.Enter();
        var second = host.Arrive("b", turn: next);
        var first = host.Arrive("a", turn: place);

        await AssertOkAsync(first, second);
        Assert.Equal(["a", "b"], host.Handled);
    }

    [Fact]
    public async Task A_place_that_is_given_up_passes_the_activation_on()
    {
        await using var host = await ActivationHost.StartAsync();
        var initialization = host.HoldInitialization();
        var first = host.Arrive("a");
        await initialization.Entered;
        var place = host.Enter();
        var third = host.Arrive("c");
        initialization.Release();
        place.Dispose();

        await AssertOkAsync(first, third);
        Assert.Equal(["a", "c"], host.Handled);
        Assert.Single(host.State.InitializedGenerations);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_end_of_the_first_request_keeps_the_messages_behind_it(bool deadline)
    {
        await using var host = await ActivationHost.StartAsync();
        using var caller = new CancellationTokenSource();
        var commit = host.HoldReadyCommit();
        var first = host.Arrive("a", timeout: Short, cancellationToken: caller.Token);
        await commit.Entered;
        if (deadline)
            host.Time.Advance(Short);
        else
            caller.Cancel();
        await AssertEndedAsync(first, deadline);

        var second = host.Arrive("b");
        var third = host.Arrive("c", request: false);
        Assert.False(second.IsCompleted);
        Assert.Empty(host.Handled);
        commit.Release();

        await AssertOkAsync(second, third);
        Assert.Equal(["a", "b", "c"], host.Handled);
        Assert.Single(host.State.InitializedGenerations);
    }

    /// <summary>
    /// Spot messaging §4.1: the deadline of a one-way message covers the activation it joined. The
    /// check of its source runs beside that activation and holds nobody after the message ended.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_joined_message_whose_source_check_does_not_end_holds_nobody(bool deadline)
    {
        await using var host = await ActivationHost.StartAsync();
        using var caller = new CancellationTokenSource();
        var initialization = host.HoldInitialization();
        var first = host.Arrive("a", request: false);
        await initialization.Entered;
        var (source, check) = host.HoldSourceCheck();
        var second = host.Arrive(
            "b",
            request: false,
            source: source,
            timeout: Short,
            cancellationToken: caller.Token
        );
        var third = host.Arrive("c");
        await check.Entered;
        initialization.Release();
        if (deadline)
            host.Time.Advance(Short);
        else
            caller.Cancel();

        await AssertEndedAsync(second, deadline);
        await AssertOkAsync(first, third);
        Assert.Equal(["a", "c"], host.Handled);
    }

    [Fact]
    public async Task A_joined_message_in_the_queue_outlives_its_deadline()
    {
        await using var host = await ActivationHost.StartAsync();
        var initialization = host.HoldInitialization();
        var first = host.Arrive("a", request: false);
        await initialization.Entered;
        var second = host.Arrive("b", request: false, operation: 7, timeout: Short);
        // This one is dropped after the turn of the message that it repeats.
        var repeated = host.Arrive("b", request: false, operation: 7);
        var (source, check) = host.HoldSourceCheck();
        var third = host.Arrive("c", source: source);
        initialization.Release();
        Assert.Null(await repeated.WaitAsync(TestTimeouts.Hang));

        host.Time.Advance(Short);
        Assert.Empty(host.Handled);
        check.Release();

        await AssertOkAsync(first, second, third);
        Assert.Equal(["a", "b", "c"], host.Handled);
    }

    [Fact]
    public async Task The_activation_deadline_covers_the_source_check_of_the_first_message()
    {
        await using var host = await ActivationHost.StartAsync();
        var (source, check) = host.HoldSourceCheck();
        var first = host.Arrive("a", request: false, source: source, timeout: Short);
        await check.Entered;
        var second = host.Arrive("b");

        host.Time.Advance(Short);

        await AssertEndedAsync(first, deadline: true);
        await AssertOkAsync(second);
        Assert.Equal(["b"], host.Handled);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_end_of_the_first_request_before_ready_ends_the_activation(bool deadline)
    {
        await using var host = await ActivationHost.StartAsync();
        using var caller = new CancellationTokenSource();
        var initialization = host.HoldInitialization();
        var commits = 0;
        host.Store.OnReadyCommit = (apply, _) =>
        {
            commits++;
            return apply();
        };
        var first = host.Arrive("a", timeout: Short, cancellationToken: caller.Token);
        await initialization.Entered;
        var second = host.Arrive("b");
        var third = host.Arrive("c", request: false);
        if (deadline)
            host.Time.Advance(Short);
        else
            caller.Cancel();

        // The initialization does not return yet, and nobody waits for it.
        await AssertEndedAsync(first, deadline);
        foreach (var joined in new[] { second, third })
            Assert.Equal(
                deadline
                    ? ZLinkFrameworkErrorKind.DeadlineExceeded
                    : ZLinkFrameworkErrorKind.Unavailable,
                (
                    await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                        joined.WaitAsync(TestTimeouts.Hang)
                    )
                ).Kind
            );

        // What arrives now belongs to a new activation, after the old one is gone.
        host.State.OnReinitialize = null;
        var next = host.Arrive("d");
        Assert.Equal(0, commits);
        initialization.Release();

        await AssertOkAsync(next);
        Assert.Equal(["d"], host.Handled);
        Assert.Equal(1, commits);
        Assert.Equal(2, host.State.InitializedGenerations.Count);
    }

    [Fact]
    public async Task A_deadline_during_the_reads_of_a_reservation_submits_none()
    {
        await using var host = await ActivationHost.StartAsync();
        var submissions = 0;
        CountNextReservation();
        var passed = false;
        // Reserve reads this counter last.
        host.Store.OnRead = key =>
        {
            if (
                passed || !key.Value.Contains("authority-owner-counter\0", StringComparison.Ordinal)
            )
                return;
            passed = true;
            host.Time.Advance(Short);
        };

        await AssertEndedAsync(host.Arrive("a", timeout: Short), deadline: true);

        // The next activation starts once the ended one is gone, so only its reservation counts.
        await AssertOkAsync(host.Arrive("b"));
        Assert.Equal(1, submissions);
        Assert.Equal(["b"], host.Handled);

        void CountNextReservation() =>
            host.Store.OnReserve = (apply, _) =>
            {
                submissions++;
                CountNextReservation();
                return apply();
            };
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Instance_activation_observes_location_section_7_1(bool deadline)
    {
        await using var host = await ActivationHost.StartAsync();
        using var caller = new CancellationTokenSource();
        var initialization = host.HoldInitialization();
        var replacement = host.HoldActivationReplacement();
        var first = host.Arrive("a", timeout: Short, cancellationToken: caller.Token);
        await initialization.Entered;
        var joined = host.Arrive("b");
        if (deadline)
            host.Time.Advance(Short);
        else
            caller.Cancel();

        await replacement.Entered;
        Assert.False(first.IsCompleted);
        Assert.False(joined.IsCompleted);
        replacement.Release();
        await AssertEndedAsync(first, deadline);
        host.State.OnReinitialize = null;
        var retry = host.Arrive("d");
        Assert.False(retry.IsCompleted);
        Assert.Single(host.State.InitializedGenerations);
        initialization.Release();
        await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            joined.WaitAsync(TestTimeouts.Hang)
        );
        await AssertOkAsync(retry);
        Assert.Equal(["d"], host.Handled);
        Assert.Equal(2, host.State.InitializedGenerations.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Stopping_during_an_activation_ends_every_message(bool committing)
    {
        await using var host = await ActivationHost.StartAsync();
        using var stop = new CancellationTokenSource();
        var held = committing ? host.HoldReadyCommit() : host.HoldInitialization();
        var arrivals = new List<Task> { host.Arrive("a", cancellationToken: stop.Token) };
        await held.Entered;
        arrivals.Add(host.Arrive("b", cancellationToken: stop.Token));
        arrivals.Add(host.Arrive("c", request: false, cancellationToken: stop.Token));

        var pending = host.Entering;
        stop.Cancel();

        foreach (var arrival in arrivals)
            await Assert.ThrowsAnyAsync<Exception>(() => arrival.WaitAsync(TestTimeouts.Hang));
        Assert.Empty(host.Handled);
        host.State.OnReinitialize = null;
        held.Release();
        await pending!.WaitAsync(TestTimeouts.Hang);
        await AssertOkAsync(host.Arrive("d"));
        // Only a message whose Ready was already submitted goes on without its caller.
        Assert.Equal(committing ? ["a", "d"] : ["d"], host.Handled);
    }

    [Fact]
    public async Task A_deadline_after_the_ready_submission_does_not_end_a_one_way_message()
    {
        await using var host = await ActivationHost.StartAsync();
        var commit = host.HoldReadyCommit();
        var first = host.Arrive("a", request: false, timeout: Short);
        await commit.Entered;

        host.Time.Advance(Short);
        Assert.False(first.IsCompleted);
        commit.Release();

        await AssertOkAsync(first);
        Assert.Equal(["a"], host.Handled);
    }

    [Fact]
    public async Task A_failed_ready_commit_ends_every_message_and_runs_none()
    {
        await using var host = await ActivationHost.StartAsync();
        var commit = host.HoldReadyCommit(new TimeoutException("The Store did not commit."));
        var arrivals = new List<Task> { host.Arrive("a") };
        await commit.Entered;
        arrivals.Add(host.Arrive("b"));
        arrivals.Add(host.Arrive("c", request: false));

        commit.Release();

        foreach (var arrival in arrivals)
            await Assert.ThrowsAnyAsync<Exception>(() => arrival.WaitAsync(TestTimeouts.Hang));
        Assert.Empty(host.Handled);
        Assert.Equal("Missing", await host.AuthorityAsync());
        await AssertOkAsync(host.Arrive("d"));
        Assert.Equal(["d"], host.Handled);
    }

    [Fact]
    public async Task A_repeated_operation_is_dropped_until_the_queue_opens()
    {
        await using var host = await ActivationHost.StartAsync();
        var initialization = host.HoldInitialization();
        var first = host.Arrive("a", operation: 7);
        await initialization.Entered;
        var second = host.Arrive("b", operation: 8);
        var repeatedFirst = host.Arrive("a-again", operation: 7);
        var repeatedSecond = host.Arrive("b-again", operation: 8);
        var otherSource = host.Arrive("c", operation: 7, source: RoutingId.From("other-source"));

        initialization.Release();

        await AssertOkAsync(first, second);
        // No answer: the first arrival has it.
        Assert.Null(await repeatedFirst.WaitAsync(TestTimeouts.Hang));
        Assert.Null(await repeatedSecond.WaitAsync(TestTimeouts.Hang));
        // The same number of another source is another operation, here of an unknown node.
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            (
                await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    otherSource.WaitAsync(TestTimeouts.Hang)
                )
            ).Kind
        );
        Assert.Equal(["a", "b"], host.Handled);
        await AssertOkAsync(host.Arrive("later", operation: 7));
        Assert.Equal(["a", "b", "later"], host.Handled);
    }

    [Fact]
    public async Task A_message_for_another_type_does_not_join()
    {
        await using var host = await ActivationHost.StartAsync();
        var initialization = host.HoldInitialization();
        var first = host.Arrive("a");
        await initialization.Entered;
        var other = host.Arrive("b", stableType: "another-type");

        initialization.Release();

        await AssertOkAsync(first);
        Assert.Equal(
            ZLinkFrameworkErrorKind.TypeMismatch,
            (
                await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    other.WaitAsync(TestTimeouts.Hang)
                )
            ).Kind
        );
        Assert.Equal(["a"], host.Handled);
    }

    [Fact]
    public async Task A_lost_answer_of_a_reservation_that_stands_continues_with_it()
    {
        await using var host = await ActivationHost.StartAsync();
        string? reserved = null;
        host.Store.OnReserve = async (apply, _) =>
        {
            await apply();
            reserved = await host.ReservationIdAsync();
            throw new TimeoutException("The Store response was lost.");
        };
        string? committed = null;
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            committed = await host.ReservationIdAsync();
            return await apply();
        };

        await AssertOkAsync(host.Arrive("a"));

        Assert.NotNull(reserved);
        Assert.Equal(reserved, committed);
        Assert.Equal(["a"], host.Handled);
    }

    [Fact]
    public async Task A_reservation_that_was_not_made_is_submitted_again()
    {
        await using var host = await ActivationHost.StartAsync();
        Func<Task<ZLinkStoreWriteResult>>? lost = null;
        host.Store.OnReserve = (apply, _) =>
        {
            lost = apply;
            throw new TimeoutException("The Store response was lost.");
        };

        await AssertOkAsync(host.Arrive("a"));

        Assert.Equal(["a"], host.Handled);
        // The write that arrives late does not take the ID again.
        Assert.IsNotType<ZLinkStoreWriteResult.Applied>(await lost!());
        Assert.Equal("Ready", await host.AuthorityAsync());
    }

    [Fact]
    public async Task A_reservation_with_another_id_wins()
    {
        await using var host = await ActivationHost.StartAsync();
        host.Store.OnReserve = async (apply, _) =>
        {
            await apply();
            await host.ReplaceReservationIdAsync("another");
            throw new TimeoutException("The Store response was lost.");
        };

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            host.Arrive("a").WaitAsync(TestTimeouts.Hang)
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.Empty(host.Handled);
        Assert.Equal("another", await host.ReservationIdAsync());
    }

    private static async Task AssertOkAsync(params Task<InstanceSpotActivationTerminal?>[] arrivals)
    {
        foreach (var arrival in arrivals)
            Assert.Equal(RequestResult.Ok, (await arrival.WaitAsync(TestTimeouts.Hang))!.Result);
    }

    private static async Task AssertEndedAsync(Task arrival, bool deadline)
    {
        if (deadline)
            Assert.Equal(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                (
                    await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                        arrival.WaitAsync(TestTimeouts.Hang)
                    )
                ).Kind
            );
        else
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                arrival.WaitAsync(TestTimeouts.Hang)
            );
    }
}

/// <summary>One host whose activation target receives messages directly, in call order.</summary>
internal sealed class ActivationHost : IAsyncDisposable
{
    private const string SpotId = "activated-spot";
    private readonly SpotCloseHost _host;
    private readonly ZLinkInMemoryLocationStore _records;
    private readonly ZLinkSpotNodeRuntime _node;
    private readonly ZLinkInstanceSpotActivationTarget _target;
    private readonly List<HeldStep> _held = [];

    private ActivationHost(
        SpotCloseHost host,
        ReadyCommitStore store,
        ZLinkInMemoryLocationStore records
    )
    {
        _host = host;
        _records = records;
        Store = store;
        _node = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName);
        _target = NewTarget();
    }

    private ZLinkInstanceSpotActivationTarget NewTarget()
    {
        var host = _host;
        var locations = host.Runtime.Services.GetRequiredService<ZLinkLocationRuntime>();
        return new ZLinkInstanceSpotActivationTarget(
            host.Runtime.Registration.Locations.ResolveStore()!,
            _node.Catalog,
            _node.Node,
            host.Runtime.Registration.SpotNodes[SpotCloseHost.MeshName],
            () => locations.OwnerToken,
            timeProvider: Time
        );
    }

    /// <summary>The clock of the operation deadlines only.</summary>
    internal ControllableTimeProvider Time { get; } = new(DateTimeOffset.UtcNow);
    internal ReadyCommitStore Store { get; }
    internal SpotCloseProbeState State => _host.State;
    internal IEnumerable<string> Handled => State.InstanceHandlerMarkers;

    internal static async Task<ActivationHost> StartAsync()
    {
        var records = new ZLinkInMemoryLocationStore();
        var store = new ReadyCommitStore(records);
        return new ActivationHost(
            await SpotCloseHost.StartAsync(new SpotCloseFaultStore(store)),
            store,
            records
        );
    }

    internal async Task<ActivationHost> StartPeerAsync() =>
        new(await SpotCloseHost.StartAsync(new SpotCloseFaultStore(Store)), Store, _records);

    internal IInstanceSpotTurn Enter() => _target.Enter(SpotId);

    internal HeldStep HoldActivationReplacement()
    {
        var held = Hold();
        _target.BeforeActivationReplacement = held.PassAsync;
        return held;
    }

    internal Task<InstanceSpotActivationTerminal?> Arrive(
        string marker,
        bool request = true,
        ulong? operation = null,
        RoutingId? source = null,
        string stableType = SpotCloseHost.InstanceType,
        TimeSpan? timeout = null,
        IInstanceSpotTurn? turn = null,
        CancellationToken cancellationToken = default,
        bool independent = false
    )
    {
        var node = _node.Node;
        var id = operation is { } low ? new MeshOperationId(9, low) : node.AllocateOperationId();
        object message = request
            ? new SpotCloseProbeRequest(marker)
            : new SpotCloseProbeSignal(marker);
        var parts = ZLinkClientCallCodec.EncodeEnvelopeParts(
            ZLinkClientCallCodec.CreateEnvelope(
                TimeProvider.System,
                request ? ZLinkMessageKind.Request : ZLinkMessageKind.Command,
                SpotCloseHost.MeshName,
                message.GetType().Name
            ),
            message,
            _host.Runtime.Registration.Codecs
        );
        try
        {
            var generation = node.MeshStatus().LifecycleGeneration;
            return (independent ? NewTarget() : _target)
                .ActivateAsync(
                    new InstanceSpotActivationOperation(
                        new InstanceSpotActivationTarget(
                            SpotCloseHost.MeshName,
                            node.RoutingId,
                            generation,
                            SpotId,
                            stableType,
                            "1"
                        ),
                        source ?? node.RoutingId,
                        generation,
                        string.Empty,
                        id,
                        request,
                        request ? id.Low : 0,
                        checked(
                            (ulong)
                                Time.GetUtcNow()
                                    .Add(timeout ?? TimeSpan.FromMinutes(5))
                                    .ToUnixTimeMilliseconds()
                        )
                    ),
                    null,
                    parts.Select(static part => (ReadOnlyMemory<byte>)part.ToArray()).ToArray(),
                    cancellationToken,
                    turn
                )
                .AsTask();
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    /// <summary>Holds the initialization of the Spot, which ignores its cancellation.</summary>
    internal HeldStep HoldInitialization()
    {
        var held = Hold();
        State.StoredMarker = "initial";
        State.OnReinitialize = _ => held.PassAsync();
        return held;
    }

    /// <summary>Holds the check of one other source, which ignores its cancellation.</summary>
    internal (RoutingId Source, HeldStep Check) HoldSourceCheck()
    {
        var check = Hold();
        var source = RoutingId.From("held-source");
        ((IZLinkBackendRequestSourceFenceObserver)_node.Node).SetRequestSourceAcceptance(
            new HeldSourceAcceptance(source, check)
        );
        return (source, check);
    }

    /// <summary>Holds the next Ready commit, and then lets it fail if a failure is given.</summary>
    internal HeldStep HoldReadyCommit(Exception? failure = null)
    {
        var held = Hold();
        Store.OnReadyCommit = async (apply, _) =>
        {
            await held.PassAsync();
            return failure is null ? await apply() : throw failure;
        };
        return held;
    }

    internal Task? Entering => _target.Entering(SpotId);

    internal void BeginShutdown() => _host.Runtime.DrainAdmission.ClaimShutdown();

    internal HeldStep Hold()
    {
        var held = new HeldStep();
        _held.Add(held);
        return held;
    }

    internal Task<string> AuthorityAsync() => _host.AuthorityAsync(SpotId);

    internal async Task<string?> ReservationIdAsync() =>
        (await ReadRecordAsync())["pendingCreation"]?["reservationId"]?.GetValue<string>();

    internal async Task ReplaceReservationIdAsync(string reservationId)
    {
        var record = await ReadRecordAsync();
        record["pendingCreation"]!["reservationId"] = reservationId;
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await _records.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [],
                    [
                        new ZLinkStoreMutation.Put(
                            RecordKey,
                            JsonSerializer.SerializeToUtf8Bytes(record),
                            null
                        ),
                    ]
                )
            )
        );
    }

    private static ZLinkStoreKey RecordKey =>
        ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(SpotId)
        );

    private async Task<JsonNode> ReadRecordAsync() =>
        JsonNode.Parse(
            Assert
                .IsType<ZLinkStoreReadResult.Found>(await _records.ReadAsync(RecordKey))
                .Value.Bytes.Span
        )!;

    public ValueTask DisposeAsync()
    {
        foreach (var held in _held)
            held.Release();
        return _host.DisposeAsync();
    }

    private sealed class HeldSourceAcceptance(RoutingId held, HeldStep check)
        : IZLinkBackendRequestSourceAcceptance
    {
        public async ValueTask<ZLinkServiceWireCodec.RequestSourceFence?> AcceptAsync(
            ZLinkServiceWireCodec.RequestSourceFence? polled,
            RoutingId sourceNodeRid,
            ulong sourceNodeGeneration,
            CancellationToken cancellationToken
        )
        {
            if (sourceNodeRid == held)
                await check.PassAsync();
            return polled ?? new("source-owner", 1, sourceNodeRid, sourceNodeGeneration);
        }
    }

    internal sealed class HeldStep
    {
        private readonly TaskCompletionSource _entered = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource _released = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        internal Task Entered => _entered.Task.WaitAsync(TestTimeouts.Hang);

        internal void Release() => _released.TrySetResult();

        internal Task PassAsync()
        {
            _entered.TrySetResult();
            return _released.Task;
        }
    }
}
