using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Xunit.Abstractions;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Relocation flow §4.4: a message that reaches the target around its commit runs once at the target.
/// </summary>
public sealed class RelocationCommitIngressTests(ITestOutputHelper output)
{
    private const string Mesh = RelocationBehaviorHost.MeshName;
    private const string SpotType = "commit-ingress";
    private const string Topic = "steps";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan RequestLimit = TimeSpan.FromSeconds(8);

    public enum Unit
    {
        SpotWide,
        PerActor,
        Instance,
        EntryActor,
        SpotWideMember,
        PerActorMember,
    }

    public enum RelayTime
    {
        BeforeCommit,
        CommitApplied,
        OwnerPublished,
        TargetOpen,
    }

    [Theory]
    [InlineData(Unit.SpotWide, false)]
    [InlineData(Unit.SpotWide, true)]
    [InlineData(Unit.PerActor, false)]
    [InlineData(Unit.PerActor, true)]
    [InlineData(Unit.Instance, false)]
    [InlineData(Unit.EntryActor, false)]
    [InlineData(Unit.EntryActor, true)]
    [InlineData(Unit.SpotWideMember, false)]
    [InlineData(Unit.SpotWideMember, true)]
    public async Task Message_held_by_the_source_runs_at_the_target(Unit unit, bool request)
    {
        await using var move = new Move(unit);
        await move.StartAsync();
        // The caller keeps the route to the source.
        await move.SendAsync("warm");
        await move.WaitForStepsAsync(1);
        move.Relocate();
        await move.Transport.CutoverSendStarted.Task.WaitAsync(Limit);

        Task reply = request ? move.Request("held").Reply.AsTask() : move.SendAsync("held");
        await move.WaitUntilSourceHoldsAsync();
        move.Transport.ReleaseCutoverSend.SetResult();
        await move.WaitForCommitAsync();
        await move.WaitUntilSourceFollowedAsync(request);
        await move.PassTargetIngressAsync(move.Source.Runtime);
        move.ReleaseCommitReply.SetResult();

        await move.CompleteAsync();
        output.WriteLine(await move.DescribeAsync(reply));
        Assert.Equal(["source:warm", "target:held"], move.Steps.Values);
        await reply.WaitAsync(Limit);
    }

    [Theory]
    [InlineData(Unit.SpotWide, false)]
    [InlineData(Unit.SpotWide, true)]
    [InlineData(Unit.PerActor, false)]
    [InlineData(Unit.PerActor, true)]
    [InlineData(Unit.Instance, false)]
    [InlineData(Unit.EntryActor, false)]
    [InlineData(Unit.EntryActor, true)]
    [InlineData(Unit.SpotWideMember, false)]
    [InlineData(Unit.SpotWideMember, true)]
    [InlineData(Unit.PerActorMember, false)]
    [InlineData(Unit.PerActorMember, true)]
    public async Task Message_sent_to_the_committed_owner_runs_at_the_target(
        Unit unit,
        bool request
    )
    {
        await using var move = new Move(unit);
        await move.StartAsync();
        move.Relocate();
        move.Transport.ReleaseCutoverSend.SetResult();
        await move.WaitForCommitAsync();

        // The caller resolves the committed owner.
        Task reply;
        if (request)
        {
            var submitted = move.Request("direct");
            await submitted.Admitted.AsTask().WaitAsync(Limit);
            reply = submitted.Reply.AsTask();
        }
        else
        {
            reply = move.SendAsync("direct");
            await reply.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
        await move.PassTargetIngressAsync(move.CallerRuntime);
        move.ReleaseCommitReply.SetResult();

        await move.CompleteAsync();
        output.WriteLine(await move.DescribeAsync(reply));
        Assert.Equal(["target:direct"], move.Steps.Values);
        await reply.WaitAsync(Limit);
    }

    [Theory]
    [InlineData(Unit.SpotWide)]
    [InlineData(Unit.PerActor)]
    public async Task Publish_during_the_commit_runs_once(Unit unit)
    {
        await using var move = new Move(unit);
        await move.StartAsync();
        move.Relocate();
        move.Transport.ReleaseCutoverSend.SetResult();
        await move.WaitForCommitAsync();
        await move.PublishAsync("publish");
        move.ReleaseCommitReply.SetResult();

        await move.CompleteAsync();
        output.WriteLine(await move.DescribeAsync(Task.CompletedTask));
        Assert.Equal(["target:publish"], move.Steps.Values);
    }

    // §4.4: the source relays the publishes it accepts between its seal and its boundary.
    [Theory]
    [InlineData(Unit.SpotWide)]
    [InlineData(Unit.PerActor)]
    public async Task Publish_to_a_sealed_source_runs_once(Unit unit)
    {
        await using var move = new Move(unit) { HoldPrepare = true };
        await move.StartAsync();
        await move.SubscribeSourceAsync();
        move.Relocate();
        await move.Transport.PrepareCallStarted.Task.WaitAsync(Limit);
        await move.PublishToSourceAsync("publish");
        move.Transport.ReleasePrepareCall.SetResult();
        move.Transport.ReleaseCutoverSend.SetResult();
        await move.WaitForCommitAsync();
        move.ReleaseCommitReply.SetResult();

        await move.CompleteAsync();
        await move.WaitForStepsAsync(1);
        output.WriteLine(await move.DescribeAsync(Task.CompletedTask));
        Assert.Equal(["target:publish"], move.Steps.Values);
    }

    [Theory]
    [InlineData(Unit.SpotWide)]
    [InlineData(Unit.PerActor)]
    public async Task Source_that_keeps_its_Spot_runs_its_publishes(Unit unit)
    {
        await using var move = new Move(unit)
        {
            Deadline = TimeSpan.FromSeconds(6),
            HoldPrepare = true,
        };
        await move.StartAsync();
        await move.SubscribeSourceAsync();
        move.Relocate();
        await move.Transport.PrepareCallStarted.Task.WaitAsync(Limit);
        await move.PublishToSourceAsync("first");
        await move.PublishToSourceAsync("second");
        move.Transport.ReleasePrepareCall.SetResult();
        await move.Transport.CutoverSendStarted.Task.WaitAsync(Limit);
        await move.WaitForRelocationEndAsync(output);
        await move.WaitForStepsAsync(2);
        await move.PublishToSourceAsync("third");
        await move.WaitForStepsAsync(3);

        output.WriteLine(await move.DescribeAsync(Task.CompletedTask));
        Assert.Equal(["source:first", "source:second", "source:third"], move.Steps.Values);
    }

    // The source leaves the publish targets of other nodes while it moves its objects.
    [Fact]
    public async Task Source_that_keeps_its_Spot_is_a_publish_target_again()
    {
        await using var move = new Move(Unit.SpotWide) { Deadline = TimeSpan.FromSeconds(6) };
        await move.StartAsync();
        await move.SubscribeSourceAsync();
        move.Relocate();
        await move.WaitForRelocationEndAsync(output);

        await move.PublishAsync("again");
        await move.WaitForStepsAsync(1);
        Assert.Equal(["source:again"], move.Steps.Values);
    }

    // A source that relays before it reads the commit names the owner it still has.
    [Theory]
    [InlineData(Unit.SpotWide, RelayTime.BeforeCommit)]
    [InlineData(Unit.SpotWide, RelayTime.CommitApplied)]
    [InlineData(Unit.SpotWide, RelayTime.OwnerPublished)]
    [InlineData(Unit.SpotWide, RelayTime.TargetOpen)]
    [InlineData(Unit.PerActor, RelayTime.BeforeCommit)]
    [InlineData(Unit.PerActor, RelayTime.CommitApplied)]
    [InlineData(Unit.PerActor, RelayTime.OwnerPublished)]
    [InlineData(Unit.PerActor, RelayTime.TargetOpen)]
    [InlineData(Unit.Instance, RelayTime.BeforeCommit)]
    [InlineData(Unit.Instance, RelayTime.CommitApplied)]
    [InlineData(Unit.Instance, RelayTime.TargetOpen)]
    [InlineData(Unit.SpotWideMember, RelayTime.BeforeCommit)]
    [InlineData(Unit.SpotWideMember, RelayTime.CommitApplied)]
    [InlineData(Unit.SpotWideMember, RelayTime.OwnerPublished)]
    [InlineData(Unit.SpotWideMember, RelayTime.TargetOpen)]
    [InlineData(Unit.EntryActor, RelayTime.BeforeCommit)]
    [InlineData(Unit.EntryActor, RelayTime.CommitApplied)]
    [InlineData(Unit.EntryActor, RelayTime.TargetOpen)]
    public async Task Send_relayed_under_the_previous_owner_runs_at_the_target(
        Unit unit,
        RelayTime time
    )
    {
        await using var move = new Move(unit) { HoldInitialize = time == RelayTime.OwnerPublished };
        await move.StartAsync();
        var previous = await move.ReadAuthorityAsync();
        move.Relocate();
        await move.Transport.CutoverSendStarted.Task.WaitAsync(Limit);
        if (time == RelayTime.BeforeCommit)
            await RelayAsync();
        move.Transport.ReleaseCutoverSend.SetResult();
        await move.WaitForCommitAsync();
        if (time == RelayTime.CommitApplied)
            await RelayAsync();
        move.ReleaseCommitReply.SetResult();
        if (time == RelayTime.OwnerPublished)
        {
            await move.Initializing.Task.WaitAsync(Limit);
            await RelayAsync();
            move.ReleaseInitialize.SetResult();
        }
        await move.CompleteAsync();
        if (time == RelayTime.TargetOpen)
        {
            await RelayAsync();
            await move.CompleteAsync();
        }
        output.WriteLine(await move.DescribeAsync(Task.CompletedTask));
        Assert.Equal(["target:relayed"], move.Steps.Values);

        async Task RelayAsync()
        {
            await move.RelayToTargetAsync(previous);
            await move.PassTargetIngressAsync(move.Source.Runtime);
        }
    }

    // Previous owner before and after the commit, then the committed owner, then the open target.
    [Theory]
    [InlineData(Unit.SpotWide)]
    [InlineData(Unit.PerActor)]
    [InlineData(Unit.Instance)]
    [InlineData(Unit.EntryActor)]
    [InlineData(Unit.SpotWideMember)]
    public async Task Messages_run_at_the_target_in_the_order_they_reach_it(Unit unit)
    {
        await using var move = new Move(unit);
        await move.StartAsync();
        var previous = await move.ReadAuthorityAsync();
        move.Relocate();
        await move.Transport.CutoverSendStarted.Task.WaitAsync(Limit);
        await move.RelayToTargetAsync(previous, "first");
        await move.PassTargetIngressAsync(move.Source.Runtime);
        move.Transport.ReleaseCutoverSend.SetResult();
        await move.WaitForCommitAsync();
        await move.RelayToTargetAsync(previous, "second");
        await move.PassTargetIngressAsync(move.Source.Runtime);
        await move.SendAsync("third");
        await move.PassTargetIngressAsync(move.CallerRuntime);
        await move.RelayToTargetAsync(previous, "fourth");
        await move.PassTargetIngressAsync(move.Source.Runtime);
        move.ReleaseCommitReply.SetResult();
        await move.CompleteAsync();
        await move.SendAsync("fifth");
        await move.CompleteAsync();

        output.WriteLine(await move.DescribeAsync(Task.CompletedTask));
        Assert.Equal(
            ["target:first", "target:second", "target:third", "target:fourth", "target:fifth"],
            move.Steps.Values
        );
    }

    // Host relocation §14: the Restore deadline ends the move before its commit.
    [Theory]
    [InlineData(Unit.SpotWide)]
    [InlineData(Unit.PerActor)]
    [InlineData(Unit.EntryActor)]
    [InlineData(Unit.SpotWideMember)]
    public async Task Source_that_keeps_its_object_runs_what_it_holds(Unit unit)
    {
        await using var move = new Move(unit) { Deadline = TimeSpan.FromSeconds(6) };
        await move.StartAsync();
        var previous = await move.ReadAuthorityAsync();
        move.Relocate();
        await move.Transport.CutoverSendStarted.Task.WaitAsync(Limit);
        var reply = move.SendAsync("held");
        await move.WaitUntilSourceHoldsAsync();
        await move.RelayToTargetAsync(previous);
        await move.PassTargetIngressAsync(move.Source.Runtime);
        await move.WaitForRelocationEndAsync(output);

        await move.WaitForStepsAsync(1);
        output.WriteLine(await move.DescribeAsync(reply));
        Assert.Equal(["source:held"], move.Steps.Values);
        await reply.WaitAsync(Limit);
    }

    [Theory]
    [InlineData(Unit.SpotWide, false)]
    [InlineData(Unit.SpotWide, true)]
    [InlineData(Unit.PerActor, false)]
    [InlineData(Unit.PerActor, true)]
    [InlineData(Unit.Instance, false)]
    [InlineData(Unit.EntryActor, false)]
    [InlineData(Unit.EntryActor, true)]
    [InlineData(Unit.SpotWideMember, false)]
    [InlineData(Unit.SpotWideMember, true)]
    public async Task Message_to_the_first_source_runs_at_the_last_target(Unit unit, bool request)
    {
        await using var move = new Move(unit) { Gated = false };
        await move.StartAsync();
        // The caller keeps the route to the first source.
        await move.SendAsync("warm");
        await move.WaitForStepsAsync(1);
        move.Relocate();
        await move.WaitForRelocationAsync();
        await move.MoveOnAsync();

        Task reply = request ? move.Request("followed").Reply.AsTask() : move.SendAsync("followed");
        await reply.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        await move.WaitForStepsAsync(2);
        Assert.Equal("next", await move.Request("").Reply);
        output.WriteLine(await move.DescribeAsync(reply));
        Assert.Equal(["source:warm", "next:followed"], move.Steps.Values);
        await reply;
    }

    // The first source sent the message before the second move and it arrives after it.
    // An Instance source that read the commit sends a Follow record instead of this one.
    [Theory]
    [InlineData(Unit.SpotWide, false)]
    [InlineData(Unit.SpotWide, true)]
    [InlineData(Unit.PerActor, false)]
    [InlineData(Unit.PerActor, true)]
    [InlineData(Unit.Instance, true)]
    [InlineData(Unit.EntryActor, false)]
    [InlineData(Unit.EntryActor, true)]
    [InlineData(Unit.SpotWideMember, false)]
    [InlineData(Unit.SpotWideMember, true)]
    public async Task Relay_that_arrives_after_the_next_move_runs_at_the_last_target(
        Unit unit,
        bool namesFirstOwner
    )
    {
        await using var move = new Move(unit) { Gated = false };
        await move.StartAsync();
        var first = await move.ReadAuthorityAsync();
        move.Relocate();
        await move.WaitForRelocationAsync();
        var second = await move.ReadAuthorityAsync();
        await move.MoveOnAsync();

        await move.RelayToTargetAsync(namesFirstOwner ? first : second);
        await move.PassTargetIngressAsync(move.Source.Runtime);
        await move.WaitForStepsAsync(1);
        Assert.Equal("next", await move.Request("").Reply);
        output.WriteLine(await move.DescribeAsync(Task.CompletedTask));
        Assert.Equal(["next:relayed"], move.Steps.Values);
    }

    [Theory]
    [InlineData(Unit.SpotWide)]
    [InlineData(Unit.PerActor)]
    public async Task Request_that_names_the_previous_owner_from_another_node_is_refused(Unit unit)
    {
        await using var move = new Move(unit) { Gated = false };
        await move.StartAsync();
        var previous = await move.ReadAuthorityAsync();
        move.Relocate();
        await move.CompleteAsync();

        var target = Node(move.Target.Runtime);
        var failure = await RefuseAsync(
            move.CallerRuntime,
            move.Target.LocalNodeRid,
            move.Id,
            previous.ObjectGeneration,
            target.Status().LifecycleGeneration,
            previous.AuthorityOwnerGeneration,
            OwnerLease(target),
            "foreign"
        );
        Assert.Equal(RequestResult.Conflict, failure.Result);
        Assert.Empty(move.Steps.Values);
    }

    [Theory]
    [InlineData(Unit.SpotWide)]
    [InlineData(Unit.PerActor)]
    public async Task Request_to_the_first_source_ends_with_its_message_follow(Unit unit)
    {
        await using var move = new Move(unit) { Gated = false };
        await move.StartAsync();
        var locations = move.Source.Runtime.Registration.Locations.Options;
        locations.RouteCacheMaxAge = TimeSpan.Zero;
        locations.MessageFollowDuration = TimeSpan.FromMilliseconds(300);
        var first = await move.ReadAuthorityAsync();
        var source = Node(move.Source.Runtime);
        var lifecycle = source.Status().LifecycleGeneration;
        move.Relocate();
        await move.WaitForRelocationAsync();
        await move.MoveOnAsync();
        await move.WaitForSourceFollowEndAsync();

        var failure = await RefuseAsync(
            move.CallerRuntime,
            move.Source.LocalNodeRid,
            move.Id,
            first.ObjectGeneration,
            lifecycle,
            first.AuthorityOwnerGeneration,
            OwnerLease(source),
            "late"
        );
        Assert.Equal("next", await move.Request("").Reply);
        output.WriteLine(
            $"{await move.DescribeAsync(Task.CompletedTask)} refused={failure.Result}"
        );
        Assert.Empty(move.Steps.Values);
    }

    internal static async Task<ZLinkRequestTerminalException> RefuseAsync(
        ZLinkFrameworkRuntime sender,
        RoutingId target,
        string spotId,
        ulong objectGeneration,
        ulong nodeGeneration,
        ulong ownerGeneration,
        ulong ownerLease,
        string value
    )
    {
        var node = Node(sender);
        node.ObserveSpotAuthority(
            target,
            spotId,
            objectGeneration,
            nodeGeneration,
            ownerGeneration,
            ownerLease
        );
        var parts = Parts(new StepRequest(value), ZLinkMessageKind.Request);
        try
        {
            return await Assert.ThrowsAsync<ZLinkRequestTerminalException>(() =>
                node.RequestToSpotDirectAsync(
                        "caller",
                        target,
                        spotId,
                        objectGeneration,
                        parts,
                        SendFlags.None,
                        null,
                        Limit,
                        CancellationToken.None
                    )
                    .AsTask()
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    [Theory]
    [InlineData(Unit.SpotWide)]
    [InlineData(Unit.PerActor)]
    [InlineData(Unit.Instance)]
    [InlineData(Unit.EntryActor)]
    [InlineData(Unit.SpotWideMember)]
    [InlineData(Unit.PerActorMember)]
    public async Task Every_accepted_send_of_a_busy_caller_runs_once(Unit unit)
    {
        var rounds = int.Parse(
            Environment.GetEnvironmentVariable("ZLINK_RELOCATION_LOAD_ROUNDS") ?? "1"
        );
        var storeReply = TimeSpan.FromMilliseconds(
            int.Parse(
                Environment.GetEnvironmentVariable("ZLINK_RELOCATION_LOAD_STORE_REPLY_MS") ?? "5"
            )
        );
        var total = new Load();
        for (var round = 0; round < rounds; round++)
        {
            await using var move = new Move(unit) { Gated = false, StoreReply = storeReply };
            await move.StartAsync();
            await RunRoundAsync(move, total);
        }
        var summary = $"LOAD {unit} {JsonSerializer.Serialize(total)}";
        output.WriteLine(summary);
        Assert.True(total.Lost == 0 && total.Repeated == 0, summary);
    }

    private static async Task RunRoundAsync(Move move, Load total)
    {
        var accepted = new ConcurrentBag<string>();
        var refused = new ConcurrentQueue<string>();
        using var stop = new CancellationTokenSource();
        // The first sender refreshes its route, the second keeps the route it has.
        var senders = Enumerable
            .Range(0, 4)
            .Select(sender =>
                Task.Run(async () =>
                {
                    for (var index = 0; !stop.IsCancellationRequested; index++)
                    {
                        var value = $"{sender}-{index}";
                        try
                        {
                            await move.SendAsync(value);
                            accepted.Add(value);
                        }
                        catch (Exception error)
                        {
                            refused.Enqueue(error.GetType().Name + ": " + error.Message);
                        }
                        await Task.Yield();
                    }
                })
            )
            .ToArray();
        await move.WaitForStepsAsync(50);
        move.Relocate();
        await move.WaitForRelocationAsync();
        var settled = move.Steps.Count;
        await move.WaitForStepsAsync(settled + 50);
        stop.Cancel();
        await Task.WhenAll(senders);
        await move.CompleteAsync();
        await move.WaitForStepsAsync(accepted.Count);

        var ran = move.Steps.Values.Select(static step => step.Split(':')[1]).ToArray();
        var counts = ran.GroupBy(static value => value).ToDictionary(g => g.Key, g => g.Count());
        var lost = accepted.Count(value => !counts.ContainsKey(value));
        total.Rounds++;
        total.Accepted += accepted.Count;
        total.Ran += ran.Length;
        total.Refused += refused.Count;
        total.Lost += lost;
        total.LossRounds += lost == 0 ? 0 : 1;
        total.Repeated += counts.Values.Sum(static count => count - 1);
        total.Diagnostics += move.Errors.Count;
        foreach (var error in move.Errors.Concat(refused))
            total.Reasons[error] = total.Reasons.GetValueOrDefault(error) + 1;
    }

    private sealed class Load
    {
        public int Rounds { get; set; }
        public int Accepted { get; set; }
        public int Ran { get; set; }
        public int Lost { get; set; }
        public int LossRounds { get; set; }
        public int Repeated { get; set; }
        public int Refused { get; set; }
        public int Diagnostics { get; set; }
        public Dictionary<string, int> Reasons { get; } = [];
    }

    internal static ZLinkManagedMeshNode Node(ZLinkFrameworkRuntime runtime) =>
        runtime.GetMeshNodeRuntime(Mesh).Node is ProbedBackendSpotNode probed
            ? probed.NativeNode
            : Assert
                .IsType<ZLinkBackendSpotNodeWrapper>(runtime.GetMeshNodeRuntime(Mesh).Node)
                .NativeNode;

    internal static ulong OwnerLease(ZLinkManagedMeshNode node) =>
        checked((ulong)Volatile.Read(ref LocalOwnerLease(node)));

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_messageFollowPendingBytes")]
    internal static extern ref long PendingBytes(ZLinkSpotActivation activation);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_localOwnerLeaseGeneration")]
    private static extern ref long LocalOwnerLease(ZLinkManagedMeshNode node);

    internal static IReadOnlyList<Message> Parts<T>(T message, ZLinkMessageKind kind) =>
        ZLinkClientCallCodec.EncodeEnvelopeParts(
            ZLinkClientCallCodec.CreateEnvelope(
                TimeProvider.System,
                kind,
                Mesh,
                ZLinkMessageNameResolver.ResolveFromMessage(message),
                Limit
            ),
            message,
            codecs: null
        );

    /// <summary>One relocation from a source host to a target host and one caller.</summary>
    private sealed class Move(Unit unit) : IAsyncDisposable
    {
        private readonly string _spotId = $"commit-ingress-{Guid.NewGuid():N}";
        private readonly string _actorId = $"commit-actor-{Guid.NewGuid():N}";
        private readonly RelocationBehaviorTrace _trace = new()
        {
            CaptureNodes = ["source", "target"],
            RestoreNodes = ["target", "next"],
            ConfigureEntry = static context =>
            {
                context.Handlers.AddActorPacket<EntryStepHandler, BehaviorActor>("actor-step");
                context.Handlers.AddActorPacket<EntryRequestHandler, BehaviorActor>(
                    "actor-step-request"
                );
            },
        };
        private readonly ZLinkInMemoryProviderLocationStore _store = new();
        private readonly SynchronizedRelocationStore _roots = new();
        private readonly ConcurrentQueue<ZLinkSpotActivation> _activations = new();
        private RelocationBehaviorHost? _source;
        private RelocationBehaviorHost? _target;
        private RelocationBehaviorHost? _next;
        private IHost? _caller;
        private Task<ZLinkFrameworkRelocationResult>? _relocation;
        private int _commitHeld;

        internal bool Gated { get; init; } = true;

        /// <summary>How long the reply of an owner commit takes when nothing gates it.</summary>
        internal TimeSpan StoreReply { get; init; }
        internal bool HoldInitialize { get; init; }
        internal bool HoldPrepare { get; init; }
        internal TimeSpan Deadline { get; init; } = TimeSpan.FromSeconds(60);
        internal StepLog Steps { get; } = new();
        internal ConcurrentQueue<string> Errors { get; } = new();
        internal TaskCompletionSource CommitApplied { get; } = Signal();
        internal TaskCompletionSource ReleaseCommitReply { get; } = Signal();
        internal TaskCompletionSource Initializing { get; } = Signal();
        internal TaskCompletionSource ReleaseInitialize { get; } = Signal();
        internal CanonicalRelocationTransportProbe Transport { get; private set; } = null!;
        internal RelocationBehaviorHost Source => _source!;
        internal RelocationBehaviorHost Target => _target!;
        internal ZLinkFrameworkRuntime CallerRuntime =>
            _caller!.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        internal string Id => IsActor ? _actorId : _spotId;

        private bool IsActor =>
            unit is Unit.EntryActor or Unit.SpotWideMember or Unit.PerActorMember;
        private bool HasSpot => unit is not (Unit.Instance or Unit.EntryActor);
        private ZLinkAuthorityKey Key =>
            IsActor
                ? ZLinkActorAuthorityPayloadCodec.AuthorityKey(_actorId)
                : ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(_spotId);

        internal async Task StartAsync()
        {
            _trace.ReleaseJoinHandler.TrySetResult();
            _trace.ReleaseTargetLifecycle.TrySetResult();
            _trace.ReleaseSourceLeave.TrySetResult();
            _trace.ConfigureTarget = context =>
            {
                _activations.Enqueue(Assert.IsAssignableFrom<ZLinkSpotActivation>(context));
                context.Handlers.AddPacket<StepHandler<BehaviorTargetSpot>>();
                context.Handlers.AddPacket<StepRequestHandler<BehaviorTargetSpot>>();
                context.Handlers.AddSubscribe<PublishedHandler>(Mesh, Topic);
                context.Handlers.AddActorPacket<MemberStepHandler, BehaviorActor>("actor-step");
                context.Handlers.AddActorPacket<MemberRequestHandler, BehaviorActor>(
                    "actor-step-request"
                );
            };
            var initialized = 0;
            _trace.InitializeTarget = async (_, cancellationToken) =>
            {
                if (Interlocked.Increment(ref initialized) != 2 || !HoldInitialize)
                    return;
                Initializing.TrySetResult();
                await ReleaseInitialize.Task.WaitAsync(cancellationToken);
            };
            Transport = new(_trace);
            if (!HoldPrepare)
                Transport.ReleasePrepareCall.TrySetResult();
            if (!Gated)
                Transport.ReleaseCutoverSend.TrySetResult();
            _source = await StartHostAsync("source");
            await CreateAsync();
            _target = await StartHostAsync("target");
            _caller = await StartCallerAsync();
            var caller = CallerRuntime.GetMeshNodeRuntime(Mesh).Node.RoutingId;
            await WaitForPeersAsync(_source.Services, _target.LocalNodeRid, caller);
            await WaitForPeersAsync(_target.Services, _source.LocalNodeRid, caller);
            await WaitForPeersAsync(_caller.Services, _source.LocalNodeRid, _target.LocalNodeRid);
            foreach (var host in new[] { _source, _target })
                host.Runtime.ErrorSink.UnhandledCallbackException += error =>
                    Errors.Enqueue($"{error.GetType().Name}: {error.Message}");
        }

        internal void Relocate() =>
            _relocation = Source
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = Deadline,
                    }
                )
                .AsTask();

        internal async Task WaitForRelocationEndAsync(ITestOutputHelper output)
        {
            await ((Task)_relocation!.WaitAsync(Limit)).ConfigureAwait(
                ConfigureAwaitOptions.SuppressThrowing
            );
            Assert.True(_relocation.IsCompleted);
            output.WriteLine(
                _relocation.IsCompletedSuccessfully
                    ? $"relocation={_relocation.Result}"
                    : $"relocation={_relocation.Exception?.InnerException?.Message}"
            );
        }

        internal async Task WaitForCommitAsync()
        {
            await Task.WhenAny(CommitApplied.Task, _relocation!, Task.Delay(Limit));
            Assert.True(
                CommitApplied.Task.IsCompleted,
                $"relocation={(_relocation!.IsCompletedSuccessfully ? _relocation.Result : _relocation.Status)} {await DescribeAsync(Task.CompletedTask)}"
            );
        }

        internal async Task WaitForRelocationAsync() =>
            AssertRelocated(await _relocation!.WaitAsync(Limit));

        private void AssertRelocated(ZLinkFrameworkRelocationResult result) =>
            Assert.True(
                result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated,
                $"{result} errors=[{string.Join(" | ", Errors)}]"
            );

        // This request enters the queue of the object behind the messages before it.
        internal async Task CompleteAsync()
        {
            await WaitForRelocationAsync();
            Assert.Equal("target", await Request("").Reply);
        }

        // The Spot of the publishing host is not open during the move.
        internal async Task PublishAsync(string value) =>
            await Target
                .Services.GetRequiredService<IZLinkSpotPublisherClient>()
                .Publish(Mesh, Topic, new Published(value))
                .Async();

        // A publish that another node submitted before it read that the source moves away.
        internal async Task PublishToSourceAsync(string value)
        {
            var sender = Node(Target.Runtime);
            var parts = ZLinkSpotPublishEnvelope.EncodeParts(
                Mesh,
                ZLinkMessageNameResolver.ResolveFromMessage(new Published(value)),
                Topic,
                new Published(value)
            );
            try
            {
                var payload = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(parts);
                var head = ZLinkServiceWireCodec.EncodeLogicalMulticastRecord(
                    Mesh,
                    Topic,
                    "publisher",
                    null,
                    payload.Length
                );
                await SendRouted(
                    sender,
                    sender.RequireDirectPeer(Source.LocalNodeRid).PhysicalRoutingId,
                    [head, payload],
                    CancellationToken.None,
                    null
                );
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(parts);
            }
            await PassIngressAsync(Target.Runtime, Source);
        }

        internal async Task SubscribeSourceAsync()
        {
            var started = System.Diagnostics.Stopwatch.StartNew();
            while (Steps.Count == 0 && started.Elapsed < Limit)
            {
                await PublishAsync("subscribed");
                await Task.Delay(20);
            }
            await PublishAsync("ready");
            await SpotRelocationSettlementTests.WaitAsync(() =>
                Steps.Values.Contains("source:ready")
            );
            Steps.Clear();
        }

        internal async Task SendAsync(string value)
        {
            var services = _caller!.Services;
            if (IsActor)
            {
                await services
                    .GetRequiredService<IZLinkActorClient>()
                    .SendToActor(_actorId, new ActorStep(value))
                    .Async();
                return;
            }
            var call = services
                .GetRequiredService<IZLinkSpotClient>()
                .SendToSpot(_spotId, new Step(value));
            await (unit == Unit.Instance ? call.InstanceSpot(SpotType).InMesh(Mesh) : call).Async();
        }

        internal ZLinkRequest<string> Request(string value)
        {
            var services = _caller!.Services;
            if (IsActor)
                return services
                    .GetRequiredService<IZLinkActorClient>()
                    .RequestToActor(_actorId, new ActorStepRequest(value))
                    .Timeout(RequestLimit)
                    .Async<string>();
            var call = services
                .GetRequiredService<IZLinkSpotClient>()
                .RequestToSpot(_spotId, new StepRequest(value))
                .Timeout(RequestLimit);
            return (
                unit == Unit.Instance ? call.InstanceSpot(SpotType).InMesh(Mesh) : call
            ).Async<string>();
        }

        internal async Task WaitForStepsAsync(int count)
        {
            var started = System.Diagnostics.Stopwatch.StartNew();
            while (Steps.Count < count && started.Elapsed < TimeSpan.FromSeconds(5))
                await Task.Delay(5);
        }

        internal async Task WaitUntilSourceHoldsAsync()
        {
            if (IsActor)
            {
                Assert.True(Source.Runtime.TryGetActorState(_actorId, out var state));
                await SpotRelocationSettlementTests.WaitAsync(() =>
                    state
                        .Handoff._lane.RunAsync(() =>
                            state.Handoff._frames.Count + state.Handoff._sourceHoldFrames.Count
                        )
                        .AsTask()
                        .GetAwaiter()
                        .GetResult() != 0
                );
                return;
            }
            if (unit == Unit.Instance)
            {
                await PassIngressAsync(CallerRuntime, Source);
                return;
            }
            Assert.True(_activations.TryPeek(out var activation));
            await SpotRelocationSettlementTests.WaitAsync(() =>
                PendingBytes(activation) != 0
                || activation._serial.PendingApplicationCount != 0
                || Errors.Count != 0
            );
        }

        internal async Task WaitUntilSourceFollowedAsync(bool request)
        {
            await WaitForRelocationAsync();
            if (IsActor || request)
                return;
            Assert.True(_activations.TryPeek(out var activation));
            await SpotRelocationSettlementTests.WaitAsync(() =>
                Follow(activation) is { } follow && follow.AdmissionSnapshot().Records == 0
            );
        }

        internal Task PassTargetIngressAsync(ZLinkFrameworkRuntime sender) =>
            PassIngressAsync(sender, Target);

        // The receiver answers a request to an absent Spot after the records before it.
        private static async Task PassIngressAsync(
            ZLinkFrameworkRuntime sender,
            RelocationBehaviorHost receiver
        )
        {
            var target = Node(receiver.Runtime);
            var failure = await RefuseAsync(
                sender,
                receiver.LocalNodeRid,
                "absent",
                1,
                target.Status().LifecycleGeneration,
                1,
                OwnerLease(target),
                "absent"
            );
            Assert.Equal(RequestResult.NotFound, failure.Result);
        }

        // The first hop of a source that names the owner of the message.
        internal async Task RelayToTargetAsync(
            ZLinkAuthoritySnapshot owner,
            string value = "relayed"
        )
        {
            var source = Node(Source.Runtime);
            var target = Node(Target.Runtime);
            var lifecycle = target.Status().LifecycleGeneration;
            var parts = IsActor
                ? ActorParts(new ActorStep(value))
                : Parts(new Step(value), ZLinkMessageKind.Command);
            try
            {
                if (unit == Unit.Instance)
                {
                    await RelayInstanceSendAsync(source, lifecycle, owner, parts);
                    return;
                }
                if (IsActor)
                {
                    var actor = new ActorRef(Id, owner.ObjectGeneration, Mesh, Target.LocalNodeRid);
                    source.ObserveActorAuthority(
                        actor,
                        lifecycle,
                        owner.AuthorityOwnerGeneration,
                        OwnerLease(target)
                    );
                    await source.SendToActorDirectAsync(
                        actor,
                        parts,
                        SendFlags.None,
                        CancellationToken.None
                    );
                    return;
                }
                source.ObserveSpotAuthority(
                    Target.LocalNodeRid,
                    Id,
                    owner.ObjectGeneration,
                    lifecycle,
                    owner.AuthorityOwnerGeneration,
                    OwnerLease(target)
                );
                await source.SendToSpotDirectAsync(
                    "caller",
                    Target.LocalNodeRid,
                    Id,
                    owner.ObjectGeneration,
                    parts,
                    SendFlags.None,
                    null,
                    CancellationToken.None
                );
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(parts);
            }
        }

        private IReadOnlyList<Message> ActorParts(ActorStep step)
        {
            var encoded = ZLinkStreamPacketPayloadCodec.Encode(
                step,
                typeof(ActorStep),
                Source.Runtime.Registration.Codecs
            );
            var header = new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Send,
                encoded.Codec,
                ZlinkStreamHeaderFlags.None,
                null,
                "actor-step",
                ZlinkStreamMetadata.Empty,
                ZlinkStreamCorrelation.Next()
            );
            return
            [
                Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
                Message.From(encoded.Payload.Span),
            ];
        }

        // The relay of an Instance send keeps the original caller and the whole owner of the source.
        private async Task RelayInstanceSendAsync(
            ZLinkManagedMeshNode source,
            ulong targetLifecycle,
            ZLinkAuthoritySnapshot owner,
            IReadOnlyList<Message> parts
        )
        {
            var caller = Node(CallerRuntime);
            var payload = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(parts);
            var head = ZLinkServiceWireCodec.EncodeInstanceSpotReady(
                new Pb.InstanceRouteV1.Types.Case1
                {
                    TargetNodeRid = ByteString.CopyFrom(Target.LocalNodeRid.ToBytes()),
                    TargetNodeGeneration = targetLifecycle,
                    TargetSpotId = Id,
                    Authority = new()
                    {
                        ObjectGeneration = owner.ObjectGeneration,
                        OwnerId = owner.OwnerId,
                        AuthorityOwnerGeneration = owner.AuthorityOwnerGeneration,
                        LeaseGeneration = checked((ulong)owner.OwnerLeaseGeneration),
                        StoreVersion = owner.StoreVersion,
                    },
                    InstanceIntent = true,
                },
                caller.Status().LifecycleGeneration,
                CallerRuntime.GetMeshNodeRuntime(Mesh).Node.RoutingId,
                "caller",
                default,
                request: false,
                null,
                payload.Length
            );
            await SendRouted(
                source,
                source.RequireDirectPeer(Target.LocalNodeRid, targetLifecycle).PhysicalRoutingId,
                [head, payload],
                CancellationToken.None,
                null
            );
        }

        [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "SendRoutedBestEffortAsync")]
        private static extern Task SendRouted(
            ZLinkManagedMeshNode node,
            RoutingId target,
            IReadOnlyList<ReadOnlyMemory<byte>> parts,
            CancellationToken cancellationToken,
            Action<Exception>? failureObserver
        );

        // Moves the object on from the target host to a host that starts now.
        internal async Task MoveOnAsync()
        {
            _next = await StartHostAsync("next");
            foreach (var services in new[] { Target.Services, _caller!.Services })
                await WaitForPeersAsync(services, _next.LocalNodeRid);
            var result = await Target
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = TimeSpan.FromSeconds(60),
                    }
                )
                .AsTask()
                .WaitAsync(Limit);
            AssertRelocated(result);
            Assert.Equal(
                _next.LocalNodeRid,
                (await ReadAuthorityAsync()).Allocation.Descriptor.Rid
            );
        }

        internal async Task WaitForSourceFollowEndAsync()
        {
            Assert.True(_activations.TryPeek(out var activation));
            await activation.WaitForMessageFollowDrainedAsync(CancellationToken.None);
        }

        internal async Task<string> DescribeAsync(Task reply)
        {
            await reply.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            var answer = reply.Exception?.InnerException is { } error
                ? $"{error.GetType().Name}: {error.Message}"
                : "completed";
            return $"RESULT {unit} steps=[{string.Join(", ", Steps.Values)}] caller={answer} "
                + $"diagnostics=[{string.Join(" | ", Errors)}]";
        }

        internal async Task<ZLinkAuthoritySnapshot> ReadAuthorityAsync() =>
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await new ZLinkProviderLocationRepository(_store).ReadAuthorityAsync(Key)
                )
                .Snapshot;

        public async ValueTask DisposeAsync()
        {
            Transport?.ReleasePrepareCall.TrySetResult();
            Transport?.ReleaseCutoverSend.TrySetResult();
            ReleaseCommitReply.TrySetResult();
            ReleaseInitialize.TrySetResult();
            if (_relocation is not null)
                await ((Task)_relocation.WaitAsync(Limit)).ConfigureAwait(
                    ConfigureAwaitOptions.SuppressThrowing
                );
            if (_caller is not null)
            {
                await _caller.StopAsync();
                _caller.Dispose();
            }
            if (_next is not null)
                await _next.DisposeAsync();
            if (_target is not null)
                await _target.DisposeAsync();
            if (_source is not null)
                await _source.DisposeAsync();
        }

        private async Task CreateAsync()
        {
            var services = Source.Services;
            if (HasSpot)
                await services
                    .GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate(_spotId, SpotType)
                    .InMesh(Mesh)
                    .Request(ZLinkMessage.Empty)
                    .Timeout(Limit)
                    .Async();
            if (unit == Unit.Instance)
                await services
                    .GetRequiredService<IZLinkSpotClient>()
                    .RequestToSpot(_spotId, new StepRequest(""))
                    .InstanceSpot(SpotType)
                    .InMesh(Mesh)
                    .Timeout(Limit)
                    .Async<string>();
            if (!IsActor)
                return;
            await services
                .GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(_actorId, RelocationBehaviorHost.ActorType)
                .InMesh(Mesh)
                .Request(new BehaviorCreate(7))
                .Timeout(Limit)
                .Async();
            if (!HasSpot)
                return;
            await services
                .GetRequiredService<IZLinkActorClient>()
                .RequestToActor(_actorId, new BeginBehaviorJoin(_spotId))
                .Timeout(Limit)
                .Async<BehaviorAck>();
            await _trace.WaitAsync("publicJoinCompleted");
        }

        private async ValueTask<T> HoldCommitReplyAsync<T>(Func<object?> commit)
        {
            var result = await (ValueTask<T>)commit()!;
            if (!Gated)
            {
                await Task.Delay(StoreReply);
                return result;
            }
            var current = await ReadAuthorityAsync();
            if (
                current.Allocation.Descriptor.Rid == Target.LocalNodeRid
                && Interlocked.Exchange(ref _commitHeld, 1) == 0
            )
            {
                CommitApplied.TrySetResult();
                await ReleaseCommitReply.Task;
            }
            return result;
        }

        private Task<RelocationBehaviorHost> StartHostAsync(string node) =>
            RelocationBehaviorHost.StartAsync(
                node,
                _trace,
                _store,
                _roots,
                registerTargetSpot: false,
                canonicalTransportProbe: Transport,
                configureServices: services =>
                {
                    services.AddSingleton(Steps);
                    services.AddSingleton<Action<ZLinkSpotActivation>>(_activations.Enqueue);
                },
                beforeStart: services =>
                {
                    if (node != "target" || (!Gated && StoreReply == TimeSpan.Zero))
                        return;
                    var store = SpotRelocationSettlementTests.AuthorityStoreProxy.Create();
                    store.Intercept = (call, invoke) =>
                        call.Name switch
                        {
                            nameof(IZLinkLocationRepository.CommitAggregateAsync) =>
                                HoldCommitReplyAsync<ZLinkAggregateCommitResult>(invoke),
                            nameof(IZLinkLocationRepository.CompareExchangeAuthorityAsync) =>
                                HoldCommitReplyAsync<ZLinkAuthorityCompareExchangeResult>(invoke),
                            _ => invoke(),
                        };
                    store.Install(services, Key);
                },
                configureObjects: (mesh, objects) =>
                {
                    mesh.Channel(Mesh).Server();
                    if (unit == Unit.Instance)
                        objects.AddInstanceSpotFactory<StepInstanceSpot>(
                            SpotType,
                            static factory => factory.RecreateOnRelocation()
                        );
                    if (HasSpot)
                        objects.AddSpotFactory<BehaviorTargetSpot>(
                            SpotType,
                            factory =>
                                factory
                                    .ExecutionMode(
                                        unit is Unit.PerActor or Unit.PerActorMember
                                            ? ZLinkUserSpotExecutionMode.PerActor
                                            : ZLinkUserSpotExecutionMode.SpotWide
                                    )
                                    .RecreateOnRelocation()
                        );
                }
            );

        private async Task<IHost> StartCallerAsync()
        {
            var builder = Host.CreateApplicationBuilder();
            builder.Services.AddZLinkFramework(options =>
            {
                options.AddLocationStore(_store);
                options.AddRelocationStore(_roots);
                options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
                options
                    .AddRouteMesh(Mesh)
                    .Listen("tcp://127.0.0.1:0")
                    .SetRoutingIdPrefix("caller")
                    .Objects()
                    .Client();
            });
            var host = builder.Build();
            await host.StartAsync();
            return host;
        }

        private static async Task WaitForPeersAsync(
            IServiceProvider services,
            params RoutingId[] peers
        )
        {
            using var deadline = new CancellationTokenSource(Limit);
            await foreach (
                var observed in services
                    .GetRequiredService<IZLinkRouteMeshRuntime>()
                    .ObserveAsync(Mesh, deadline.Token)
            )
                if (
                    peers.All(rid =>
                        observed.Status.Peers.Any(peer =>
                            peer.NodeRid == rid && peer.State == ZLinkPeerState.Ready
                        )
                    )
                )
                    return;
        }

        private static TaskCompletionSource Signal() =>
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_messageFollow")]
        private static extern ref ZLinkSpotMessageFollow? Follow(ZLinkSpotActivation activation);
    }

    private sealed class StepLog
    {
        private readonly ConcurrentQueue<string> _values = new();

        internal IReadOnlyList<string> Values => _values.ToArray();
        internal int Count => _values.Count;

        internal void Add(BehaviorNode node, string value)
        {
            if (value.Length != 0)
                _values.Enqueue($"{node.Name}:{value}");
        }

        internal void Clear() => _values.Clear();

        internal static string Record(IServiceProvider services, string value)
        {
            var node = services.GetRequiredService<BehaviorNode>();
            services.GetRequiredService<StepLog>().Add(node, value);
            return node.Name;
        }
    }

    [ZLinkPacket("step")]
    private sealed record Step(string Value);

    [ZLinkPacket("step-request")]
    private sealed record StepRequest(string Value);

    [ZLinkPacket("published")]
    private sealed record Published(string Value);

    [ZLinkPacket("actor-step")]
    private sealed record ActorStep(string Value);

    [ZLinkPacket("actor-step-request")]
    private sealed record ActorStepRequest(string Value);

    private sealed class StepInstanceSpot : IZLinkInstanceSpot
    {
        public StepInstanceSpot(
            IZLinkInstanceSpotContext context,
            Action<ZLinkSpotActivation> created
        )
        {
            Context = context;
            created(Assert.IsAssignableFrom<ZLinkSpotActivation>(context));
        }

        public IZLinkInstanceSpotContext Context { get; }

        public void Configure()
        {
            Context.Handlers.AddPacket<StepHandler<StepInstanceSpot>>();
            Context.Handlers.AddPacket<StepRequestHandler<StepInstanceSpot>>();
        }
    }

    private sealed class StepHandler<TSpot>(StepLog steps, BehaviorNode node)
        : IZLinkSpotPacketHandler<TSpot, Step>
        where TSpot : class
    {
        public ValueTask HandleAsync(
            TSpot spot,
            IZLinkMessageContext context,
            Step message,
            CancellationToken cancellationToken
        )
        {
            steps.Add(node, message.Value);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class StepRequestHandler<TSpot>(StepLog steps, BehaviorNode node)
        : IZLinkSpotRequestHandler<TSpot, StepRequest, string>
        where TSpot : class
    {
        public ValueTask<string> HandleAsync(
            TSpot spot,
            IZLinkMessageContext context,
            StepRequest request,
            CancellationToken cancellationToken
        )
        {
            steps.Add(node, request.Value);
            return ValueTask.FromResult(node.Name);
        }
    }

    // Hosts of other tests scan these handlers without the services of this test.
    private sealed class PublishedHandler(IServiceProvider services)
        : IZLinkSpotSubscriptionHandler<BehaviorTargetSpot, Published>
    {
        public ValueTask HandleAsync(
            BehaviorTargetSpot spot,
            Published message,
            ZLinkPublishMessageContext context,
            CancellationToken cancellationToken
        )
        {
            StepLog.Record(services, message.Value);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class MemberStepHandler(IServiceProvider services)
        : IZLinkSpotActorSendHandler<BehaviorTargetSpot, BehaviorActor, ActorStep>
    {
        public ValueTask HandleAsync(
            BehaviorTargetSpot spot,
            BehaviorActor actor,
            IZLinkMessageContext context,
            ActorStep message,
            CancellationToken cancellationToken
        )
        {
            StepLog.Record(services, message.Value);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class MemberRequestHandler(IServiceProvider services)
        : IZLinkSpotActorRequestHandler<BehaviorTargetSpot, BehaviorActor, ActorStepRequest, string>
    {
        public ValueTask<string> HandleAsync(
            BehaviorTargetSpot spot,
            BehaviorActor actor,
            IZLinkMessageContext context,
            ActorStepRequest request,
            CancellationToken cancellationToken
        )
        {
            return ValueTask.FromResult(StepLog.Record(services, request.Value));
        }
    }

    private sealed class EntryStepHandler(IServiceProvider services)
        : IZLinkEntrySpotActorSendHandler<BehaviorEntrySpot, BehaviorActor, ActorStep>
    {
        public ValueTask HandleAsync(
            BehaviorEntrySpot spot,
            BehaviorActor actor,
            IZLinkMessageContext context,
            ActorStep message,
            CancellationToken cancellationToken
        )
        {
            StepLog.Record(services, message.Value);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class EntryRequestHandler(IServiceProvider services)
        : IZLinkEntrySpotActorRequestHandler<
            BehaviorEntrySpot,
            BehaviorActor,
            ActorStepRequest,
            string
        >
    {
        public ValueTask<string> HandleAsync(
            BehaviorEntrySpot spot,
            BehaviorActor actor,
            IZLinkMessageContext context,
            ActorStepRequest request,
            CancellationToken cancellationToken
        )
        {
            return ValueTask.FromResult(StepLog.Record(services, request.Value));
        }
    }
}
