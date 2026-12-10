using System.Numerics;
using Google.Protobuf;
using Int32Value = Google.Protobuf.WellKnownTypes.Int32Value;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Systems.Zlink.Stream.Connector.Contracts;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Server.Tests;

/// <summary>Drives the Spot with fake Framework parts (11 spec section 11, 12 spec section 8, 13 spec section 6).</summary>
public sealed class NetworkSyncSpotTests
{
    private static readonly TimeSpan TickLength = TimeSpan.FromTicks(333_334);

    // ---- options (11 section 3, section 11 "서버 옵션") ----

    [Fact]
    public void OptionsDefaultsAreThirtyTwentyHundredFiftyDropCurrentJson()
    {
        var options = new NetworkSyncOptions();
        Assert.Equal(30, options.TickRate);
        Assert.Equal(20, options.SnapshotRate);
        Assert.Equal(4, options.SnapshotFragments);
        Assert.Equal(TimeSpan.FromMilliseconds(150), options.InputHold);
        Assert.Equal(NetworkSyncLateActionPolicy.Drop, options.LateAction);
        Assert.Equal(NetworkSyncRewindFailurePolicy.Current, options.RewindFailure);
        Assert.Equal("application/json", options.Codec);
        Start(new GameSpot()); // the defaults pass configuration
    }

    [Fact]
    public void TickRateZeroFailsConfiguration() =>
        Assert.Throws<ArgumentOutOfRangeException>(() => Start(new GameSpot { Opts = new() { TickRate = 0 } }));

    [Fact]
    public void TickRateAboveTheMaximumAndSnapshotRateZeroFailConfiguration()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => Start(new GameSpot { Opts = new() { TickRate = 1_000_001 } }));
        Assert.Throws<ArgumentOutOfRangeException>(() => Start(new GameSpot { Opts = new() { SnapshotRate = 0 } }));
    }

    [Fact]
    public void SnapshotRateAboveTickRateFailsConfiguration() =>
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            Start(new GameSpot { Opts = new() { TickRate = 10, SnapshotRate = 11 } }));

    [Fact]
    public void NegativeInputHoldFailsConfiguration() =>
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            Start(new GameSpot { Opts = new() { InputHold = TimeSpan.FromMilliseconds(-1) } }));

    [Fact]
    public void UndefinedEnumValuesFailConfiguration()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            Start(new GameSpot { Opts = new() { LateAction = (NetworkSyncLateActionPolicy)9 } }));
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            Start(new GameSpot { Opts = new() { RewindFailure = (NetworkSyncRewindFailurePolicy)9 } }));
    }

    [Fact]
    public void NullOptionsFailConfiguration() =>
        Assert.Throws<ArgumentNullException>(() => Start(new GameSpot { Opts = null! }));

    [Fact]
    public void ReferenceInputWithoutMissingInputOverrideLogsOneWarning()
    {
        var logger = new CapturingLogger();
        var spot = new ReferenceInputSpot(new Rig(), logger);

        ((IZLinkSpot)spot).Configure();

        Assert.Contains("MissingInput", Assert.Single(logger.Warnings));
    }

    [Fact]
    public void UnregisteredCodecIsAnArgumentException() =>
        Assert.Throws<ArgumentException>(() => Start(new GameSpot { Opts = new() { Codec = "text/plain" } }));

    [Theory]
    [InlineData("application/json")]
    [InlineData("APPLICATION/X-MSGPACK")]
    public void BuiltInCodecsAreAcceptedDuringConfiguration(string codec) =>
        Start(new GameSpot { Opts = new() { Codec = codec } });

    [Theory]
    [InlineData("application/x-protobuf", new byte[] { 7 }, false)]
    [InlineData("application/x-msgpack", null, false)]
    [InlineData("application/x-msgpack", new byte[] { 0xc1 }, false)]
    [InlineData("application/x-msgpack", new byte[] { 0xc1 }, true)]
    public async Task InvalidBinaryInputIsDroppedAndTheNextInputIsApplied(string contentType, byte[]? badValue, bool action)
    {
        var logger = new CapturingLogger();
        var spot = new GameSpot(logger: logger) { Opts = new() { Codec = "application/x-msgpack" } };
        var run = Start(spot);
        await run.Join("a");
        run.Tick(1);
        var actor = run.Actor("a");
        var goodValue = JsonSerializer.SerializeToElement(new byte[] { 7 });
        var bad = JsonSerializer.SerializeToElement(badValue);
        var packet = new NetworkSyncInputV1<JsonElement, JsonElement>("match", 1, (ulong)(run.LatestTick + 1), 1,
            action ? goodValue : bad, action ? [new ActionV1<JsonElement>(1, bad, null)] : [], contentType);

        await HandleInput<GameBase, JsonElement, JsonElement>(spot, actor, WireJsonText(packet));
        Assert.Contains("payload decode failed", Assert.Single(logger.Warnings));
        run.Tick(1);
        var player = Assert.Single(spot.Steps[^1].Players);
        Assert.NotEqual(7, player.Input);
        Assert.Empty(player.Actions);

        var valid = packet with
        {
            Input = goodValue,
            Actions = action ? [new ActionV1<JsonElement>(1, goodValue, null)] : [],
            PayloadCodec = "application/x-msgpack",
            TargetTick = (ulong)(run.LatestTick + 1),
        };
        await HandleInput<GameBase, JsonElement, JsonElement>(spot, actor, WireJsonText(valid));
        run.Tick(1);
        player = Assert.Single(spot.Steps[^1].Players);
        Assert.Equal(7, player.Input);
        if (action)
            Assert.Equal(7, Assert.Single(player.Actions).Payload);
        Assert.Single(logger.Warnings);
    }

    [Theory]
    [InlineData("input-unknown-codec", typeof(InvalidDataException))]
    [InlineData("input-uppercase-codec", typeof(InvalidDataException))]
    [InlineData(null, typeof(InvalidProtocolBufferException))]
    public async Task ProtobufHandlerDropsInvalidInputAndAppliesTheNextInput(string? fixture, Type errorType)
    {
        var logger = new CapturingLogger();
        var spot = new ProtobufSpot(new Rig("match-1"), logger);
        var run = Start(spot);
        await run.Join("a");

        if (fixture is not null)
            run.Tick(42); // Both input fixtures target tick 43.
        var invalid = fixture is { } name ? WireFixturesTests.Payload(name) : new JsonObject
        {
            ["match_id"] = "match-1",
            ["epoch"] = "1",
            ["target_tick"] = "1",
            ["t1_us"] = "1",
            // A field key with a length-delimited value and no length.
            ["input"] = "Cg==",
            ["actions"] = new JsonArray(),
            ["payload_codec"] = "application/x-protobuf",
        }.ToJsonString();
        var actor = run.Actor("a");
        await HandleInput<ProtobufSpot, JsonElement, JsonElement>(spot, actor, invalid);
        Assert.IsType(errorType, Assert.Single(logger.Exceptions.OfType<Exception>()));
        run.Tick(1);
        Assert.Null(spot.Input);

        var valid = new NetworkSyncInputV1<byte[], byte[]>("match-1", 1, (ulong)(run.LatestTick + 1),
            1, new Int32Value { Value = 7 }.ToByteArray(), [], "application/x-protobuf");
        await HandleInput<ProtobufSpot, JsonElement, JsonElement>(spot, actor, WireJsonText(valid));
        run.Tick(1);
        Assert.Equal(7, spot.Input?.Value);
        Assert.Single(logger.Exceptions.OfType<Exception>());
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(1_000_000L)]
    [InlineData(9_000_000_000_000_000_000L)]
    [InlineData(-9_000_000_000_000_000_000L)]
    public async Task InputWarningsAreThrottledIndependentlyForEachRecipient(long start)
    {
        var logger = new CapturingLogger();
        var spot = new GameSpot(logger: logger);
        spot.Rig.Clock.SetTimestamp(start);
        var run = Start(spot);
        await run.Join("a");
        await run.Join("b");
        var a = run.Actor("a");
        var b = run.Actor("b");
        const string packet = """{"match_id":"match","epoch":"1","target_tick":"1","t1_us":"1","input":7,"actions":null}""";

        await HandleInput<GameBase, int, int>(spot, a, packet);
        await HandleInput<GameBase, int, int>(spot, a, packet);
        await HandleInput<GameBase, int, int>(spot, b, packet);
        spot.Rig.Clock.Advance(TimeSpan.FromSeconds(5) - TimeSpan.FromTicks(1));
        await HandleInput<GameBase, int, int>(spot, a, packet);
        spot.Rig.Clock.Advance(TimeSpan.FromTicks(1));
        await HandleInput<GameBase, int, int>(spot, a, packet);
        await HandleInput<GameBase, int, int>(spot, a, packet);

        Assert.Collection(logger.Warnings,
            warning => Assert.Contains("Actor a (1 rejected)", warning),
            warning => Assert.Contains("Actor b (1 rejected)", warning),
            warning => Assert.Contains("Actor a (3 rejected)", warning));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task MissingOrNullActionsAreDropped(bool binary, bool explicitNull)
    {
        var logger = new CapturingLogger();
        var spot = new GameSpot(logger: logger)
        {
            State = 100_000,
            Opts = new() { Codec = binary ? "application/x-msgpack" : "application/json", SnapshotRate = 30 },
        };
        var run = Start(spot);
        await run.Join("a");
        run.Tick(1);

        var packet = new JsonObject
        {
            ["match_id"] = "match",
            ["epoch"] = "1",
            ["target_tick"] = "2",
            ["t1_us"] = "1",
            ["input"] = binary ? JsonValue.Create("Bw==") : JsonValue.Create(7),
        };
        if (binary)
            packet["payload_codec"] = "application/x-msgpack";
        if (explicitNull)
            packet["actions"] = null;

        ValueTask Deliver() => binary
            ? HandleInput<GameBase, JsonElement, JsonElement>(spot, run.Actor("a"), packet.ToJsonString())
            : HandleInput<GameBase, int, int>(spot, run.Actor("a"), packet.ToJsonString());

        await Deliver();
        Assert.Contains("payload decode failed", Assert.Single(logger.Warnings));
        run.Tick(1);
        Assert.Equal(NetworkSyncInputSource.Missing, Assert.Single(spot.Steps[^1].Players).Source);
        var snapshot = Assert.IsType<NetworkSyncObjectsV2>(run.Sent("a")[^1]);
        Assert.Equal(binary ? "application/x-msgpack" : "application/json", snapshot.Packet.ContentType);

        packet["actions"] = new JsonArray();
        packet["target_tick"] = "3";
        await Deliver();
        run.Tick(1);
        Assert.Equal(7, Assert.Single(spot.Steps[^1].Players).Input);
        Assert.Single(logger.Warnings);
    }

    private static ValueTask HandleInput<TSpot, TInput, TAction>(TSpot spot, IZLinkActor actor, string json)
        where TSpot : class, IZLinkSpot
    {
        var registry = (FakeProxy)(object)spot.Context.Handlers;
        var type = registry.ActorPacketHandlers[NetworkSyncSession.InputPacket];
        var handler = (IZLinkSpotActorSendHandler<TSpot, IZLinkActor, NetworkSyncInputV1<TInput, TAction>>)
            Activator.CreateInstance(type, nonPublic: true)!;
        var packet = new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Json, Encoding.UTF8.GetBytes(json));
        return handler.HandleAsync(spot, actor, FakeProxy.Make<IZLinkMessageContext>(),
            packet.FromJson<NetworkSyncInputV1<TInput, TAction>>(), default);
    }

    [Fact]
    public void ObjectValueEncodingMatchesFrameworkJsonProfile()
    {
        var framework = (JsonSerializerOptions)typeof(IZLinkSpot).Assembly
            .GetType("Zlink.Framework.Runtime.Messaging.ZLinkJsonSerializerOptions")!
            .GetProperty("FrameworkPayload", BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static)!
            .GetValue(null)!;
        var value = new
        {
            Anchor = new AnchorV1("m", 3, 4, 33_334, 5, 50_000UL),
            Signed = long.MinValue,
            Unsigned = ulong.MaxValue,
            Optional = (ulong?)null,
            Disposition = WireInputDisposition.Accepted,
        };

        Assert.Equal(JsonSerializer.Serialize(value, framework), JsonSerializer.Serialize(value, WireJson.Options));
        Assert.Equal(JsonSerializer.SerializeToUtf8Bytes(value, framework),
            NetworkSyncPayloadCodec.Resolve("application/json").Encode(value));
    }

    private static string WireJsonText<T>(T packet) => JsonSerializer.Serialize(packet, WireJson.Options);

    [Fact]
    public void NonProtobufGameTypeFailsConfiguration() =>
        Assert.Throws<ArgumentException>(() => Start(new GameSpot { Opts = new() { Codec = "application/x-protobuf" } }));

    [Fact]
    public async Task SharedBinarySnapshotUsesTheSameEncodedStateForBothRecipients()
    {
        var spot = new GameSpot { State = 7, Opts = new() { Codec = "application/x-msgpack", SnapshotRate = 30 } };
        var run = Start(spot);
        await run.Join("a");
        await run.Join("b");
        run.Tick(1);

        var first = Assert.IsType<NetworkSyncObjectsV2>(Assert.Single(run.Sent("a")));
        var second = Assert.IsType<NetworkSyncObjectsV2>(Assert.Single(run.Sent("b")));
        Assert.Same(first.Packet.Records.Single().Value, second.Packet.Records.Single().Value);
        Assert.Equal(new byte[] { 7 }, first.Packet.Records.Single().Value);
    }

    [Fact]
    public async Task BinaryInterestSnapshotsEncodeEachRecipientsState()
    {
        var spot = new InterestSpot { Opts = new() { Codec = "application/x-msgpack", SnapshotRate = 30 } };
        var run = Start(spot);
        await run.Join("a");
        await run.Join("b");
        run.Tick(1);

        var first = Assert.IsType<NetworkSyncObjectsV2>(Assert.Single(run.Sent("a")));
        var second = Assert.IsType<NetworkSyncObjectsV2>(Assert.Single(run.Sent("b")));
        Assert.Equal(new byte[] { 1 }, first.Packet.Records.Single().Value);
        Assert.Equal(new byte[] { 2 }, second.Packet.Records.Single().Value);
    }

    [Fact]
    public async Task OptionsAreReadOnceDuringConfiguration()
    {
        var spot = new GameSpot();
        var run = Start(spot);
        await run.Join("a");
        run.Tick(5);
        Assert.Equal(1, spot.OptionsReads);
    }

    [Theory]
    [InlineData(150, 30, 5)]
    [InlineData(150, 60, 9)]
    [InlineData(0, 30, 0)]
    [InlineData(34, 30, 2)]
    public void InputHoldIsRoundedUpToTicks(int milliseconds, int tickRate, int expected) =>
        Assert.Equal(expected, NetworkSyncOptions.HeldTicks(TimeSpan.FromMilliseconds(milliseconds), tickRate));

    [Fact]
    public async Task InputHoldOptionSetsTheHeldTickCount()
    {
        var spot = new GameSpot { Opts = new() { TickRate = 60, SnapshotRate = 20, InputHold = TimeSpan.FromMilliseconds(150) } };
        var run = Start(spot);
        await run.Join("a");
        run.Input("a", targetTick: 1, input: 7);
        run.Tick(20);
        var sources = spot.Steps.Select(step => step.Players[0].Source).ToArray();
        Assert.Equal(NetworkSyncInputSource.Received, sources[0]);
        Assert.Equal(9, sources.Count(source => source == NetworkSyncInputSource.Held));
        Assert.All(sources.Skip(10), source => Assert.Equal(NetworkSyncInputSource.Missing, source));
    }

    // ---- Step view (11 section 4.1, section 11 "서버 callback") ----

    [Fact]
    public async Task StepCarriesReceivedHeldAndMissingSourcesWithDeltaTime()
    {
        var spot = new GameSpot();
        var run = Start(spot);
        await run.Join("a");
        run.Input("a", targetTick: 1, input: 7);
        run.Tick(8);

        var players = spot.Steps.Select(step => step.Players[0]).ToArray();
        Assert.Equal((NetworkSyncInputSource.Received, 7), (players[0].Source, players[0].Input));
        for (var i = 1; i <= 5; i++)
            Assert.Equal((NetworkSyncInputSource.Held, 7), (players[i].Source, players[i].Input));
        Assert.Equal(NetworkSyncInputSource.Missing, players[6].Source);
        Assert.Equal(0, players[6].Input); // MissingInput is not implemented: default(TInput)
        Assert.All(spot.Steps, step => Assert.Equal(TimeSpan.FromTicks(TimeSpan.TicksPerSecond / 30), step.DeltaTime));
    }

    [Fact]
    public async Task StepEpochAndLastAppliedInputTickMatchTheServer()
    {
        var spot = new GameSpot();
        var run = Start(spot);
        await run.Join("a");
        run.Tick(1);
        Assert.Null(spot.Steps[0].Players[0].LastAppliedInputTick);
        run.Input("a", targetTick: 2, input: 1);
        run.Tick(2);
        Assert.Equal(1L, spot.Steps[1].Epoch);
        Assert.Equal(2L, spot.Steps[1].Tick);
        Assert.Equal(2L, spot.Steps[1].Players[0].LastAppliedInputTick);
    }

    [Fact]
    public async Task OverriddenMissingInputIsUsedAfterTheHold()
    {
        var spot = new MissingSpot { Opts = new() { InputHold = TimeSpan.Zero } };
        var run = Start(spot);
        await run.Join("a");
        run.Tick(2);
        Assert.All(spot.Steps, step => Assert.Equal((NetworkSyncInputSource.Missing, 99),
            (step.Players[0].Source, step.Players[0].Input)));
    }

    // ---- rewind (11 section 4.2) ----

    [Fact]
    public async Task TryGetRewoundIsFalseWithoutRewindableOrWithoutView()
    {
        var spot = new GameSpot();
        var run = Start(spot);
        await run.Join("a");
        run.Input("a", 1, 1, actions: [new(5, 6, null)]);
        run.Tick(1);
        var action = spot.Steps[0].Players[0].Actions[0];
        Assert.Equal(5UL, action.Id);
        Assert.Null(action.Validation);
        Assert.False(action.RewoundOk);
    }

    [Fact]
    public async Task TryGetRewoundDistinguishesRejectedAndCurrentThroughValidation()
    {
        foreach (var policy in new[] { NetworkSyncRewindFailurePolicy.Reject, NetworkSyncRewindFailurePolicy.Current })
        {
            var spot = new RewindSpot { Opts = new() { RewindFailure = policy } };
            var run = Start(spot);
            await run.Join("a");
            run.Tick(2);
            // No acknowledged snapshots yet, so the claimed view time fails validation.
            run.Input("a", 3, 1, actions: [new(1, 1, new ViewV1 { FromTick = 1, ToTick = 2, FractionQ16 = 100 })]);
            run.Tick(2);
            var action = spot.Steps.SelectMany(step => step.Players).SelectMany(p => p.ActionsCopy).Single();
            var expected = policy == NetworkSyncRewindFailurePolicy.Reject
                ? NetworkSyncActionValidationStatus.Rejected
                : NetworkSyncActionValidationStatus.Current;
            Assert.Equal(expected, action.Validation!.Value.Status);
            Assert.False(action.RewoundOk);
        }
    }

    [Fact]
    public async Task RewindableCapturesEveryTickAndMismatchedTypeThrows()
    {
        var spot = new RewindSpot();
        var run = Start(spot);
        await run.Join("a");
        run.Input("a", 1, 1, actions: [new(1, 1, null)]);
        run.Tick(3);
        Assert.Equal(3, spot.RewindCaptures);
        Assert.Throws<InvalidOperationException>(() => spot.TryMismatchedType());
    }

    // ---- lifecycle (11 section 2.1, section 11) ----

    [Fact]
    public async Task BaseClassForwardsEveryLifecycleCallbackAfterItsOwnWork()
    {
        var spot = new GameSpot();
        var run = Start(spot);
        await run.Join("a");
        await run.Lifecycle.OnDisconnectActorAsync(run.Actor("a"), default);
        await run.Lifecycle.OnLeaveActorAsync(run.Actor("a"), default);
        await ((IZLinkSpot)spot).OnClosingAsync(default!, default);
        Assert.Equal(["Configure", "Initialize", "Joined:a", "Disconnect:a", "Leave:a", "Closing"],
            spot.Calls);
        await ((IZLinkUserSpotActorLifecycle<IZLinkActor>)spot).OnActorJoinAsync("a", default!, default);
        Assert.Equal("Join:a", spot.Calls[^1]);
    }

    [Fact]
    public async Task AnchorCarriesSnapshotUs()
    {
        var run = Start(new GameSpot());
        await run.Join("a");
        run.Tick(3);
        var snapshot = Assert.IsType<NetworkSyncObjectsV2>(run.Sent("a")[0]);
        Assert.Equal(50_000UL, snapshot.Packet.SnapshotUs);
    }

    [Fact]
    public void AnchorOmitsSnapshotUsWhenAbsent()
    {
        var json = JsonSerializer.Serialize(new AnchorV1("m", 1, 2, 33_334, 5));
        Assert.DoesNotContain("snapshot_us", json);
    }

    [Theory]
    [InlineData(20, 50_000UL)]
    [InlineData(30, 33_334UL)]
    public async Task SnapshotUsIsCeilingOfOneSecondOverSnapshotRate(int rate, ulong expected)
    {
        var run = Start(new GameSpot { Opts = new() { SnapshotRate = rate } });
        await run.Join("a");
        run.Tick(3);
        Assert.Equal(expected, ((NetworkSyncObjectsV2)run.Sent("a")[0]!).Packet.SnapshotUs);
    }

    [Fact]
    public async Task InterestSpotChoosesFromOneCapture()
    {
        var spot = new InterestSpot();
        var run = Start(spot);
        await run.Join("a");
        await run.Join("b");
        run.Tick(3);
        Assert.Equal(1, DecodeObject(run.Sent("a")[0]));
        Assert.Equal(2, DecodeObject(run.Sent("b")[0]));
        Assert.Equal(run.Sent("a").Count, spot.Captures);
        Assert.Equal(run.Sent("a").Count, spot.SelectCalls["a"]);
    }

    [Fact]
    public async Task CellsShareGridBySizeAndDelegateReferenceAcrossRecipients()
    {
        var calls = 0;
        Vector3 Position(int value)
        {
            calls++;
            return new(value, 0, 0);
        }

        var position = new Func<int, Vector3>(Position);
        var equalDelegate = new Func<int, Vector3>(Position);
        Assert.Equal(position, equalDelegate);
        Assert.NotSame(position, equalDelegate);

        var spot = new CellSpot
        {
            Values = [1, 2],
            SelectObjects = (actorId, objects, _) =>
            {
                objects.Cells(1, position);
                objects.Cells(1, actorId == "a" ? position : equalDelegate);
                objects.Cells(2, position);
            },
        };
        var run = Start(spot);
        await run.Join("a");
        await run.Join("b");
        run.Tick(1);

        Assert.Equal(2, spot.Selections);
        Assert.Equal(6, calls);
    }

    [Fact]
    public async Task CellsBuildSeparateGridsForFreshCapturingLambdas()
    {
        var calls = 0;
        var destination = new List<NetworkSyncObjectId>();
        var spot = new CellSpot
        {
            Values = [0],
            SelectObjects = (actorId, objects, _) =>
            {
                var offset = actorId == "a" ? -10 : 10;
                var cells = objects.Cells(1, value =>
                {
                    calls++;
                    return new(value + offset, 0, 0);
                });
                cells.Near(new(offset, 0, 0), 0, destination);
                Assert.Equal(new NetworkSyncObjectId(0), Assert.Single(destination));
            },
        };
        var run = Start(spot);
        await run.Join("a");
        await run.Join("b");
        run.Tick(1);

        Assert.Equal(2, spot.Selections);
        Assert.Equal(2, calls);
    }

    [Fact]
    public async Task CellsNearReturnsCapturedCandidatesAtInclusiveBoundsInThreeAxes()
    {
        Vector3[] positions =
        [
            new(-1.01f, 0, 0), new(-1, 0, 0), new(-0.01f, 0, 0), new(0, 0, 0),
            new(1, 0, 0), new(1.99f, 0, 0), new(0, 0, -1.01f), new(0, 1, 1),
            new(0, 2, 0),
        ];
        var destination = new List<NetworkSyncObjectId> { new(99) };
        var spot = new CellSpot
        {
            Values = Enumerable.Range(0, positions.Length).ToArray(),
            SelectObjects = (actorId, objects, interest) =>
            {
                var cells = objects.Cells(1, value => positions[value]);
                cells.Near(Vector3.Zero, 1, destination);
                Assert.Equal(new uint[] { 1, 2, 3, 4, 5, 7 }, destination.Select(id => id.Value).Order());
                foreach (var id in destination)
                {
                    Assert.True(objects.TryGet(id, out _));
                    interest.Show(id);
                }

                cells.Near(new(-0.5f, 0, 0), 0, destination);
                Assert.Equal(new uint[] { 1, 2 }, destination.Select(id => id.Value).Order());
                cells.Near(new(100, 0, 0), 0, destination);
                Assert.Empty(destination);
            },
        };
        var run = Start(spot);
        await run.Join("a");
        run.Tick(1);

        var snapshot = Assert.IsType<NetworkSyncObjectsV2>(Assert.Single(run.Sent("a")));
        Assert.Equal(new uint[] { 1, 2, 3, 4, 5, 7 }, snapshot.Packet.Records.Select(record => record.Id).Order());
    }

    [Fact]
    public async Task CellsNearAcceptsIntegerLimitsAndWideFiniteBounds()
    {
        Vector3[] positions = [new(int.MinValue, 0, 0), new(0, 0, 0), new(2_147_483_520f, 0, 0)];
        var destination = new List<NetworkSyncObjectId>();
        var spot = new CellSpot
        {
            Values = [0, 1, 2],
            SelectObjects = (_, objects, _) =>
            {
                var cells = objects.Cells(1, value => positions[value]);
                cells.Near(positions[0], 0, destination);
                Assert.Equal(new NetworkSyncObjectId(0), Assert.Single(destination));
                cells.Near(new(float.MaxValue, 0, 0), 0, destination);
                Assert.Empty(destination);
                cells.Near(Vector3.Zero, float.MaxValue, destination);
                Assert.Equal(new uint[] { 0, 1, 2 }, destination.Select(id => id.Value).Order());

                var edge = objects.Cells(float.Epsilon, static _ => Vector3.Zero);
                edge.Near(Vector3.Zero, 0, destination);
                Assert.Equal(new uint[] { 0, 1, 2 }, destination.Select(id => id.Value).Order());
            },
        };
        var run = Start(spot);
        await run.Join("a");
        run.Tick(1);

        Assert.Equal(1, spot.Selections);
    }

    [Fact]
    public async Task CellsRebuildForMovedObjectsAtNextOpportunity()
    {
        var calls = 0;
        Func<int, Vector3> position = value =>
        {
            calls++;
            return new(value, 0, 0);
        };
        var destination = new List<NetworkSyncObjectId>();
        var nearOldPosition = new List<NetworkSyncObjectId[]>();
        var nearNewPosition = new List<NetworkSyncObjectId[]>();
        var spot = new CellSpot
        {
            Values = [0],
            SelectObjects = (_, objects, _) =>
            {
                var cells = objects.Cells(1, position);
                cells.Near(Vector3.Zero, 0, destination);
                nearOldPosition.Add(destination.ToArray());
                cells.Near(new(2, 0, 0), 0, destination);
                nearNewPosition.Add(destination.ToArray());
            },
        };
        var run = Start(spot);
        await run.Join("a");
        run.Tick(1);
        spot.Values[0] = 2;
        run.Tick(1);

        Assert.Equal(2, calls);
        Assert.Equal(new NetworkSyncObjectId(0), Assert.Single(nearOldPosition[0]));
        Assert.Empty(nearOldPosition[1]);
        Assert.Empty(nearNewPosition[0]);
        Assert.Equal(new NetworkSyncObjectId(0), Assert.Single(nearNewPosition[1]));
    }

    [Theory]
    [InlineData("cell-size", 0, typeof(ArgumentOutOfRangeException))]
    [InlineData("cell-size", -1, typeof(ArgumentOutOfRangeException))]
    [InlineData("cell-size", float.NaN, typeof(ArgumentOutOfRangeException))]
    [InlineData("cell-size", float.PositiveInfinity, typeof(ArgumentOutOfRangeException))]
    [InlineData("cell-size", float.NegativeInfinity, typeof(ArgumentOutOfRangeException))]
    [InlineData("position-null", 0, typeof(ArgumentNullException))]
    [InlineData("position", float.NaN, typeof(ArgumentOutOfRangeException))]
    [InlineData("position", float.PositiveInfinity, typeof(ArgumentOutOfRangeException))]
    [InlineData("position", float.NegativeInfinity, typeof(ArgumentOutOfRangeException))]
    [InlineData("position", 2_147_483_648f, typeof(ArgumentOutOfRangeException))]
    [InlineData("position", -2_147_483_904f, typeof(ArgumentOutOfRangeException))]
    [InlineData("radius", -1, typeof(ArgumentOutOfRangeException))]
    [InlineData("radius", float.NaN, typeof(ArgumentOutOfRangeException))]
    [InlineData("radius", float.PositiveInfinity, typeof(ArgumentOutOfRangeException))]
    [InlineData("radius", float.NegativeInfinity, typeof(ArgumentOutOfRangeException))]
    [InlineData("center", float.NaN, typeof(ArgumentOutOfRangeException))]
    [InlineData("center", float.PositiveInfinity, typeof(ArgumentOutOfRangeException))]
    [InlineData("center", float.NegativeInfinity, typeof(ArgumentOutOfRangeException))]
    [InlineData("destination-null", 0, typeof(ArgumentNullException))]
    public async Task CellsInvalidArgumentsPropagateAndCloseSpot(string input, float value, Type exception)
    {
        var spot = new CellSpot
        {
            Values = [0],
            SelectObjects = (_, objects, _) =>
            {
                var cells = objects.Cells(input == "cell-size" ? value : 1,
                    input == "position-null" ? null! : _ => new(0, 0, input == "position" ? value : 0));
                cells.Near(new(0, input == "center" ? value : 0, 0), input == "radius" ? value : 0,
                    input == "destination-null" ? null! : []);
            },
        };
        var run = Start(spot);
        await run.Join("a");

        var thrown = Assert.Throws<TargetInvocationException>(() => run.Tick(1));
        Assert.IsType(exception, thrown.InnerException);
        Assert.Contains("CloseAsync", FakeProxy.CallsOf(spot.Rig.Context));
    }

    [Fact]
    public async Task CellsPositionExceptionPropagatesUnchangedAndClosesSpot()
    {
        var expected = new InvalidOperationException("Position unavailable.");
        var spot = new CellSpot
        {
            Values = [0],
            SelectObjects = (_, objects, _) => objects.Cells(1, _ => throw expected),
        };
        var run = Start(spot);
        await run.Join("a");

        var thrown = Assert.Throws<TargetInvocationException>(() => run.Tick(1));
        Assert.Same(expected, thrown.InnerException);
        Assert.Contains("CloseAsync", FakeProxy.CallsOf(spot.Rig.Context));
    }

    [Fact]
    public async Task CellsRetryBuildAfterPositionExceptionWithinSameOpportunity()
    {
        var expected = new InvalidOperationException("Position unavailable.");
        var calls = 0;
        Func<int, Vector3> position = value =>
        {
            if (++calls == 2)
                throw expected;
            return new(value, 0, 0);
        };
        var spot = new CellSpot
        {
            Values = [0, 1],
            SelectObjects = (actorId, objects, _) =>
            {
                if (actorId == "a")
                {
                    Exception? failure = null;
                    try
                    {
                        objects.Cells(1, position);
                    }
                    catch (InvalidOperationException error)
                    {
                        failure = error;
                    }
                    Assert.Same(expected, failure);
                }

                var destination = new List<NetworkSyncObjectId>();
                objects.Cells(1, position).Near(Vector3.Zero, 1, destination);
                Assert.Equal(new uint[] { 0, 1 }, destination.Select(id => id.Value).Order());
            },
        };
        var run = Start(spot);
        await run.Join("a");
        await run.Join("b");
        run.Tick(1);

        Assert.Equal(2, spot.Selections);
        Assert.Equal(4, calls);
        Assert.DoesNotContain("CloseAsync", FakeProxy.CallsOf(spot.Rig.Context));
    }

    [Fact]
    public async Task SpotWithoutInterestGivesEveryRecipientTheSameState()
    {
        var run = Start(new GameSpot { State = 77 });
        await run.Join("a");
        await run.Join("b");
        run.Tick(3);
        Assert.Equal(77, DecodeObject(run.Sent("a")[0]));
        Assert.Equal(77, DecodeObject(run.Sent("b")[0]));
    }

    [Fact]
    public void TickInputSourceAndNetworkSyncInputSourceKeepTheSameValueOrder()
    {
        // NetworkSyncSpot converts one to the other with an integer cast.
        Assert.Equal(Enum.GetNames<TickInputSource>(), Enum.GetNames<NetworkSyncInputSource>());
        Assert.Equal(Enum.GetValues<TickInputSource>().Select(v => (int)v),
            Enum.GetValues<NetworkSyncInputSource>().Select(v => (int)v));
    }

    [Fact]
    public async Task RewindContentDoesNotDependOnInterestFiltering()
    {
        var spot = new InterestRewindSpot { Opts = new() { TickRate = 30, SnapshotRate = 30 } };
        var run = Start(spot);
        await run.Join("a");
        await run.Join("b");
        run.Tick(5);
        var view = new ViewV1 { FromTick = 3, ToTick = 4, FractionQ16 = 100 };
        foreach (var id in new[] { "a", "b" })
            run.Input(id, run.LatestTick + 1, 1, actions: [new(1, 1, view)]);
        run.Tick(1);

        var frames = spot.Steps.Last().Players.ToDictionary(p => p.ActorId, p => p.Actions.Single());
        Assert.True(frames["a"].RewoundOk && frames["b"].RewoundOk);
        Assert.Equal(frames["a"].Frame, frames["b"].Frame); // CaptureRewind takes no recipient
        Assert.Equal((3L, 3, 4L, 4), (frames["a"].Frame.FromTick, frames["a"].Frame.From, frames["a"].Frame.ToTick,
            frames["a"].Frame.To));
        Assert.Equal(6, spot.RewindCaptures); // once per tick, not once per recipient
    }

    private static int DecodeObject(object? message) =>
        JsonSerializer.Deserialize<int>(Assert.IsType<NetworkSyncObjectsV2>(message).Packet.Records.Single().Value);

    // ---- harness ----

    private static Run Start(IZLinkSpot spot)
    {
        spot.Configure();
        spot.OnInitializeAsync(default).AsTask().GetAwaiter().GetResult();
        return new Run((IRigged)spot);
    }

    public interface IRigged
    {
        Rig Rig { get; }
        long LastTick { get; }
        void RunTimer();
        void Deliver(IZLinkActor actor, object message);
    }

    public sealed class Rig(string matchId = "match")
    {
        public ManualTime Clock { get; } = new();
        public Dictionary<string, IZLinkBoundSession> Sessions { get; } = [];
        public IZLinkSpotContext Context { get; } = FakeProxy.Make<IZLinkSpotContext>(("get_SpotId", matchId));

        public IZLinkBoundSession SessionFor(IZLinkActor actor)
        {
            var id = actor.Context.ActorId;
            if (!Sessions.TryGetValue(id, out var session))
                Sessions[id] = session = FakeProxy.Make<IZLinkBoundSession>();
            return session;
        }
    }

    private sealed class Run(IRigged spot)
    {
        public long LatestTick { get; private set; }
        public IZLinkSpotActorMembershipLifecycle<IZLinkActor> Lifecycle =>
            (IZLinkSpotActorMembershipLifecycle<IZLinkActor>)spot;

        public IZLinkActor Actor(string id) => FakeProxy.Make<IZLinkActor>(
            ("get_Context", FakeProxy.Make<IZLinkActorContext>(("get_ActorId", id))));

        public async Task Join(string id) => await Lifecycle.OnJoinedActorAsync(Actor(id), default);

        public object Session(string id) => spot.Rig.Sessions[id];

        public IReadOnlyList<object?> Sent(string id) => FakeProxy.SentBy(spot.Rig.Sessions[id]);

        public void Tick(int count, TimeSpan? interval = null)
        {
            for (var i = 0; i < count; i++)
            {
                spot.Rig.Clock.Advance(interval ?? TickLength);
                spot.RunTimer();
                LatestTick = spot.LastTick;
            }
        }

        public void Input(string id, long targetTick, int input,
            ActionV1<int>[]? actions = null) =>
            spot.Deliver(Actor(id), new NetworkSyncInputV1<int, int>("match", 1, (ulong)targetTick, 1, input, actions ?? []));
    }

    public record StepRecord(long Epoch, long Tick, TimeSpan DeltaTime, PlayerRecord[] Players);

    public record PlayerRecord(string ActorId, int Input, NetworkSyncInputSource Source, long? LastAppliedInputTick,
        RecordedAction[] Actions)
    {
        public RecordedAction[] ActionsCopy => Actions;
        public NetworkSyncAction<int>[] Raw { get; init; } = [];
    }

    public record RecordedAction(ulong Id, int Payload, NetworkSyncActionValidation? Validation, bool RewoundOk,
        NetworkSyncRewindFrame<int> Frame = default);

    public abstract class GameBase(Rig rig, ILogger? logger = null)
        : NetworkSyncSpot<GameBase, IZLinkActor, int, int, int>(rig.Context, logger ?? NullLogger.Instance, rig.SessionFor, rig.Clock),
            IRigged
    {
        public int OptionsReads;
        public int State;
        public NetworkSyncOptions Opts { get; init; } = new();
        public List<string> Calls { get; } = [];
        public List<StepRecord> Steps { get; } = [];

        public Rig Rig => rig;
        public long LastTick { get; private set; }

        public void RunTimer() => typeof(NetworkSyncSpot<GameBase, IZLinkActor, int, int, int>)
            .GetMethod("OnTimer", BindingFlags.NonPublic | BindingFlags.Instance)!.Invoke(this, null);

        public void Deliver(IZLinkActor actor, object message) =>
            typeof(NetworkSyncSpot<GameBase, IZLinkActor, int, int, int>)
                .GetMethod("ReceiveInput", BindingFlags.NonPublic | BindingFlags.Instance)!.Invoke(this, [actor, message]);

        protected override NetworkSyncOptions Options
        {
            get
            {
                OptionsReads++;
                return Opts;
            }
        }

        protected override ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId, ZLinkMessage request, CancellationToken ct) =>
            ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public override void Step(in NetworkSyncStep<int, int> step)
        {
            LastTick = step.Tick;
            var players = new PlayerRecord[step.Players.Length];
            for (var i = 0; i < players.Length; i++)
            {
                var p = step.Players[i];
                var raw = new NetworkSyncAction<int>[p.Actions.Length];
                var actions = new RecordedAction[raw.Length];
                for (var j = 0; j < raw.Length; j++)
                {
                    raw[j] = p.Actions[j];
                    var rewound = raw[j].TryGetRewound<int>(out var frame);
                    actions[j] = new(raw[j].Id, raw[j].Payload, raw[j].Validation, rewound, frame);
                }
                players[i] = new(p.ActorId, p.Input, p.Source, p.LastAppliedInputTick, actions) { Raw = raw };
            }
            Steps.Add(new(step.Epoch, step.Tick, step.DeltaTime, players));
        }

        public override void CaptureObjects(NetworkSyncObjectWriter<int> writer) => writer.Put(new(0), State);
    }

    public sealed class GameSpot(Rig? rig = null, ILogger? logger = null) : GameBase(rig ?? new(), logger)
    {
        protected override void Configure() => Calls.Add("Configure");
        protected override ValueTask OnInitializeAsync(CancellationToken ct)
        {
            Calls.Add("Initialize");
            return ValueTask.CompletedTask;
        }

        protected override ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId, ZLinkMessage request, CancellationToken ct)
        {
            Calls.Add("Join:" + actorId);
            return ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());
        }

        protected override ValueTask OnJoinedActorAsync(IZLinkActor actor, CancellationToken ct) =>
            Record("Joined:", actor);

        protected override ValueTask OnLeaveActorAsync(IZLinkActor actor, CancellationToken ct) =>
            Record("Leave:", actor);

        protected override ValueTask OnDisconnectActorAsync(IZLinkActor actor, CancellationToken ct) =>
            Record("Disconnect:", actor);

        protected override ValueTask OnClosingAsync(ZLinkSpotClosingContext context, CancellationToken ct)
        {
            Calls.Add("Closing");
            return ValueTask.CompletedTask;
        }

        private ValueTask Record(string name, IZLinkActor actor)
        {
            Calls.Add(name + actor.Context.ActorId);
            return ValueTask.CompletedTask;
        }
    }

    public sealed class MissingSpot(Rig? rig = null) : GameBase(rig ?? new())
    {
        public override int MissingInput(string actorId) => 99;
    }

    public sealed class RewindSpot(Rig? rig = null) : GameBase(rig ?? new()), INetworkSyncRewindable<int>
    {
        public int RewindCaptures;
        public int CaptureRewind() => ++RewindCaptures;

        public void TryMismatchedType() =>
            Steps.SelectMany(step => step.Players).SelectMany(player => player.Raw).First()
                .TryGetRewound<string>(out _);
    }

    private sealed class ReferenceInputSpot(Rig rig, ILogger logger)
        : NetworkSyncSpot<ReferenceInputSpot, IZLinkActor, string, int, int>(
            rig.Context, logger, rig.SessionFor, rig.Clock)
    {
        protected override ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId, ZLinkMessage request, CancellationToken ct) =>
            ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public override void Step(in NetworkSyncStep<string, int> step)
        {
        }

        public override void CaptureObjects(NetworkSyncObjectWriter<int> writer) => writer.Put(new(0), 0);
    }

    private sealed class ProtobufSpot(Rig rig, ILogger logger)
        : NetworkSyncSpot<ProtobufSpot, IZLinkActor, Int32Value, Int32Value, Int32Value>(
            rig.Context, logger, rig.SessionFor, rig.Clock), IRigged
    {
        public Rig Rig => rig;
        public long LastTick { get; private set; }
        public Int32Value? Input { get; private set; }

        protected override NetworkSyncOptions Options => new() { Codec = "APPLICATION/X-PROTOBUF" };
        protected override ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId, ZLinkMessage request, CancellationToken ct) =>
            ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public override Int32Value MissingInput(string actorId) => null!;
        public override void CaptureObjects(NetworkSyncObjectWriter<Int32Value> writer) =>
            writer.Put(new(0), new Int32Value { Value = 7 });

        public override void Step(in NetworkSyncStep<Int32Value, Int32Value> step)
        {
            LastTick = step.Tick;
            Input = step.Players[0].Input;
        }

        public void RunTimer() => typeof(NetworkSyncSpot<ProtobufSpot, IZLinkActor, Int32Value, Int32Value, Int32Value>)
            .GetMethod("OnTimer", BindingFlags.NonPublic | BindingFlags.Instance)!.Invoke(this, null);

        public void Deliver(IZLinkActor actor, object message) => throw new NotSupportedException();
    }

    private sealed class CapturingLogger : ILogger
    {
        public List<string> Warnings { get; } = [];
        public List<Exception?> Exceptions { get; } = [];

        public IDisposable? BeginScope<TLogState>(TLogState state) where TLogState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TLogState>(LogLevel logLevel, EventId eventId, TLogState state, Exception? exception,
            Func<TLogState, Exception?, string> formatter)
        {
            if (logLevel == LogLevel.Warning)
            {
                Warnings.Add(formatter(state, exception));
                Exceptions.Add(exception);
            }
        }
    }

    public sealed class InterestRewindSpot(Rig? rig = null)
        : GameBase(rig ?? new()), INetworkSyncInterest<int>, INetworkSyncRewindable<int>
    {
        public int RewindCaptures;
        public void Select(string actorId, NetworkSyncObjectView<int> objects, NetworkSyncInterestWriter interest)
        {
            if (actorId == "a")
                interest.Show(new(0));
        }
        public int CaptureRewind() => ++RewindCaptures; // the tick number: Step 1 is captured first
    }

    private delegate void SelectCellObjects(string actorId, NetworkSyncObjectView<int> objects,
        NetworkSyncInterestWriter interest);

    private sealed class CellSpot() : GameBase(new()), INetworkSyncInterest<int>
    {
        public required int[] Values { get; init; }
        public required SelectCellObjects SelectObjects { get; init; }
        public int Selections { get; private set; }

        protected override NetworkSyncOptions Options => new() { SnapshotRate = 30 };

        public override void CaptureObjects(NetworkSyncObjectWriter<int> writer)
        {
            for (var i = 0; i < Values.Length; i++)
                writer.Put(new((uint)i), Values[i]);
        }

        public void Select(string actorId, NetworkSyncObjectView<int> objects, NetworkSyncInterestWriter interest)
        {
            Selections++;
            SelectObjects(actorId, objects, interest);
        }
    }

    public sealed class InterestSpot(Rig? rig = null) : GameBase(rig ?? new()), INetworkSyncInterest<int>
    {
        public int Captures;
        public Dictionary<string, int> SelectCalls { get; } = [];

        public override void CaptureObjects(NetworkSyncObjectWriter<int> writer)
        {
            Captures++;
            writer.Put(new(1), 1);
            writer.Put(new(2), 2);
        }

        public void Select(string actorId, NetworkSyncObjectView<int> objects, NetworkSyncInterestWriter interest)
        {
            SelectCalls[actorId] = SelectCalls.GetValueOrDefault(actorId) + 1;
            interest.Show(new(actorId == "a" ? 1u : 2u));
        }
    }
}
