using System.Reflection;
using System.Runtime.InteropServices;
using Microsoft.Extensions.Logging.Abstractions;
using Systems.Zlink;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.NetworkSync.Wire;
using Xunit;
using Xunit.Abstractions;

namespace Zlink.NetworkSync.Server.Tests;

public sealed class ObjectSnapshotPerformanceTests(ITestOutputHelper output)
{
    [MeasurementFact]
    [Trait("Category", "Performance")]
    public async Task SnapshotOpportunityConsumesLessThanOneTickOfCpu()
    {
        const int warmup = 96;
        const int samples = 512;
        var spot = new Game(FakeProxy.Make<IZLinkSpotContext>(("get_SpotId", "match")), new ManualTime());
        ((IZLinkSpot)spot).Configure();
        await ((IZLinkSpot)spot).OnInitializeAsync(default);
        var lifecycle = (IZLinkSpotActorMembershipLifecycle<IZLinkActor>)spot;
        for (var i = 0; i < 100; i++)
        {
            var actor = FakeProxy.Make<IZLinkActor>(("get_Context",
                FakeProxy.Make<IZLinkActorContext>(("get_ActorId", i.ToString()))));
            await lifecycle.OnJoinedActorAsync(actor, default);
        }

        var random = new Random(6591);
        for (var i = 0; i < spot.Objects.Length; i++)
            spot.Objects[i] = NextObject(random, i);

        spot.Tick();
        var timings = new double[samples];
        long allocated = 0;
        for (var iteration = 0; iteration < warmup + samples; iteration++)
        {
            var start = iteration % 2 * 500;
            for (var i = start; i < start + 500; i++)
                spot.Objects[i] = NextObject(random, i);
            var before = GC.GetAllocatedBytesForCurrentThread();
            var started = CpuNanoseconds();
            spot.Tick();
            var elapsed = CpuNanoseconds() - started;
            if (iteration < warmup)
                continue;
            timings[iteration - warmup] = elapsed / 1_000_000d;
            allocated += GC.GetAllocatedBytesForCurrentThread() - before;
        }
        Array.Sort(timings);
        var mean = timings.Average();
        output.WriteLine($"objects=1000 changed=50% recipients=100 iterations={samples} " +
            $"mean_ms={mean:F3} p99_ms={timings[506]:F3} allocated_bytes={allocated / samples}");
        Assert.True(mean < 33, $"Mean snapshot CPU time was {mean:F3} ms.");
    }

    private static WorldObject NextObject(Random random, int id)
    {
        var rotation = System.Numerics.Quaternion.Normalize(new(
            random.NextSingle(), random.NextSingle(), random.NextSingle(), random.NextSingle()));
        return new(id, random.Next(100), random.NextSingle(), random.NextSingle(), random.NextSingle(),
            rotation.X, rotation.Y, rotation.Z, rotation.W);
    }

    private static long CpuNanoseconds()
    {
        if (clock_gettime(3, out var time) != 0) // Linux CLOCK_THREAD_CPUTIME_ID
            throw new InvalidOperationException("Unable to read the thread CPU clock.");
        return time.Seconds * 1_000_000_000 + time.Nanoseconds;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct Timespec
    {
        public long Seconds;
        public long Nanoseconds;
    }

    [DllImport("libc")]
    private static extern int clock_gettime(int clock, out Timespec time);

    public readonly record struct WorldObject(int Id, int Hp, float X, float Y, float Z, float Qx, float Qy, float Qz, float Qw);

    private sealed class Game(IZLinkSpotContext context, ManualTime clock)
        : NetworkSyncSpot<Game, IZLinkActor, int, int, WorldObject>(context, NullLogger.Instance, _ => new Session(), clock)
    {
        private static readonly MethodInfo OnTimer = typeof(NetworkSyncSpot<Game, IZLinkActor, int, int, WorldObject>)
            .GetMethod("OnTimer", BindingFlags.NonPublic | BindingFlags.Instance)!;
        public WorldObject[] Objects { get; } = new WorldObject[1000];

        protected override NetworkSyncOptions Options => new() { SnapshotRate = 30 };
        protected override ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId, ZLinkMessage request, CancellationToken ct) =>
            ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());
        public override void Step(in NetworkSyncStep<int, int> step) { }
        public override void CaptureObjects(NetworkSyncObjectWriter<WorldObject> writer)
        {
            foreach (var value in Objects)
                writer.Put(new((uint)value.Id), value);
        }
        public void Tick()
        {
            clock.Advance(TimeSpan.FromTicks(333_334));
            OnTimer.Invoke(this, null);
        }
    }

    private sealed class MeasurementFactAttribute : FactAttribute
    {
        public MeasurementFactAttribute()
        {
            if (Environment.GetEnvironmentVariable("ZLINK_NS_MEASURE") != "1")
                Skip = "Set ZLINK_NS_MEASURE=1 to run the thread CPU measurement.";
        }
    }

    private sealed class Session : IZLinkBoundSession
    {
        private static readonly IReadOnlyDictionary<string, string> FrameMetadata = new Dictionary<string, string>();
        private static readonly object Codecs = FrameworkRegistrations();
        private static readonly MethodInfo Frame = Codecs.GetType().Assembly
            .GetType("Zlink.Framework.Runtime.Streams.ZLinkBoundSessionService")!
            .GetMethod("CreateBoundSessionFrame", BindingFlags.NonPublic | BindingFlags.Static)!
            .MakeGenericMethod(typeof(NetworkSyncObjectsV2));

        private static object FrameworkRegistrations()
        {
            var assembly = Assembly.Load("Zlink.Framework");
            var registry = Activator.CreateInstance(assembly.GetType(
                "Zlink.Framework.Runtime.Codecs.ZLinkCodecRegistryBuilder", throwOnError: true)!, nonPublic: true)!;
            ((Zlink.Framework.Contracts.Codecs.IZLinkCodecRegistryBuilder)registry).Use(new NetworkSyncWireCodec());
            return registry;
        }

        private static readonly Exception TooLarge = (Exception)Activator.CreateInstance(typeof(ZlinkSubmitException),
            BindingFlags.NonPublic | BindingFlags.Instance, null, [ZlinkSubmitException.ErrorCode.InvalidArgument, 90], null)!;

        public IZLinkBoundSessionSendCall Send<TMessage>(TMessage message) =>
            new Call((NetworkSyncObjectsV2)(object)message!);
        public ValueTask DisconnectAsync(CancellationToken cancellationToken = default) => ValueTask.CompletedTask;

        private sealed class Call(NetworkSyncObjectsV2 packet) : IZLinkBoundSessionSendCall
        {
            private bool _unreliable;
            public IZLinkBoundSessionSendCall Metadata(string key, string value) => this;
            public IZLinkBoundSessionSendCall Metadata(ZLinkMessageMetadata metadata) => this;
            public IZLinkBoundSessionSendCall Unreliable(byte channel) { _unreliable = true; return this; }
            public ValueTask Async()
            {
                var encoded = (byte[])Frame.Invoke(null, [ObjectWire.PacketName, FrameMetadata, packet, Codecs])!;
                return _unreliable && encoded.Length - 6 > 890
                    ? ValueTask.FromException(TooLarge) : ValueTask.CompletedTask;
            }
        }
    }
}
