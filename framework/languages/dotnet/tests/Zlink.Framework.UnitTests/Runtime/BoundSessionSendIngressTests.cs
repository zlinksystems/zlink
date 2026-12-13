using System.Diagnostics.Metrics;
using System.Text.Json;
using Google.Protobuf;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests;

/// <summary>
/// The shared golden vectors for boundSessionSend(36)
/// (golden/bound-session-send-v1.json) injected into a managed mesh node's
/// ingress: a canonical head is application traffic, a malformed head is a
/// protocol error (06-wire-protocol record 36, flags 0x10 + channel u8).
/// </summary>
public sealed partial class BoundSessionSendIngressTests
{
    public static TheoryData<string> CanonicalNames() => Names("canonical");

    public static TheoryData<string> MalformedNames() => Names("reject");

    [Theory]
    [MemberData(nameof(CanonicalNames))]
    public async Task Golden_canonical_head_reaches_the_session_owner_handler_as_decoded(
        string name
    )
    {
        await using var fixture = await RawIngressFixture.StartAsync();
        var received = new TaskCompletionSource<(
            RoutingId Source,
            Pb.BoundSessionSend Record,
            byte[] Frame
        )>(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.OnBoundSessionSend(
            (source, record, frame) =>
            {
                received.TrySetResult((source, record, frame));
                return ValueTask.CompletedTask;
            }
        );
        var before = fixture.ProtocolErrors;

        await fixture.SendAsync(GoldenHead("canonical", name));
        var (source, record, frame) = await received.Task.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(fixture.RawRid, source);
        Assert.Equal(SampleStreamFrame, frame);
        var decoded = GoldenDecoded(name);
        Assert.Equal(
            decoded.GetProperty("actor").GetProperty("actor").GetProperty("actorId").GetString(),
            record.Actor.ActorId
        );
        Assert.Equal(
            ulong.Parse(
                decoded
                    .GetProperty("actor")
                    .GetProperty("actor")
                    .GetProperty("objectGeneration")
                    .GetString()!
            ),
            record.Actor.ActorObjectGeneration
        );
        Assert.Equal(
            ulong.Parse(decoded.GetProperty("expectedBindingGeneration").GetString()!),
            record.ExpectedBindingGeneration
        );
        Assert.Equal(
            decoded.TryGetProperty("channel", out var channel)
                ? byte.Parse(channel.GetString()!)
                : (byte?)null,
            record.HasChannel ? checked((byte)record.Channel) : (byte?)null
        );
        Assert.Equal(before, fixture.ProtocolErrors);
    }

    [Theory]
    [MemberData(nameof(MalformedNames))]
    public async Task Golden_malformed_head_is_a_protocol_error(string name)
    {
        await using var fixture = await RawIngressFixture.StartAsync();
        var before = fixture.ProtocolErrors;

        await fixture.SendAsync(GoldenHead("reject", name));
        await fixture.WaitProtocolErrorsAsync(before + 1);

        Assert.Equal(before + 1, fixture.ProtocolErrors);
    }

    [Fact]
    public async Task Bound_session_record_without_a_handler_counts_one_drop()
    {
        var observed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var drops = 0L;
        using var metrics = new MeterListener();
        metrics.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Name == "zlink.mesh_node.messages.dropped")
                listener.EnableMeasurementEvents(instrument);
        };
        metrics.SetMeasurementEventCallback<long>(
            (_, value, tags, _) =>
            {
                var mesh = false;
                var reason = false;
                foreach (var tag in tags)
                {
                    mesh |= tag is { Key: "mesh_name", Value: "bound-send" };
                    reason |= tag is { Key: "reason", Value: "stale_target" };
                }
                if (mesh && reason)
                {
                    Interlocked.Add(ref drops, value);
                    observed.TrySetResult();
                }
            }
        );
        metrics.Start();

        await using (var fixture = await RawIngressFixture.StartAsync())
        {
            await fixture.SendAsync(GoldenHead("canonical", "reliable"));
            await observed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }

        Assert.Equal(1L, Volatile.Read(ref drops));
    }

    private static JsonElement GoldenDecoded(string name)
    {
        using var document = JsonDocument.Parse(
            File.ReadAllText(
                Common.FrameworkTestEnvironment.GetWirePath("golden/bound-session-send-v1.json")
            )
        );
        foreach (var vector in document.RootElement.GetProperty("canonical").EnumerateArray())
            if (vector.GetProperty("name").GetString() == name)
                return vector.GetProperty("decoded").Clone();
        throw new InvalidOperationException($"Golden vector '{name}' is missing.");
    }

    internal static byte[] GoldenHead(string section, string name, bool frameworkPayload = true)
    {
        using var document = JsonDocument.Parse(
            File.ReadAllText(
                Common.FrameworkTestEnvironment.GetWirePath("golden/bound-session-send-v2.json")
            )
        );
        foreach (var vector in document.RootElement.GetProperty(section).EnumerateArray())
        {
            if (vector.GetProperty("name").GetString() != name)
                continue;
            var head = Convert.FromHexString(vector.GetProperty("framesHex")[0].GetString()!);
            if (!frameworkPayload || section != "canonical")
                return head;
            var record = Pb.ServiceRecord.Parser.ParseFrom(head);
            record.BoundSessionSend.PayloadDescriptor =
                ZLinkServiceWireCodec.FrameworkMultipartDescriptor();
            return record.ToByteArray();
        }
        throw new InvalidOperationException($"Golden vector '{name}' is missing.");
    }

    private static TheoryData<string> Names(string section)
    {
        using var document = JsonDocument.Parse(
            File.ReadAllText(
                Common.FrameworkTestEnvironment.GetWirePath("golden/bound-session-send-v2.json")
            )
        );
        var names = new TheoryData<string>();
        foreach (var vector in document.RootElement.GetProperty(section).EnumerateArray())
            names.Add(vector.GetProperty("name").GetString()!);
        return names;
    }

    private sealed partial class RawIngressFixture : IAsyncDisposable
    {
        private readonly IContext _context;
        private readonly ZLinkManagedMeshNode _node;
        private readonly IDealerSocket _raw;
        private readonly IMeshNodeMonitor _monitor;
        private readonly TestCompletionPollerDriver _completion;
        private readonly RoutingId _rawRid;

        private RawIngressFixture(
            IContext context,
            ZLinkManagedMeshNode node,
            IDealerSocket raw,
            IMeshNodeMonitor monitor,
            TestCompletionPollerDriver completion,
            RoutingId rawRid
        )
        {
            _rawRid = rawRid;
            _context = context;
            _node = node;
            _raw = raw;
            _monitor = monitor;
            _completion = completion;
        }

        internal RoutingId RawRid => _rawRid;

        internal void OnBoundSessionSend(
            Func<RoutingId, Pb.BoundSessionSend, byte[], ValueTask> handler
        ) => _node.SetBoundSessionSendHandler(handler);

        internal ulong ProtocolErrors => _monitor.Status().ProtocolErrors;

        internal static async Task<RawIngressFixture> StartAsync(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobQueue? queue = null
        )
        {
            var context = Systems.Zlink.Zlink.CreateContext();
            var node = new ZLinkManagedMeshNode(context, "bound-send", applicationJobQueue: queue);
            node.SetRoutingId(RoutingId.From("bound-send-session-owner"));
            node.SetObjectRole(ZLinkMeshNodeObjectRole.Client);
            var endpoint = $"inproc://bound-send-{Guid.NewGuid():N}";
            node.SetBind(endpoint);
            node.Start();
            var monitor = node.OpenMonitor();
            var raw = context.CreateDealerSocket();
            var completion = new TestCompletionPollerDriver(raw);
            var id = Guid.NewGuid().ToString("N");
            var rawRid = RoutingId.From("dst");
            raw.SetRoutingId(rawRid);
            raw.Connect(endpoint);
            var advertised = $"inproc://bound-send-raw-{id}";
            using (
                var hello = Message.From(
                    ZLinkServiceWireCodec.EncodeRouteAdmission(
                        WireCommand.Hello,
                        "bound-send",
                        advertised,
                        lifecycleGeneration: 2,
                        descriptorRevision: 1,
                        new Dictionary<string, uint>(StringComparer.Ordinal),
                        objectRole: (byte)ZLinkMeshNodeObjectRole.Server
                    )
                )
            )
                await raw.Send().Message(hello).Async(CancellationToken.None).Admitted;
            using var admission = await RawMeshPeerAdmission.CompleteAsync(
                raw,
                "bound-send",
                advertised,
                lifecycleGeneration: 2
            );
            // The raw side finished its handshake; the node must have admitted it too
            // before the node can send to it.
            using var admitted = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (node.Status().AdmittedPeerCount < 1)
                await Task.Delay(10, admitted.Token);
            return new RawIngressFixture(context, node, raw, monitor, completion, rawRid);
        }

        internal async Task SendAsync(byte[] head)
        {
            using var wireHead = Message.From(head);
            using var payload = Message.From(
                ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(
                    new ReadOnlyMemory<byte>[] { SampleStreamFrame }
                )
            );
            await _raw.Send().Messages([wireHead, payload]).Async(CancellationToken.None).Admitted;
        }

        internal static async Task<int> WaitStartedAsync(Func<int> started, int expected)
        {
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (started() < expected)
                await Task.Delay(10, deadline.Token);
            return started();
        }

        internal async Task WaitProtocolErrorsAsync(ulong expected)
        {
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (ProtocolErrors < expected)
                await Task.Delay(10, deadline.Token);
        }

        public async ValueTask DisposeAsync()
        {
            _completion.Dispose();
            _raw.Dispose();
            _monitor.Dispose();
            await _node.DisposeAsync();
            await _context.DisposeAsync();
        }
    }
}
