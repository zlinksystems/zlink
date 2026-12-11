using System.Text.Json;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Service;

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

    public static TheoryData<string> MalformedNames() => Names("malformed");

    [Theory]
    [MemberData(nameof(CanonicalNames))]
    public async Task Golden_canonical_head_is_not_a_protocol_error(string name)
    {
        await using var fixture = await RawIngressFixture.StartAsync();
        var before = fixture.ProtocolErrors;

        await fixture.SendAsync(GoldenHead("canonical", name));
        // Records of one connection are processed in order: once the sentinel
        // is counted, the canonical record before it has been judged.
        await fixture.SendAsync(GoldenHead("malformed", "unknownFlagBit"));
        await fixture.WaitProtocolErrorsAsync(before + 1);
        // A rejected canonical record would count before the sentinel does; let
        // the sentinel land so the total is exact.
        await Task.Delay(200);

        Assert.Equal(before + 1, fixture.ProtocolErrors);
    }

    [Theory]
    [MemberData(nameof(MalformedNames))]
    public async Task Golden_malformed_head_is_a_protocol_error(string name)
    {
        await using var fixture = await RawIngressFixture.StartAsync();
        var before = fixture.ProtocolErrors;

        await fixture.SendAsync(GoldenHead("malformed", name));
        await fixture.WaitProtocolErrorsAsync(before + 1);

        Assert.Equal(before + 1, fixture.ProtocolErrors);
    }

    internal static byte[] GoldenHead(string section, string name)
    {
        using var document = JsonDocument.Parse(
            File.ReadAllText(
                Common.FrameworkTestEnvironment.GetWirePath("golden/bound-session-send-v1.json")
            )
        );
        foreach (var vector in document.RootElement.GetProperty(section).EnumerateArray())
            if (vector.GetProperty("name").GetString() == name)
                return Convert.FromHexString(vector.GetProperty("hex").GetString()!);
        throw new InvalidOperationException($"Golden vector '{name}' is missing.");
    }

    private static TheoryData<string> Names(string section)
    {
        using var document = JsonDocument.Parse(
            File.ReadAllText(
                Common.FrameworkTestEnvironment.GetWirePath("golden/bound-session-send-v1.json")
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

        internal ulong ProtocolErrors => _monitor.Status().ProtocolErrors;

        internal static async Task<RawIngressFixture> StartAsync()
        {
            var context = Systems.Zlink.Zlink.CreateContext();
            var node = new ZLinkManagedMeshNode(context, "bound-send");
            node.SetRoutingId(RoutingId.From("bound-send-session-owner"));
            node.SetObjectRole(ZLinkMeshNodeObjectRole.Client);
            var endpoint = $"inproc://bound-send-{Guid.NewGuid():N}";
            node.SetBind(endpoint);
            node.Start();
            var monitor = node.OpenMonitor();
            var raw = context.CreateDealerSocket();
            var completion = new TestCompletionPollerDriver(raw);
            var id = Guid.NewGuid().ToString("N");
            var rawRid = RoutingId.From($"bound-send-raw-{id}");
            raw.SetRoutingId(rawRid);
            raw.Connect(endpoint);
            var advertised = $"inproc://bound-send-raw-{id}";
            using (
                var hello = Message.From(
                    ZLinkServiceWireCodec.EncodeRouteAdmission(
                        ServiceWireConstants.Command.Hello,
                        "bound-send",
                        advertised,
                        lifecycleGeneration: 11,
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
                lifecycleGeneration: 11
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
                ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipart(
                    new ReadOnlyMemory<byte>[] { new byte[] { 1, 2, 3 } }
                )
            );
            await _raw.Send().Messages([wireHead, payload]).Async(CancellationToken.None).Admitted;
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
