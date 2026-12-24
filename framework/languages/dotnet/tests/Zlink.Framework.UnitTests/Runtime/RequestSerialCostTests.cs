using System.Diagnostics;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

// #1674 request-serial: per-request costs measured against same-runtime controls.
public sealed class RequestSerialCostTests(ITestOutputHelper output)
{
    private const int Iterations = 1000;

    // Smallest managed object on a 64-bit runtime: header, method table, one field.
    private const int MinObjectBytes = 24;

    // Spec 08 §4.3 W1-W3: inbound admission is one runtime lane turn and the
    // drain seal read it makes. Both decisions run in their owners' turns
    // without a per-request closure or delegate.
    [Fact]
    public async Task Inbound_admission_allocates_only_its_runtime_lane_turn()
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(_ => { });
        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        _ = await runtime.EnsureStartedStateAsync(CancellationToken.None);
        await using var runtimeLane = new ZLinkStateLane();
        await using var gateLane = new ZLinkStateLane();
        var lane = (runtimeLane, gateLane);
        try
        {
            for (var index = 0; index < 128; index++)
            {
                AdmitAndExit(runtime);
                Control(lane);
            }
            var accepted = 0;
            for (var sample = 0; sample < 12; sample++)
            {
                long actual = 0;
                long baseline = 0;
                var collection = Collections();
                for (var index = 0; index < Iterations; index++)
                {
                    var before = GC.GetAllocatedBytesForCurrentThread();
                    var admission = runtime
                        .TryAdmitInboundOperationAsync(countAsRequest: true, ownsObjectWork: false)
                        .GetAwaiter()
                        .GetResult();
                    actual += GC.GetAllocatedBytesForCurrentThread() - before;
                    var entered = admission.EnterInbound();
                    Assert.True(entered.Accepted);
                    entered.Lease.Dispose();
                    before = GC.GetAllocatedBytesForCurrentThread();
                    Control(lane);
                    baseline += GC.GetAllocatedBytesForCurrentThread() - before;
                }
                if (collection != Collections())
                    continue;
                output.WriteLine(
                    $"inbound admission {actual / Iterations} B/op; runtime and drain-seal lane turn control {baseline / Iterations} B/op"
                );
                // The control holds the same two nested owner turns; the
                // execution-context maps they build depend on the caller's
                // ambient values, so the admission is bounded by it.
                Assert.True(
                    actual <= baseline,
                    $"inbound admission {actual}B, nested owner turns {baseline}B per {Iterations}"
                );
                accepted++;
            }
            Assert.True(accepted > 0);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }

        static void AdmitAndExit(ZLinkFrameworkRuntime runtime)
        {
            var entered = runtime
                .TryAdmitInboundOperationAsync(countAsRequest: true, ownsObjectWork: false)
                .GetAwaiter()
                .GetResult()
                .EnterInbound();
            entered.Lease.Dispose();
        }

        // The drain seal read runs inside the runtime turn of an asynchronous
        // admission method, as in the runtime.
        [MethodImpl(MethodImplOptions.NoInlining)]
        static void Control((ZLinkStateLane Runtime, ZLinkStateLane Gate) lanes) =>
            GC.KeepAlive(ControlAsync(lanes).GetAwaiter().GetResult());

        static async ValueTask<bool> ControlAsync(
            (ZLinkStateLane Runtime, ZLinkStateLane Gate) lanes
        )
        {
            var admission = await lanes
                .Runtime.RunAsync(
                    static gate =>
                        (
                            Sealed: gate.RunAsync(static value => value, false)
                                .GetAwaiter()
                                .GetResult(),
                            Accepted: true,
                            Neutral: false
                        ),
                    lanes.Gate
                )
                .ConfigureAwait(false);
            return admission.Accepted;
        }
    }

    // Spec 08 §4.3 W1 / §4.1 I4: a worker claims an owner's FIFO prefix in one
    // mailbox turn and returns the claim with one posted turn. Neither turn
    // creates a per-claim closure or delegate.
    [Fact]
    public async Task Owned_mailbox_claim_allocates_only_its_lane_turns()
    {
        var ready = 0;
        var mailbox = new ZLinkMeshNodeOwnedMailbox(
            static _ => { },
            static _ => { },
            () => ready++,
            static _ => { }
        );
        await using var lane = new ZLinkStateLane();
        using var batch = new MeshReceiveBatch();
        try
        {
            for (var index = 0; index < 128; index++)
            {
                Claim();
                Control(lane);
            }
            var accepted = 0;
            for (var sample = 0; sample < 12; sample++)
            {
                long actual = 0;
                long baseline = 0;
                var collection = Collections();
                for (var index = 0; index < Iterations; index++)
                {
                    actual += Claim();
                    var before = GC.GetAllocatedBytesForCurrentThread();
                    Control(lane);
                    baseline += GC.GetAllocatedBytesForCurrentThread() - before;
                }
                if (collection != Collections())
                    continue;
                output.WriteLine(
                    $"owned mailbox claim {actual / Iterations} B/op; lane turn + post control {baseline / Iterations} B/op"
                );
                // Same turn kinds as the control; the execution-context maps
                // they build depend on the caller's ambient values.
                Assert.True(
                    actual <= baseline,
                    $"owned mailbox claim {actual}B, lane turn + post {baseline}B per {Iterations}"
                );
                accepted++;
            }
            Assert.True(accepted > 0);
            Assert.True(ready > 0);
        }
        finally
        {
            mailbox.Dispose();
        }

        long Claim()
        {
            Assert.True(
                mailbox.TryEnqueue(new ZLinkMeshQueuedRecord(default, Array.Empty<Message>(), 0))
            );
            var before = GC.GetAllocatedBytesForCurrentThread();
            var claimed = mailbox.ClaimAndDrainAsync(batch, 1).GetAwaiter().GetResult();
            mailbox.Release();
            var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            Assert.True(claimed);
            batch.Reset();
            return allocated;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        static void Control(ZLinkStateLane lane)
        {
            GC.KeepAlive(lane.RunAsync(static value => value, false).GetAwaiter().GetResult());
            lane.TryPost(static _ => { }, lane);
        }
    }

    // Spec 05 「2」 / 08 E5: the caller reads the reply's service-wire header
    // from the received part. Decoding it adds only the reply owner that keeps
    // the parts and their payload view; it copies no header bytes.
    [Fact]
    public async Task Direct_reply_decode_allocates_only_its_reply_owner()
    {
        const ulong correlation = 41;
        var body = new byte[1024];
        for (var index = 0; index < 128; index++)
        {
            Decode();
            Control();
        }
        var accepted = 0;
        var closest = long.MaxValue;
        for (var sample = 0; sample < 12; sample++)
        {
            var window = await PerCallAllocation.MeasureWindowAsync(() =>
            {
                long actual = 0;
                long baseline = 0;
                for (var index = 0; index < Iterations; index++)
                {
                    actual += Decode();
                    baseline += Control();
                }
                return new ValueTask<(long Actual, long Baseline)>((actual, baseline));
            });
            if (!window.IsValid)
                continue;
            var (actual, baseline) = window.Value;
            output.WriteLine(
                $"direct reply decode {actual / Iterations} B/op; reply owner control {baseline / Iterations} B/op"
            );
            // The claim is per operation. An allocation the decode makes on
            // every call adds at least Iterations * MinObjectBytes to every
            // sample. A one-time runtime allocation inside one window (about
            // 2 KB on either side) moves that sample's per-operation average
            // across an integer-division boundary, so samples are compared by
            // byte difference and the claim is judged by the closest sample:
            // the decode adds its own allocation only if even that sample
            // differs by half a minimum object per operation.
            closest = Math.Min(closest, Math.Abs(actual - baseline));
            accepted++;
        }
        Assert.True(accepted > 0);
        output.WriteLine($"closest sample differs by {closest} B per {Iterations}");
        Assert.True(
            closest < Iterations * MinObjectBytes / 2,
            $"direct reply decode differs from the reply owner control by {closest}B per {Iterations}"
        );

        long Decode()
        {
            var parts = CreateReply();
            var before = GC.GetAllocatedBytesForCurrentThread();
            var received = ZLinkManagedMeshNode.DecodeDirectApplicationReply(correlation, parts);
            var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            Assert.Equal(2, received.ApplicationPayloadView.Count);
            received.Dispose();
            return allocated;
        }

        long Control()
        {
            var parts = CreateReply();
            var before = GC.GetAllocatedBytesForCurrentThread();
            Assert.True(
                ZLinkServiceWireCodec.TryDecodeInstanceSpotReply(
                    parts,
                    out _,
                    out var record,
                    Zlink.Framework.Runtime.Protocol.ServiceWireV1.MeshOperationKind.NodeRequest
                )
            );
            Assert.True(
                ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(record, out var view)
            );
            var received = new ZLinkBackendRouteReceived(
                parts,
                null,
                null,
                null,
                null,
                applicationPayloadView: view
            );
            var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            received.Dispose();
            return allocated;
        }

        Message[] CreateReply()
        {
            using var header = Message.From(Array.Empty<byte>());
            using var payload = Message.From(body);
            using var packed = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage([
                header,
                payload,
            ]);
            return
            [
                ZLinkRecordCodec.Encode(
                    ZLinkRecordKind.Service,
                    ZLinkServiceWireCodec.EncodeInstanceSpotReply(
                        correlation,
                        RequestResult.Ok,
                        0,
                        packed.Size
                    ),
                    packed.AsReadOnlySpan()
                ),
            ];
        }
    }

#if DEBUG
    [Fact]
    public async Task Node_claim_receive_and_dispose_enters_mailbox_lane_once()
    {
        var mailbox = new ZLinkMeshNodeOwnedMailbox(_ => { }, _ => { });
        try
        {
            var record = new MeshReceiveRecord(
                MeshRecordKind.NodeSend,
                MeshReadyDomains.Application,
                default,
                string.Empty,
                0,
                default,
                default,
                default,
                null,
                null,
                null,
                0,
                0,
                0,
                0,
                null
            );
            Assert.True(mailbox.TryEnqueue(new ZLinkMeshQueuedRecord(record, [], 0)));
            Assert.True(mailbox.HasRecords);

            ZLinkStateLane? mailboxLane = null;
            ZLinkStateLane.WorkObserver.Value = (_, lane) => mailboxLane = lane;
            try
            {
                _ = mailbox.Count;
            }
            finally
            {
                ZLinkStateLane.WorkObserver.Value = null;
            }
            Assert.NotNull(mailboxLane);

            var laneEntries = 0;
            ZLinkStateLane.WorkObserver.Value = (stage, lane) =>
            {
                if (stage == "lane-entry" && ReferenceEquals(lane, mailboxLane))
                    Interlocked.Increment(ref laneEntries);
            };
            try
            {
                using var claim = mailbox.CreateClaim(MeshOwnerKind.Node);
                using var batch = new MeshReceiveBatch();
                Assert.True(await claim.ReceiveAsync(batch));
            }
            finally
            {
                ZLinkStateLane.WorkObserver.Value = null;
            }
            Assert.Equal(1, laneEntries);
        }
        finally
        {
            mailbox.Dispose();
        }
    }
#endif

    private static (int Gen0, int Gen1, int Gen2) Collections() =>
        (GC.CollectionCount(0), GC.CollectionCount(1), GC.CollectionCount(2));
}
