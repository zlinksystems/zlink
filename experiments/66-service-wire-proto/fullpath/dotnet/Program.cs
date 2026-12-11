using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using Google.Protobuf;
using Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using Systems.Zlink.Framework.Runtime.Protocol;
using Wire = Systems.Zlink.Framework.Runtime.Protocol.ServiceWireCodec;

static partial class FullPath
{
    sealed record Fence(string Id, ByteString Node, ulong Generation, ulong NodeGeneration, ulong Authority, ulong Lease);
    // Packet name / content type as the consumer sees them (lengths and first chars). Set where today's receive result
    // carries them: join (pilot decode envelope). The .NET reply scan (ZLinkApplicationPayloadEnvelopeCodec.cs:240) only
    // compares bytes in place and returns no names, so reply carries none on either side.
    sealed record Descriptor(int PacketLength, int ContentLength, char PacketFirst, char ContentFirst)
    {
        public static Descriptor Of(string packet, string content) => new(packet.Length, content.Length, packet[0], content[0]);
    }
    // Payload = the original owned frame: today the application payload envelope, pass 5 the raw payload bytes.
    sealed record Projection(int Command, int Connection, byte[]? Payload, ulong Correlation = 0,
        ulong High = 0, ulong Low = 0, ulong Attempt = 0, Fence? First = null, Fence? Second = null, Descriptor? Described = null);
    sealed record Peer(ByteString Rid, ulong Generation, int Serial);
    sealed record Fixture(string Label, byte[][] Today, byte[][] Pass, ByteString Rid, ulong Generation);
    static readonly Wire.DecodeContext Context = new(Wire.MeshOperationKind.ActorRequest, null, null, 65000, 65536);
    const double WarmupSeconds = 1.0;

    static void check([DoesNotReturnIf(false)] bool ok, string rule)
    {
        if (!ok) throw new InvalidDataException(rule);
    }
    static bool text(string value, int min, int max)
    {
        var count = Encoding.UTF8.GetByteCount(value);
        return count >= min && count <= max && !value.Contains('\0');
    }
    static bool rid(ByteString value) => value.Length is > 0 and <= 255;
    static bool nz(ulong value) => value is > 0 and <= long.MaxValue;
    static bool small(uint value, uint max) => value <= max;
    static bool nonzeroPair(ulong high, ulong low) => (high | low) != 0;
    static bool logicalLength(ulong value) => value <= 274877906944UL;
    static bool applicationVersion(long value) => value >= 0;
    static readonly int[] TerminalByFailure = [0, 102, 105, 107, 107, 105, 102, 107, 102, 102, 102,
        102, 104, 105, 102, 106, 104, 105, 106, 105, 105, 107, 106];
    static bool terminalFailure(int terminal, int failure)
    {
        int t = terminal - 1, f = failure - 1;
        return t is 0 or 101 or 103 or 108 or 109 or 110 or 111 or 112 or 113 ? f == 0
            : (f is 33 or 34 ? 107 : f == 35 ? 105 : TerminalByFailure[f]) == t;
    }
    static void validateMetadata(MetadataFrame value)
    {
        check(value.CalculateSize() <= 1024 && value.Items.Count <= 255, "metadata-frame");
        var keys = new HashSet<string>(StringComparer.Ordinal);
        foreach (var item in value.Items)
        {
            check(text(item.Key, 1, 255), "text8");
            check(item.HasValue && text(item.Value, 0, 1024), "metadata-value");
            check(keys.Add(item.Key), "metadata-frame");
        }
    }

    static Fence Copy(ActorRouteFence f) => new(f.ActorId, ByteString.CopyFrom(f.TargetNodeRid.Span),
        f.ActorObjectGeneration, f.TargetNodeGeneration, f.ExpectedAuthorityOwnerGeneration, f.ExpectedOwnerLeaseGeneration);
    static Fence Copy(SpotRouteFence f) => new(f.SpotId, ByteString.CopyFrom(f.TargetNodeRid.Span),
        f.SpotObjectGeneration, f.TargetNodeGeneration, f.ExpectedAuthorityOwnerGeneration, f.ExpectedOwnerLeaseGeneration);
    static Fence Copy(Wire.ActorRouteFence f) => new(f.Actor.ActorId.Value, ByteString.CopyFrom(f.TargetNodeRid.Value),
        f.Actor.ObjectGeneration.Value, f.TargetNodeGeneration.Value, f.ExpectedAuthorityOwnerGeneration.Value, f.ExpectedOwnerLeaseGeneration.Value);
    static Fence Copy(Wire.SpotRouteFence f) => new(f.Spot.SpotId.Value, ByteString.CopyFrom(f.TargetNodeRid.Value),
        f.Spot.ObjectGeneration.Value, f.TargetNodeGeneration.Value, f.ExpectedAuthorityOwnerGeneration.Value, f.ExpectedOwnerLeaseGeneration.Value);
    static bool Matches(Peer peer, ReadOnlySpan<byte> node, ulong generation) =>
        generation == peer.Generation && node.SequenceEqual(peer.Rid.Span);
    static Projection Actor(int command, Peer peer, byte[] payload, ulong correlation, ulong high, ulong low, Fence target)
    {
        check(Matches(peer, target.Node.Span, target.NodeGeneration), "target-node-fence");
        return new(command, peer.Serial, payload, correlation, high, low, First: target);
    }
    static Projection Join(Peer peer, byte[]? payload, ulong correlation, Fence actor, Fence spot)
    {
        check(Matches(peer, actor.Node.Span, actor.NodeGeneration), "admitted-source-fence");
        return new(28, peer.Serial, payload, correlation, First: actor, Second: spot);
    }
    static Projection ReplyProjection(Peer peer, byte[]? payload, ulong correlation, ulong terminal, ulong failure)
    {
        check(correlation == 3, "reply-correlation");
        check((terminal == 0) == (payload != null), "reply-payload");
        return new(20, peer.Serial, payload, correlation, terminal, failure);
    }
    static Projection ReceivePass(byte[][] frames, Peer peer)
    {
        var record = ServiceRecord.Parser.ParseFrom(frames[0].AsSpan());
        var payload = frames.Length == 2 ? frames[1] : null;
        switch (record.CommandCase)
        {
            case ServiceRecord.CommandOneofCase.ActorSend:
                check(frames.Length == 2, "actorSend");
                var send = record.ActorSend;
                validateActorSend(send, frames.Length == 2);
                return Actor(24, peer, payload!, 0, send.Operation.High, send.Operation.Low, Copy(send.TargetActor));
            case ServiceRecord.CommandOneofCase.ActorRequest:
                check(frames.Length == 2, "actorRequest");
                var request = record.ActorRequest;
                validateActorRequest(request, frames.Length == 2);
                return Actor(25, peer, payload!, request.Correlation, request.Operation.High, request.Operation.Low, Copy(request.TargetActor));
            case ServiceRecord.CommandOneofCase.ActorJoin:
                check(frames.Length <= 2, "actorJoin");
                var join = record.ActorJoin;
                validateActorJoin(join, frames.Length == 2);
                // Pass 5 (O-17): the payload frame is raw bytes and the descriptor is in the head; there is no envelope to
                // decode. The frame stays the original owned bytes; the consumer reads the descriptor from the head.
                return Join(peer, payload, join.Correlation, Copy(join.Actor), Copy(join.TargetSpot)) with
                {
                    Described = join.PayloadDescriptor is { } d ? Descriptor.Of(d.PacketName, d.ContentType) : null
                };
            case ServiceRecord.CommandOneofCase.Reply:
                check(frames.Length <= 2, "reply");
                var reply = record.Reply;
                validateReply(reply, frames.Length == 2);
                // Same scan decision as today (CompleteOperation), with the packet name and content type taken from the
                // head descriptor instead of an envelope; terminal result is the wire value (enum minus 1).
                RuntimePort.CompleteReplyPayload((int)reply.TerminalResult - 1, frames, reply.PayloadDescriptor);
                return ReplyProjection(peer, payload, reply.Correlation, (ulong)reply.TerminalResult - 1, (ulong)reply.FailureCode - 1);
            case ServiceRecord.CommandOneofCase.RelocationPrepare:
                check(frames.Length == 1, "relocationPrepare");
                var v = record.RelocationPrepare;
                validateRelocationPrepare(v);
                var target = v.Target;
                var c = v.Coordinator;
                var (id, generation, authority) = v.Object.SelectedCaseCase switch
                {
                    RelocationObjectIdentity.SelectedCaseOneofCase.Case1 =>
                        (v.Object.Case1.ActorId, v.Object.Case1.ActorObjectGeneration, v.Object.Case1.ExpectedAuthorityOwnerGeneration),
                    RelocationObjectIdentity.SelectedCaseOneofCase.Case2 =>
                        (v.Object.Case2.SpotId, v.Object.Case2.SpotObjectGeneration, v.Object.Case2.ExpectedAuthorityOwnerGeneration),
                    _ => (v.Object.Case3.SpotId, v.Object.Case3.ObjectGeneration, 0UL)
                };
                check((int)v.InitiatorRole switch
                {
                    3 => Matches(peer, target.TargetNodeRid.Span, target.TargetNodeGeneration),
                    4 => Matches(peer, c.CoordinatorNodeRid.Span, c.CoordinatorNodeGeneration),
                    _ => Matches(peer, v.SourceNodeRid.Span, v.SourceNodeGeneration)
                }, "admitted-source-fence");
                return new(40, peer.Serial, null, High: v.Relocation.High, Low: v.Relocation.Low,
                    Attempt: v.TargetAttemptGeneration,
                    First: new(id, ByteString.CopyFrom(target.TargetNodeRid.Span), generation, target.TargetNodeGeneration, authority, target.TargetOwnerLeaseGeneration),
                    Second: new(c.CoordinatorOwnerId, ByteString.CopyFrom(c.CoordinatorNodeRid.Span), c.CoordinatorLeaseGeneration, c.CoordinatorNodeGeneration, 0, 0));
            default:
                throw new InvalidDataException("ServiceRecord");
        }
    }

    // "today" = the work the .NET runtime does at receive (Service/ZLinkManagedMeshNode.cs ProcessReceived), see RuntimePort.cs.
    static Projection ReceiveToday(byte[][] frames, Peer peer)
    {
        var head = frames[0].AsSpan();
        check(RuntimePort.TryDecodePrefix(head, out var command, out var flags), "header");
        switch (command)
        {
            case ServiceWireConstants.Command.ActorSend:
            case ServiceWireConstants.Command.ActorRequest:
                // ZLinkManagedMeshNode.cs:7598 TryDecodeStateful (head only), then ProcessStateful :9275-9280:
                // frame count and metadata-frame validation, still before dispatch.
                check(RuntimePort.TryDecodeStateful(head, command, flags, out var stateful), "header");
                var payloadOffset = stateful.HasMetadata ? 2 : 1;
                check(frames.Length == payloadOffset + 1, "today application frames");
                check(!stateful.HasMetadata || RuntimePort.TryValidateMetadata(frames[1]), "today metadata");
                var target = stateful.TargetActor;
                return Actor((int)command, peer, frames[^1], stateful.Correlation, stateful.OperationHigh, stateful.OperationLow,
                    new(target.ActorId, ByteString.CopyFrom(stateful.TargetNodeRid.ToBytes()), target.Generation,
                        stateful.TargetNodeGeneration, stateful.AuthorityOwnerGeneration, stateful.OwnerLeaseGeneration));
            case ServiceWireConstants.Command.ActorJoin:
                // ZLinkManagedMeshNode.cs:7625 TryDecodeCanonicalActorJoin (copy + pilot DecodeActorJoin28 incl. payload envelope)
                var canonical = RuntimePort.TryDecodeCanonicalActorJoin(frames);
                check(canonical is not null, "actorJoin");
                var join = canonical.Request;
                return Join(peer, frames.Length == 2 ? frames[1] : null, join.Correlation,
                    new(join.Actor.ActorId, ByteString.CopyFrom(join.Actor.NodeRid.ToBytes()), join.Actor.Generation,
                        join.ActorNodeGeneration, join.ActorAuthority, join.ActorLease),
                    new(join.TargetSpotId, ByteString.CopyFrom(join.TargetNodeRid.ToBytes()), join.TargetSpotGeneration,
                        join.TargetNodeGeneration, join.TargetAuthority, join.TargetLease)) with
                {
                    Described = canonical.Payload is { } envelope ? Descriptor.Of(envelope.PacketName, envelope.ContentType) : null
                };
            case ServiceWireConstants.Command.Reply:
                // ZLinkManagedMeshNode.cs:7340 TryDecodeReply(head) then CompleteOperation :13172 (payload frame scan)
                check(frames.Length <= 2, "reply");
                check(RuntimePort.TryDecodeReply(head, out var reply), "reply");
                RuntimePort.CompleteReplyPayload(reply.TerminalResult, frames, null);
                return ReplyProjection(peer, frames.Length == 2 ? frames[1] : null,
                    reply.Correlation, (ulong)reply.TerminalResult, reply.FailureCode);
            case ServiceWireConstants.Command.RelocationPrepare:
                // ZLinkManagedMeshNode.cs:7385 TryDecodeRelocationPrepare(head); frame shape IsInfrastructureControlFrameShape (:7021)
                check(frames.Length == 1, "relocationPrepare");
                check(RuntimePort.TryDecodeRelocationPrepare(head, out var v), "relocationPrepare");
                var t = v.Target;
                var c = v.Coordinator;
                var o = v.Object;
                check(v.InitiatorRole switch
                {
                    2 => Matches(peer, t.NodeRid.ToBytes(), t.NodeGeneration),
                    3 => Matches(peer, c.NodeRid.ToBytes(), c.NodeGeneration),
                    _ => Matches(peer, v.SourceNodeRid.ToBytes(), v.SourceNodeGeneration)
                }, "admitted-source-fence");
                return new(40, peer.Serial, null, High: v.High, Low: v.Low, Attempt: v.TargetAttemptGeneration,
                    First: new(o.ObjectId, ByteString.CopyFrom(t.NodeRid.ToBytes()), o.ObjectGeneration, t.NodeGeneration,
                        o.ExpectedAuthorityOwnerGeneration, t.OwnerLeaseGeneration),
                    Second: new(c.OwnerId, ByteString.CopyFrom(c.NodeRid.ToBytes()), c.LeaseGeneration, c.NodeGeneration, 0, 0));
            default:
                throw new InvalidDataException("header");
        }
    }

    static ulong TouchFence(Fence? value) => value == null ? 0
        : (ulong)value.Id.Length ^ value.Id[0] ^ value.Node[0] ^ value.Generation
            ^ value.NodeGeneration ^ value.Authority ^ value.Lease;
    // payloadSize: the owned payload frame size (today: envelope frame, pass 5: raw bytes); the correctness runs pass the
    // raw size for both sides so that the checksums are comparable.
    static ulong Touch(Projection value, ulong payloadSize) => (ulong)value.Command ^ (ulong)value.Connection ^ value.Correlation
        ^ value.High ^ value.Low ^ value.Attempt ^ TouchFence(value.First) ^ TouchFence(value.Second) ^ payloadSize
        ^ (value.Described is { } d ? (ulong)(d.PacketLength ^ d.ContentLength ^ d.PacketFirst ^ d.ContentFirst) : 0);

    static ulong Mailbox(Fixture row, bool today, int connections, int iterations, bool measure, bool normalize = false)
    {
        var rawSize = (ulong)(row.Pass.Length > 1 ? row.Pass[1].Length : 0);
        const int Capacity = 256;
        var peers = Enumerable.Range(0, connections).Select(i => new Peer(row.Rid, row.Generation, i)).ToArray();
        var queue = new Projection?[Capacity];
        int offered = 0, consumed = 0;
        bool cancelled = false;
        ulong checksum = 0;
        using var ready = new ManualResetEventSlim();
        var consumer = new Thread(() =>
        {
            ready.Set();
            for (int i = 0; i < iterations; ++i)
            {
                while (Volatile.Read(ref offered) <= i)
                {
                    if (Volatile.Read(ref cancelled)) return;
                    Thread.Yield();
                }
                int slot = i % Capacity;
                var item = queue[slot]!;
                checksum += Touch(item, normalize ? rawSize : (ulong)(item.Payload?.Length ?? 0));
                queue[slot] = null;
                Volatile.Write(ref consumed, i + 1);
            }
        });
        consumer.Start();
        ready.Wait();
        var start = measure ? Stopwatch.GetTimestamp() : 0;
        try
        {
            for (int i = 0; i < iterations; ++i)
            {
                var peer = peers[i % connections];
                var record = today ? ReceiveToday(row.Today, peer) : ReceivePass(row.Pass, peer);
                while (i - Volatile.Read(ref consumed) >= Capacity) Thread.Yield();
                queue[i % Capacity] = record;
                Volatile.Write(ref offered, i + 1);
            }
        }
        finally
        {
            Volatile.Write(ref cancelled, true);
            consumer.Join();
        }
        if (measure)
        {
            var seconds = Stopwatch.GetElapsedTime(start).TotalSeconds;
            Console.WriteLine(FormattableString.Invariant($"{row.Label} {(today ? "today" : "pass5")} {connections} {iterations / seconds:F2} {seconds * 1e6 / iterations:F4} {checksum}"));
        }
        return checksum;
    }

    static Fixture ReadFixture(string line)
    {
        var fields = line.Split('\t');
        var today = fields[2].Split(',').Select(Convert.FromHexString).ToArray();
        var head = Convert.FromHexString(fields[3]);
        // column 7: raw application payload (the pass 5 payload frame), '-' when the record has none
        return new(fields[0] + " " + fields[1], today, fields[6] == "-" ? [head] : [head, Convert.FromHexString(fields[6])],
            ByteString.CopyFrom(Convert.FromHexString(fields[4])), ulong.Parse(fields[5]));
    }

    static int Main(string[] args)
    {
        var fixtures = File.ReadAllLines("fixtures.tsv").Select(ReadFixture).ToArray();
        check(fixtures.Length == 9, "fixtures");
        if (args is ["--measure", var n, var limit, var order])
        {
            int connections = int.Parse(n), iterations = int.Parse(limit);
            bool todayFirst = order == "today-first";  // else pass5-first
            foreach (var row in fixtures)
                foreach (bool today in new[] { todayFirst, !todayFirst })
                {
                    // Same warmup rule for both sides: repeat the same mailbox call until >= 1 s of wall time.
                    var warm = Stopwatch.GetTimestamp();
                    do Mailbox(row, today, connections, Math.Max(1, Math.Min(10000, iterations)), false);
                    while (Stopwatch.GetElapsedTime(warm).TotalSeconds < WarmupSeconds);
                    Mailbox(row, today, connections, iterations, true);
                }
            return 0;
        }
        check(args.Length == 0, "arguments");
        foreach (var row in fixtures)
        {
            var peer = new Peer(row.Rid, row.Generation, 0);
            var a = ReceiveToday(row.Today, peer);
            var b = ReceivePass(row.Pass, peer);
            // The projections match except for the owned payload frame: today holds the envelope frame, pass 5 the raw one.
            check(a with { Payload = null } == b with { Payload = null }
                && ReferenceEquals(b.Payload, row.Pass.Length > 1 ? row.Pass[1] : null)
                && ReferenceEquals(a.Payload, row.Today.Length > 1 ? row.Today[^1] : null), "projection");
            check(ServiceRecord.Parser.ParseFrom(row.Pass[0]).ToByteArray().AsSpan().SequenceEqual(row.Pass[0]), "protobuf round-trip");
            foreach (int connections in new[] { 1, 4 })
                check(Mailbox(row, true, connections, 513, false, true) == Mailbox(row, false, connections, 513, false, true), "mailbox");
            Console.WriteLine($"round-trip {row.Label}");
        }
        var negatives = File.ReadAllLines("invalid.tsv");
        check(negatives.Length > 0, "negative fixtures");
        foreach (var line in negatives)
        {
            var f = line.Split('\t');
            var row = fixtures[int.Parse(f[0])];
            var head = Convert.FromHexString(f[1]);
            byte[][] frames = f[3] == "1" ? [head, row.Pass[1]] : [head];
            bool rejected = false;
            try { ReceivePass(frames, new(row.Rid, row.Generation, 0)); }
            catch (InvalidDataException error) { rejected = error.Message == f[2]; }
            check(rejected, f[2]);
            Console.WriteLine($"reject {f[2]}");
        }
        return 0;
    }
}
