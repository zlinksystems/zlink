using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using Google.Protobuf;
using Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using Wire = Systems.Zlink.Framework.Runtime.Protocol.ServiceWireCodec;

static partial class FullPath
{
    sealed record Fence(string Id, ByteString Node, ulong Generation, ulong NodeGeneration, ulong Authority, ulong Lease);
    sealed record Projection(int Command, int Connection, byte[]? Payload, ulong Correlation = 0,
        ulong High = 0, ulong Low = 0, ulong Attempt = 0, Fence? First = null, Fence? Second = null);
    sealed record Peer(ByteString Rid, ulong Generation, int Serial);
    sealed record Fixture(string Label, byte[][] Today, byte[][] Pass, ByteString Rid, ulong Generation);
    static readonly Wire.DecodeContext Context = new(Wire.MeshOperationKind.ActorRequest, null, null, 65000, 65536);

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
                validateActorSend(send);
                return Actor(24, peer, payload!, 0, send.Operation.High, send.Operation.Low, Copy(send.TargetActor));
            case ServiceRecord.CommandOneofCase.ActorRequest:
                check(frames.Length == 2, "actorRequest");
                var request = record.ActorRequest;
                validateActorRequest(request);
                return Actor(25, peer, payload!, request.Correlation, request.Operation.High, request.Operation.Low, Copy(request.TargetActor));
            case ServiceRecord.CommandOneofCase.ActorJoin:
                check(frames.Length <= 2, "actorJoin");
                var join = record.ActorJoin;
                validateActorJoin(join);
                return Join(peer, payload, join.Correlation, Copy(join.Actor), Copy(join.TargetSpot));
            case ServiceRecord.CommandOneofCase.Reply:
                check(frames.Length <= 2, "reply");
                var reply = record.Reply;
                validateReply(reply);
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

    static byte[] ApplicationFrames(byte[][] frames, int flags)
    {
        var metadata = (flags & 1) != 0;
        check(frames.Length == (metadata ? 3 : 2), "today application frames");
        if (metadata) Wire.DecodeMetadataFrame(frames[1], Context);
        return frames[^1];
    }

    static Projection ReceiveToday(byte[][] frames, Peer peer)
    {
        var head = frames[0].AsSpan();
        check(head.Length >= 5 && head[0] == 90 && head[1] == 77 && head[2] == 1, "header");
        switch (head[3])
        {
            case 24:
                var send = Wire.DecodeActorSend24Header(head, Context);
                return Actor(24, peer, ApplicationFrames(frames, send.Flags), 0, send.Operation.High.Value,
                    send.Operation.Low.Value, Copy(send.TargetActor));
            case 25:
                var request = Wire.DecodeActorRequest25Header(head, Context);
                return Actor(25, peer, ApplicationFrames(frames, request.Flags), request.Correlation.Value,
                    request.Operation.High.Value, request.Operation.Low.Value, Copy(request.TargetActor));
            case 28:
                var join = Wire.DecodeActorJoin28(frames, Context);
                return Join(peer, frames.Length == 2 ? frames[1] : null,
                    join.Correlation.Value, Copy(join.Actor), Copy(join.TargetSpot));
            case 20:
                var reply = Wire.DecodeReply20(frames, Context);
                return ReplyProjection(peer, frames.Length == 2 ? frames[1] : null,
                    reply.Correlation.Value, (ulong)reply.TerminalResult, (ulong)reply.FailureCode);
            case 40:
                var v = Wire.DecodeRelocationPrepare40(frames, Context);
                var t = v.Target;
                var c = v.Coordinator;
                var (id, generation, authority) = v.Object switch
                {
                    Wire.RelocationObjectIdentityCase0 a => (a.Actor.ActorId.Value, a.Actor.ObjectGeneration.Value, a.ExpectedAuthorityOwnerGeneration.Value),
                    Wire.RelocationObjectIdentityCase1 s => (s.Spot.SpotId.Value, s.Spot.ObjectGeneration.Value, s.ExpectedAuthorityOwnerGeneration.Value),
                    Wire.RelocationObjectIdentityCase2 s => (s.SpotId.Value, s.ObjectGeneration.Value, 0UL),
                    _ => throw new InvalidDataException("relocation-object-identity")
                };
                check((int)v.InitiatorRole switch
                {
                    2 => Matches(peer, t.TargetNodeRid.Value, t.TargetNodeGeneration.Value),
                    3 => Matches(peer, c.CoordinatorNodeRid.Value, c.CoordinatorNodeGeneration.Value),
                    _ => Matches(peer, v.SourceNodeRid.Value, v.SourceNodeGeneration.Value)
                }, "admitted-source-fence");
                return new(40, peer.Serial, null, High: v.Relocation.High.Value, Low: v.Relocation.Low.Value,
                    Attempt: v.TargetAttemptGeneration.Value,
                    First: new(id, ByteString.CopyFrom(t.TargetNodeRid.Value), generation, t.TargetNodeGeneration.Value, authority, t.TargetOwnerLeaseGeneration.Value),
                    Second: new(c.CoordinatorOwnerId.Value, ByteString.CopyFrom(c.CoordinatorNodeRid.Value), c.CoordinatorLeaseGeneration.Value, c.CoordinatorNodeGeneration.Value, 0, 0));
            default:
                throw new InvalidDataException("header");
        }
    }

    static ulong TouchFence(Fence? value) => value == null ? 0
        : (ulong)value.Id.Length ^ value.Id[0] ^ value.Node[0] ^ value.Generation
            ^ value.NodeGeneration ^ value.Authority ^ value.Lease;
    static ulong Touch(Projection value) => (ulong)value.Command ^ (ulong)value.Connection ^ value.Correlation
        ^ value.High ^ value.Low ^ value.Attempt ^ TouchFence(value.First) ^ TouchFence(value.Second)
        ^ (ulong)(value.Payload?.Length ?? 0);

    static ulong Mailbox(Fixture row, bool today, int connections, int iterations, bool measure)
    {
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
                checksum += Touch(queue[slot]!);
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
            Console.WriteLine(FormattableString.Invariant($"{row.Label} {(today ? "today" : "pass4")} {connections} {iterations / seconds:F2} {seconds * 1e6 / iterations:F4} {checksum}"));
        }
        return checksum;
    }

    static Fixture ReadFixture(string line)
    {
        var fields = line.Split('\t');
        var today = fields[2].Split(',').Select(Convert.FromHexString).ToArray();
        var head = Convert.FromHexString(fields[3]);
        return new(fields[0] + " " + fields[1], today, today.Length > 1 ? [head, today[^1]] : [head],
            ByteString.CopyFrom(Convert.FromHexString(fields[4])), ulong.Parse(fields[5]));
    }

    static int Main(string[] args)
    {
        var fixtures = File.ReadAllLines("fixtures.tsv").Select(ReadFixture).ToArray();
        check(fixtures.Length == 9, "fixtures");
        if (args is ["--measure", var n, var limit, var order])
        {
            int connections = int.Parse(n), iterations = int.Parse(limit);
            bool todayFirst = order == "today-first";
            foreach (var row in fixtures)
                foreach (bool today in new[] { todayFirst, !todayFirst })
                {
                    Mailbox(row, today, connections, Math.Min(10000, iterations), false);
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
            check(a == b && (row.Pass.Length == 1 || ReferenceEquals(b.Payload, row.Pass[1])), "projection");
            check(ServiceRecord.Parser.ParseFrom(row.Pass[0]).ToByteArray().AsSpan().SequenceEqual(row.Pass[0]), "protobuf round-trip");
            foreach (int connections in new[] { 1, 4 })
                check(Mailbox(row, true, connections, 513, false) == Mailbox(row, false, connections, 513, false), "mailbox");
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
