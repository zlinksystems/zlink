using System.Collections;
using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests;

public sealed class MeshMailboxReadinessTests(Xunit.Abstractions.ITestOutputHelper output)
{
    [Fact]
    public void BatchTransfersPartsAndPayloadOwnerOnceWithoutChangingTheRecord()
    {
        using var batch = new MeshReceiveBatch();
        using var message = Message.From(new byte[] { 1, 2, 3 });
        var payload = new PayloadOwner();
        var queued = NewRecord(payload);
        var record = queued.Record;
        IReadOnlyList<Message> parts = new[] { message };
        batch.Add(record, parts, queued.TakePayloadOwner());
        queued.Dispose();
        Assert.Same(parts, batch.TakeMessage(0));
        Assert.Empty(batch.TakeMessage(0));
        Assert.Same(payload, batch.TakePayloadOwner(0));
        Assert.Null(batch.TakePayloadOwner(0));
        Assert.Equal(record.Kind, batch[0].Kind);
        Assert.Equal(record.OperationId, batch[0].OperationId);
        batch.Reset();
        Assert.Equal(0, payload.DisposeCount);
        Assert.Equal(new byte[] { 1, 2, 3 }, message.ToArray());
        payload.Dispose();
        Assert.Equal(1, payload.DisposeCount);
    }

    [Fact]
    public async Task IdleRecordCycle_AllocatesOnlyTheRecordAndThreeInlineLaneTurns()
    {
        const int iterations = 1024;
        var mailbox = new ZLinkMeshNodeOwnedMailbox(static _ => { }, static _ => { });
        await using var lane = new ZLinkStateLane();
        using var batch = new MeshReceiveBatch();
        try
        {
            for (var index = 0; index < 128; index++)
            {
                Cycle();
                Control();
            }
            var pairs = PerCallAllocation.WindowPairs(_ => Cycle(), _ => Control(), iterations);
            output.WriteLine(
                $"target record cycle / record + inline turns B/window: {string.Join(", ", pairs)}"
            );
            Assert.True(
                pairs.Any(pair => pair.First == pair.Second && pair.First <= 552L * iterations),
                $"No window had the target record cycle equal to record + inline turns and at most 552 B/op: {string.Join(", ", pairs)}"
            );
        }
        finally
        {
            mailbox.Dispose();
        }

        void Cycle()
        {
            if (!mailbox.TryEnqueue(NewRecord()))
                throw new InvalidOperationException("Record refused.");
            if (!mailbox.ClaimAndDrainAsync(batch, 1).GetAwaiter().GetResult())
                throw new InvalidOperationException("Record stranded.");
            mailbox.Release();
            batch.Reset();
        }

        void Control()
        {
            using var record = NewRecord();
            for (var index = 0; index < 3; index++)
                _ = lane.RunAsync(static value => value, 0).GetAwaiter().GetResult();
        }
    }

    [Fact]
    public async Task ContendedRecords_KeepFifoAndReleaseBeforeTheNextClaim()
    {
        using var entered = new ManualResetEventSlim();
        using var resume = new ManualResetEventSlim();
        var enqueued = 0;
        var released = 0;
        var observed = new List<ulong>();
        var mailbox = new ZLinkMeshNodeOwnedMailbox(
            _ =>
            {
                if (++enqueued != 1)
                    return;
                entered.Set();
                Assert.True(resume.Wait(TimeSpan.FromSeconds(5)));
            },
            _ => { },
            onReadinessChanged: _ => released++
        );
        Task<bool> first;
        using (ExecutionContext.SuppressFlow())
            first = Task.Run(() => mailbox.TryEnqueue(Record(1)));
        using var firstBatch = new MeshReceiveBatch();
        using var nextBatch = new MeshReceiveBatch();
        try
        {
            Assert.True(entered.Wait(TimeSpan.FromSeconds(5)));
            for (ulong index = 2; index <= 16; index++)
                Assert.True(mailbox.TryEnqueue(Record(index)));
            var firstClaim = mailbox.ClaimAndDrainAsync(firstBatch, 1);
            mailbox.Release();
            var nextClaim = mailbox.ClaimAndDrainAsync(nextBatch, 64);
            Assert.False(firstClaim.IsCompleted);
            Assert.False(nextClaim.IsCompleted);
            resume.Set();
            Assert.True(await first.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(await firstClaim.AsTask().WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(await nextClaim.AsTask().WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(1, released);
            Assert.Equal(1, firstBatch.Count);
            Assert.Equal(15, nextBatch.Count);
            observed.Add(firstBatch[0].ApplicationPayloadBytes!.Value);
            for (var index = 0; index < nextBatch.Count; index++)
                observed.Add(nextBatch[index].ApplicationPayloadBytes!.Value);
            Assert.Equal(Enumerable.Range(1, 16).Select(index => (ulong)index), observed);
            mailbox.Release();
            Assert.False(mailbox.HasRecords);
        }
        finally
        {
            resume.Set();
            await first.WaitAsync(TimeSpan.FromSeconds(5));
            mailbox.Dispose();
        }

        static ZLinkMeshQueuedRecord Record(ulong index) =>
            new(default, Array.Empty<Message>(), applicationPayloadBytes: index);
    }

    [Fact]
    public void ClaimKeepsItsOriginalPrefixAndEachRecordItsOwnPermit()
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 2, 1, 2),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(2)
        );
        var mailbox = new ZLinkMeshNodeOwnedMailbox(_ => { }, _ => { });
        try
        {
            Assert.True(queue.TryAcquire(out var first, ZLinkApplicationJobOrigin.Remote));
            Assert.NotNull(first);
            first.MarkQueued();
            Assert.True(
                mailbox.TryEnqueue(NewRecord(new ZLinkApplicationJobQueueRecordOwner(null, first)))
            );
            using var batch = new MeshReceiveBatch();
            Assert.True(Drain(mailbox, batch));
            Assert.Equal(1, batch.Count);
            Assert.Same(first, batch.GetApplicationJobAdmission(0));

            Assert.True(queue.TryAcquire(out var second, ZLinkApplicationJobOrigin.Remote));
            Assert.NotNull(second);
            second.MarkQueued();
            Assert.True(
                mailbox.TryEnqueue(NewRecord(new ZLinkApplicationJobQueueRecordOwner(null, second)))
            );
            batch.Reset();
            Assert.False(Drain(mailbox, batch));
            Assert.Equal(1, mailbox.Count);
            Assert.True(Release(mailbox));

            Assert.True(Drain(mailbox, batch));
            Assert.Equal(1, batch.Count);
            Assert.Same(second, batch.GetApplicationJobAdmission(0));
            batch.Reset();
            Assert.False(Release(mailbox));
            Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
        }
        finally
        {
            mailbox.Dispose();
        }
    }

    [Fact]
    public void BoundedMailboxTurn_KeepsClaimExclusiveAndRearmsResidue()
    {
        var queued = 0;
        var mailbox = new ZLinkMeshNodeOwnedMailbox(_ => queued++, _ => queued--);
        try
        {
            for (var index = 0; index < 65; index++)
                Assert.True(mailbox.TryEnqueue(NewRecord()));
            using var batch = new MeshReceiveBatch();
            Assert.True(Drain(mailbox, batch));
            Assert.Equal(64, batch.Count);
            Assert.Equal(1, queued);
            Assert.True(Release(mailbox));
            batch.Reset();
            Assert.True(Drain(mailbox, batch));
            Assert.Equal(1, batch.Count);
            Assert.Equal(0, queued);
            Assert.False(Release(mailbox));
        }
        finally
        {
            mailbox.Dispose();
        }
    }

    [Fact]
    public async Task EnqueueAccountingCommitsBeforeACompetingDequeue()
    {
        var transitions = new ConcurrentQueue<long>();
        var count = 0L;
        using var consumerStarted = new ManualResetEventSlim();
        Task? consumer = null;
        ZLinkMeshNodeOwnedMailbox? mailbox = null;
        mailbox = new ZLinkMeshNodeOwnedMailbox(
            _ =>
            {
                // Accounting belongs to the committing mailbox turn. The
                // competing receiver must not publish -1 while it is pending.
                Assert.NotNull(ZLinkStateLane.Current);
                using (ExecutionContext.SuppressFlow())
                    consumer = Task.Run(() =>
                    {
                        consumerStarted.Set();
                        using var batch = new MeshReceiveBatch();
                        Assert.True(Drain(mailbox!, batch));
                    });
                Assert.True(consumerStarted.Wait(TimeSpan.FromSeconds(3)));
                transitions.Enqueue(Interlocked.Increment(ref count));
            },
            _ => transitions.Enqueue(Interlocked.Decrement(ref count))
        );

        Assert.True(mailbox.TryEnqueue(NewRecord()));
        await consumer!.WaitAsync(TimeSpan.FromSeconds(3));

        Assert.Equal(new long[] { 1, 0 }, transitions.ToArray());
        Assert.Equal(0, Volatile.Read(ref count));
        Assert.False(mailbox.HasRecords);
        mailbox.Dispose();
    }

    [Fact]
    public void RejectedEnqueueAndDisposalPreserveAccountingAndPayloadOwnership()
    {
        var count = 0L;
        var payload = new PayloadOwner();
        var mailbox = new ZLinkMeshNodeOwnedMailbox(
            _ => Interlocked.Increment(ref count),
            _ =>
            {
                Assert.NotNull(ZLinkStateLane.Current);
                Interlocked.Decrement(ref count);
            }
        );
        Assert.True(mailbox.TryEnqueue(NewRecord(payload)));
        // The mailbox has no bound of its own, so a further record is accepted too.
        Assert.True(mailbox.TryEnqueue(NewRecord()));
        Assert.Equal(2, Volatile.Read(ref count));

        mailbox.Dispose();
        mailbox.Dispose();

        Assert.Equal(0, Volatile.Read(ref count));
        Assert.Equal(1, payload.DisposeCount);
        Assert.Null(payload.LaneDuringDispose);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReadinessRearmsForResidueAndDoesNotSignalAnEmptyNode(bool installAfterEnqueue)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "mesh");
        node.SetRoutingId(RoutingId.From("mailbox-readiness"));
        var actor = node.CreateActor("mailbox-readiness-actor");
        Drain(node);
        var notifications = 0;
        MeshReadyDomains OnReady(MeshReadyDomains domains)
        {
            Interlocked.Increment(ref notifications);
            return domains;
        }

        if (!installAfterEnqueue)
        {
            node.SetReadyHandler(OnReady);
            Assert.Equal(0, notifications);
        }
        using var payload = Message.From(new byte[] { 1 });
        Assert.Equal(SubmitResult.Ok, node.SendToActor(actor, [payload]));
        if (installAfterEnqueue)
            node.SetReadyHandler(OnReady);
        Assert.Equal(1, notifications);
        Assert.Equal(SubmitResult.Ok, node.SendToActor(actor, [payload]));
        Assert.Equal(1, notifications);

        // Releasing an undrained claim must restore readiness for its residue.
        using (var ready = new MeshReadyBatch())
        {
            node.DrainReady(MeshReadyDomains.All, ready, RecvFlags.DontWait);
            Assert.Equal(1, ready.Count);
        }
        Assert.Equal(2, notifications);
        Assert.Equal(2, Drain(node));
        node.SetReadyHandler(OnReady);
        Assert.Equal(2, notifications);

        Assert.Equal(SubmitResult.Ok, node.SendToActor(actor, [payload]));
        Assert.Equal(3, notifications);
        Assert.Equal(1, Drain(node));
    }

    [Fact]
    public async Task IndependentTake_PublishesItsSuccessorAfterTheMailboxTurn()
    {
        ZLinkStateLane? membershipLane = null;
        var published = 0;
        var ready = false;
        var mailbox = new ZLinkMeshNodeOwnedMailbox(
            _ => { },
            _ => { },
            onReadinessChanged: remains =>
            {
                membershipLane = ZLinkStateLane.Current;
                ready = remains;
            },
            onReadyChanged: () =>
            {
                Assert.Null(ZLinkStateLane.Current);
                Assert.True(ready);
                published++;
            }
        );
        try
        {
            Assert.True(mailbox.TryEnqueue(NewRecord()));
            Assert.True(mailbox.TryEnqueue(NewRecord()));
            using var first = mailbox.CreateClaim(MeshOwnerKind.Node);
            using var firstBatch = new MeshReceiveBatch();
            Assert.True(await first.ReceiveAsync(firstBatch));
            Assert.NotNull(membershipLane);
            Assert.True(ready);
            Assert.Equal(1, published);
            using var second = mailbox.CreateClaim(MeshOwnerKind.Node);
            using var secondBatch = new MeshReceiveBatch();
            Assert.True(await second.ReceiveAsync(secondBatch));
            Assert.False(ready);
            Assert.Equal(1, published);
        }
        finally
        {
            mailbox.Dispose();
        }
    }

    [Theory]
    [InlineData((int)MeshOwnerKind.Spot)]
    [InlineData((int)MeshOwnerKind.Actor)]
    public async Task GatedClaimFactory_PreservesItsPrefixUntilRelease(int ownerKind)
    {
        var mailbox = new ZLinkMeshNodeOwnedMailbox(_ => { }, _ => { });
        try
        {
            Assert.True(mailbox.TryEnqueue(NewRecord()));
            Assert.True(mailbox.TryEnqueue(NewRecord()));
            using var claim = mailbox.CreateClaim((MeshOwnerKind)ownerKind);
            using var batch = new MeshReceiveBatch { MaximumRecords = 1 };
            Assert.True(await claim.ReceiveAsync(batch));
            Assert.Equal(1, batch.Count);
            Assert.True(mailbox.TryEnqueue(NewRecord()));
            batch.Reset();
            Assert.True(await claim.ReceiveAsync(batch));
            Assert.Equal(1, batch.Count);
            batch.Reset();
            Assert.False(await claim.ReceiveAsync(batch));
            Assert.Equal(1, mailbox.Count);
            claim.Dispose();
            using var next = mailbox.CreateClaim((MeshOwnerKind)ownerKind);
            Assert.True(await next.ReceiveAsync(batch));
            Assert.Equal(1, batch.Count);
            Assert.Equal(0, mailbox.Count);
        }
        finally
        {
            mailbox.Dispose();
        }
    }

    [Fact]
    public async Task IndependentClaimTakesOneHeadAndCannotRevokeItsSuccessor()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "batch");
        var rid = RoutingId.From("batch-owner");
        node.SetRoutingId(rid);
        node.Start();
        for (byte index = 0; index < 65; index++)
        {
            using var payload = Message.From(new[] { index });
            Assert.Equal(SubmitResult.Ok, node.SendToNode(rid, [payload]));
        }

        var reservations = new List<MeshReadyBatch>();
        try
        {
            for (byte index = 0; index < 65; index++)
            {
                var ready = new MeshReadyBatch();
                reservations.Add(ready);
                node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
                Assert.Equal(1, ready.Count);
                // A consumed predecessor cannot cancel the newer reservation.
                if (index != 0)
                    reservations[index - 1].Dispose();
                using var competing = new MeshReadyBatch();
                node.DrainReady(MeshReadyDomains.Application, competing, RecvFlags.DontWait);
                Assert.Equal(0, competing.Count);
                var claim = ready.TakeClaim(0);
                using var received = new MeshReceiveBatch();
                Assert.True(claim.Receive(received, RecvFlags.DontWait));
                Assert.Equal(1, received.Count);
                var parts = received.RetainMessage(0);
                try
                {
                    Assert.Equal(index, parts[0].ToArray()[0]);
                }
                finally
                {
                    foreach (var part in parts)
                        part.Dispose();
                }
                Assert.Equal(index < 64 ? 1 : 0, node._readyMailboxes.Count);
                Assert.All(node._readyMailboxes.Values, Assert.True);
                received.Reset();
                Assert.False(claim.Receive(received, RecvFlags.DontWait));
            }
            Assert.Equal(0UL, node.Status().PendingApplicationMessages);
            // Empty -> enqueue must survive disposal of the last consumed claim.
            using var finalPayload = Message.From(new byte[] { 99 });
            Assert.Equal(SubmitResult.Ok, node.SendToNode(rid, [finalPayload]));
            reservations[^1].Dispose();
            Assert.Equal(1, Drain(node));
        }
        finally
        {
            foreach (var reservation in reservations)
                reservation.Dispose();
        }
        using var final = Message.From(new byte[] { 100 });
        // Abandoning a reservation without taking its record must restore readiness.
        Assert.Equal(SubmitResult.Ok, node.SendToNode(rid, [final]));
        using (var abandoned = new MeshReadyBatch())
        {
            node.DrainReady(MeshReadyDomains.Application, abandoned, RecvFlags.DontWait);
            Assert.Equal(1, abandoned.Count);
        }
        Assert.Equal(1, Drain(node));
    }

    [Fact]
    public async Task IndependentConcurrentTakes_ConsumeEveryRecordOnceAcrossEnqueueAndLastTake()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "concurrent-take");
        var rid = RoutingId.From("concurrent-take");
        node.SetRoutingId(rid);
        node.Start();
        const int count = 256;
        var seen = new int[count];
        var taken = 0;
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var workers = Enumerable
            .Range(0, 4)
            .Select(_ =>
                Task.Run(async () =>
                {
                    while (Volatile.Read(ref taken) < count)
                    {
                        deadline.Token.ThrowIfCancellationRequested();
                        using var ready = new MeshReadyBatch();
                        await node.DrainReadyAsync(
                            MeshReadyDomains.Application,
                            ready,
                            RecvFlags.DontWait
                        );
                        if (ready.Count == 0)
                        {
                            await Task.Yield();
                            continue;
                        }
                        Assert.Equal(1, ready.Count);
                        using var batch = new MeshReceiveBatch();
                        var claim = ready.TakeClaim(0);
                        Assert.True(await claim.ReceiveAsync(batch, RecvFlags.DontWait));
                        Assert.Equal(1, batch.Count);
                        var parts = batch.RetainMessage(0);
                        try
                        {
                            var id = BitConverter.ToInt32(parts[0].ToArray());
                            Assert.Equal(1, Interlocked.Increment(ref seen[id]));
                        }
                        finally
                        {
                            foreach (var part in parts)
                                part.Dispose();
                        }
                        Interlocked.Increment(ref taken);
                        batch.Reset();
                        Assert.False(await claim.ReceiveAsync(batch, RecvFlags.DontWait));
                    }
                })
            )
            .ToArray();
        for (var index = 0; index < count; index++)
        {
            using var payload = Message.From(BitConverter.GetBytes(index));
            Assert.Equal(SubmitResult.Ok, node.SendToNode(rid, [payload]));
            if ((index & 7) == 0)
                await Task.Yield();
        }
        await Task.WhenAll(workers);
        Assert.All(seen, value => Assert.Equal(1, value));
        Assert.Equal(0UL, node.Status().PendingApplicationMessages);
        Assert.Empty(node._readyMailboxes);
    }

    [Fact]
    public async Task ReadyOwnersAreReservedOnceInIdentityOrderAndKeepRecordFifo()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "ready-order");
        node.SetRoutingId(RoutingId.From("ready-order-node"));
        var actors = new[] { "c", "a", "b" }.Select(actorId => node.CreateActor(actorId)).ToArray();
        Drain(node);
        // Idle owners must not participate in readiness or claim turns.
        for (var index = 0; index < 32; index++)
            node.CreateActor($"idle-{index}");
        Drain(node);
        foreach (var actor in actors)
            for (byte value = 1; value <= 2; value++)
            {
                using var payload = Message.From(new[] { value });
                Assert.Equal(SubmitResult.Ok, node.SendToActor(actor, [payload]));
            }

        using var ready = new MeshReadyBatch();
        Assert.False(node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait));
        Assert.Equal(
            new[] { "a", "b", "c" },
            Enumerable.Range(0, ready.Count).Select(index => ready[index].Actor.ActorId)
        );
        // Reservation is exclusive even before the first receive claims its prefix.
        using var competing = new MeshReadyBatch();
        Assert.False(node.DrainReady(MeshReadyDomains.Application, competing, RecvFlags.DontWait));
        Assert.Equal(0, competing.Count);
        for (var index = 0; index < ready.Count; index++)
        {
            using var claim = ready.TakeClaim(index);
            using var received = new MeshReceiveBatch();
            Assert.True(claim.Receive(received, RecvFlags.DontWait));
            Assert.Equal(2, received.Count);
            using var whileReceiving = new MeshReadyBatch();
            Assert.False(
                node.DrainReady(MeshReadyDomains.Application, whileReceiving, RecvFlags.DontWait)
            );
            Assert.Equal(0, whileReceiving.Count);
            for (var record = 0; record < received.Count; record++)
            {
                var parts = received.RetainMessage(record);
                try
                {
                    Assert.Equal((byte)(record + 1), parts[0].ToArray()[0]);
                }
                finally
                {
                    foreach (var part in parts)
                        part.Dispose();
                }
            }
        }
        Assert.Equal(0, Drain(node));
    }

    [Fact]
    public void ReadyOrderingPreservesAllKeysAndStableTies()
    {
        using var fixture = new ReadyRegistryFixture();
        foreach (
            var domain in new[] { MeshReadyDomains.Application, MeshReadyDomains.Infrastructure }
        )
        foreach (var kind in Enum.GetValues<MeshOwnerKind>())
        foreach (var identity in new[] { "b", "a", "A" })
            fixture.Add(kind, identity, domain);
        for (ulong generation = 8; generation > 0; generation--)
            fixture.Add(MeshOwnerKind.Actor, "tie", MeshReadyDomains.Application, generation);

        // Preserve registry enumeration order for equal keys, including generations.
        var expected = fixture
            .Ready.Keys.Cast<MeshMailboxKey>()
            .OrderBy(entry => entry.Domain == MeshReadyDomains.Infrastructure ? 0 : 1)
            .ThenBy(entry => entry.OwnerKind)
            .ThenBy(entry => entry.Identity, StringComparer.Ordinal)
            .Select(entry => entry.SpotId)
            .ToArray();
        using var batch = new MeshReadyBatch();
        Assert.False(fixture.Node.DrainReady(MeshReadyDomains.All, batch));
        Assert.Equal(expected, Enumerable.Range(0, batch.Count).Select(i => batch[i].SpotId));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void ReadyLimitAppliesAfterGlobalOrdering(int limit)
    {
        using var fixture = new ReadyRegistryFixture();
        fixture.Add(MeshOwnerKind.Node, "a", MeshReadyDomains.Application);
        fixture.Add(MeshOwnerKind.Node, "z", MeshReadyDomains.Infrastructure);
        using var batch = new MeshReadyBatch { MaximumRecords = limit };
        Assert.Equal(limit < 2, fixture.Node.DrainReady(MeshReadyDomains.All, batch));
        Assert.Equal(Math.Min(limit, 2), batch.Count);
        Assert.Equal(batch.Count, fixture.Ready.Values.Cast<bool>().Count(ready => !ready));
        if (limit > 0)
            Assert.Equal(MeshReadyDomains.Infrastructure, batch[0].Domain);
        if (limit > 1)
            Assert.Equal(MeshReadyDomains.Application, batch[1].Domain);
    }

    [Fact]
    public void StaleReadySnapshotCannotReserveAnOwnerAgain()
    {
        using var fixture = new ReadyRegistryFixture();
        var stale = fixture.Add(MeshOwnerKind.Node, "a", MeshReadyDomains.Application);
        var next = fixture.Add(MeshOwnerKind.Node, "b", MeshReadyDomains.Application);
        // Enumeration and sorting do not hash keys. The next hash happens inside
        // TryUpdate, after its input snapshot has been sorted. Reserve the first
        // candidate there to deterministically reproduce a competing reservation.
        fixture.BeforeLookup = () => fixture.Ready[stale] = false;
        using var batch = new MeshReadyBatch { MaximumRecords = 1 };
        Assert.False(fixture.Node.DrainReady(MeshReadyDomains.All, batch));
        Assert.Equal(1, batch.Count);
        Assert.Equal(next.SpotId, batch[0].SpotId);
        Assert.False((bool)fixture.Ready[stale]!);
        Assert.Null(fixture.BeforeLookup);
    }

    [Fact]
    public void ReusedBatchKeepsExistingClaimsAndCompactsCompetingCandidates()
    {
        using var fixture = new ReadyRegistryFixture();
        var first = fixture.Add(MeshOwnerKind.Node, "a", MeshReadyDomains.Application);
        using var batch = new MeshReadyBatch { MaximumRecords = 2 };
        Assert.False(fixture.Node.DrainReady(MeshReadyDomains.All, batch));
        var original = batch.TakeClaim(0);
        var stale = fixture.Add(MeshOwnerKind.Node, "b", MeshReadyDomains.Application);
        var next = fixture.Add(MeshOwnerKind.Node, "c", MeshReadyDomains.Application);
        fixture.BeforeLookup = () => fixture.Ready[stale] = false;
        Assert.False(fixture.Node.DrainReady(MeshReadyDomains.All, batch));
        Assert.Equal(2, batch.Count);
        Assert.Same(original, batch.TakeClaim(0));
        Assert.Equal(first.SpotId, batch[0].SpotId);
        Assert.Equal(next.SpotId, batch[1].SpotId);
        batch.Reset();
        Assert.False(fixture.Node.DrainReady(MeshReadyDomains.All, batch));
        Assert.Equal(0, batch.Count);
    }

    [Theory]
    [InlineData(0, (int)MeshReadyDomains.All)]
    [InlineData(32, (int)MeshReadyDomains.Infrastructure)]
    [InlineData(32, (int)MeshReadyDomains.Application)]
    public void ReadySelectionAddsNoAllocationBeyondRegistryEnumeration(
        int owners,
        int requestedDomains
    )
    {
        var domains = (MeshReadyDomains)requestedDomains;
        const int iterations = 1000;
        using var fixture = new ReadyRegistryFixture();
        for (var index = 0; index < owners; index++)
            fixture.Add(MeshOwnerKind.Node, $"owner-{index}", MeshReadyDomains.Application);
        // A zero output limit exercises selection and global ordering without
        // allocating claims or involving mailbox release. Warm the reused batch
        // first, as the real pump does when it retains its output batch.
        using var batch = new MeshReadyBatch { MaximumRecords = 0 };
        for (var index = 0; index < iterations; index++)
            fixture.Node.DrainReady(domains, batch);
        var enumeratorBytes = RegistryEnumeratorBytes<MeshMailboxKey>(fixture.Ready);
        var selectionBytes = PerCallAllocation.MinWindow(
            () => fixture.Node.DrainReady(domains, batch),
            iterations
        );
        output.WriteLine(
            $"owners={owners}; domains={domains}; calls={iterations}; "
                + $"registry enumerator bytes={enumeratorBytes}; "
                + $"selection bytes/call={selectionBytes / iterations}"
        );
        // The registry enumerator is the only allowed allocation. Whether the JIT
        // keeps it on the heap depends on how far DrainReady has been optimized,
        // which depends on the tests that ran before, so the bound is one
        // heap-allocated enumerator per call, not a second method's measurement.
        Assert.True(
            selectionBytes <= enumeratorBytes * iterations,
            $"selection allocated {selectionBytes} B per {iterations} calls; one registry enumerator is {enumeratorBytes} B"
        );
        Assert.Equal(0, batch.Count);
        Assert.All(fixture.Ready.Values.Cast<bool>(), Assert.True);
    }

    private static object? s_escapedEnumerator;

    // Storing the enumerator in a static field keeps the JIT from placing it on the
    // stack, so this is the heap size of one enumerator in every tiering state.
    private static long RegistryEnumeratorBytes<TKey>(object registry)
        where TKey : notnull
    {
        var ready = (ConcurrentDictionary<TKey, bool>)registry;
        s_escapedEnumerator = ready.GetEnumerator();
        var before = GC.GetAllocatedBytesForCurrentThread();
        s_escapedEnumerator = ready.GetEnumerator();
        var bytes = GC.GetAllocatedBytesForCurrentThread() - before;
        s_escapedEnumerator = null;
        return bytes;
    }

    // Framework-only fixture: no native context, transport, or worker is started.
    private sealed class ReadyRegistryFixture : IDisposable
    {
        private readonly IDictionary _owned;
        private readonly ILookupHook _hook;
        internal ZLinkManagedMeshNode Node { get; }
        internal IDictionary Ready { get; }
        internal Action? BeforeLookup
        {
            get => _hook.BeforeLookup;
            set => _hook.BeforeLookup = value;
        }

        internal ReadyRegistryFixture()
        {
            Node = (ZLinkManagedMeshNode)
                RuntimeHelpers.GetUninitializedObject(typeof(ZLinkManagedMeshNode));
            var comparer = new LookupHook<MeshMailboxKey>();
            _hook = (ILookupHook)comparer;
            Ready = new ConcurrentDictionary<MeshMailboxKey, bool>(comparer);
            _owned = new ConcurrentDictionary<MeshMailboxKey, ZLinkMeshNodeOwnedMailbox>();
            Node._readyMailboxes = (ConcurrentDictionary<MeshMailboxKey, bool>)Ready;
            Node._ownedMailboxes =
                (ConcurrentDictionary<MeshMailboxKey, ZLinkMeshNodeOwnedMailbox>)_owned;
        }

        internal MeshMailboxKey Add(
            MeshOwnerKind kind,
            string identity,
            MeshReadyDomains domain,
            ulong generation = 0
        )
        {
            var key = new MeshMailboxKey(
                kind,
                identity,
                generation,
                domain,
                $"{domain}:{kind}:{identity}:{generation}",
                default
            );
            Ready.Add(key, true);
            _owned.Add(key, new ZLinkMeshNodeOwnedMailbox(_ => { }, _ => { }));
            return key;
        }

        public void Dispose()
        {
            foreach (ZLinkMeshNodeOwnedMailbox mailbox in _owned.Values)
                mailbox.Dispose();
        }
    }

    private interface ILookupHook
    {
        Action? BeforeLookup { get; set; }
    }

    private sealed class LookupHook<TKey> : IEqualityComparer<TKey>, ILookupHook
        where TKey : notnull
    {
        public Action? BeforeLookup { get; set; }

        public bool Equals(TKey? left, TKey? right) =>
            EqualityComparer<TKey>.Default.Equals(left, right);

        public int GetHashCode(TKey key)
        {
            var callback = BeforeLookup;
            BeforeLookup = null;
            callback?.Invoke();
            return EqualityComparer<TKey>.Default.GetHashCode(key);
        }
    }

    private static ZLinkMeshQueuedRecord NewRecord(IDisposable? payloadOwner = null) =>
        new(
            MeshReceiveRecord.CompletionFailure(default, RequestResult.Ok),
            [],
            applicationPayloadBytes: 0,
            payloadOwner: payloadOwner
        );

    private static bool Drain(ZLinkMeshNodeOwnedMailbox mailbox, MeshReceiveBatch batch) =>
        mailbox.ClaimAndDrainAsync(batch, 64).AsTask().GetAwaiter().GetResult();

    // An idle mailbox lane runs the posted release before Release returns.
    private static bool Release(ZLinkMeshNodeOwnedMailbox mailbox)
    {
        mailbox.Release();
        return mailbox.HasRecords;
    }

    private static int Drain(ZLinkManagedMeshNode node)
    {
        using var ready = new MeshReadyBatch();
        node.DrainReady(MeshReadyDomains.All, ready, RecvFlags.DontWait);
        var count = 0;
        for (var index = 0; index < ready.Count; index++)
        {
            using var claim = ready.TakeClaim(index);
            using var received = new MeshReceiveBatch();
            while (claim.Receive(received, RecvFlags.DontWait))
            {
                count += received.Count;
                received.Reset();
            }
        }
        return count;
    }

    private sealed class PayloadOwner : IDisposable
    {
        internal int DisposeCount { get; private set; }
        internal ZLinkStateLane? LaneDuringDispose { get; private set; }

        public void Dispose()
        {
            DisposeCount++;
            LaneDuringDispose = ZLinkStateLane.Current;
        }
    }
}
