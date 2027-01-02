using System.Diagnostics;
using Xunit.Abstractions;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

/// <summary>
/// Location runtime §5.1 with the default times of §5 and a clock the test moves.
/// </summary>
public sealed class ExecutionRightTests
{
    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan RenewTimeout = TimeSpan.FromSeconds(3);
    private static readonly TimeSpan Ttl = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Isolation = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan Milli = TimeSpan.FromMilliseconds(1);
    private static readonly TimeSpan Tick = TimeSpan.FromTicks(1);
    private static readonly TimeSpan SignalTimeout = TimeSpan.FromSeconds(10);
    private static readonly DateTimeOffset StoreStart = new(2026, 12, 25, 0, 0, 0, TimeSpan.Zero);
    private static readonly ZLinkStoreId Store = new(2);
    private static readonly ZLinkStoreId OtherStore = new(3);
    private static readonly ZLinkLocationOwnerToken Token = new("owner", 7);
    private static readonly ZLinkLocationOwnerToken NextToken = new("owner", 8);
    private static readonly ZLinkExecutionRight.PeerConnection Peer = Connection(1);
    private static readonly ZLinkExecutionRight.PeerConnection PeerAgain = Connection(2);

    private readonly ITestOutputHelper _output;
    private readonly ControllableTimeProvider _clock = new();
    private ZLinkExecutionRight _right;
    private TimeSpan _sinceStart;

    public ExecutionRightTests(ITestOutputHelper output)
    {
        _output = output;
        _right = Create();
    }

    // Opening and claiming

    [Fact]
    public void TheFirstClaimStaysClosedUntilItsDescriptorIsPublished()
    {
        AssertPaused();
        _right.StoreIdentified(Store);
        Claim(Token);
        AssertPaused();

        _right.DescriptorPublished(NextToken);
        AssertPaused();

        _right.DescriptorPublished(Token);
        AssertAllowed();
    }

    [Fact]
    public async Task WaitForOpenResumesEveryAcceptedCreation()
    {
        var first = _right.WaitForOpenAsync(0, CancellationToken.None).AsTask();
        var second = _right.WaitForOpenAsync(0, CancellationToken.None).AsTask();
        Assert.False(first.IsCompleted);
        Assert.False(second.IsCompleted);

        Open();

        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, await first.WaitAsync(SignalTimeout));
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, await second.WaitAsync(SignalTimeout));
    }

    [Fact]
    public async Task WaitForOpenEndsOnCancellationAndHostStop()
    {
        using var cancellation = new CancellationTokenSource();
        var canceled = _right.WaitForOpenAsync(0, cancellation.Token).AsTask();
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => canceled);

        var stopped = _right.WaitForOpenAsync(0, CancellationToken.None).AsTask();
        _right.StopWaiters();
        Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, await stopped);
        Assert.Equal(
            ZLinkObjectExecutionStatus.OwnershipLost,
            await _right.WaitForOpenAsync(0, CancellationToken.None)
        );
    }

    [Fact]
    public async Task WaitForOpenEndsWhenTheCapturedTermIsLost()
    {
        Open();
        var term = _right.Current.Term;
        LoseStoreUntil(Isolation);
        AssertPaused(term);

        var waiting = _right.WaitForOpenAsync(term, CancellationToken.None).AsTask();
        _right.StoreReplaced();

        Assert.Equal(
            ZLinkObjectExecutionStatus.OwnershipLost,
            await waiting.WaitAsync(SignalTimeout)
        );
    }

    // Store outage

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AStoppedStoreNeverClosesAHostWithACompanion(bool answered)
    {
        OpenWithCompanion();
        for (var attempts = 0; attempts < 120; attempts++)
        {
            Advance(Interval);
            // A refused connection ends at once. A silent Store is still pending here.
            Unresolved(answered);
            News(Peer, Store, StoreStart);
            AssertAllowed();
        }
        // Store time stood still, so the same lease is renewed.
        Renew(Token, After(1));
        AssertAllowed();
        Assert.Equal(0, _right.Current.Term);
    }

    [Fact]
    public void AHostThatCreatesNoObjectsNeverClosesAlone()
    {
        _right = Create(hostsObjects: false);
        Open();
        LoseStoreFor(TimeSpan.FromMinutes(10));
        AssertAllowed();
    }

    // Rule 1

    [Fact]
    public void ARefusedRenewalDiscardsAndANewClaimOpensOnlyNewObjects()
    {
        OpenWithCompanion();
        Advance(Interval);
        _right.RenewalRefused(_right.StartAttempt(), Token);
        AssertDiscarded();
        Assert.False(_right.Current.IsOpen);

        Claim(NextToken);
        Assert.Equal(1, _right.Current.Term);
        AssertPaused(term: 1);
        // A late publication of the old lease.
        _right.DescriptorPublished(Token);
        AssertPaused(term: 1);
        _right.DescriptorPublished(NextToken);
        AssertAllowed(term: 1);
        AssertDiscarded();
    }

    [Fact]
    public void AnExactReadOfAnotherTokenDiscardsOnlyTheLeaseItNames()
    {
        OpenWithCompanion();
        _right.LeaseLost(NextToken);
        AssertAllowed();
        _right.LeaseLost(Token);
        AssertDiscarded();
        _right.LeaseLost(Token);
        Assert.Equal(1, _right.Current.Term);
    }

    [Fact]
    public void AClaimOfAnotherTokenDiscardsObjectsOfTheOldLease()
    {
        OpenWithCompanion();
        Claim(NextToken);
        AssertDiscarded();
        Assert.Equal(1, _right.Current.Term);
    }

    [Fact]
    public void ALateAnswerToAnOlderClaimDoesNotReplaceTheNewerLease()
    {
        OpenWithCompanion();
        var older = _right.StartAttempt();
        Claim(NextToken);
        _right.DescriptorPublished(NextToken);

        _right.LeaseClaimed(older, Token, After(60), After(2));
        AssertAllowed(term: 1);
        Assert.Equal(At(2), _right.DirectNews);
        // The older answer has not moved the expiry of the newer lease either.
        News(Peer, Store, After(30));
        AssertDiscarded(term: 1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ALateAnswerToAnOlderClaimDoesNotBringBackALeaseAfterTheNewerIsLost(bool refused)
    {
        OpenWithCompanion();
        var older = _right.StartAttempt();
        Claim(NextToken);
        if (refused)
            _right.RenewalRefused(_right.StartAttempt(), NextToken);
        else
            _right.LeaseLost(NextToken);

        _right.LeaseClaimed(older, Token, After(30), After(0));
        _right.DescriptorPublished(Token);
        Assert.False(_right.Current.IsOpen);
        Assert.Equal(2, _right.Current.Term);

        // A newer claim of the same token is accepted.
        Claim(Token);
        _right.DescriptorPublished(Token);
        AssertAllowed(term: 2);
    }

    // Rule 2

    [Fact]
    public void NewsOfTheExpiryDiscards()
    {
        OpenWithCompanion();
        AssertExpiresExactlyAt(30);
        Assert.False(_right.Current.IsOpen);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AnUnresolvedRenewalPostponesTheExpiryToItsOwn(bool ended)
    {
        OpenWithCompanion();
        Advance(Interval);
        Unresolved(ended);
        Advance(Interval);
        // Exactly ten seconds after the start of the last successful renewal.
        Unresolved(ended);

        AssertExpiresExactlyAt(43);
    }

    [Fact]
    public void ARenewalStartedAfterTenSecondsDoesNotPostponeTheExpiry()
    {
        OpenWithCompanion();
        Advance(Interval);
        Unresolved();
        Advance(Interval + Milli);
        Unresolved();

        // The renewal at five seconds still counts: 30 + 5 + 3.
        AssertExpiresExactlyAt(38);
    }

    [Fact]
    public void ASuccessfulRenewalForgetsTheUnresolvedOnes()
    {
        OpenWithCompanion();
        Advance(Interval);
        Unresolved();
        Advance(Interval);
        Renew(Token, After(10));

        AssertExpiresExactlyAt(40);
    }

    [Fact]
    public void AnOlderAnswerDoesNotReplaceANewerRenewal()
    {
        OpenWithCompanion();
        Advance(Interval);
        var first = _right.StartAttempt();
        Advance(Interval);
        Renew(Token, After(10));
        _right.LeaseRenewed(first, Token, After(35), After(5));

        AssertExpiresExactlyAt(40);
    }

    [Fact]
    public void TheAnswerOfAnOlderAttemptLeavesTheNewerOneUnresolved()
    {
        OpenWithCompanion();
        Advance(Interval);
        var first = _right.StartAttempt();
        Advance(Interval);
        _right.StartAttempt();
        _right.LeaseRenewed(first, Token, After(35), After(5));

        // 35 + 5 + 3.
        AssertExpiresExactlyAt(43);
    }

    [Fact]
    public void NewsOfAnotherStoreNeitherExpiresTheLeaseNorMakesACompanion()
    {
        Open();
        _right.PeerReady(Peer);
        News(Peer, OtherStore, StoreStart.AddDays(1));
        AssertAllowed();
        Assert.False(_right.HasStoreTimeReached(After(1)));

        LoseStoreUntil(Isolation);
        AssertPaused();
    }

    [Fact]
    public void LateNewsOfAClosedConnectionStillCountsAsStoreTimeButNotAsACompanion()
    {
        OpenWithCompanion();
        _right.PeerClosed(Peer);
        News(Peer, Store, After(20));
        Assert.True(_right.HasStoreTimeReached(After(20)));
        News(Peer, Store, After(20));
        News(Peer, Store, After(10));
        Assert.True(_right.HasStoreTimeReached(After(20)));

        LoseStoreUntil(Isolation);
        AssertPaused();
        News(Peer, Store, After(43));
        AssertDiscarded();
    }

    [Fact]
    public void OnlyTheLatestReopeningMovesTheRequestCutoff()
    {
        OpenWithCompanion();
        var first = _right.Current.LastOpenedAt;
        Assert.NotNull(first);
        LoseStoreUntil(TimeSpan.FromMinutes(5));
        _right.PeerClosed(Peer);
        AssertPaused();
        Assert.Equal(first, _right.Current.LastOpenedAt);
        var due = _clock.GetElapsedTime(0) + Seconds(1);
        Assert.False(_right.ExpiredAtReopening(due, _clock));
        LoseStoreFor(Seconds(1));
        _right.PeerReady(PeerAgain);
        News(PeerAgain, Store, StoreStart);
        AssertAllowed();
        Assert.True(_right.ExpiredAtReopening(due, _clock));
        var later = due + Interval;
        var reopened = _right.Current.LastOpenedAt;
        Assert.Equal(Seconds(301), reopened!.Value.Monotonic - first.Value.Monotonic);
        Advance(Interval);
        News(PeerAgain, Store, StoreStart);
        Assert.Equal(reopened, _right.Current.LastOpenedAt);
        Assert.False(_right.ExpiredAtReopening(later, _clock));
        _right.PeerClosed(PeerAgain);
        AssertPaused();
        var third = Connection(3);
        _right.PeerReady(third);
        News(third, Store, StoreStart);
        AssertAllowed();
        Assert.True(_right.ExpiredAtReopening(later, _clock));
        Assert.Equal(
            Interval,
            _right.Current.LastOpenedAt!.Value.Monotonic - reopened.Value.Monotonic
        );
    }

    // Rule 3

    [Fact]
    public void ALoneHostClosesAtTheIsolationTimeoutAndDiscardsFifteenSecondsLater()
    {
        Open();
        LoseStoreUntil(Isolation - Milli);
        AssertAllowed();
        LoseStoreUntil(Isolation);
        AssertPaused();
        LoseStoreUntil(Isolation + Seconds(15) - Milli);
        AssertPaused();
        LoseStoreUntil(Isolation + Seconds(15));
        AssertDiscarded();

        // One loss discards once.
        LoseStoreFor(TimeSpan.FromMinutes(2));
        Assert.Equal(1, _right.Current.Term);
        Assert.False(_right.Current.IsOpen);
    }

    [Fact]
    public void ACompanionLostAfterTheIsolationTimeoutClosesAtOnceAndGetsTheFullFifteenSeconds()
    {
        OpenWithCompanion();
        LoseStoreUntil(TimeSpan.FromMinutes(5));
        AssertAllowed();
        _right.PeerClosed(Peer);
        AssertPaused();
        LoseStoreFor(Seconds(15) - Milli);
        AssertPaused();
        LoseStoreFor(Milli);
        AssertDiscarded();
    }

    [Fact]
    public void NewsJustBeforeFifteenSecondsReopensTheSameObjects()
    {
        OpenWithCompanion();
        LoseStoreUntil(TimeSpan.FromMinutes(5));
        _right.PeerClosed(Peer);
        LoseStoreFor(Seconds(15) - Milli);

        // The connection alone is no companion.
        _right.PeerReady(PeerAgain);
        AssertPaused();
        News(PeerAgain, Store, StoreStart);
        AssertAllowed();
        Assert.Equal(0, _right.Current.Term);
    }

    [Fact]
    public void NewsAtFifteenSecondsComesTooLate()
    {
        OpenWithCompanion();
        LoseStoreUntil(TimeSpan.FromMinutes(5));
        _right.PeerClosed(Peer);
        _right.PeerReady(PeerAgain);
        // No turn asked in between: the news itself must notice that the time has passed.
        Advance(Seconds(4));
        Unresolved();
        Advance(Seconds(5));
        Unresolved();
        Advance(Seconds(6));
        News(PeerAgain, Store, StoreStart);
        AssertDiscarded();
        // New objects may use the lease.
        AssertAllowed(term: 1);
    }

    [Fact]
    public void APeerThatOnlyReconnectsOrSendsNoNewsIsNoCompanion()
    {
        OpenWithCompanion();
        LoseStoreUntil(TimeSpan.FromMinutes(5));
        _right.PeerClosed(Peer);
        _right.PeerReady(PeerAgain);
        _right.ProbeAcknowledged(PeerAgain, ZLinkExecutionRight.NoConfirmation, news: null);
        LoseStoreFor(Seconds(15));
        AssertDiscarded();
    }

    [Fact]
    public void ASuccessfulRenewalReopensAHostThatClosedAlone()
    {
        Open();
        LoseStoreUntil(Isolation + Seconds(10));
        AssertPaused();
        Renew(Token, After(1));
        AssertAllowed();

        // The next loss is measured from this renewal.
        var renewedAt = _sinceStart;
        LoseStoreUntil(renewedAt + Isolation - Milli);
        AssertAllowed();
        LoseStoreUntil(renewedAt + Isolation);
        AssertPaused();
    }

    [Fact]
    public void AHostWithoutAnotherObjectHostNeverClosesAlone()
    {
        Open();
        _right.OtherObjectHostsListed(false);
        LoseStoreFor(TimeSpan.FromMinutes(10));
        AssertAllowed();

        // Another MeshName can take the objects.
        _right.OtherObjectHostsListed(true);
        AssertPaused();
        _right.OtherObjectHostsListed(false);
        AssertAllowed();
    }

    // Rule 4

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AStallIsNoticedWhetherTheTurnOrTheRenewalRunsFirst(bool renewalFirst)
    {
        OpenWithCompanion();
        // Exactly the limit is no stall.
        Advance(Seconds(8));
        AssertAllowed();
        Advance(Milli);
        if (!renewalFirst)
        {
            AssertPaused();
            Assert.True(PendingConfirmation().RenewalNeeded);
        }
        var attempt = _right.StartAttempt();
        AssertPaused();
        var confirmation = PendingConfirmation();
        Assert.False(confirmation.RenewalNeeded);
        Assert.Equal([Peer], confirmation.Unanswered);

        // The peer has not answered.
        _right.LeaseRenewed(attempt, Token, After(38), After(8));
        AssertPaused();
        _right.ProbeAcknowledged(Peer, confirmation.Number, At(8));
        AssertAllowed();
        Assert.Null(_right.PendingConfirmation);
        Assert.Equal(0, _right.Current.Term);
    }

    [Fact]
    public void AnAnswerBeforeTheRenewalEndsDoesNotOpen()
    {
        OpenWithCompanion();
        var attempt = StallAndRenew();
        _right.ProbeAcknowledged(Peer, PendingConfirmation().Number, At(0));
        AssertPaused();
        // The Store is unreachable, but the renewal has ended.
        _right.AttemptUnresolved(attempt);
        AssertAllowed();
    }

    [Fact]
    public void ARenewalStartedBeforeTheStallDoesNotConfirmIt()
    {
        Open();
        Advance(Interval);
        var before = _right.StartAttempt();
        Advance(Seconds(20));
        _right.AttemptUnresolved(before);
        AssertPaused();
        Unresolved();
        AssertAllowed();
    }

    [Fact]
    public void APeerThatDisconnectsIsNotAwaited()
    {
        OpenWithCompanion();
        _right.AttemptUnresolved(StallAndRenew());
        AssertPaused();
        _right.PeerClosed(Peer);
        AssertAllowed();
    }

    [Fact]
    public void ALateAnswerToAProbeSentBeforeTheStallDoesNotCount()
    {
        OpenWithCompanion();
        Advance(Seconds(20));
        // The late acknowledgment is the first thing that runs after the stall.
        News(Peer, Store, StoreStart);
        AssertPaused();
        Unresolved();
        News(Peer, Store, StoreStart);
        AssertPaused();
        Assert.Equal([Peer], PendingConfirmation().Unanswered);
    }

    [Fact]
    public void NewsOfTheExpiryThatArrivesWithTheLastAnswerDiscardsInsteadOfOpening()
    {
        OpenWithCompanion();
        _right.AttemptUnresolved(StallAndRenew());
        _right.ProbeAcknowledged(Peer, PendingConfirmation().Number, At(60));
        AssertDiscarded();
        Assert.False(_right.Current.IsOpen);
    }

    [Fact]
    public void TheConfirmationEndsAfterFifteenSeconds()
    {
        OpenWithCompanion();
        StallAndRenew();
        LoseStoreFor(Seconds(15) - Milli);
        AssertPaused();
        Advance(Milli);
        AssertAllowed();
    }

    [Fact]
    public void ASecondStallAsksAgainButKeepsTheFirstFifteenSeconds()
    {
        OpenWithCompanion();
        StallAndRenew();
        var first = PendingConfirmation().Number;
        Advance(Seconds(9));
        AssertPaused();
        var second = PendingConfirmation();
        Assert.NotEqual(first, second.Number);
        Assert.True(second.RenewalNeeded);

        // The answer to the first number is old.
        Unresolved();
        _right.ProbeAcknowledged(Peer, first, At(0));
        AssertPaused();
        Advance(Seconds(6) - Milli);
        AssertPaused();
        // Fifteen seconds after the first close.
        Advance(Milli);
        AssertAllowed();
    }

    [Fact]
    public void AStallBeforeTheConfirmingRenewalStartsAlsoNeedsNewAnswers()
    {
        OpenWithCompanion();
        Advance(Seconds(9));
        AssertPaused();
        var first = PendingConfirmation().Number;
        Advance(Seconds(9));
        _right.ProbeAcknowledged(Peer, first, At(0));
        Assert.Equal([Peer], PendingConfirmation().Unanswered);
    }

    [Fact]
    public void AStallThatOutlastsTheConfirmationIsJudgedAgain()
    {
        OpenWithCompanion();
        StallAndRenew();
        // Nothing was confirmed since this stall.
        Advance(TimeSpan.FromMinutes(1));
        AssertPaused();
        var confirmation = PendingConfirmation();
        Unresolved();
        _right.ProbeAcknowledged(Peer, confirmation.Number, At(0));
        AssertAllowed();
    }

    [Fact]
    public void AStallThatOutlastsTheConfirmationClosesForAnotherFifteenSeconds()
    {
        OpenWithCompanion();
        StallAndRenew();
        Advance(TimeSpan.FromMinutes(1));
        AssertPaused();

        LoseStoreFor(Seconds(15) - Milli);
        AssertPaused();
        Advance(Milli);
        AssertAllowed();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ARenewalOfTheFirstStallDoesNotConfirmTheSecond(bool endsBeforeTheNextStarts)
    {
        OpenWithCompanion();
        var first = StallAndRenew();
        Advance(Seconds(9));
        AssertPaused();

        _right.ProbeAcknowledged(Peer, PendingConfirmation().Number, At(0));
        if (endsBeforeTheNextStarts)
            _right.AttemptUnresolved(first);
        AssertPaused();
        var second = _right.StartAttempt();
        if (!endsBeforeTheNextStarts)
            _right.AttemptUnresolved(first);
        AssertPaused();
        _right.AttemptUnresolved(second);
        AssertAllowed();
    }

    [Fact]
    public void TwoReasonsToCloseMustBothEnd()
    {
        Open();
        LoseStoreUntil(Isolation);
        AssertPaused();
        Advance(Seconds(9));
        Assert.NotNull(_right.PendingConfirmation);

        // The stall is confirmed, but the host is still alone.
        Unresolved();
        Assert.Null(_right.PendingConfirmation);
        AssertPaused();
        _right.PeerReady(Peer);
        News(Peer, Store, StoreStart);
        AssertAllowed();
    }

    [Fact]
    public void ACompanionThatReturnsDoesNotEndAStall()
    {
        Open();
        LoseStoreUntil(Isolation);
        Advance(Seconds(9));
        // No renewal has ended since the stall.
        _right.PeerReady(Peer);
        News(Peer, Store, StoreStart);
        AssertPaused();
        Unresolved();
        AssertAllowed();
    }

    [Fact]
    public void AnUnpublishedDescriptorKeepsAConfirmedHostClosed()
    {
        _right.StoreIdentified(Store);
        Claim(Token);
        _right.AttemptUnresolved(StallAndRenew());
        Assert.Null(_right.PendingConfirmation);
        AssertPaused();
        _right.DescriptorPublished(Token);
        AssertAllowed();
    }

    // Objects being created

    [Fact]
    public void AnObjectWhoseCreationBeganBeforeTheDiscardIsNeverReady()
    {
        OpenWithCompanion();
        var creating = _right.Current.Term;
        _right.LeaseLost(Token);
        AssertDiscarded(creating);

        // The factory ends after the host has joined again with a new token.
        Claim(NextToken);
        _right.DescriptorPublished(NextToken);
        AssertDiscarded(creating);

        // The same ID created again is another object of the new term.
        AssertAllowed(_right.Current.Term);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AnObjectBeingCreatedWhenAHostDiscardsAloneStaysDiscarded(bool renewed)
    {
        OpenWithCompanion();
        var creating = _right.Current.Term;
        LoseStoreUntil(TimeSpan.FromMinutes(5));
        _right.PeerClosed(Peer);
        LoseStoreFor(Seconds(15));
        AssertDiscarded(creating);

        // The lease was never lost, so either event opens the host again.
        if (renewed)
            Renew(Token, After(1));
        else
        {
            _right.PeerReady(PeerAgain);
            News(PeerAgain, Store, StoreStart);
        }
        AssertAllowed(_right.Current.Term);
        AssertDiscarded(creating);
    }

    [Fact]
    public void AnObjectBeingCreatedWhileTheHostIsClosedForAWhileContinues()
    {
        OpenWithCompanion();
        var creating = _right.Current.Term;
        var attempt = StallAndRenew();
        AssertPaused(creating);
        _right.AttemptUnresolved(attempt);
        _right.ProbeAcknowledged(Peer, PendingConfirmation().Number, At(0));
        AssertAllowed(creating);
    }

    // Clocks

    [Fact]
    public void ASuspendThatStopsTheMonotonicClockIsAStall()
    {
        OpenWithCompanion();
        Suspend(TimeSpan.FromMinutes(1));
        AssertPaused();
        Assert.NotNull(_right.PendingConfirmation);
    }

    [Fact]
    public void ASuspendCountsAsTimeAlone()
    {
        Open();
        Suspend(Isolation);
        AssertPaused();
        Suspend(Seconds(15));
        AssertDiscarded();
    }

    [Fact]
    public void AWallClockThatJumpsForwardClosesButDiscardsNothing()
    {
        Open();
        _clock.AdjustUtc(TimeSpan.FromDays(1));
        AssertPaused();
        LoseStoreFor(Seconds(14));
        Renew(Token, After(14));
        AssertAllowed();
        Assert.Equal(0, _right.Current.Term);
    }

    [Fact]
    public void AWallClockThatJumpsBackChangesNothing()
    {
        Open();
        _clock.AdjustUtc(TimeSpan.FromDays(-1));
        AssertAllowed();
        Advance(Seconds(8));
        AssertAllowed();
        // The monotonic clock still notices a stall.
        Advance(Tick);
        AssertPaused();
        Assert.Equal(0, _right.Current.Term);
    }

    // Store change

    [Fact]
    public void AReplacedStoreDropsEverythingReadFromTheOldOne()
    {
        OpenWithCompanion();
        Advance(Interval);
        var late = _right.StartAttempt();
        _right.StoreReplaced();
        AssertDiscarded();
        Assert.Null(_right.DirectNews);
        Assert.False(_right.HasStoreTimeReached(DateTimeOffset.MinValue));

        // Answers of the old Store.
        _right.LeaseRenewed(late, Token, After(35), After(5));
        _right.LeaseClaimed(late, Token, After(35), After(5));
        _right.DescriptorPublished(Token);
        Assert.False(_right.Current.IsOpen);
        Assert.Null(_right.DirectNews);

        var newOwner = new ZLinkLocationOwnerToken("new-owner", 1);
        _right.StoreIdentified(OtherStore);
        Claim(newOwner);
        _right.DescriptorPublished(newOwner);
        AssertAllowed(term: 1);
        Assert.Equal(OtherStore, _right.DirectNews?.StoreId);
        News(Peer, Store, StoreStart.AddDays(1));
        AssertAllowed(term: 1);
    }

    [Fact]
    public void AReplacedStoreDropsTheHostListReadFromTheOldOne()
    {
        Open();
        _right.OtherObjectHostsListed(false);
        _right.StoreReplaced();
        Open();
        LoseStoreFor(Isolation);
        AssertPaused(term: 1);
    }

    [Fact]
    public void AnotherIdentityIsAReplacedStore()
    {
        OpenWithCompanion();
        _right.StoreIdentified(Store);
        AssertAllowed();
        _right.StoreIdentified(OtherStore);
        AssertDiscarded();
    }

    [Fact]
    public void StoreReplacementMatchesJoinedMembershipOnce()
    {
        var firstA = new ZLinkStoreMembership(Store);
        _right.StoreIdentified(Store, firstA);
        Open();
        AssertAllowed(term: 0);

        var onReplacedCount = 0;
        Assert.True(_right.TryStoreReplaced(firstA, () => onReplacedCount++, out var firstEpoch));
        Assert.Equal(1, onReplacedCount);
        Assert.Equal(1, firstEpoch);
        AssertDiscarded(term: 0);

        // A second notice for the same membership is ignored.
        Assert.False(_right.TryStoreReplaced(firstA, () => onReplacedCount++, out _));
        Assert.Equal(1, onReplacedCount);

        // Rejoining a Store with the same Store ID creates a new membership; the earlier
        // membership cannot replace or re-identify it.
        var secondA = new ZLinkStoreMembership(Store);
        _right.StoreIdentified(Store, secondA);
        Open();
        var activeTerm = _right.Current.Term;
        AssertAllowed(term: activeTerm);

        Assert.False(_right.TryStoreReplaced(firstA, () => onReplacedCount++, out _));
        Assert.False(_right.StoreIdentified(Store, firstA));
        Assert.True(_right.StoreIdentified(Store, secondA));
        Assert.Equal(1, onReplacedCount);
        Assert.Equal(Store, _right.CurrentStoreId);
        AssertAllowed(term: activeTerm);
    }

    [Fact]
    public void StoreIdentifiedIgnoresAnOlderUnreplacedMembership()
    {
        var older = new ZLinkStoreMembership(Store);
        var newer = new ZLinkStoreMembership(Store);

        Assert.True(_right.StoreIdentified(Store, newer));
        Assert.False(_right.StoreIdentified(Store, older));
        Assert.True(_right.StoreIdentified(Store, newer));

        var replaced = 0;
        Assert.False(_right.TryStoreReplaced(older, () => replaced++, out _));
        Assert.Equal(0, replaced);
        Assert.True(_right.TryStoreReplaced(newer, () => replaced++, out _));
        Assert.Equal(1, replaced);
    }

    [Fact]
    public void LeaseClaimedReturnsFalseWhenTheStoreWasReplacedDuringTheAttempt()
    {
        var first = new ZLinkStoreMembership(Store);
        Assert.True(_right.StoreIdentified(Store, first));
        var staleAttempt = _right.StartAttempt();

        Assert.True(_right.TryStoreReplaced(first, onReplaced: null, out _));

        var applied = _right.LeaseClaimed(
            staleAttempt,
            new ZLinkLocationOwnerToken("owner-a", 1),
            StoreStart + TimeSpan.FromSeconds(30),
            StoreStart
        );
        Assert.False(applied);

        var second = new ZLinkStoreMembership(Store);
        Assert.True(_right.StoreIdentified(Store, second));
        var currentAttempt = _right.StartAttempt();
        Assert.True(
            _right.LeaseClaimed(
                currentAttempt,
                new ZLinkLocationOwnerToken("owner-b", 1),
                StoreStart + TimeSpan.FromSeconds(30),
                StoreStart
            )
        );
    }

    [Fact]
    public void StoreIdentifiedReturnsFalseWhenTheStoreChangesDuringAnAttempt()
    {
        var first = new ZLinkStoreMembership(Store);
        Assert.True(_right.StoreIdentified(Store, first));

        var attempt = _right.StartAttempt();
        var second = new ZLinkStoreMembership(OtherStore);
        Assert.False(_right.StoreIdentified(OtherStore, second, attempt));
        Assert.Equal(OtherStore, _right.CurrentStoreId);
    }

    [Fact]
    public void NewsHeardBeforeTheStoreWasIdentifiedCountsAfterwards()
    {
        _right.PeerReady(Peer);
        News(Peer, Store, After(3));
        Assert.False(_right.HasStoreTimeReached(StoreStart));
        _right.StoreIdentified(Store);
        Assert.True(_right.HasStoreTimeReached(After(3)));
    }

    [Fact]
    public void AcknowledgmentsCarryOnlyWhatTheStoreItselfAnswered()
    {
        OpenWithCompanion();
        News(Peer, Store, After(20));
        Assert.Equal(At(0), _right.DirectNews);
        _right.StoreAnswered(At(4));
        _right.StoreAnswered(At(3));
        _right.StoreAnswered(new(OtherStore, After(9)));
        Assert.Equal(At(4), _right.DirectNews);
        Assert.True(_right.HasStoreTimeReached(After(20)));
    }

    // Judgments as values, notifications and threads

    [Fact]
    public void ValidUntilIsTheNextTimeTheClockAloneCanDecide()
    {
        Assert.Null(_right.Current.ValidUntil);
        Open();
        AssertNextDeadlineIn(Seconds(8) + Tick);
        LoseStoreUntil(Seconds(55));
        AssertNextDeadlineIn(Seconds(5));
        LoseStoreUntil(Isolation);
        _right.StartAttempt();
        Advance(Seconds(8));
        _right.StartAttempt();
        AssertNextDeadlineIn(Seconds(7));
    }

    [Fact]
    public void TheListenerHearsChangesAndCanReadThemFromAnotherThread()
    {
        var seen = new List<bool>();
        // A lock held around the call would leave the other thread waiting.
        _right = Create(changed: () =>
        {
            var read = false;
            var reader = new Thread(() =>
            {
                _ = _right.PendingConfirmation;
                read = _right.Current.IsOpen;
            });
            reader.Start();
            Assert.True(reader.Join(SignalTimeout));
            seen.Add(read);
        });
        Open();
        seen.Clear();
        News(Peer, Store, StoreStart);
        Renew(Token, StoreStart);
        Assert.Empty(seen);
        Advance(Seconds(9));
        AssertPaused();
        Assert.Equal([false], seen);
        Unresolved();
        Assert.Equal([false, true], seen);
    }

    [Fact]
    public void ACheckThatStartsAfterADiscardIsRecordedNeverAllowsTheOldTerm()
    {
        const int threads = 8;
        using var recorded = new ManualResetEventSlim();
        using var answered = new CountdownEvent(threads);
        // The listener runs after the write and before the event returns.
        _right = Create(changed: () =>
        {
            if (_right.Current.Term == 0)
                return;
            recorded.Set();
            Assert.True(answered.Wait(SignalTimeout));
        });
        OpenWithCompanion();
        var checks = StartThreads(
            threads,
            () =>
            {
                Assert.True(recorded.Wait(SignalTimeout));
                var answer = _right.Check(0);
                answered.Signal();
                return answer;
            }
        );
        _right.LeaseLost(Token);
        Assert.All(
            checks(),
            answer => Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, answer)
        );
    }

    [Fact]
    public void ChecksThatOverlapDiscardsNeverAllowATermThatHasEnded()
    {
        const int threads = 4;
        const int discards = 2_000;
        long ended = -1;
        var finished = false;
        Open();
        using var ready = new CountdownEvent(threads);
        var checks = StartThreads(
            threads,
            () =>
            {
                ready.Signal();
                var wrong = 0;
                while (!Volatile.Read(ref finished))
                {
                    // The term ended before this check starts.
                    var term = Volatile.Read(ref ended);
                    if (term >= 0 && _right.Check(term) != ZLinkObjectExecutionStatus.OwnershipLost)
                        wrong++;
                }
                return wrong;
            }
        );
        Assert.True(ready.Wait(SignalTimeout));
        for (var index = 0; index < discards; index++)
        {
            var term = _right.Current.Term;
            var token = new ZLinkLocationOwnerToken("owner", 8 + index);
            Claim(token);
            Volatile.Write(ref ended, term);
            _right.DescriptorPublished(token);
            AssertAllowed(term + 1);
        }
        Volatile.Write(ref finished, true);
        Assert.All(checks(), wrong => Assert.Equal(0, wrong));
    }

    [Fact]
    public void ChecksThatMeetTheDeadlineTogetherDiscardOnce()
    {
        const int threads = 8;
        Open();
        LoseStoreUntil(Isolation);
        Advance(Seconds(8));
        _right.StartAttempt();
        Advance(Seconds(7));
        using var start = new Barrier(threads);
        var checks = StartThreads(
            threads,
            () =>
            {
                Assert.True(start.SignalAndWait(SignalTimeout));
                return _right.Check(0);
            }
        );
        Assert.All(
            checks(),
            answer => Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, answer)
        );
        Assert.Equal(1, _right.Current.Term);
    }

    [Fact]
    public void ACheckAllocatesNothing()
    {
        _right = new ZLinkExecutionRight(
            TimeProvider.System,
            TimeSpan.FromHours(1),
            RenewTimeout,
            Isolation,
            hostsObjects: false,
            changed: () => { }
        );
        Open();
        AssertAllowed();

        const int calls = 10_000;
        var allocated = PerCallAllocation.MinWindow(() => _right.Check(0), calls);
        var elapsed = Stopwatch.StartNew();
        for (var index = 0; index < calls * 100; index++)
            _right.Check(0);
        _output.WriteLine(
            $"check: {allocated} bytes in {calls} calls, "
                + $"{elapsed.Elapsed.TotalNanoseconds / (calls * 100):F1} ns per call"
        );
        Assert.Equal(0, allocated);
    }

    private ZLinkExecutionRight Create(bool hostsObjects = true, Action? changed = null) =>
        new(_clock, Interval, RenewTimeout, Isolation, hostsObjects, changed ?? (() => { }));

    private void Open()
    {
        _right.StoreIdentified(Store);
        Claim(Token);
        _right.DescriptorPublished(Token);
        AssertAllowed(_right.Current.Term);
    }

    private void OpenWithCompanion()
    {
        Open();
        _right.PeerReady(Peer);
        News(Peer, Store, StoreStart);
    }

    private void Claim(ZLinkLocationOwnerToken token) =>
        _right.LeaseClaimed(_right.StartAttempt(), token, StoreStart + Ttl, StoreStart);

    private void Renew(ZLinkLocationOwnerToken token, DateTimeOffset storeNow) =>
        _right.LeaseRenewed(_right.StartAttempt(), token, storeNow + Ttl, storeNow);

    private void Unresolved(bool ended = true)
    {
        var attempt = _right.StartAttempt();
        if (ended)
            _right.AttemptUnresolved(attempt);
    }

    private void News(
        ZLinkExecutionRight.PeerConnection connection,
        ZLinkStoreId store,
        DateTimeOffset storeNow
    ) =>
        _right.ProbeAcknowledged(
            connection,
            ZLinkExecutionRight.NoConfirmation,
            new(store, storeNow)
        );

    /// <summary>Stops the process for nine seconds. The renewal runs first afterwards.</summary>
    private ZLinkExecutionRight.Attempt StallAndRenew()
    {
        Advance(Seconds(9));
        return _right.StartAttempt();
    }

    private void LoseStoreUntil(TimeSpan end) => LoseStoreFor(end - _sinceStart);

    /// <summary>The clock advances and every renewal at its interval stays unanswered.</summary>
    private void LoseStoreFor(TimeSpan elapsed)
    {
        for (; elapsed > Interval; elapsed -= Interval)
        {
            Advance(Interval);
            Unresolved();
        }
        Advance(elapsed);
        Unresolved();
    }

    private void Advance(TimeSpan elapsed)
    {
        _clock.Advance(elapsed);
        _sinceStart += elapsed;
    }

    /// <summary>Only the wall clock shows the time the host was suspended.</summary>
    private void Suspend(TimeSpan elapsed) => _clock.AdjustUtc(elapsed);

    private ZLinkExecutionRight.Confirmation PendingConfirmation() =>
        Assert.IsType<ZLinkExecutionRight.Confirmation>(_right.PendingConfirmation);

    private void AssertExpiresExactlyAt(int storeSeconds)
    {
        News(Peer, Store, After(storeSeconds) - Milli);
        AssertAllowed();
        News(Peer, Store, After(storeSeconds));
        AssertDiscarded();
    }

    private void AssertNextDeadlineIn(TimeSpan delay)
    {
        var due = Assert.NotNull(_right.Current.ValidUntil);
        Assert.Equal(delay, new ZLinkElapsedPoint(_sinceStart, WallNow()).Until(due));
        Assert.Equal(WallNow() + delay, due.Wall);
    }

    private TimeSpan WallNow() => new(_clock.GetUtcNow().UtcTicks);

    private void AssertAllowed(long term = 0) =>
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, _right.Check(term));

    private void AssertPaused(long term = 0) =>
        Assert.Equal(ZLinkObjectExecutionStatus.Paused, _right.Check(term));

    private void AssertDiscarded(long term = 0) =>
        Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, _right.Check(term));

    /// <summary>Returns a function that waits for the threads and gives their answers.</summary>
    private static Func<IReadOnlyList<T>> StartThreads<T>(int count, Func<T> body)
    {
        var answers = new Task<T>[count];
        for (var index = 0; index < count; index++)
            answers[index] = Task.Factory.StartNew(
                body,
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default
            );
        return () =>
        {
            Assert.True(Task.WaitAll(answers, SignalTimeout));
            return [.. answers.Select(answer => answer.Result)];
        };
    }

    private static ZLinkExecutionRight.StoreNews At(int storeSeconds) =>
        new(Store, After(storeSeconds));

    private static DateTimeOffset After(int storeSeconds) => StoreStart.AddSeconds(storeSeconds);

    private static TimeSpan Seconds(int seconds) => TimeSpan.FromSeconds(seconds);

    private static ZLinkExecutionRight.PeerConnection Connection(ulong id) =>
        new(RoutingId.From("peer"), id);
}
