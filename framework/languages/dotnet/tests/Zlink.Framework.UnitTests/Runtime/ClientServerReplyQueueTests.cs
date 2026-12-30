using System.Collections.Concurrent;
using System.Globalization;
using Microsoft.Extensions.Logging;
using Systems.Zlink;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.UnitTests;

public sealed class ClientServerReplyQueueTests
{
    private const ZLinkReplySubmitResult Sent = ZLinkReplySubmitResult.Sent;
    private const ZLinkReplySubmitResult NoRoom = ZLinkReplySubmitResult.NoRoom;
    private static readonly TimeSpan Second = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan Millisecond = TimeSpan.FromMilliseconds(1);

    private static string Error(ZLinkFrameworkErrorKind kind, int id) =>
        $"{ZLinkErrorWireNames.Name(kind)}:corr-{id}";

    [Fact]
    public void Replies_of_a_connection_leave_in_order_and_once()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;

        Assert.NotNull(h.Submit("a", 1));
        Assert.NotNull(h.Submit("a", 2));
        Assert.NotNull(h.Submit("a", 3));

        // Only the reply that found the queue empty was submitted by its own thread.
        Assert.Equal(1, h.Router.Submits);
        Assert.True(h.Queue.HasWaiting);

        h.Router.Answer = static (_, _) => Sent;
        h.Queue.Retry();

        Assert.Equal(["corr-1", "corr-2", "corr-3"], h.Router.Taken);
        Assert.False(h.Queue.HasWaiting);
        h.Queue.Retry();
        Assert.Equal(4, h.Router.Submits);
        Assert.Empty(h.Log.Errors);
    }

    [Fact]
    public void Nothing_is_scheduled_and_no_clock_is_read_while_no_reply_waits()
    {
        var h = new Harness();
        var request = h.Request("a", 1, deadlineIn: Second);
        var reads = 0;
        h.Clock.TimestampRead = () => reads++;

        Assert.Null(h.Submit(request));
        h.Queue.Retry();

        Assert.Equal(0, reads);
        Assert.Equal(0, h.Wakes);
        Assert.Equal(Timeout.InfiniteTimeSpan, h.Queue.RetryDelay);
        Assert.False(h.Queue.WantsWritable);
        Assert.True(h.Queue.WhenEmpty().IsCompletedSuccessfully);
        Assert.Equal(0, h.Memory.Adds);
    }

    [Fact]
    public void The_first_waiting_reply_wakes_the_receive_loop_and_sets_the_interval()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;

        h.Submit("a", 1);
        h.Submit("a", 2);
        h.Submit("b", 3);

        Assert.Equal(1, h.Wakes);
        Assert.Equal(TimeSpan.FromMilliseconds(5), h.Queue.RetryDelay);
        // A round that sent nothing waits for the interval, not for the writable signal.
        Assert.True(h.Queue.WantsWritable);
        h.Queue.Retry();
        Assert.False(h.Queue.WantsWritable);

        h.Router.Answer = static (rid, _) => rid == RoutingId.From("a") ? Sent : NoRoom;
        h.Queue.Retry();
        Assert.True(h.Queue.WantsWritable);
        Assert.Equal(TimeSpan.FromMilliseconds(5), h.Queue.RetryDelay);

        h.Router.Answer = static (_, _) => Sent;
        h.Queue.Retry();
        Assert.Equal(Timeout.InfiniteTimeSpan, h.Queue.RetryDelay);
        Assert.False(h.Queue.WantsWritable);

        // The next reply that waits wakes the loop again.
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 4);
        Assert.Equal(2, h.Wakes);
    }

    [Fact]
    public async Task A_reply_that_begins_to_wait_before_the_receive_source_resumes_wakes_its_next_wait()
    {
        var h = new Harness();
        await using var source = ZLinkProcessExecutionPool.CreateReceiveSource();
        h.Queue.Attach(source.Wake);
        h.Router.Answer = static (_, _) => NoRoom;

        h.Submit("a", 1);
        await source.ResumeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));

        var woken = source.WaitAsync([], Timeout.InfiniteTimeSpan).AsTask();
        Assert.Equal(0, await woken.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [Fact]
    public void A_round_submits_only_the_replies_that_waited_when_it_began()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        h.Submit("a", 2);
        var added = false;
        h.Router.Answer = (_, _) =>
        {
            if (!added)
            {
                added = true;
                h.Submit("a", 3);
            }
            return Sent;
        };

        h.Queue.Retry();

        Assert.Equal(["corr-1", "corr-2"], h.Router.Taken);
        Assert.True(h.Queue.HasWaiting);
        h.Queue.Retry();
        Assert.Equal(["corr-1", "corr-2", "corr-3"], h.Router.Taken);
    }

    [Fact]
    public void A_connection_without_room_does_not_hold_another_connection()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        h.Submit("a", 2);
        h.Submit("a", 3);
        h.Submit("b", 4);
        var submits = h.Router.Submits;
        h.Router.Answer = static (rid, _) => rid == RoutingId.From("a") ? NoRoom : Sent;

        h.Queue.Retry();
        // A connection that never waited is answered at once.
        Assert.Null(h.Submit("c", 5));

        Assert.Equal(["corr-4", "corr-5"], h.Router.Taken);
        // The connection without room was tried once, with its first reply.
        Assert.Equal(submits + 3, h.Router.Submits);
        Assert.True(h.Queue.HasWaiting);
    }

    [Fact]
    public void A_new_connection_of_the_same_rid_does_not_wait_behind_the_earlier_one()
    {
        var h = new Harness();
        h.Router.Answer = static (_, reply) => reply == "corr-1" ? NoRoom : Sent;
        h.Submit("a", 1, generation: 1);
        h.Submit("a", 2, generation: 1);

        Assert.Null(h.Submit("a", 3, generation: 2));

        Assert.Equal(["corr-3"], h.Router.Taken);
        h.Router.Answer = static (_, _) => Sent;
        h.Queue.Retry();
        Assert.Equal(["corr-3", "corr-1", "corr-2"], h.Router.Taken);
    }

    [Fact]
    public void A_reply_past_its_request_deadline_becomes_a_DeadlineExceeded_reply_in_its_place()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        h.Submit("a", 2, deadlineIn: Second);
        h.Submit("a", 3);

        h.Clock.AdvanceMonotonic(3 * Second - Millisecond);
        h.Queue.Retry();
        Assert.Empty(h.Log.Errors);

        h.Clock.AdvanceMonotonic(Millisecond);
        h.Queue.Retry();
        h.Queue.Retry();
        Assert.Equal(["backpressure/reply_error:corr-2"], h.Log.Errors);

        h.Router.Answer = static (_, _) => Sent;
        h.Queue.Retry();
        Assert.Equal(
            ["corr-1", Error(ZLinkFrameworkErrorKind.DeadlineExceeded, 2), "corr-3"],
            h.Router.Taken
        );
        Assert.Equal(["backpressure/reply_error:corr-2"], h.Log.Errors);
    }

    [Fact]
    public void A_reply_already_past_its_deadline_is_replaced_when_it_begins_to_wait()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        var request = h.Request("a", 1, deadlineIn: Second);
        h.Clock.AdvanceMonotonic(3 * Second);

        h.Submit(request);

        Assert.Equal(["backpressure/reply_error:corr-1"], h.Log.Errors);
        h.Router.Answer = static (_, _) => Sent;
        h.Queue.Retry();
        Assert.Equal([Error(ZLinkFrameworkErrorKind.DeadlineExceeded, 1)], h.Router.Taken);
    }

    [Fact]
    public void The_deadline_of_a_reply_is_read_again_right_before_it_is_submitted()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        h.Submit("a", 2, deadlineIn: Second);
        h.Clock.AdvanceMonotonic(3 * Second - 100 * Millisecond);
        // The round takes time between its start and the second reply.
        h.Router.Answer = (_, reply) =>
        {
            if (reply == "corr-1")
                h.Clock.AdvanceMonotonic(200 * Millisecond);
            return Sent;
        };

        h.Queue.Retry();

        Assert.Equal(
            ["corr-1", Error(ZLinkFrameworkErrorKind.DeadlineExceeded, 2)],
            h.Router.Taken
        );
        Assert.Equal(["backpressure/reply_error:corr-2"], h.Log.Errors);
    }

    [Fact]
    public void A_request_without_a_usable_deadline_keeps_its_reply()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        // The deadline had passed on arrival: the clocks of the two hosts differ.
        h.Submit("a", 2, deadlineIn: -Second);
        h.Submit(h.Request("a", 3, deadlineText: "not a time"));

        h.Clock.AdvanceMonotonic(59 * Second);
        h.Queue.Retry();

        Assert.Empty(h.Log.Errors);
        h.Router.Answer = static (_, _) => Sent;
        h.Queue.Retry();
        Assert.Equal(["corr-1", "corr-2", "corr-3"], h.Router.Taken);
    }

    [Fact]
    public void A_deadline_given_as_text_and_a_wall_clock_change_do_not_move_the_replacement()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        var deadline = h.Clock.GetUtcNow() + Second;
        h.Submit(
            h.Request(
                "a",
                1,
                deadlineText: deadline.ToString(
                    "yyyy-MM-dd'T'HH:mm:ss.fffffff'Z'",
                    CultureInfo.InvariantCulture
                )
            )
        );
        h.Clock.AdjustUtc(TimeSpan.FromHours(1));

        h.Clock.AdvanceMonotonic(3 * Second - Millisecond);
        h.Queue.Retry();
        Assert.Empty(h.Log.Errors);

        h.Clock.AdvanceMonotonic(Millisecond);
        h.Queue.Retry();
        Assert.Equal(["backpressure/reply_error:corr-1"], h.Log.Errors);
    }

    [Theory]
    [InlineData("2026-12-25T02:00:03Z", 0)]
    [InlineData("2026-12-25T02:00:03.5Z", 5_000_000)]
    [InlineData("2026-12-25T02:00:03.123Z", 1_230_000)]
    [InlineData("2026-12-25T02:00:03.1234567Z", 1_234_567)]
    [InlineData("2026-12-25T02:00:03.123456789Z", 1_234_567)]
    [InlineData("2026-12-25t02:00:03z", 0)]
    [InlineData("2026-12-25T11:00:03+09:00", 0)]
    [InlineData("2026-12-24T21:30:03.25-04:30", 2_500_000)]
    public void A_deadline_is_read_with_any_fraction_digits_and_offset(string text, long ticks)
    {
        Assert.True(ZLinkClientServerReplyQueue.TryParseDeadline(text, out var deadline));
        Assert.Equal(
            new DateTimeOffset(2026, 12, 25, 2, 0, 3, TimeSpan.Zero).AddTicks(ticks),
            deadline
        );
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("2026-12-25T02:00:03")]
    [InlineData("2026-12-25T02:00:03.Z")]
    [InlineData("2026-12-25 02:00:03Z")]
    [InlineData("2026-13-25T02:00:03Z")]
    [InlineData("2026-12-25T02:00:03+0900")]
    [InlineData("2026-12-25T02:00:03+00:60")]
    [InlineData("2026-12-25T02:00:03-00:60")]
    [InlineData("2026-12-25T02:00:03+24:00")]
    [InlineData("2026-12-25T02:00:03Zx")]
    public void A_text_that_is_not_a_time_gives_no_deadline(string? text) =>
        Assert.False(ZLinkClientServerReplyQueue.TryParseDeadline(text, out _));

    [Fact]
    public void A_connection_that_takes_no_reply_for_60_seconds_is_ended()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        h.Clock.AdvanceMonotonic(30 * Second);
        h.Submit("a", 2);
        h.Submit("b", 3);

        h.Clock.AdvanceMonotonic(30 * Second - Millisecond);
        h.Queue.Retry();
        Assert.Empty(h.Router.Disconnects);

        h.Clock.AdvanceMonotonic(Millisecond);
        h.Queue.Retry();
        h.Queue.Retry();

        Assert.Equal([(RoutingId.From("a"), 1UL)], h.Router.Disconnects);
        Assert.Equal(["stale_target/drop:corr-1", "stale_target/drop:corr-2"], h.Log.Errors);
        var stalled = Assert.Single(h.Log.Stalled);
        Assert.Equal(LogLevel.Error, stalled.Level);
        Assert.Contains("server_channel=work", stalled.Text);
        Assert.Contains("waiting_replies=2", stalled.Text);
        // The other connection began to wait later and stays.
        Assert.True(h.Queue.HasWaiting);
        Assert.Equal(h.Sizes["corr-3"], h.Memory.Bytes);
    }

    [Fact]
    public void The_60_seconds_count_from_the_moment_Core_took_the_last_reply()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        h.Submit("a", 2);
        h.Clock.AdvanceMonotonic(50 * Second);
        // Core takes the first reply five seconds into the round.
        h.Router.Answer = (_, reply) =>
        {
            if (reply != "corr-1")
                return NoRoom;
            h.Clock.AdvanceMonotonic(5 * Second);
            return Sent;
        };
        h.Queue.Retry();
        h.Router.Answer = static (_, _) => NoRoom;

        h.Clock.AdvanceMonotonic(60 * Second - Millisecond);
        h.Queue.Retry();
        Assert.Empty(h.Router.Disconnects);

        h.Clock.AdvanceMonotonic(Millisecond);
        h.Queue.Retry();
        Assert.Single(h.Router.Disconnects);
        Assert.Equal(["stale_target/drop:corr-2"], h.Log.Errors);
        Assert.Single(h.Log.Stalled);
    }

    [Fact]
    public void A_connection_that_waits_again_after_it_emptied_gets_its_60_seconds_again()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        h.Clock.AdvanceMonotonic(50 * Second);
        h.Router.Answer = static (_, _) => Sent;
        h.Queue.Retry();
        Assert.False(h.Queue.HasWaiting);

        h.Clock.AdvanceMonotonic(50 * Second);
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 2);
        h.Clock.AdvanceMonotonic(60 * Second - Millisecond);
        h.Queue.Retry();
        Assert.Empty(h.Router.Disconnects);

        h.Clock.AdvanceMonotonic(Millisecond);
        h.Queue.Retry();
        Assert.Single(h.Router.Disconnects);

        // The connection that follows it is counted on its own, and logged on its own.
        h.Submit("a", 3, generation: 2);
        h.Clock.AdvanceMonotonic(60 * Second);
        h.Queue.Retry();
        Assert.Equal(
            [(RoutingId.From("a"), 1UL), (RoutingId.From("a"), 2UL)],
            h.Router.Disconnects
        );
        Assert.Equal(2, h.Log.Stalled.Count);
        Assert.Equal(["stale_target/drop:corr-2", "stale_target/drop:corr-3"], h.Log.Errors);
    }

    [Fact]
    public void A_disconnect_that_fails_keeps_the_replies_and_is_tried_60_seconds_later()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        h.Submit("a", 2);
        h.Router.Disconnect = static () => throw new InvalidOperationException("lookup");
        h.Clock.AdvanceMonotonic(60 * Second);

        h.Queue.Retry();

        Assert.Single(h.Router.Disconnects);
        Assert.Empty(h.Log.Stalled);
        Assert.Empty(h.Log.Errors);
        Assert.True(h.Queue.HasWaiting);
        Assert.Equal("lookup", Assert.Single(h.Failures).Message);

        h.Router.Disconnect = static () => true;
        h.Clock.AdvanceMonotonic(60 * Second - Millisecond);
        h.Queue.Retry();
        Assert.Single(h.Router.Disconnects);

        h.Clock.AdvanceMonotonic(Millisecond);
        h.Queue.Retry();
        Assert.Equal(2, h.Router.Disconnects.Count);
        Assert.Single(h.Log.Stalled);
        Assert.Equal(["stale_target/drop:corr-1", "stale_target/drop:corr-2"], h.Log.Errors);
        Assert.False(h.Queue.HasWaiting);
    }

    [Fact]
    public void Replies_of_a_connection_that_was_already_gone_at_60_seconds_are_dropped_without_the_log()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        h.Router.Disconnect = static () => false;
        h.Clock.AdvanceMonotonic(60 * Second);

        h.Queue.Retry();

        Assert.Empty(h.Log.Stalled);
        Assert.Equal(["stale_target/drop:corr-1"], h.Log.Errors);
        Assert.False(h.Queue.HasWaiting);
    }

    [Fact]
    public void A_log_that_throws_leaves_the_round_and_the_records_complete()
    {
        var h = new Harness();
        h.Log.StalledThrows = true;
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        h.Submit("a", 2);
        h.Submit("b", 3);
        h.Clock.AdvanceMonotonic(60 * Second);
        h.Router.Answer = static (rid, _) => rid == RoutingId.From("b") ? Sent : NoRoom;

        h.Queue.Retry();

        Assert.Equal(
            ["stale_target/drop:corr-1", "stale_target/drop:corr-2"],
            h.Log.Errors.Order()
        );
        Assert.Equal(["corr-3"], h.Router.Taken);
        Assert.False(h.Queue.HasWaiting);
        Assert.Equal(0, h.Memory.Bytes);
        Assert.Equal(Timeout.InfiniteTimeSpan, h.Queue.RetryDelay);
        Assert.Equal("log", Assert.Single(h.Failures).Message);
    }

    [Theory]
    [InlineData(true, ZLinkFrameworkErrorKind.Rejected)]
    [InlineData(false, ZLinkFrameworkErrorKind.InternalFailure)]
    public void A_reply_that_Core_refuses_is_answered_with_a_small_error_and_recorded_once(
        bool tooLarge,
        ZLinkFrameworkErrorKind kind
    )
    {
        var h = new Harness();
        var refusal = tooLarge ? ZLinkReplySubmitResult.TooLarge : ZLinkReplySubmitResult.Refused;
        // Core refuses the replies of requests 1 and 3 themselves, and takes what replaces them.
        h.Router.Answer = (_, reply) => reply is "corr-1" or "corr-3" ? refusal : Sent;

        // Submitted at once by the thread that made it.
        var direct = h.Submit("a", 1);

        Assert.NotNull(direct);
        Assert.Equal([Error(kind, 1)], h.Router.Taken);
        Assert.Equal(["reply_path_missing/reply_error:corr-1"], h.Log.Errors);
        Assert.False(h.Queue.HasWaiting);

        // Submitted again by the receive loop.
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 2);
        h.Submit("a", 3);
        h.Submit("a", 4);
        h.Router.Answer = (_, reply) => reply is "corr-1" or "corr-3" ? refusal : Sent;
        h.Queue.Retry();

        Assert.Equal([Error(kind, 1), "corr-2", Error(kind, 3), "corr-4"], h.Router.Taken);
        Assert.Equal(
            ["reply_path_missing/reply_error:corr-1", "reply_path_missing/reply_error:corr-3"],
            h.Log.Errors
        );
        Assert.False(h.Queue.HasWaiting);
        Assert.Equal(0, h.Memory.Bytes);
    }

    [Fact]
    public void An_error_that_replaces_a_refused_reply_waits_for_room_in_the_same_place()
    {
        var h = new Harness();
        h.Router.Answer = static (_, reply) =>
            reply == "corr-1" ? ZLinkReplySubmitResult.TooLarge : NoRoom;

        h.Submit("a", 1);
        h.Submit("a", 2);
        // The error is refused as well: it stays, and is not recorded a second time.
        h.Router.Answer = static (_, _) => ZLinkReplySubmitResult.Refused;
        h.Queue.Retry();
        Assert.Equal(["reply_path_missing/reply_error:corr-1"], h.Log.Errors);
        Assert.True(h.Queue.HasWaiting);

        h.Router.Answer = static (_, _) => Sent;
        h.Queue.Retry();

        Assert.Equal([Error(ZLinkFrameworkErrorKind.Rejected, 1), "corr-2"], h.Router.Taken);
        Assert.Equal(["reply_path_missing/reply_error:corr-1"], h.Log.Errors);
    }

    [Theory]
    [InlineData(true, "stale_target")]
    [InlineData(false, "shutdown")]
    public void Replies_that_have_nowhere_to_go_are_dropped_and_each_one_is_recorded_once(
        bool connectionEnded,
        string reason
    )
    {
        var h = new Harness();
        var ended = connectionEnded
            ? ZLinkReplySubmitResult.ConnectionEnded
            : ZLinkReplySubmitResult.Terminated;
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        h.Submit("a", 2);
        h.Submit("b", 3);
        h.Router.Answer = (rid, _) => rid == RoutingId.From("a") ? ended : NoRoom;

        h.Queue.Retry();
        // The same answer to a reply that did not wait.
        Assert.NotNull(h.Submit("a", 4));

        Assert.Equal(
            [$"{reason}/drop:corr-1", $"{reason}/drop:corr-2", $"{reason}/drop:corr-4"],
            h.Log.Errors
        );
        Assert.Empty(h.Router.Taken);
        Assert.True(h.Queue.HasWaiting);
        Assert.Equal(h.Sizes["corr-3"], h.Memory.Bytes);
        h.Router.Answer = static (_, _) => Sent;
        h.Queue.Retry();
        Assert.Equal(["corr-3"], h.Router.Taken);
    }

    [Fact]
    public void Close_drops_the_waiting_replies_and_every_later_reply_with_one_record_each()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        h.Submit("b", 2);
        var empty = h.Queue.WhenEmpty();
        Assert.False(empty.IsCompleted);
        var submits = h.Router.Submits;

        h.Queue.Close();
        Assert.NotNull(h.Submit("a", 3));
        h.Queue.Refuse(h.Request("a", 4));
        h.Queue.Retry();

        Assert.Equal(
            [
                "shutdown/drop:corr-1",
                "shutdown/drop:corr-2",
                "shutdown/drop:corr-3",
                "shutdown/drop:corr-4",
            ],
            h.Log.Errors.Order()
        );
        Assert.Equal(submits, h.Router.Submits);
        Assert.False(h.Queue.HasWaiting);
        Assert.Equal(Timeout.InfiniteTimeSpan, h.Queue.RetryDelay);
        Assert.True(empty.IsCompleted);
        Assert.Equal(0, h.Memory.Bytes);
    }

    [Fact]
    public void A_reply_refused_while_nothing_is_recorded_leaves_nothing_behind()
    {
        var h = new Harness(ZLinkDiagnosticsLevel.Off);

        Assert.Null(h.Queue.Refuse(h.Request("a", 1)));

        Assert.Empty(h.Log.Errors);
        Assert.False(h.Queue.HasWaiting);
    }

    [Fact]
    public void Host_relocation_section_14_reply_order()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        h.Submit("a", 2);
        h.Gate.LimitDeadline(
            h.Clock.GetElapsedTime(0, h.Clock.GetTimestamp()) + 5 * Second,
            h.Clock
        );
        h.Clock.AdvanceMonotonic(5 * Second - Millisecond);
        h.Queue.Retry();
        Assert.Empty(h.Log.Errors);
        var submits = h.Router.Submits;
        h.Router.Answer = static (_, _) => Sent;

        h.Clock.AdvanceMonotonic(Millisecond);
        Assert.Null(h.Submit("b", 3));
        Assert.Equal(["corr-3"], h.Router.Taken);
        h.Router.Answer = static (_, _) => NoRoom;
        Assert.NotNull(h.Submit("c", 4));
        h.Queue.Retry();

        Assert.Equal(submits + 2, h.Router.Submits);
        Assert.Equal(
            ["shutdown/drop:corr-1", "shutdown/drop:corr-2", "shutdown/drop:corr-4"],
            h.Log.Errors.Order()
        );
        Assert.False(h.Queue.HasWaiting);
        Assert.Equal(0, h.Memory.Bytes);
    }

    [Fact]
    public void WhenEmpty_stays_open_for_replies_that_did_not_leave_in_the_time_for_replies()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        h.Gate.LimitDeadline(
            h.Clock.GetElapsedTime(0, h.Clock.GetTimestamp()) + 5 * Second,
            h.Clock
        );
        var empty = h.Queue.WhenEmpty();

        h.Clock.AdvanceMonotonic(5 * Second);
        h.Queue.Retry();

        Assert.Equal(["shutdown/drop:corr-1"], h.Log.Errors);
        // The replies did not leave: what waits for them ends by its own deadline.
        Assert.False(empty.IsCompleted);
        // A WhenEmpty observed after deadline drop still waits until Close().
        Assert.False(h.Queue.WhenEmpty().IsCompleted);
        h.Queue.Close();
        Assert.True(empty.IsCompleted);
        Assert.Equal(["shutdown/drop:corr-1"], h.Log.Errors);
    }

    [Fact]
    public void Mid_round_shutdown_deadline_stops_submitting_and_drops_remaining_replies()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        h.Submit("a", 2);
        h.Gate.LimitDeadline(
            h.Clock.GetElapsedTime(0, h.Clock.GetTimestamp()) + 5 * Second,
            h.Clock
        );
        h.Clock.AdvanceMonotonic(5 * Second - Millisecond);
        var sent = 0;
        h.Router.Answer = (_, _) =>
        {
            sent++;
            h.Clock.AdvanceMonotonic(Millisecond);
            return Sent;
        };

        h.Queue.Retry();

        Assert.Equal(1, sent);
        Assert.Equal(["corr-1"], h.Router.TakenBy("a"));
        Assert.Equal(["shutdown/drop:corr-2"], h.Log.Errors);
        Assert.False(h.Queue.HasWaiting);
        Assert.False(h.Queue.WhenEmpty().IsCompleted);
        h.Queue.Close();
        Assert.True(h.Queue.WhenEmpty().IsCompleted);
    }

    [Fact]
    public void Shutdown_deadline_expiring_during_replace_stops_before_resubmit()
    {
        var clock = new SequenceTimeProvider(TimeSpan.FromMilliseconds(1));
        var h = new Harness(clock: clock);
        h.Router.Answer = static (_, _) => NoRoom;
        // Request deadline (+3s - 1ms) + 2s clock margin => ExpiresAt = +4999ms; shutdown deadline = +5000ms.
        h.Submit("a", 1, deadlineIn: 3 * Second - Millisecond);
        h.Gate.LimitDeadline(clock.GetElapsedTime(0, clock.GetTimestamp()) + 5 * Second, clock);
        // Advance to 4998ms: roundStart < ExpiresAt so ReplaceExpiredReplies skips it.
        clock.AdvanceMonotonic(5 * Second - 2 * Millisecond);
        var submitsBeforeRetry = h.Router.Submits;
        h.Router.Answer = static (_, _) => Sent;
        // Retry() GetTimestamp sequence:
        // 1) Retry() entry Expired check (4998ms), 2) roundStart (4998ms),
        // 3) RetryStripe initial Expired check (4999ms -> not expired),
        // 4) per-reply ExpiresAt check (4999ms -> triggers ReplaceExpired),
        // 5) post-ReplaceExpired Expired check (5000ms -> expired before Resubmit).
        clock.ScheduleAfterCalls((call: 3, advance: Millisecond), (call: 5, advance: Millisecond));

        h.Queue.Retry();

        Assert.Equal(submitsBeforeRetry, h.Router.Submits);
        Assert.Empty(h.Router.TakenBy("a"));
        Assert.Contains("shutdown/drop:corr-1", h.Log.Errors);
        Assert.False(h.Queue.HasWaiting);
        Assert.False(h.Queue.WhenEmpty().IsCompleted);
        h.Queue.Close();
        Assert.True(h.Queue.WhenEmpty().IsCompleted);
    }

    [Fact]
    public void A_reply_added_on_another_stripe_during_a_round_waits_for_the_next_round()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        string? firstRid = null;
        string? laterRid = null;
        var firstStripe = int.MaxValue;
        var laterStripe = -1;
        for (
            var i = 0;
            i < 64 && (firstRid is null || laterRid is null || firstStripe >= laterStripe);
            i++
        )
        {
            var candidate = $"rid-{i}";
            var stripe = ZLinkClientServerReplyQueue.StripeIndexForTesting(
                RoutingId.From(candidate),
                1
            );
            if (stripe < firstStripe)
            {
                firstStripe = stripe;
                firstRid = candidate;
            }
            if (stripe > laterStripe)
            {
                laterStripe = stripe;
                laterRid = candidate;
            }
        }
        Assert.NotNull(firstRid);
        Assert.NotNull(laterRid);
        Assert.True(firstStripe < laterStripe);

        h.Submit(firstRid!, 1);
        var injected = false;
        var laterSubmits = 0;
        var laterRoutingId = RoutingId.From(laterRid!);
        h.Router.Answer = (rid, _) =>
        {
            if (rid == laterRoutingId)
            {
                laterSubmits++;
                // First submit queues corr-2 onto laterStripe during the active round;
                // any retry during the same round would be observed as laterSubmits > 1.
                return laterSubmits == 1 ? NoRoom : Sent;
            }
            if (!injected)
            {
                injected = true;
                h.Submit(laterRid!, 2);
            }
            return Sent;
        };

        h.Queue.Retry();

        Assert.Equal(["corr-1"], h.Router.TakenBy(firstRid!));
        Assert.Equal(1, laterSubmits);
        Assert.Empty(h.Router.TakenBy(laterRid!));
        Assert.Equal(1, h.Queue.WaitingReplies);

        h.Queue.Retry();
        Assert.Equal(2, laterSubmits);
        Assert.Equal(["corr-2"], h.Router.TakenBy(laterRid!));
        Assert.Equal(0, h.Queue.WaitingReplies);
    }

    [Fact]
    public void Non_progressing_round_waits_full_5ms_before_next_unwritable_retry()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);

        // First retry makes no progress: WantsWritable turns false and 5ms backoff starts.
        h.Queue.Retry();
        Assert.False(h.Queue.WantsWritable);
        var submitsAfterNoProgress = h.Router.Submits;
        h.Router.Answer = static (_, _) => Sent;

        // Incoming PollIn before 5ms elapses does not trigger a premature retry.
        h.Clock.AdvanceMonotonic(2 * Millisecond);
        Assert.Equal(3 * Millisecond, h.Queue.RetryDelay);
        h.Queue.RetryIfDue(writableReady: false);
        Assert.Equal(submitsAfterNoProgress, h.Router.Submits);
        Assert.True(h.Queue.HasWaiting);

        // Once 5ms elapse, RetryIfDue runs and sends the reply.
        h.Clock.AdvanceMonotonic(3 * Millisecond);
        Assert.Equal(TimeSpan.Zero, h.Queue.RetryDelay);
        h.Queue.RetryIfDue(writableReady: false);
        Assert.False(h.Queue.HasWaiting);
        Assert.Equal(["corr-1"], h.Router.TakenBy("a"));
    }

    [Fact]
    public void Writable_ready_retries_immediately_before_5ms_backoff_elapses()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);

        h.Queue.Retry();
        Assert.False(h.Queue.WantsWritable);
        h.Router.Answer = static (_, _) => Sent;

        h.Clock.AdvanceMonotonic(Millisecond);
        Assert.Equal(4 * Millisecond, h.Queue.RetryDelay);
        h.Queue.RetryIfDue(writableReady: true);
        Assert.False(h.Queue.HasWaiting);
        Assert.Equal(["corr-1"], h.Router.TakenBy("a"));
    }

    [Fact]
    public async Task WhenEmpty_completes_when_the_last_waiting_reply_has_left()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        h.Submit("b", 2);
        var empty = h.Queue.WhenEmpty();

        h.Router.Answer = static (rid, _) => rid == RoutingId.From("a") ? Sent : NoRoom;
        h.Queue.Retry();
        Assert.False(empty.IsCompleted);

        h.Router.Answer = static (_, _) => Sent;
        h.Queue.Retry();
        await empty.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.True(h.Queue.WhenEmpty().IsCompletedSuccessfully);
    }

    [Fact]
    public void A_submit_that_throws_leaves_no_reply_waiting()
    {
        var h = new Harness();
        var failure = new InvalidOperationException("submit");
        h.Router.Answer = (_, _) => throw failure;

        Assert.Same(failure, Assert.Throws<InvalidOperationException>(() => h.Submit("a", 1)));
        Assert.False(h.Queue.HasWaiting);

        // The count of job memory fails when the reply is about to wait.
        h.Router.Answer = static (_, _) => NoRoom;
        h.Memory.AddFailure = failure;
        Assert.Same(failure, Assert.Throws<InvalidOperationException>(() => h.Submit("a", 2)));

        Assert.False(h.Queue.HasWaiting);
        Assert.Equal(Timeout.InfiniteTimeSpan, h.Queue.RetryDelay);
        Assert.Equal(0, h.Wakes);
        Assert.Equal(0, h.Memory.Bytes);
        h.Memory.AddFailure = null;
        h.Router.Answer = static (_, _) => Sent;
        Assert.Null(h.Submit("a", 3));
        Assert.Equal(["corr-3"], h.Router.Taken);
    }

    [Fact]
    public void A_waiting_reply_that_throws_on_its_next_submit_is_answered_with_an_error()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit("a", 1);
        h.Submit("a", 2);
        h.Router.Answer = static (_, reply) =>
            reply == "corr-1" ? throw new InvalidOperationException("submit") : Sent;

        h.Queue.Retry();

        Assert.Equal([Error(ZLinkFrameworkErrorKind.InternalFailure, 1), "corr-2"], h.Router.Taken);
        Assert.Equal(["reply_path_missing/reply_error:corr-1"], h.Log.Errors);
        Assert.False(h.Queue.HasWaiting);
    }

    [Fact]
    public void Waiting_replies_are_counted_as_job_memory_until_they_leave()
    {
        var h = new Harness();
        h.Router.Answer = static (_, _) => NoRoom;
        h.Submit(h.Request("a", 1, deadlineIn: Second), padding: 6000);
        h.Submit(h.Request("a", 2), padding: 1000);
        h.Submit(h.Request("b", 3), padding: 2000);
        Assert.True(h.Sizes["corr-1"] > 6000);
        Assert.Equal(h.Sizes["corr-1"] + h.Sizes["corr-2"] + h.Sizes["corr-3"], h.Memory.Bytes);
        Assert.Equal(3, h.Queue.WaitingReplies);

        // The error that replaces a reply is counted in its place.
        h.Clock.AdvanceMonotonic(3 * Second);
        h.Queue.Retry();
        var replaced = h.Router.Sizes[Error(ZLinkFrameworkErrorKind.DeadlineExceeded, 1)];
        Assert.True(replaced < 6000);
        Assert.Equal(replaced + h.Sizes["corr-2"] + h.Sizes["corr-3"], h.Memory.Bytes);

        h.Router.Answer = static (rid, _) => rid == RoutingId.From("a") ? Sent : NoRoom;
        h.Queue.Retry();
        Assert.Equal(h.Sizes["corr-3"], h.Memory.Bytes);
        Assert.Equal(1, h.Queue.WaitingReplies);

        h.Queue.Close();
        Assert.Equal(0, h.Memory.Bytes);
        Assert.Equal(0, h.Memory.Lowest);
        Assert.Equal(0, h.Queue.WaitingReplies);
    }

    [Fact]
    public void The_sent_record_of_a_waiting_reply_is_made_when_Core_takes_it()
    {
        var h = new Harness(ZLinkDiagnosticsLevel.Normal);
        h.Router.Answer = static (_, _) => NoRoom;
        var sent = h.Submit("a", 1)!;
        var dropped = h.Submit("a", 2)!;
        var waiting = h.Submit("b", 3)!;
        sent.RecordWhenSent(Scope(1), h.Errors);
        dropped.RecordWhenSent(Scope(2), h.Errors);
        waiting.RecordWhenSent(Scope(3), h.Errors);
        Assert.Empty(h.Log.Flows);

        h.Router.Answer = static (rid, reply) =>
            reply == "corr-1" ? Sent
            : rid == RoutingId.From("a") ? ZLinkReplySubmitResult.ConnectionEnded
            : NoRoom;
        h.Queue.Retry();
        Assert.Equal(["replied:corr-1"], h.Log.Flows);

        // A reply that was dropped has its drop record and no sent record.
        h.Queue.Close();
        Assert.Equal(["replied:corr-1"], h.Log.Flows);
        Assert.Equal(["stale_target/drop:corr-2", "shutdown/drop:corr-3"], h.Log.Errors);
    }

    [Fact]
    public void The_sent_record_of_a_reply_that_already_left_is_made_at_once()
    {
        var h = new Harness(ZLinkDiagnosticsLevel.Normal);
        h.Router.Answer = static (_, _) => NoRoom;
        var sent = h.Submit("a", 1)!;
        var dropped = h.Submit("b", 2)!;
        h.Router.Answer = static (rid, _) =>
            rid == RoutingId.From("a") ? Sent : ZLinkReplySubmitResult.ConnectionEnded;
        h.Queue.Retry();

        dropped.RecordWhenSent(Scope(2), h.Errors);
        Assert.Empty(h.Log.Flows);
        sent.RecordWhenSent(Scope(1), h.Errors);
        Assert.Equal(["replied:corr-1"], h.Log.Flows);
        Assert.Equal(["stale_target/drop:corr-2"], h.Log.Errors);
    }

    private static ZLinkDispatchFlowScope Scope(int id) =>
        new(
            ZLinkDispatchErrorSurface.Channel,
            false,
            ZLinkDispatchMessageKind.Request,
            "Ask",
            "work",
            correlationId: $"corr-{id}"
        );

    [Fact]
    public async Task Replies_made_on_many_threads_leave_once_and_in_order_for_each_connection()
    {
        const int connections = 8;
        const int replies = 400;
        var h = new Harness();
        var turn = 0;
        h.Router.Answer = (_, _) => Interlocked.Increment(ref turn) % 3 == 0 ? NoRoom : Sent;
        using var start = new ManualResetEventSlim();
        var submitted = Task.WhenAll(
            Enumerable
                .Range(0, connections)
                .Select(connection =>
                    Task.Run(() =>
                    {
                        start.Wait();
                        for (var id = 0; id < replies; id++)
                            h.Submit($"rid-{connection}", connection * 1000 + id);
                    })
                )
        );
        // One thread submits the waiting replies again, as the receive loop does.
        var retried = Task.Run(() =>
        {
            start.Wait();
            while (!submitted.IsCompleted || h.Queue.HasWaiting)
                h.Queue.Retry();
        });

        start.Set();
        await submitted.WaitAsync(TimeSpan.FromSeconds(60));
        await retried.WaitAsync(TimeSpan.FromSeconds(60));

        for (var connection = 0; connection < connections; connection++)
            Assert.Equal(
                Enumerable.Range(0, replies).Select(id => $"corr-{connection * 1000 + id}"),
                h.Router.TakenBy($"rid-{connection}")
            );
        Assert.Empty(h.Log.Errors);
        Assert.Equal(0, h.Memory.Bytes);
        Assert.Equal(0, h.Memory.Lowest);
    }

    [Fact]
    public async Task Every_reply_made_while_the_queue_closes_is_taken_once_or_recorded_once()
    {
        const int connections = 6;
        const int replies = 300;
        var h = new Harness();
        var turn = 0;
        h.Router.Answer = (_, _) => Interlocked.Increment(ref turn) % 2 == 0 ? NoRoom : Sent;
        using var start = new ManualResetEventSlim();
        var halfway = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var submitted = Task.WhenAll(
            Enumerable
                .Range(0, connections)
                .Select(connection =>
                    Task.Run(() =>
                    {
                        start.Wait();
                        for (var id = 0; id < replies; id++)
                        {
                            if (id == replies / 2)
                                halfway.TrySetResult();
                            h.Submit($"rid-{connection}", connection * 1000 + id);
                        }
                    })
                )
        );
        var closed = Task.Run(async () =>
        {
            await halfway.Task;
            h.Queue.Close();
        });
        var retried = Task.Run(() =>
        {
            start.Wait();
            while (!submitted.IsCompleted || !closed.IsCompleted)
                h.Queue.Retry();
        });

        start.Set();
        await submitted.WaitAsync(TimeSpan.FromSeconds(60));
        await closed.WaitAsync(TimeSpan.FromSeconds(60));
        await retried.WaitAsync(TimeSpan.FromSeconds(60));

        var dropped = h.Log.Errors;
        Assert.All(dropped, static record => Assert.StartsWith("shutdown/drop:", record));
        var ended = h
            .Router.Taken.Concat(dropped.Select(static record => record["shutdown/drop:".Length..]))
            .Order()
            .ToArray();
        Assert.Equal(
            Enumerable
                .Range(0, connections)
                .SelectMany(connection =>
                    Enumerable.Range(0, replies).Select(id => $"corr-{connection * 1000 + id}")
                )
                .Order(),
            ended
        );
        Assert.False(h.Queue.HasWaiting);
        Assert.Equal(0, h.Memory.Bytes);
    }

    private sealed record Padded(string Text);

    private sealed class SequenceTimeProvider(TimeSpan _) : TimeProvider
    {
        private readonly ControllableTimeProvider _inner = new();
        private (int Call, TimeSpan Advance)[] _schedule = [];
        private int _calls;

        public override long TimestampFrequency => _inner.TimestampFrequency;

        public override DateTimeOffset GetUtcNow() => _inner.GetUtcNow();

        internal void AdvanceMonotonic(TimeSpan delta) => _inner.AdvanceMonotonic(delta);

        internal void ScheduleAfterCalls(params (int call, TimeSpan advance)[] schedule)
        {
            _calls = 0;
            _schedule = schedule;
        }

        public override long GetTimestamp()
        {
            if (_schedule.Length > 0)
            {
                var call = Interlocked.Increment(ref _calls);
                foreach (var entry in _schedule)
                    if (entry.Call == call)
                        _inner.AdvanceMonotonic(entry.Advance);
            }
            return _inner.GetTimestamp();
        }
    }

    private sealed class Harness
    {
        internal readonly ControllableTimeProvider Clock = new();
        internal readonly TimeProvider Time;
        internal readonly FakeRouter Router = new();
        internal readonly ClientServerReplyRecordLog Log = new();
        internal readonly FakeMemory Memory = new();
        internal readonly ZLinkChannelReplyGate Gate = new();
        internal readonly ConcurrentDictionary<string, long> Sizes = new();
        internal readonly ConcurrentQueue<Exception> Failures = new();
        internal readonly ZLinkClientServerReplyQueue Queue;
        internal readonly ZLinkDispatchErrorReporter Errors;
        private readonly ZLinkCodecRegistryBuilder _codecs;
        private int _wakes;

        internal Harness(
            ZLinkDiagnosticsLevel level = ZLinkDiagnosticsLevel.Errors,
            TimeProvider? clock = null
        )
        {
            Time = clock ?? Clock;
            var registration = new ZLinkFrameworkRegistration();
            registration.DispatchOptions.Diagnostics.SetLevel(level);
            _codecs = registration.Codecs;
            Errors = new ZLinkDispatchErrorReporter(registration.DispatchOptions, Log);
            Queue = new ZLinkClientServerReplyQueue(
                "work",
                Router,
                _codecs,
                Errors,
                Log,
                Time,
                Memory,
                "server",
                Gate
            );
            Queue.Attach(() => Interlocked.Increment(ref _wakes), Failures.Enqueue);
        }

        internal int Wakes => Volatile.Read(ref _wakes);

        internal ZLinkClientServerReplyRequest Request(
            string rid,
            int id,
            ulong generation = 1,
            TimeSpan? deadlineIn = null,
            string? deadlineText = null
        )
        {
            var receivedAt = Time.GetUtcNow();
            return new ZLinkClientServerReplyRequest(
                RoutingId.From(rid),
                null,
                generation,
                new ZLinkEnvelopeHeader(
                    ZLinkMessageKind.Request,
                    "work",
                    "Ask",
                    ZLinkEnvelopeCodec.DefaultContentType,
                    $"corr-{id}",
                    deadlineIn is { } left ? receivedAt + left : null,
                    null,
                    null,
                    null
                )
                {
                    DeadlineText = deadlineText,
                },
                receivedAt,
                Time.GetTimestamp()
            );
        }

        internal ZLinkWaitingReply? Submit(ZLinkClientServerReplyRequest request, int padding = 0)
        {
            var message = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                new ZLinkEnvelopeHeader(
                    ZLinkMessageKind.Response,
                    "work",
                    "Ask",
                    ZLinkEnvelopeCodec.DefaultContentType,
                    request.Header.CorrelationId,
                    null,
                    null,
                    null,
                    null
                ),
                padding == 0 ? null : new Padded(new string('x', padding)),
                padding == 0 ? null : typeof(Padded),
                _codecs
            );
            Sizes[request.Header.CorrelationId!] = message.Size;
            return Queue.Submit(request, message);
        }

        internal ZLinkWaitingReply? Submit(
            string rid,
            int id,
            ulong generation = 1,
            TimeSpan? deadlineIn = null
        ) => Submit(Request(rid, id, generation, deadlineIn));
    }

    /// <summary>Takes or refuses each reply as the test says, and names what it took.</summary>
    private sealed class FakeRouter : IZLinkClientServerReplyRouter
    {
        private readonly object _gate = new();
        private readonly List<(RoutingId Rid, string Reply)> _taken = [];
        private int _submits;
        internal readonly List<(RoutingId Rid, ulong Generation)> Disconnects = [];
        internal readonly ConcurrentDictionary<string, long> Sizes = new();
        internal Func<RoutingId, string, ZLinkReplySubmitResult> Answer = static (_, _) => Sent;
        internal Func<bool> Disconnect = static () => true;

        internal int Submits => Volatile.Read(ref _submits);

        internal IReadOnlyList<string> Taken
        {
            get
            {
                lock (_gate)
                    return _taken.Select(static taken => taken.Reply).ToArray();
            }
        }

        internal IReadOnlyList<string> TakenBy(string rid)
        {
            var routingId = RoutingId.From(rid);
            lock (_gate)
                return _taken
                    .Where(taken => taken.Rid == routingId)
                    .Select(static taken => taken.Reply)
                    .ToArray();
        }

        public ZLinkReplySubmitResult Reply(
            RoutingId routingId,
            ReplyToken? replyToken,
            Message message,
            out Exception? error
        )
        {
            Interlocked.Increment(ref _submits);
            var header = ZLinkEnvelopeCodec.DecodeHeader(
                ZLinkEnvelopeCodec.DecodeChannelRecord(message),
                validateFlow: false
            );
            var reply =
                header.Kind == ZLinkMessageKind.Error
                    ? $"{header.ErrorCode}:{header.CorrelationId}"
                    : header.CorrelationId!;
            Sizes[reply] = message.Size;
            var result = Answer(routingId, reply);
            error = result == Sent ? null : new InvalidOperationException(result.ToString());
            if (result == Sent)
                lock (_gate)
                    _taken.Add((routingId, reply));
            return result;
        }

        public bool DisconnectRoute(RoutingId routingId, ulong routeGeneration)
        {
            Disconnects.Add((routingId, routeGeneration));
            return Disconnect();
        }
    }

    private sealed class FakeMemory : IZLinkClientServerReplyMemory
    {
        private long _bytes;
        private long _lowest;
        private int _adds;
        internal Exception? AddFailure;

        internal long Bytes => Interlocked.Read(ref _bytes);
        internal long Lowest => Interlocked.Read(ref _lowest);
        internal int Adds => Volatile.Read(ref _adds);

        public void AddReplyMemory(long payloadBytes)
        {
            if (AddFailure is { } failure)
                throw failure;
            Interlocked.Increment(ref _adds);
            Interlocked.Add(ref _bytes, payloadBytes);
        }

        public void ReleaseReplyMemory(long payloadBytes)
        {
            var bytes = Interlocked.Add(ref _bytes, -payloadBytes);
            long lowest;
            while (bytes < (lowest = Interlocked.Read(ref _lowest)))
                Interlocked.CompareExchange(ref _lowest, bytes, lowest);
        }
    }
}
