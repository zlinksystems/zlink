/* SPDX-License-Identifier: MPL-2.0 */
#include "completion_native_fixture.hpp"

void test_queued_send_and_request ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;
    const auto target = zlink::routing_id_t::from ("peer");
    auto send = fixture.socket.send (target).message (zlink::message_t::from ("send")).async ();
    auto request = fixture.socket.request (target)
                     .message (zlink::message_t::from ("request"))
                     .timeout (std::chrono::seconds (5))
                     .async ();
    auto send_wait = std::move (send.admitted).operator co_await ();
    auto request_wait = std::move (request.reply).operator co_await ();
    fixture.writable (0, "peer");
    fixture.writable (1, "peer");
    fixture.events.clear ();
    assert (fixture.owner->drain () == 2);
    const std::vector<std::string> expected = {"recv:1", "recv:2", "NO_DATA", "submit:send",
                                               "submit:request"};
    assert (fixture.events == expected);
    assert (send_wait.await_ready ());
    send_wait.await_resume ();
    // A completion produced by resubmission belongs to the next drain.
    assert (!request_wait.await_ready ());
    assert (fixture.owner->drain () == 1);
    assert (request_wait.await_ready ());
    assert (request_wait.await_resume ().empty ());
}

void test_writable_before_send_registration ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;
    std::promise<void> received;
    auto received_future = received.get_future ();
    std::promise<void> at_no_data;
    auto at_no_data_future = at_no_data.get_future ();
    std::promise<void> allow_no_data;
    auto allow_no_data_future = allow_no_data.get_future ();
    unsigned receives = 0;
    fixture.before_recv = [&] {
        if (++receives == 2) {
            at_no_data.set_value ();
            assert (allow_no_data_future.wait_for (std::chrono::seconds (5))
                    == std::future_status::ready);
        }
    };
    fixture.after_recv = [&] { received.set_value (); };
    std::thread drain;
    fixture.first_submit = [&] {
        fixture.writable (0, "peer");
        drain = std::thread ([&] { assert (fixture.owner->drain () == 1); });
        assert (received_future.wait_for (std::chrono::seconds (5)) == std::future_status::ready);
        assert (at_no_data_future.wait_for (std::chrono::milliseconds (50))
                == std::future_status::timeout);
    };
    auto send = fixture.socket.send (zlink::routing_id_t::from ("peer"))
                  .message (zlink::message_t::from ("early-send"))
                  .async ();
    auto wait = std::move (send.admitted).operator co_await ();
    assert (at_no_data_future.wait_for (std::chrono::seconds (5)) == std::future_status::ready);
    assert (!wait.await_ready ());
    assert (fixture.attempts.size () == 1);
    allow_no_data.set_value ();
    drain.join ();
    assert (wait.await_ready ());
    wait.await_resume ();
    const std::vector<std::string> expected = {"submit:early-send", "recv:1", "NO_DATA",
                                               "submit:early-send"};
    assert (fixture.events == expected);
}

void test_late_writable_after_send_registration_failure ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;
    fixture.owner->release_public (&fixture);
    const auto target = zlink::routing_id_t::from ("peer");
    auto message = zlink::message_t::from ("registration-failed");
    try {
        (void) fixture.socket.send (target).message (message).async ();
        assert (false && "backpressured SEND without a completion owner must fail");
    }
    catch (const zlink::submit_error_t &failure) {
        assert (failure.result () == zlink::submit_result_t::invalid_state);
        assert (failure.internal_errno () == EBUSY);
    }
    assert (message.valid ());
    assert (fixture.attempts.size () == 1);
    assert (fixture.attempts.front ().token != 0);

    zlink::poller_t replacement;
    replacement.add (fixture.socket, zlink::poll_event_flag_t::pollcompletion, 1);
    fixture.writable (0, "peer");
    auto drained = std::async (std::launch::async, [&] { return fixture.owner->drain (); });
    assert (drained.wait_for (std::chrono::seconds (1)) == std::future_status::ready
            && "late WRITABLE waited for a SEND whose registration failed");
    assert (drained.get () == 1);
    assert (fixture.attempts.size () == 1);
    const std::vector<std::string> expected = {"submit:registration-failed", "recv:1", "NO_DATA"};
    assert (fixture.events == expected);
}

void test_single_consumer_handoff ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;
    std::promise<void> entered, release;
    auto entered_future = entered.get_future ();
    auto release_future = release.get_future ();
    std::atomic_int calls{};
    fixture.after_no_data = [&] {
        if (++calls == 1) {
            entered.set_value ();
            assert (release_future.wait_for (std::chrono::seconds (5))
                    == std::future_status::ready);
        }
    };
    std::thread consumer ([&] { assert (fixture.owner->drain () == 0); });
    assert (entered_future.wait_for (std::chrono::seconds (5)) == std::future_status::ready);
    auto submit = std::async (std::launch::async, [&] {
        auto send = fixture.socket.send (zlink::routing_id_t::from ("peer"))
                      .message (zlink::message_t::from ("handoff"))
                      .async ();
        assert (fixture.owner->drain () == 0);
        return send;
    });
    assert (submit.wait_for (std::chrono::seconds (2)) == std::future_status::ready);
    assert (calls == 1 && "only the current consumer may receive");
    auto send = submit.get ();
    // The current consumer has observed NO_DATA but has not yet returned.
    fixture.writable (0, "peer");
    release.set_value ();
    consumer.join ();
    assert (fixture.owner->drain () == 1);
    auto wait = std::move (send.admitted).operator co_await ();
    assert (wait.await_ready ());
    wait.await_resume ();
}

void test_early_request_waits_for_admission ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;
    std::promise<void> received;
    auto received_future = received.get_future ();
    std::future<size_t> drain;
    fixture.after_recv = [&] {
        if (fixture.attempts.size () == 1)
            received.set_value ();
    };
    fixture.first_submit = [&] {
        fixture.writable (0, "peer");
        drain = std::async (std::launch::async, [&] { return fixture.owner->drain (); });
        assert (received_future.wait_for (std::chrono::seconds (5)) == std::future_status::ready);
        assert (drain.wait_for (std::chrono::milliseconds (50)) == std::future_status::timeout);
    };
    auto request = fixture.socket.request (zlink::routing_id_t::from ("peer"))
                     .message (zlink::message_t::from ("early-request"))
                     .async ();
    assert (request.result == ZLINK_SUBMIT_BACKPRESSURED);
    assert (drain.get () == 1);
    auto admitted = std::move (request.admitted).operator co_await ();
    auto reply = std::move (request.reply).operator co_await ();
    assert (admitted.await_ready () && !reply.await_ready ());
    admitted.await_resume ();
    assert (fixture.owner->drain () == 1);
    assert (reply.await_ready () && reply.await_resume ().empty ());
}

void test_close_before_publication ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;
    std::promise<void> entered, release;
    auto entered_future = entered.get_future ();
    auto release_future = release.get_future ();
    fixture.first_submit = [&] {
        entered.set_value ();
        assert (release_future.wait_for (std::chrono::seconds (5)) == std::future_status::ready);
    };
    auto request = std::async (std::launch::async, [&] {
        return fixture.socket.request (zlink::routing_id_t::from ("peer"))
          .message (zlink::message_t::from ("closing"))
          .async ();
    });
    assert (entered_future.wait_for (std::chrono::seconds (5)) == std::future_status::ready);
    fixture.owner->shutdown ();
    release.set_value ();
    auto result = request.get ();
    auto admitted = std::move (result.admitted).operator co_await ();
    auto reply = std::move (result.reply).operator co_await ();
    const auto terminated = [] (auto &wait) {
        assert (wait.await_ready ());
        try {
            wait.await_resume ();
            assert (false);
        }
        catch (const zlink::submit_error_t &error) {
            assert (error.result () == zlink::submit_result_t::terminated);
        }
    };
    terminated (admitted);
    terminated (reply);
}

void test_colliding_registrations ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;
    const auto target = zlink::routing_id_t::from ("peer");
    std::vector<zlink::send_submission_t> sends;
    for (size_t i = 0; i < 130; ++i)
        sends.push_back (
          fixture.socket.send (target).message (zlink::message_t::from ("collision")).async ());
    for (size_t i = sends.size (); i > 0; --i)
        fixture.writable (i - 1, "peer");
    assert (fixture.owner->drain () == sends.size ());
    for (auto &send : sends) {
        auto wait = std::move (send.admitted).operator co_await ();
        assert (wait.await_ready ());
        wait.await_resume ();
    }
    assert (fixture.attempts.size () == sends.size () * 2);
    for (const auto &attempt : fixture.attempts)
        assert (!fixture.owner->find (attempt.context));
}

int main ()
{
    test_colliding_registrations ();
    test_early_request_waits_for_admission ();
    test_close_before_publication ();
    test_single_consumer_handoff ();
    test_queued_send_and_request ();
    test_writable_before_send_registration ();
    test_late_writable_after_send_registration_failure ();
}
