/* SPDX-License-Identifier: MPL-2.0 */
#include "completion_native_fixture.hpp"
#include <Runtime/Messaging/operation_state.hpp>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <optional>
#include <thread>

namespace
{
using owner_t = zlink::detail::completion_owner_t;
using entry_t = zlink::detail::completion_entry_t;
using reply_state_t = zlink::detail::async_operation_state_t<std::vector<zlink::message_t>>;
using reply_wait_t = decltype (std::declval<zlink::async_result_t<std::vector<zlink::message_t>>> ()
                                 .operator co_await ());

std::shared_ptr<entry_t> idle_entry ()
{
    return std::make_shared<entry_t> (static_cast<reply_state_t *> (nullptr));
}

void *publish (owner_t &owner_, const std::shared_ptr<entry_t> &entry_)
{
    owner_t::registration_t registration (owner_);
    void *const context = registration.context ();
    registration.publish (entry_);
    return context;
}

// Nanoseconds for one completion lookup while `outstanding_` operations are
// registered. Every registered context is looked up in turn.
double lookup_ns (owner_t &owner_, size_t outstanding_)
{
    std::vector<std::shared_ptr<entry_t>> entries;
    std::vector<void *> contexts;
    for (size_t i = 0; i < outstanding_; ++i) {
        entries.push_back (idle_entry ());
        contexts.push_back (publish (owner_, entries.back ()));
    }
    const size_t lookups = 1u << 18;
    double best = 1e300;
    for (int round = 0; round < 5; ++round) {
        size_t found = 0;
        const auto start = std::chrono::steady_clock::now ();
        for (size_t i = 0; i < lookups; ++i)
            found += owner_.find (contexts[i % outstanding_]) != nullptr;
        const auto elapsed = std::chrono::steady_clock::now () - start;
        assert (found == lookups);
        best =
          std::min (best, std::chrono::duration<double, std::nano> (elapsed).count () / lookups);
    }
    for (size_t i = 0; i < outstanding_; ++i) {
        assert (owner_.find (contexts[i], true) == entries[i]);
        assert (!owner_.find (contexts[i]));
    }
    return best;
}

// A completion is matched to its operation by the context Core returns. The
// cost of that match must not grow with the number of operations waiting.
void test_lookup_cost_independent_of_outstanding ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;
    const double few = lookup_ns (*fixture.owner, 64);
    const double many = lookup_ns (*fixture.owner, 16384);
    std::printf ("lookup ns: 64 outstanding %.1f, 16384 outstanding %.1f, ratio %.2f\n", few, many,
                 many / few);
    std::fflush (stdout);
    assert (many < few * 4);
}

std::vector<zlink::message_t> resume (reply_wait_t &wait_)
{
    assert (wait_.await_ready ());
    return wait_.await_resume ();
}

struct request_t
{
    zlink::request_submission_t submission;
    std::unique_ptr<reply_wait_t> wait;
    size_t attempt;
};

// Submits one request and lets the fixture admit it: the first native submit
// is backpressured, the WRITABLE retry is admitted and queues the reply.
request_t admitted_request (completion_test::fixture_t &fixture_, const std::string &payload_)
{
    auto submission = fixture_.socket.request (zlink::routing_id_t::from ("peer"))
                        .message (zlink::message_t::from (payload_))
                        .async ();
    auto wait = std::unique_ptr<reply_wait_t> (
      new reply_wait_t (std::move (submission.reply).operator co_await ()));
    const size_t attempt = fixture_.attempts.size () - 1;
    fixture_.writable (attempt, "peer");
    const auto queued = fixture_.completions.size ();
    assert (fixture_.owner->drain () == 1);
    assert (fixture_.completions.size () == queued);
    assert (fixture_.attempts.size () == attempt + 2);
    return {std::move (submission), std::move (wait), attempt + 1};
}

zlink_completion_t reply_of (const completion_test::fixture_t &fixture_, size_t attempt_)
{
    const auto &attempt = fixture_.attempts.at (attempt_);
    zlink_completion_t completion{};
    completion.struct_size = sizeof (completion);
    completion.kind = ZLINK_COMPLETION_REQUEST;
    completion.completion_id = attempt.token;
    completion.user_context = attempt.context;
    completion.request_result = ZLINK_REQUEST_OK;
    return completion;
}

// A reply that arrives after its operation finished, and a second reply for
// the same operation, must not reach the operation that reuses the slot.
void test_late_and_duplicate_reply_after_slot_reuse ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;
    auto first = admitted_request (fixture, "first");
    assert (fixture.owner->drain () == 1);
    assert (resume (*first.wait).empty ());
    void *const first_context = fixture.attempts[first.attempt].context;
    assert (!fixture.owner->find (first_context));

    // The first operation's storage is free again and the next one takes it.
    auto second = admitted_request (fixture, "second");
    void *const second_context = fixture.attempts[second.attempt].context;
    assert (second_context != first_context);
    assert (fixture.owner->find (second_context));
    fixture.completions.push_front (reply_of (fixture, first.attempt));
    fixture.completions.push_front (reply_of (fixture, first.attempt));
    // Two stale replies, then the second operation's own reply.
    assert (fixture.owner->drain () == 3);
    assert (resume (*second.wait).empty ());
    assert (!fixture.owner->find (second_context));

    // A duplicate after the second operation finished is closed and ignored.
    auto third = admitted_request (fixture, "third");
    fixture.completions.push_front (reply_of (fixture, second.attempt));
    assert (fixture.owner->drain () == 2);
    assert (resume (*third.wait).empty ());
}

// More waiting operations than any fixed table width, completed out of order
// with stale replies in between: every reply finishes its own operation once.
void test_many_outstanding_complete_once ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;
    constexpr size_t count = 300;
    std::vector<std::optional<request_t>> requests;
    for (size_t i = 0; i < count; ++i) {
        requests.emplace_back (admitted_request (fixture, "r" + std::to_string (i)));
        fixture.completions.clear ();
    }
    for (size_t round = 0; round < 3; ++round) {
        for (size_t i = round; i < count; i += 3) {
            const size_t attempt = requests[i]->attempt;
            fixture.completions.push_back (reply_of (fixture, attempt));
            fixture.completions.push_back (reply_of (fixture, attempt));
        }
        assert (fixture.owner->drain () > 0);
        for (size_t i = 0; i < count; ++i) {
            const bool done = i % 3 <= round;
            assert (requests[i]->wait->await_ready () == done);
        }
    }
    for (auto &request : requests)
        assert (resume (*request->wait).empty ());
    // A slot freed by these operations serves a new one without stale state.
    auto next = admitted_request (fixture, "next");
    fixture.completions.clear ();
    for (auto &request : requests)
        fixture.completions.push_back (reply_of (fixture, request->attempt));
    assert (!next.wait->await_ready ());
    fixture.completions.push_back (reply_of (fixture, next.attempt));
    assert (fixture.owner->drain () == count + 1);
    assert (resume (*next.wait).empty ());
}

// Close finishes every waiting operation once. Replies Core still returns
// afterwards are not consumed.
void test_shutdown_finishes_outstanding_once ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;
    std::vector<request_t> requests;
    for (size_t i = 0; i < 100; ++i) {
        requests.push_back (admitted_request (fixture, "s" + std::to_string (i)));
        fixture.completions.clear ();
    }
    fixture.owner->shutdown ();
    for (auto &request : requests) {
        assert (request.wait->await_ready ());
        bool failed = false;
        try {
            (void) request.wait->await_resume ();
        }
        catch (const zlink::request_error_t &error) {
            failed = error.result () == zlink::request_result_t::terminated;
        }
        assert (failed);
        fixture.completions.push_back (reply_of (fixture, request.attempt));
        assert (!fixture.owner->find (fixture.attempts[request.attempt].context));
    }
    assert (fixture.owner->drain () == 0);
}

// Threads that register and retire operations at the same time never share
// a slot: each lookup returns the thread's own operation until it retires.
void test_concurrent_registration_never_shares_slot ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;
    auto &owner = *fixture.owner;
    std::atomic<unsigned> mismatches{};
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; ++t) {
        threads.emplace_back ([&] {
            std::vector<std::pair<void *, std::shared_ptr<entry_t>>> held;
            for (int i = 0; i < 20000; ++i) {
                auto entry = idle_entry ();
                held.emplace_back (publish (owner, entry), entry);
                if (held.size () > static_cast<size_t> (i % 7)) {
                    for (auto &[context, mine] : held) {
                        if (owner.find (context) != mine || owner.find (context, true) != mine
                            || owner.find (context))
                            ++mismatches;
                    }
                    held.clear ();
                }
            }
            for (auto &[context, mine] : held)
                if (owner.find (context, true) != mine)
                    ++mismatches;
        });
    }
    for (auto &thread : threads)
        thread.join ();
    assert (mismatches.load () == 0);
}
} // namespace

int main ()
{
    test_late_and_duplicate_reply_after_slot_reuse ();
    test_many_outstanding_complete_once ();
    test_shutdown_finishes_outstanding_once ();
    test_concurrent_registration_never_shares_slot ();
    test_lookup_cost_independent_of_outstanding ();
    return 0;
}
