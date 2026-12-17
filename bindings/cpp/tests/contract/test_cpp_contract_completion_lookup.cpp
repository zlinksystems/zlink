/* SPDX-License-Identifier: MPL-2.0 */
#include "allocation_counter.hpp"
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

thread_local size_t fail_allocation_on_call = 0;
thread_local size_t allocation_call_index = 0;

void maybe_fail_allocation (std::size_t)
{
    if (fail_allocation_on_call && ++allocation_call_index == fail_allocation_on_call)
        throw std::bad_alloc ();
}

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
// the same operation, must not match or block the operation that reuses the
// slot. Removing generation comparison in find() fails both the direct lookup
// check and the unpublished-slot drain check below.
void test_late_and_duplicate_reply_after_slot_reuse ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;
    auto first = admitted_request (fixture, "first");
    assert (fixture.owner->drain () == 1);
    assert (resume (*first.wait).empty ());
    void *const first_context = fixture.attempts[first.attempt].context;
    assert (!fixture.owner->find (first_context));

    // The first operation's slot is free again and the next one takes it.
    auto second = admitted_request (fixture, "second");
    void *const second_context = fixture.attempts[second.attempt].context;
    assert (second_context != first_context);
    unsigned first_seg = 0, second_seg = 0;
    uint32_t first_off = 0, second_off = 0;
    using codec_t = zlink::detail::slot_key_codec_t<uintptr_t>;
    assert (codec_t::decode (reinterpret_cast<uintptr_t> (first_context), codec_t::segment_count,
                             first_seg, first_off));
    assert (codec_t::decode (reinterpret_cast<uintptr_t> (second_context), codec_t::segment_count,
                             second_seg, second_off));
    assert (first_seg == second_seg && first_off == second_off);
    // Direct lookup with the retired context must not match or retire second.
    assert (!fixture.owner->find (first_context));
    assert (!fixture.owner->find (first_context, true));
    assert (fixture.owner->find (second_context));

    fixture.completions.push_front (reply_of (fixture, first.attempt));
    fixture.completions.push_front (reply_of (fixture, first.attempt));
    // Two stale replies, then the second operation's own reply.
    assert (fixture.owner->drain () == 3);
    assert (resume (*second.wait).empty ());
    assert (!fixture.owner->find (second_context));

    // A stale completion for a reused slot must not stall drain() on join()
    // while a new registration on the same slot has not been published yet.
    auto holder = admitted_request (fixture, "holder");
    fixture.completions.clear ();
    auto other = admitted_request (fixture, "other");
    fixture.completions.clear ();
    fixture.completions.push_back (reply_of (fixture, holder.attempt));
    assert (fixture.owner->drain () == 1);
    assert (resume (*holder.wait).empty ());
    void *const holder_context = fixture.attempts[holder.attempt].context;

    owner_t::registration_t unpublished (*fixture.owner);
    unsigned holder_seg = 0, unpub_seg = 0;
    uint32_t holder_off = 0, unpub_off = 0;
    assert (codec_t::decode (reinterpret_cast<uintptr_t> (holder_context), codec_t::segment_count,
                             holder_seg, holder_off));
    assert (codec_t::decode (reinterpret_cast<uintptr_t> (unpublished.context ()),
                             codec_t::segment_count, unpub_seg, unpub_off));
    assert (holder_seg == unpub_seg && holder_off == unpub_off);
    assert (unpublished.context () != holder_context);

    fixture.completions.push_back (reply_of (fixture, holder.attempt));
    fixture.completions.push_back (reply_of (fixture, other.attempt));
    std::atomic<bool> drained{false};
    std::atomic<size_t> drained_count{0};
    std::thread drainer ([&] {
        drained_count.store (fixture.owner->drain ());
        drained.store (true);
    });
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::milliseconds (500);
    while (!drained.load () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    const bool finished_without_publish = drained.load ();
    unpublished.publish ({});
    drainer.join ();
    assert (finished_without_publish);
    assert (drained_count.load () == 2);
    assert (resume (*other.wait).empty ());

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

// Threads that register and retire operations across multiple segments at the
// same time never share a slot: each lookup returns the thread's own entry.
void test_concurrent_registration_never_shares_slot ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;
    auto &owner = *fixture.owner;
    std::atomic<unsigned> mismatches{};
    std::atomic<unsigned> max_segment_seen{};
    std::atomic<bool> go{false};
    using codec_t = zlink::detail::slot_key_codec_t<uintptr_t>;
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; ++t) {
        threads.emplace_back ([&] {
            std::vector<std::pair<void *, std::shared_ptr<entry_t>>> held;
            held.reserve (128);
            while (!go.load (std::memory_order_acquire)) {
            }
            for (int round = 0; round < 120; ++round) {
                const size_t batch = 96 + static_cast<size_t> (round % 33);
                for (size_t i = 0; i < batch; ++i) {
                    auto entry = idle_entry ();
                    void *const ctx = publish (owner, entry);
                    unsigned seg = 0;
                    uint32_t off = 0;
                    if (!codec_t::decode (reinterpret_cast<uintptr_t> (ctx), codec_t::segment_count,
                                          seg, off)) {
                        ++mismatches;
                    } else {
                        unsigned prev = max_segment_seen.load (std::memory_order_relaxed);
                        while (seg > prev && !max_segment_seen.compare_exchange_weak (prev, seg)) {
                        }
                    }
                    held.emplace_back (ctx, std::move (entry));
                }
                for (auto &[context, mine] : held) {
                    if (owner.find (context) != mine || owner.find (context, true) != mine
                        || owner.find (context))
                        ++mismatches;
                }
                held.clear ();
            }
        });
    }
    go.store (true, std::memory_order_release);
    for (auto &thread : threads)
        thread.join ();
    assert (mismatches.load () == 0);
    // 4 threads * >=96 slots = >=384 concurrent slots, crossing segments 0 (64), 1 (128), 2 (256).
    assert (max_segment_seen.load () >= 2);
}

// Failing segment allocation must not lose slot indices: once allocation
// succeeds, all 64 slots of the first segment remain usable with no extra
// segment growth.
void test_segment_allocation_failure_leaks_no_slots ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;

    std::vector<std::shared_ptr<entry_t>> entries;
    entries.reserve (64);
    for (size_t i = 0; i < 64; ++i)
        entries.push_back (idle_entry ());

    // Fail each allocation site (segment_t, slots[], bitmap[]) in turn.
    for (size_t fail_at = 1; fail_at <= 3; ++fail_at) {
        owner_t owner (fixture.owner->socket_handle (), 1);
        allocation_call_index = 0;
        fail_allocation_on_call = fail_at;
        on_allocation = maybe_fail_allocation;
        bool threw = false;
        try {
            owner_t::registration_t reg (owner);
        }
        catch (const std::bad_alloc &) {
            threw = true;
        }
        on_allocation = nullptr;
        fail_allocation_on_call = 0;
        assert (threw);

        // First successful registration creates segment 0.
        std::vector<void *> contexts;
        contexts.reserve (64);
        contexts.push_back (publish (owner, entries[0]));

        // The remaining 63 slots of segment 0 must be usable with 0 allocations.
        allocation_count.store (0, std::memory_order_relaxed);
        count_allocations.store (true, std::memory_order_relaxed);
        for (size_t i = 1; i < 64; ++i)
            contexts.push_back (publish (owner, entries[i]));
        count_allocations.store (false, std::memory_order_relaxed);
        assert (allocation_count.load (std::memory_order_relaxed) == 0);

        // Capacity of 1 segment is 64: the 65th concurrent slot must fail with ENOMEM.
        bool got_enomem = false;
        try {
            owner_t::registration_t overflow (owner);
        }
        catch (const zlink::submit_error_t &error) {
            got_enomem = error.result () == zlink::submit_result_t::out_of_memory
                         && error.internal_errno () == ENOMEM;
        }
        assert (got_enomem);

        for (size_t i = 0; i < 64; ++i) {
            assert (owner.find (contexts[i], true) == entries[i]);
            assert (!owner.find (contexts[i]));
        }
    }
}

// When total live+reserving threads never exceed capacity, reserve() must
// never fail with spurious ENOMEM across concurrent releases and growth.
void test_capacity_boundary_no_spurious_enomem ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;

    for (unsigned segments : {1u, 2u}) {
        const size_t limit = zlink::detail::slot_key_codec_t<uintptr_t>::slot_limit (segments);
        constexpr size_t workers = 4;
        const size_t held_count = limit - workers;

        for (int round = 0; round < 30; ++round) {
            owner_t owner (fixture.owner->socket_handle (), segments);
            std::vector<std::shared_ptr<entry_t>> held_entries;
            std::vector<void *> held_contexts;
            held_entries.reserve (held_count);
            held_contexts.reserve (held_count);
            for (size_t i = 0; i < held_count; ++i) {
                held_entries.push_back (idle_entry ());
                held_contexts.push_back (publish (owner, held_entries.back ()));
            }

            std::atomic<unsigned> spurious_enomem{};
            std::atomic<unsigned> mismatches{};
            std::atomic<bool> go{false};
            std::vector<std::thread> threads;
            for (size_t t = 0; t < workers; ++t) {
                threads.emplace_back ([&] {
                    auto mine = idle_entry ();
                    while (!go.load (std::memory_order_acquire)) {
                    }
                    for (int i = 0; i < 300; ++i) {
                        try {
                            void *const ctx = publish (owner, mine);
                            if (owner.find (ctx) != mine || owner.find (ctx, true) != mine
                                || owner.find (ctx))
                                ++mismatches;
                        }
                        catch (const zlink::submit_error_t &error) {
                            if (error.result () == zlink::submit_result_t::out_of_memory)
                                ++spurious_enomem;
                            else
                                ++mismatches;
                        }
                    }
                });
            }
            go.store (true, std::memory_order_release);
            for (auto &thread : threads)
                thread.join ();
            assert (spurious_enomem.load () == 0);
            assert (mismatches.load () == 0);

            for (size_t i = 0; i < held_count; ++i)
                assert (owner.find (held_contexts[i], true) == held_entries[i]);
        }
    }
}

// Verify 32-bit and 64-bit key codec geometry: segment 0 on 32-bit has 22
// generation bits (>4M reuses before repeat) and every segment has >4095.
void test_key_codec_32bit_and_64bit_geometry ()
{
    using codec32 = zlink::detail::slot_key_codec_t<uint32_t>;
    static_assert (codec32::slot_limit (codec32::segment_count) >= 65472);
    static_assert (codec32::gen_mask (0) == ((uint32_t{1} << 22) - 1));
    static_assert (codec32::gen_mask (codec32::segment_count - 1) >= 8191);

    // Segment 0 slot 0 must not repeat its 32-bit key across 100,000 reuses
    // (previously wrapped at 4,095 on 32-bit).
    uint32_t gen = codec32::next_generation (0, 0);
    const uint32_t first_key = codec32::encode (gen, 0, 0);
    assert (first_key != 0);
    for (uint32_t reuse = 1; reuse <= 100000; ++reuse) {
        gen = codec32::next_generation (gen, 0);
        const uint32_t key = codec32::encode (gen, 0, 0);
        assert (key != 0 && key != first_key);
        unsigned seg = 99;
        uint32_t off = 99;
        assert (codec32::decode (key, codec32::segment_count, seg, off));
        assert (seg == 0 && off == 0);
    }

    // Round-trip every 32-bit segment's boundary offsets and generations.
    for (unsigned s = 0; s < codec32::segment_count; ++s) {
        const uint32_t size = codec32::first_segment << s;
        const uint32_t max_gen = codec32::gen_mask (s);
        assert (max_gen >= 8191);
        for (uint32_t off : {uint32_t{0}, size - 1}) {
            for (uint32_t g : {uint32_t{1}, max_gen}) {
                const uint32_t key = codec32::encode (g, s, off);
                assert (key != 0);
                unsigned decoded_seg = 99;
                uint32_t decoded_off = 99;
                assert (codec32::decode (key, codec32::segment_count, decoded_seg, decoded_off));
                assert (decoded_seg == s && decoded_off == off);
            }
        }
        assert (codec32::next_generation (max_gen, s) == 1);
    }

    unsigned seg = 0;
    uint32_t off = 0;
    assert (!codec32::decode (0, codec32::segment_count, seg, off));
    assert (!codec32::decode (codec32::encode (0, 0, 1), codec32::segment_count, seg, off));
    assert (!codec32::decode (codec32::encode (1, codec32::segment_count, 0),
                              codec32::segment_count, seg, off));

    using codec64 = zlink::detail::slot_key_codec_t<uint64_t>;
    static_assert (codec64::gen_mask (0) == ((uint64_t{1} << 53) - 1));
    static_assert (codec64::gen_mask (codec64::segment_count - 1) == ((uint64_t{1} << 35) - 1));
    for (unsigned s = 0; s < codec64::segment_count; ++s) {
        const uint32_t off_last = (codec64::first_segment << s) - 1;
        const uint64_t key = codec64::encode (codec64::gen_mask (s), s, off_last);
        unsigned ds = 99;
        uint32_t doff = 99;
        assert (codec64::decode (key, codec64::segment_count, ds, doff));
        assert (ds == s && doff == off_last);
    }
}
} // namespace

int main ()
{
    test_late_and_duplicate_reply_after_slot_reuse ();
    test_many_outstanding_complete_once ();
    test_shutdown_finishes_outstanding_once ();
    test_concurrent_registration_never_shares_slot ();
    test_segment_allocation_failure_leaks_no_slots ();
    test_capacity_boundary_no_spurious_enomem ();
    test_key_codec_32bit_and_64bit_geometry ();
    test_lookup_cost_independent_of_outstanding ();
    return 0;
}
