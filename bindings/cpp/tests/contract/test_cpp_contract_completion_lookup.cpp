/* SPDX-License-Identifier: MPL-2.0 */
#include "allocation_counter.hpp"
#include "completion_native_fixture.hpp"
#include <Runtime/Messaging/operation_state.hpp>

#include <algorithm>
#include <atomic>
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
std::atomic<bool> fail_all_allocations{false};

void maybe_fail_allocation (std::size_t)
{
    if (fail_all_allocations.load (std::memory_order_acquire))
        throw std::bad_alloc ();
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

entry_t *retire_entry (owner_t &owner_, void *context_)
{
    auto slot = owner_.find (context_);
    if (!slot)
        return nullptr;
    entry_t *const entry = slot.entry ();
    slot.retire ();
    return entry;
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
            found += static_cast<bool> (owner_.find (contexts[i % outstanding_]));
        const auto elapsed = std::chrono::steady_clock::now () - start;
        assert (found == lookups);
        best =
          std::min (best, std::chrono::duration<double, std::nano> (elapsed).count () / lookups);
    }
    for (size_t i = 0; i < outstanding_; ++i) {
        assert (retire_entry (owner_, contexts[i]) == entries[i].get ());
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
    const uint32_t limit = owner_t::slot_limit_for (owner_t::max_segment_count);

    auto first = admitted_request (fixture, "first");
    assert (fixture.owner->drain () == 1);
    assert (resume (*first.wait).empty ());
    void *const first_context = fixture.attempts[first.attempt].context;
    assert (!fixture.owner->find (first_context));

    // The first operation's slot is free again and the next one takes it.
    auto second = admitted_request (fixture, "second");
    void *const second_context = fixture.attempts[second.attempt].context;
    assert (second_context != first_context);
    uint32_t first_idx = 0, second_idx = 0;
    assert (owner_t::decode_key (reinterpret_cast<uintptr_t> (first_context), limit, first_idx));
    assert (owner_t::decode_key (reinterpret_cast<uintptr_t> (second_context), limit, second_idx));
    assert (first_idx == second_idx);
    // Direct lookup with the retired context must not match or retire second.
    assert (!fixture.owner->find (first_context));
    assert (!retire_entry (*fixture.owner, first_context));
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
    uint32_t holder_idx = 0, unpub_idx = 0;
    assert (owner_t::decode_key (reinterpret_cast<uintptr_t> (holder_context), limit, holder_idx));
    assert (
      owner_t::decode_key (reinterpret_cast<uintptr_t> (unpublished.context ()), limit, unpub_idx));
    assert (holder_idx == unpub_idx);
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
    const uint32_t limit = owner_t::slot_limit_for (owner_t::max_segment_count);
    std::atomic<unsigned> mismatches{};
    std::atomic<unsigned> max_segment_seen{};
    std::atomic<bool> go{false};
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
                    uint32_t idx = 0;
                    if (!owner_t::decode_key (reinterpret_cast<uintptr_t> (ctx), limit, idx)) {
                        ++mismatches;
                    } else {
                        const unsigned seg = owner_t::segment_of_index (idx);
                        unsigned prev = max_segment_seen.load (std::memory_order_relaxed);
                        while (seg > prev && !max_segment_seen.compare_exchange_weak (prev, seg)) {
                        }
                    }
                    held.emplace_back (ctx, std::move (entry));
                }
                for (auto &[context, mine] : held) {
                    if (owner.find (context).entry () != mine.get ()
                        || retire_entry (owner, context) != mine.get () || owner.find (context))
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

// Deterministic free-stack ABA test (sol-review1:409).
// Stack is A -> B -> C. T1 reads A and A->next_free (B), then pauses before
// its pop CAS. T2 pops A, B, C (keeping B and C live), pushes A back, and in
// round 2 advances the tag by 2^32 - 4 so total changes since T1's load equal
// 2^32. A 32-bit tag wraps and lets T1's CAS succeed, putting live B back on
// the free stack; the 40-bit tag rejects T1's CAS and preserves B and C.
struct aba_pause_state_t
{
    std::atomic<bool> armed{false};
    std::atomic<bool> paused{false};
    std::atomic<bool> release{false};
};

aba_pause_state_t *active_aba_pause = nullptr;

void aba_pause_before_pop_cas ()
{
    auto *state = active_aba_pause;
    if (!state)
        return;
    bool expected = true;
    if (!state->armed.compare_exchange_strong (expected, false, std::memory_order_acq_rel))
        return;
    state->paused.store (true, std::memory_order_release);
    while (!state->release.load (std::memory_order_acquire))
        std::this_thread::yield ();
}

void test_free_stack_aba_across_32bit_tag_wrap ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;
    const uint32_t limit = owner_t::slot_limit_for (1);

    for (bool cross_32bit_wrap : {false, true}) {
        owner_t owner (fixture.owner->socket_handle (), 1);
        auto e0 = idle_entry ();
        auto e1 = idle_entry ();
        auto e2 = idle_entry ();
        void *const c0 = publish (owner, e0); // slot 0 (A)
        void *const c1 = publish (owner, e1); // slot 1 (B)
        void *const c2 = publish (owner, e2); // slot 2 (C)

        // Push C, then B, then A so free stack is A -> B -> C.
        assert (retire_entry (owner, c2) == e2.get ());
        assert (retire_entry (owner, c1) == e1.get ());
        assert (retire_entry (owner, c0) == e0.get ());

        aba_pause_state_t pause;
        pause.armed.store (true, std::memory_order_release);
        active_aba_pause = &pause;
        zlink::detail::completion_test_hooks::before_pop_free_cas = aba_pause_before_pop_cas;

        auto t1_entry = idle_entry ();
        void *t1_ctx = nullptr;
        std::thread t1 ([&] { t1_ctx = publish (owner, t1_entry); });

        while (!pause.paused.load (std::memory_order_acquire))
            std::this_thread::yield ();

        // T2 pops A, B, C (B and C stay live), then returns A to the free stack.
        auto a_entry = idle_entry ();
        auto b_entry = idle_entry ();
        auto c_entry = idle_entry ();
        void *const a_ctx = publish (owner, a_entry);
        void *const b_ctx = publish (owner, b_entry);
        void *const c_ctx = publish (owner, c_entry);
        uint32_t a_idx = 99, b_idx = 99, c_idx = 99;
        assert (owner_t::decode_key (reinterpret_cast<uintptr_t> (a_ctx), limit, a_idx));
        assert (owner_t::decode_key (reinterpret_cast<uintptr_t> (b_ctx), limit, b_idx));
        assert (owner_t::decode_key (reinterpret_cast<uintptr_t> (c_ctx), limit, c_idx));
        assert (a_idx == 0 && b_idx == 1 && c_idx == 2);

        // Return A (4th stack modification since T1's load: pop A, pop B, pop C, push A).
        assert (retire_entry (owner, a_ctx) == a_entry.get ());
        if (cross_32bit_wrap) {
            // Total tag increments since T1's load become exactly 2^32.
            owner.advance_free_tag_for_test ((uint64_t{1} << 32) - 4);
        }

        // Resume T1: its stale CAS must fail, retry, and pop A cleanly (empty stack).
        pause.release.store (true, std::memory_order_release);
        t1.join ();
        zlink::detail::completion_test_hooks::before_pop_free_cas = nullptr;
        active_aba_pause = nullptr;

        uint32_t t1_idx = 99;
        assert (owner_t::decode_key (reinterpret_cast<uintptr_t> (t1_ctx), limit, t1_idx));
        assert (t1_idx == 0);
        assert (owner.find (t1_ctx).entry () == t1_entry.get ());
        assert (owner.find (b_ctx).entry () == b_entry.get ());
        assert (owner.find (c_ctx).entry () == c_entry.get ());

        // If ABA had corrupted _free head to live B, this reserve would steal B.
        auto d_entry = idle_entry ();
        void *const d_ctx = publish (owner, d_entry);
        uint32_t d_idx = 99;
        assert (owner_t::decode_key (reinterpret_cast<uintptr_t> (d_ctx), limit, d_idx));
        assert (d_idx == 3);
        assert (owner.find (b_ctx).entry () == b_entry.get ());
        assert (owner.find (c_ctx).entry () == c_entry.get ());
        assert (owner.find (d_ctx).entry () == d_entry.get ());

        assert (retire_entry (owner, t1_ctx) == t1_entry.get ());
        assert (retire_entry (owner, b_ctx) == b_entry.get ());
        assert (retire_entry (owner, c_ctx) == c_entry.get ());
        assert (retire_entry (owner, d_ctx) == d_entry.get ());
    }
}

// Failing segment allocation must not lose slot indices: once allocation
// succeeds, all slots of segment 0 (64) and segment 1 (128) remain usable
// with zero extra segment growth (sol-review1:424).
void test_segment_allocation_failure_leaks_no_slots ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;

    std::vector<std::shared_ptr<entry_t>> entries;
    entries.reserve (192);
    for (size_t i = 0; i < 192; ++i)
        entries.push_back (idle_entry ());

    // Case 1: fail segment 0 allocation on a 1-segment owner (capacity 64).
    {
        owner_t owner (fixture.owner->socket_handle (), 1);
        allocation_call_index = 0;
        fail_allocation_on_call = 1;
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

        std::vector<void *> contexts;
        contexts.reserve (64);
        contexts.push_back (publish (owner, entries[0]));

        // Remaining 63 slots of segment 0 must be usable with 0 allocations.
        allocation_count.store (0, std::memory_order_relaxed);
        count_allocations.store (true, std::memory_order_relaxed);
        for (size_t i = 1; i < 64; ++i)
            contexts.push_back (publish (owner, entries[i]));
        count_allocations.store (false, std::memory_order_relaxed);
        assert (allocation_count.load (std::memory_order_relaxed) == 0);

        // First slot after failed allocation must still be index 0 (not lost).
        uint32_t first_idx = 99;
        assert (owner_t::decode_key (reinterpret_cast<uintptr_t> (contexts[0]), 64, first_idx));
        assert (first_idx == 0);

        // 65th concurrent slot must fail with ENOMEM.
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
            assert (retire_entry (owner, contexts[i]) == entries[i].get ());
            assert (!owner.find (contexts[i]));
        }
    }

    // Case 2: fail segment 1 allocation on a 2-segment owner (capacity 192).
    {
        owner_t owner (fixture.owner->socket_handle (), 2);
        std::vector<void *> contexts;
        contexts.reserve (192);
        for (size_t i = 0; i < 64; ++i)
            contexts.push_back (publish (owner, entries[i]));

        allocation_call_index = 0;
        fail_allocation_on_call = 1;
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

        // First successful slot in segment 1 must be index 64, and all 128 slots fit.
        contexts.push_back (publish (owner, entries[64]));
        uint32_t seg1_first = 0;
        assert (owner_t::decode_key (reinterpret_cast<uintptr_t> (contexts[64]), 192, seg1_first));
        assert (seg1_first == 64);

        allocation_count.store (0, std::memory_order_relaxed);
        count_allocations.store (true, std::memory_order_relaxed);
        for (size_t i = 65; i < 192; ++i)
            contexts.push_back (publish (owner, entries[i]));
        count_allocations.store (false, std::memory_order_relaxed);
        assert (allocation_count.load (std::memory_order_relaxed) == 0);

        bool got_enomem = false;
        try {
            owner_t::registration_t overflow (owner);
        }
        catch (const zlink::submit_error_t &error) {
            got_enomem = error.result () == zlink::submit_result_t::out_of_memory
                         && error.internal_errno () == ENOMEM;
        }
        assert (got_enomem);

        for (size_t i = 0; i < 192; ++i)
            assert (retire_entry (owner, contexts[i]) == entries[i].get ());
    }
}

// Deterministic boundary ENOMEM test (sol-review1:422 & sol-review2:541).
// With 1 unallocated slot left (63/64) and an empty free stack, T1 and T2 both
// observe the empty free stack and pause. T3 releases slot 0 to the free stack,
// then T2 claims the final unallocated index 63. When T1 resumes, _allocated
// is at limit (64), yet slot 0 is free; T1 must re-check _free and succeed.
struct empty_pause_state_t
{
    std::atomic<unsigned> arrived{0};
    std::atomic<bool> release_t2{false};
    std::atomic<bool> release_t1{false};
};

empty_pause_state_t *active_empty_pause = nullptr;
thread_local int empty_pause_role = 0; // 1 = T1, 2 = T2

void pause_after_free_empty ()
{
    auto *state = active_empty_pause;
    if (!state || empty_pause_role == 0)
        return;
    const int role = empty_pause_role;
    empty_pause_role = 0; // Pause only on the first observation.
    state->arrived.fetch_add (1, std::memory_order_acq_rel);
    if (role == 2) {
        while (!state->release_t2.load (std::memory_order_acquire))
            std::this_thread::yield ();
    } else if (role == 1) {
        while (!state->release_t1.load (std::memory_order_acquire))
            std::this_thread::yield ();
    }
}

void test_capacity_boundary_no_spurious_enomem ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;

    // Part A: Deterministic interleaving (sol-review1:422).
    {
        owner_t owner (fixture.owner->socket_handle (), 1);
        std::vector<std::shared_ptr<entry_t>> held_entries;
        std::vector<void *> held_contexts;
        held_entries.reserve (63);
        held_contexts.reserve (63);
        for (size_t i = 0; i < 63; ++i) {
            held_entries.push_back (idle_entry ());
            held_contexts.push_back (publish (owner, held_entries.back ()));
        }

        empty_pause_state_t pause;
        active_empty_pause = &pause;
        zlink::detail::completion_test_hooks::after_pop_free_empty = pause_after_free_empty;

        auto t1_entry = idle_entry ();
        auto t2_entry = idle_entry ();
        void *t1_ctx = nullptr;
        void *t2_ctx = nullptr;
        std::atomic<bool> t1_enomem{false};
        std::atomic<bool> t2_done{false};

        std::thread t1 ([&] {
            empty_pause_role = 1;
            try {
                t1_ctx = publish (owner, t1_entry);
            }
            catch (const zlink::submit_error_t &error) {
                if (error.result () == zlink::submit_result_t::out_of_memory)
                    t1_enomem.store (true);
            }
        });
        std::thread t2 ([&] {
            empty_pause_role = 2;
            t2_ctx = publish (owner, t2_entry);
            t2_done.store (true, std::memory_order_release);
        });

        while (pause.arrived.load (std::memory_order_acquire) < 2)
            std::this_thread::yield ();

        // T3 releases slot 0 to _free while T1 and T2 are paused after seeing empty _free.
        assert (retire_entry (owner, held_contexts[0]) == held_entries[0].get ());

        // Let T2 consume the last unallocated index (63), reaching _allocated == 64.
        pause.release_t2.store (true, std::memory_order_release);
        while (!t2_done.load (std::memory_order_acquire))
            std::this_thread::yield ();

        // Resume T1: must re-check _free and acquire slot 0 instead of throwing ENOMEM.
        pause.release_t1.store (true, std::memory_order_release);
        t1.join ();
        t2.join ();
        zlink::detail::completion_test_hooks::after_pop_free_empty = nullptr;
        active_empty_pause = nullptr;

        assert (!t1_enomem.load ());
        assert (t1_ctx != nullptr && t2_ctx != nullptr && t1_ctx != t2_ctx);
        assert (owner.find (t1_ctx).entry () == t1_entry.get ());
        assert (owner.find (t2_ctx).entry () == t2_entry.get ());

        // Now all 64 slots are genuinely occupied: a 65th reserve must fail with ENOMEM.
        bool got_enomem = false;
        try {
            owner_t::registration_t overflow (owner);
        }
        catch (const zlink::submit_error_t &error) {
            got_enomem = error.result () == zlink::submit_result_t::out_of_memory
                         && error.internal_errno () == ENOMEM;
        }
        assert (got_enomem);

        assert (retire_entry (owner, t1_ctx) == t1_entry.get ());
        assert (retire_entry (owner, t2_ctx) == t2_entry.get ());
        for (size_t i = 1; i < 63; ++i)
            assert (retire_entry (owner, held_contexts[i]) == held_entries[i].get ());
    }

    // Part B: Tight capacity-boundary concurrency (sol-review2:541 — immediate
    // release-to-reserve handoff at exact 64/64 and 192/192 boundary).
    for (unsigned segments : {1u, 2u}) {
        const size_t limit = owner_t::slot_limit_for (segments);
        owner_t owner (fixture.owner->socket_handle (), segments);
        std::vector<std::shared_ptr<entry_t>> held_entries;
        std::vector<void *> held_contexts;
        held_entries.reserve (limit - 1);
        held_contexts.reserve (limit - 1);
        for (size_t i = 0; i < limit - 1; ++i) {
            held_entries.push_back (idle_entry ());
            held_contexts.push_back (publish (owner, held_entries.back ()));
        }

        // Fill the final slot, then hand it directly from releaser to reserver
        // 2,000 times right at the exact capacity boundary.
        auto initial_last = idle_entry ();
        std::atomic<void *> to_release{publish (owner, initial_last)};
        std::atomic<bool> freed{false};
        std::atomic<unsigned> spurious_enomem{};
        std::atomic<unsigned> mismatches{};
        constexpr int handoffs = 2000;

        std::thread releaser ([&] {
            for (int i = 0; i < handoffs; ++i) {
                void *ctx = nullptr;
                while (!(ctx = to_release.exchange (nullptr, std::memory_order_acq_rel)))
                    std::this_thread::yield ();
                if (!retire_entry (owner, ctx))
                    ++mismatches;
                freed.store (true, std::memory_order_release);
            }
        });
        std::thread reserver ([&] {
            for (int i = 0; i < handoffs; ++i) {
                while (!freed.exchange (false, std::memory_order_acq_rel))
                    std::this_thread::yield ();
                auto mine = idle_entry ();
                try {
                    void *const ctx = publish (owner, mine);
                    if (owner.find (ctx).entry () != mine.get ())
                        ++mismatches;
                    to_release.store (ctx, std::memory_order_release);
                }
                catch (const zlink::submit_error_t &error) {
                    if (error.result () == zlink::submit_result_t::out_of_memory)
                        ++spurious_enomem;
                    else
                        ++mismatches;
                    // Keep releaser from hanging if a failure happened.
                    to_release.store (held_contexts[0], std::memory_order_release);
                }
            }
        });
        releaser.join ();
        reserver.join ();
        assert (spurious_enomem.load () == 0);
        assert (mismatches.load () == 0);

        void *final_ctx = to_release.load (std::memory_order_acquire);
        assert (final_ctx && retire_entry (owner, final_ctx));
        for (size_t i = 0; i < limit - 1; ++i)
            assert (retire_entry (owner, held_contexts[i]) == held_entries[i].get ());
    }
}

// Moving free slots across segment 1 must never be missed and must never
// trigger unnecessary segment 2 allocation or bad_alloc (sol-review2:574).
void test_moving_free_slot_no_spurious_segment_growth ()
{
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;
    owner_t owner (fixture.owner->socket_handle ());
    const uint32_t seg01_limit = owner_t::slot_limit_for (2); // 192 slots

    std::vector<std::shared_ptr<entry_t>> entries;
    std::vector<void *> contexts;
    entries.reserve (seg01_limit);
    contexts.reserve (seg01_limit);
    for (size_t i = 0; i < seg01_limit; ++i) {
        entries.push_back (idle_entry ());
        contexts.push_back (publish (owner, entries.back ()));
    }

    // Free 2 slots in segment 1 spanning two 64-slot words (indices 64 and 128).
    // With 1 shuttle thread and 1 reserving thread, at least 1 slot is always
    // free whenever either thread holds 0 slots (total live <= 192 always).
    assert (retire_entry (owner, contexts[64]) == entries[64].get ());
    assert (retire_entry (owner, contexts[128]) == entries[128].get ());
    contexts[64] = nullptr;
    contexts[128] = nullptr;

    // Pre-allocate entries so the test loop performs 0 heap allocations of its own.
    auto shuttle_entry = idle_entry ();
    auto probe_entry = idle_entry ();

    std::atomic<bool> ready{false};
    std::atomic<bool> go{false};
    std::atomic<bool> stop{false};
    std::atomic<unsigned> bad_allocs{};
    std::atomic<unsigned> seg_overflows{};
    std::atomic<unsigned> mismatches{};

    std::thread shuttle ([&] {
        on_allocation = maybe_fail_allocation;
        ready.store (true, std::memory_order_release);
        while (!go.load (std::memory_order_acquire))
            std::this_thread::yield ();
        while (!stop.load (std::memory_order_acquire)) {
            try {
                void *const ctx = publish (owner, shuttle_entry);
                uint32_t idx = 0;
                if (!owner_t::decode_key (reinterpret_cast<uintptr_t> (ctx), seg01_limit, idx))
                    ++seg_overflows;
                if (retire_entry (owner, ctx) != shuttle_entry.get ())
                    ++mismatches;
            }
            catch (const std::bad_alloc &) {
                ++bad_allocs;
            }
        }
        on_allocation = nullptr;
    });

    while (!ready.load (std::memory_order_acquire))
        std::this_thread::yield ();

    // Block all heap allocations only after std::thread is running: any
    // attempt to grow to segment 2 throws bad_alloc.
    allocation_count.store (0, std::memory_order_relaxed);
    count_allocations.store (true, std::memory_order_relaxed);
    fail_all_allocations.store (true, std::memory_order_release);
    on_allocation = maybe_fail_allocation;
    go.store (true, std::memory_order_release);

    for (int i = 0; i < 20000; ++i) {
        try {
            void *const ctx = publish (owner, probe_entry);
            uint32_t idx = 0;
            if (!owner_t::decode_key (reinterpret_cast<uintptr_t> (ctx), seg01_limit, idx))
                ++seg_overflows;
            if (retire_entry (owner, ctx) != probe_entry.get ())
                ++mismatches;
        }
        catch (const std::bad_alloc &) {
            ++bad_allocs;
        }
    }

    stop.store (true, std::memory_order_release);
    shuttle.join ();
    on_allocation = nullptr;
    fail_all_allocations.store (false, std::memory_order_release);
    count_allocations.store (false, std::memory_order_relaxed);

    assert (bad_allocs.load () == 0);
    assert (seg_overflows.load () == 0);
    assert (mismatches.load () == 0);
    assert (allocation_count.load (std::memory_order_relaxed) == 0);

    for (size_t i = 0; i < seg01_limit; ++i) {
        if (contexts[i])
            assert (retire_entry (owner, contexts[i]) == entries[i].get ());
    }
}

// Verify 64-bit-only key and free-head geometry: uniform 40-bit generation
// and 40-bit tag across all 18 segments, no key repeat past 100,000 reuses,
// and stale replies after >8,191 reuses never stall drain() on join().
void test_64bit_key_geometry_and_wide_generation ()
{
    static_assert (sizeof (void *) == 8 && sizeof (uintptr_t) == 8);
    static_assert (owner_t::index_bits == 24);
    static_assert (owner_t::generation_bits == 40);
    static_assert (owner_t::tag_bits == 40);
    static_assert (owner_t::max_segment_count == 18);
    static_assert (owner_t::slot_limit_for (owner_t::max_segment_count) == ((64u << 18) - 64u));
    static_assert (owner_t::generation_mask == ((uint64_t{1} << 40) - 1));
    static_assert (owner_t::segment_of_index (0) == 0);
    static_assert (owner_t::segment_of_index (63) == 0);
    static_assert (owner_t::segment_of_index (64) == 1);
    static_assert (owner_t::segment_of_index (191) == 1);
    static_assert (owner_t::segment_of_index (192) == 2);
    static_assert (owner_t::segment_of_index (owner_t::slot_limit_for (18) - 1) == 17);

    const uint32_t max_limit = owner_t::slot_limit_for (owner_t::max_segment_count);
    for (unsigned s = 0; s < owner_t::max_segment_count; ++s) {
        const uint32_t start = (owner_t::first_segment << s) - owner_t::first_segment;
        const uint32_t end = start + (owner_t::first_segment << s) - 1;
        for (uint32_t idx : {start, end}) {
            assert (owner_t::segment_of_index (idx) == s);
            for (uint64_t gen : {uint64_t{1}, owner_t::generation_mask}) {
                const uintptr_t key = owner_t::encode_key (gen, idx);
                assert (key != 0);
                uint32_t decoded = 0;
                assert (owner_t::decode_key (key, max_limit, decoded));
                assert (decoded == idx);
            }
        }
    }
    assert (owner_t::next_generation (owner_t::generation_mask) == 1);

    uint32_t decoded = 0;
    assert (!owner_t::decode_key (0, max_limit, decoded));
    assert (!owner_t::decode_key (owner_t::encode_key (0, 1), max_limit, decoded));
    assert (!owner_t::decode_key (owner_t::encode_key (1, max_limit), max_limit, decoded));

    // Reuse slot 0 100,000 times (far beyond 32-bit 4,095 and 8,191 wrap periods).
    completion_test::fixture_t fixture;
    completion_test::active = &fixture;
    auto reusable = idle_entry ();
    void *const first_ctx = publish (*fixture.owner, reusable);
    assert (retire_entry (*fixture.owner, first_ctx) == reusable.get ());
    uint32_t first_idx = 99;
    assert (owner_t::decode_key (reinterpret_cast<uintptr_t> (first_ctx), max_limit, first_idx));
    assert (first_idx == 0);

    for (uint32_t reuse = 1; reuse <= 100000; ++reuse) {
        void *const ctx = publish (*fixture.owner, reusable);
        assert (ctx != nullptr && ctx != first_ctx);
        uint32_t idx = 99;
        assert (owner_t::decode_key (reinterpret_cast<uintptr_t> (ctx), max_limit, idx));
        assert (idx == 0);
        assert (retire_entry (*fixture.owner, ctx) == reusable.get ());
    }

    // Even after 100,000 reuses, a stale completion with first_ctx must not
    // match an unpublished registration on slot 0 or stall drain() in join().
    owner_t::registration_t unpublished (*fixture.owner);
    uint32_t unpub_idx = 99;
    assert (owner_t::decode_key (reinterpret_cast<uintptr_t> (unpublished.context ()), max_limit,
                                 unpub_idx));
    assert (unpub_idx == 0 && unpublished.context () != first_ctx);
    assert (!fixture.owner->find (first_ctx));
    unpublished.publish ({});
}
} // namespace

int main ()
{
    test_late_and_duplicate_reply_after_slot_reuse ();
    test_many_outstanding_complete_once ();
    test_shutdown_finishes_outstanding_once ();
    test_concurrent_registration_never_shares_slot ();
    test_free_stack_aba_across_32bit_tag_wrap ();
    test_segment_allocation_failure_leaks_no_slots ();
    test_capacity_boundary_no_spurious_enomem ();
    test_moving_free_slot_no_spurious_segment_growth ();
    test_64bit_key_geometry_and_wide_generation ();
    test_lookup_cost_independent_of_outstanding ();
    return 0;
}
