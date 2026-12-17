/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_CPP_RUNTIME_MESSAGING_COMPLETION_OWNER_HPP_INCLUDED
#define ZLINK_CPP_RUNTIME_MESSAGING_COMPLETION_OWNER_HPP_INCLUDED

static_assert (sizeof (void *) == 8,
               "zlink C++ binding requires a 64-bit platform (doc/building/platforms.ko.md)");

#include "async_operation_state.hpp"

#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Errors/errors.hpp>
#include <zlink/Contracts/Errors/results.hpp>
#include <zlink.h>

#include <array>
#include <atomic>
#include <bit>
#include <cstdint>
#include <memory>
#include <vector>

namespace zlink::detail
{

struct operation_state_t;
class socket_handle_t;

class completion_entry_t
{
  public:
    enum class capture_result_t
    {
        pending,
        terminal,
        retry
    };

    explicit completion_entry_t (async_operation_state_t<std::vector<message_t>> *reply_,
                                 async_operation_state_t<void> *admitted_ = nullptr,
                                 std::unique_ptr<operation_state_t> operation_ = {});
    completion_entry_t (async_operation_state_t<void> *admitted_,
                        std::unique_ptr<operation_state_t> operation_,
                        void *context_,
                        uint64_t wait_token_);
    ~completion_entry_t ();

    void publish (void *context_, uint64_t id_) noexcept;
    bool start_request (void *context_);
    void detach_send_sources () noexcept;
    void abandon () noexcept;
    capture_result_t capture (zlink_completion_t &completion_) noexcept;
    bool retry () noexcept;
    void terminate (int error_) noexcept;
    bool settled () const noexcept { return _result.load () == complete; }
    std::vector<message_t> take_request ();
    void wake_caller () noexcept;
    void wait_for_result () noexcept;
    bool arm () noexcept
    {
        auto state = pending;
        return _result.compare_exchange_strong (state, sleeping);
    }

  private:
    bool submit_request_attempt (bool initial_);
    void fail (std::exception_ptr failure_) noexcept;
    void finish () noexcept;
    bool release_attempt () noexcept;
    void stop (int reason_) noexcept;

    // Only the submitting or receiving thread touches staging. A competing
    // close or cancellation leaves its reason for that thread to consume.
    static constexpr int idle = 0, active = -1, terminal = -2, dropped = -3;
    std::atomic<int> _attempt{idle};
    const bool _send;
    void *_context = nullptr;
    async_operation_state_t<std::vector<message_t>> *const _reply;
    async_operation_state_t<void> *const _admitted;
    std::unique_ptr<operation_state_t> _operation;
    uint64_t _completion_id = 0;
    std::vector<message_t> _reply_parts;
    std::exception_ptr _failure;
    enum result_t
    {
        pending,
        sleeping,
        complete
    };
    std::atomic<result_t> _result{pending};
};

static_assert (sizeof (uintptr_t) == 8,
               "zlink C++ binding requires a 64-bit platform (doc/building/platforms.ko.md)");
static_assert (std::atomic<uint64_t>::is_always_lock_free,
               "64-bit lock-free atomics are required for the completion slot table");

#ifdef ZLINK_CPP_COMPLETION_TEST_HOOKS
namespace completion_test_hooks
{
extern void (*before_pop_free_cas) ();
extern void (*after_pop_free_empty) ();
} // namespace completion_test_hooks
#endif

class completion_owner_t
{
    struct slot_t;

  public:
    class pinned_slot_t
    {
      public:
        pinned_slot_t () noexcept = default;
        ~pinned_slot_t ();
        pinned_slot_t (const pinned_slot_t &) = delete;
        pinned_slot_t &operator= (const pinned_slot_t &) = delete;
        pinned_slot_t (pinned_slot_t &&other_) noexcept :
            _owner (other_._owner), _slot (other_._slot)
        {
            other_._slot = nullptr;
        }
        pinned_slot_t &operator= (pinned_slot_t &&other_) noexcept;

        explicit operator bool () const noexcept { return _slot != nullptr; }
        completion_entry_t *entry () const noexcept;
        void retire () const noexcept;

      private:
        friend class completion_owner_t;
        pinned_slot_t (completion_owner_t &owner_, slot_t *slot_) noexcept :
            _owner (&owner_), _slot (slot_)
        {
        }

        completion_owner_t *_owner = nullptr;
        slot_t *_slot = nullptr;
    };
    // Supported platforms are 64-bit only (doc/building/platforms.ko.md).
    // - Context key: (generation << 24) | index  (generation in [1, 2^40 - 1], never 0)
    // - Free head:   (tag << 24) | (index + 1)   (low 24 bits == 0 means empty)
    // Segments 0..17 hold 64 << s slots each, totaling (64 << 18) - 64 = 16,777,152
    // slots, so every valid (index + 1) fits in 24 bits with 0 reserved for empty.
    static constexpr unsigned index_bits = 24;
    static constexpr unsigned generation_bits = 64 - index_bits;
    static constexpr unsigned tag_bits = 64 - index_bits;
    static constexpr uint64_t index_mask = (uint64_t{1} << index_bits) - 1;
    static constexpr uint64_t generation_mask = (uint64_t{1} << generation_bits) - 1;
    static constexpr uint64_t tag_step = uint64_t{1} << index_bits;
    static constexpr uint32_t first_segment = 64;
    static constexpr unsigned max_segment_count = 18;

    static constexpr uint32_t slot_limit_for (unsigned segments_) noexcept
    {
        return (first_segment << segments_) - first_segment;
    }

    static constexpr unsigned segment_of_index (uint32_t index_) noexcept
    {
        const uint64_t position = uint64_t{index_} + first_segment;
        return static_cast<unsigned> (std::bit_width (position)
                                      - std::bit_width (uint64_t{first_segment}));
    }

    static constexpr uint64_t next_generation (uint64_t current_) noexcept
    {
        const uint64_t next = (current_ + 1) & generation_mask;
        return next ? next : 1;
    }

    static constexpr uintptr_t encode_key (uint64_t generation_, uint32_t index_) noexcept
    {
        return static_cast<uintptr_t> ((generation_ << index_bits) | uint64_t{index_});
    }

    static constexpr bool
    decode_key (uintptr_t key_, uint32_t slot_limit_, uint32_t &index_) noexcept
    {
        if (!(key_ >> index_bits))
            return false;
        index_ = static_cast<uint32_t> (key_ & index_mask);
        return index_ < slot_limit_;
    }

    explicit completion_owner_t (std::shared_ptr<socket_handle_t> socket_,
                                 unsigned max_segments_ = max_segment_count);
    ~completion_owner_t ();

    // A provisional slot precedes native submission, including immediate SEND.
    // Failure or immediate admission retires it without allocating a waiter.
    class registration_t
    {
      public:
        explicit registration_t (completion_owner_t &owner_);
        ~registration_t ();
        registration_t (const registration_t &) = delete;
        void *context () const noexcept;
        void publish (std::shared_ptr<completion_entry_t> entry_) noexcept;

      private:
        completion_owner_t &_owner;
        slot_t *_slot;
    };

    bool start_async_request (std::shared_ptr<completion_entry_t> entry_);
    void require_public () const;
    pinned_slot_t find (void *context_) noexcept;
    size_t drain ();
    void drain_inline (const std::shared_ptr<completion_entry_t> &entry_);
    void transfer_to_public (const void *poller_owner_);
    void release_public (const void *poller_owner_) noexcept;
    void shutdown (int terminal_errno_ = ESHUTDOWN) noexcept;
    const std::shared_ptr<socket_handle_t> &socket_handle () const noexcept { return _socket; }
#ifdef ZLINK_CPP_COMPLETION_TEST_HOOKS
    void advance_free_tag_for_test (uint64_t delta_) noexcept;
#endif

  private:
    slot_t *reserve ();
    slot_t *slot_at (uint32_t index_) const noexcept;
    void ensure_segment (unsigned seg_);
    slot_t *try_pop_free () noexcept;
    void push_free (slot_t *slot_) noexcept;
    slot_t *find_slot (void *context_) noexcept;
    void publish_slot (slot_t *slot_, std::shared_ptr<completion_entry_t> entry_) noexcept;
    void abort_slot (slot_t *slot_) noexcept;
    void release (slot_t *slot_) noexcept;
    void retire (slot_t *slot_) noexcept;
    void retire_and_release (slot_t *slot_) noexcept;
    template <typename Visit> void for_each_live (Visit visit_) noexcept;
    size_t drain_impl (completion_entry_t *inline_target_);
    void release_consumer () noexcept;

    const std::shared_ptr<socket_handle_t> _socket;
    const unsigned _segment_count;
    const uint32_t _slot_limit;
    // Segment s holds first_segment << s slots and is never moved or freed
    // before the owner, so a slot address stays valid for every reader.
    std::array<std::atomic<slot_t *>, max_segment_count> _segments{};
    std::atomic<int> _shutdown{};
    std::atomic<const void *> _public_owner{};
    // Lock-free free stack: (40-bit tag << 24) | (index + 1); low 24 bits == 0 is empty.
    alignas (64) std::atomic<uint64_t> _free{};
    // Monotonic bump counter for never-used slots in [0, _slot_limit].
    std::atomic<uint32_t> _allocated{};
    // Exclusive consumer state for drain() / drain_inline().
    alignas (64) std::atomic<bool> _draining{};
    std::atomic<unsigned> _blocking{};
    std::vector<slot_t *> _retries;
};

static_assert (completion_owner_t::slot_limit_for (completion_owner_t::max_segment_count)
                 <= completion_owner_t::index_mask,
               "all slot indices + 1 must fit in index_bits with 0 reserved for empty");

} // namespace zlink::detail

#endif
