/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_CPP_RUNTIME_MESSAGING_COMPLETION_OWNER_HPP_INCLUDED
#define ZLINK_CPP_RUNTIME_MESSAGING_COMPLETION_OWNER_HPP_INCLUDED

#include "async_operation_state.hpp"

#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Errors/errors.hpp>
#include <zlink/Contracts/Errors/results.hpp>
#include <zlink.h>

#include <array>
#include <atomic>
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

    void *context () const noexcept { return _context; }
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

template <typename KeyUint> struct slot_key_codec_t
{
    static constexpr unsigned seg_bits = sizeof (KeyUint) >= 8 ? 5 : 4;
    static constexpr unsigned first_segment_bits = 6;
    static constexpr uint32_t first_segment = uint32_t{1} << first_segment_bits;
    static constexpr unsigned segment_count = sizeof (KeyUint) >= 8 ? 19 : 10;

    static constexpr uint32_t slot_limit (unsigned segments_) noexcept
    {
        return (first_segment << segments_) - first_segment;
    }

    static constexpr unsigned gen_shift (unsigned seg_) noexcept
    {
        return seg_bits + first_segment_bits + seg_;
    }

    static constexpr KeyUint gen_mask (unsigned seg_) noexcept
    {
        return ~KeyUint{} >> gen_shift (seg_);
    }

    static constexpr KeyUint next_generation (KeyUint current_, unsigned seg_) noexcept
    {
        const KeyUint next = (current_ + 1) & gen_mask (seg_);
        return next ? next : 1;
    }

    static constexpr KeyUint encode (KeyUint gen_, unsigned seg_, uint32_t offset_) noexcept
    {
        return (gen_ << gen_shift (seg_)) | (KeyUint{offset_} << seg_bits) | KeyUint{seg_};
    }

    static constexpr bool
    decode (KeyUint key_, unsigned segment_limit_, unsigned &seg_, uint32_t &offset_) noexcept
    {
        seg_ = static_cast<unsigned> (key_ & ((KeyUint{1} << seg_bits) - 1));
        if (seg_ >= segment_limit_ || !(key_ >> gen_shift (seg_)))
            return false;
        offset_ = static_cast<uint32_t> ((key_ >> seg_bits) & ((first_segment << seg_) - 1));
        return true;
    }
};

class completion_owner_t
{
    struct slot_t;
    struct segment_t;
    using key_codec_t = slot_key_codec_t<uintptr_t>;

  public:
    explicit completion_owner_t (std::shared_ptr<socket_handle_t> socket_,
                                 unsigned max_segments_ = key_codec_t::segment_count);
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
        void publish (const std::shared_ptr<completion_entry_t> &entry_) noexcept;

      private:
        completion_owner_t &_owner;
        slot_t *_slot;
    };

    bool start_async_request (const std::shared_ptr<completion_entry_t> &entry_);
    void require_public () const;
    std::shared_ptr<completion_entry_t> find (void *context_, bool retire_ = false) noexcept;
    size_t drain ();
    void drain_inline (const std::shared_ptr<completion_entry_t> &entry_);
    void transfer_to_public (const void *poller_owner_);
    void release_public (const void *poller_owner_) noexcept;
    void shutdown (int terminal_errno_ = ESHUTDOWN) noexcept;
    const std::shared_ptr<socket_handle_t> &socket_handle () const noexcept { return _socket; }

  private:
    slot_t *reserve ();
    slot_t *try_claim_in_segment (segment_t &seg_) noexcept;
    slot_t *try_claim_leaf_scan (segment_t &seg_) noexcept;
    void mark_free (segment_t &seg_, uint32_t offset_) noexcept;
    void propagate_up (segment_t &seg_, unsigned from_level_, uint32_t child_word_) noexcept;
    void clear_summary_if_empty (segment_t &seg_, unsigned level_, uint32_t child_word_) noexcept;
    void release (slot_t *slot_) noexcept;
    void retire (slot_t *slot_) noexcept;
    template <typename Visit> void for_each_live (Visit visit_) noexcept;
    size_t drain_impl (completion_entry_t *inline_target_);
    void release_consumer () noexcept;

    const std::shared_ptr<socket_handle_t> _socket;
    const unsigned _segment_count;
    const uint32_t _slot_limit;
    // Segment s holds first_segment << s slots and a hierarchical free bitmap.
    // Segments are never moved or freed before the owner.
    std::array<std::atomic<segment_t *>, key_codec_t::segment_count> _segments{};
    // Bit s is set while segment s may contain a free slot.
    std::atomic<uint32_t> _free_segments{};
    // Live + in-flight slot reservations; authoritative capacity gate.
    std::atomic<uint32_t> _in_use{};
    std::atomic<int> _shutdown{};
    std::atomic<const void *> _public_owner{};
    std::atomic<bool> _draining{};
    std::atomic<unsigned> _blocking{};
};

} // namespace zlink::detail

#endif
