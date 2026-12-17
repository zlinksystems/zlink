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

class completion_owner_t
{
    struct slot_t;

  public:
    explicit completion_owner_t (std::shared_ptr<socket_handle_t> socket_);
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
    // A context is the slot index in the low bits and that slot's reuse
    // generation above them, so a completion reaches its slot without a
    // search. A context from an earlier use of the slot does not match until
    // the generation wraps (2^40 uses on 64-bit), and capture still compares
    // the completion id.
    static constexpr unsigned index_bits = sizeof (uintptr_t) >= 8 ? 24 : 20;
    static constexpr uintptr_t generation_mask =
      (~uintptr_t{} >> index_bits); // generation bits, shifted down
    static constexpr uint32_t slot_limit = uint32_t{1} << index_bits;
    // Segment s holds first_segment << s slots and is never moved or freed
    // before the owner, so a slot address stays valid for every reader.
    static constexpr uint32_t first_segment = 64;
    static constexpr unsigned segment_count = index_bits - 5;

    slot_t *reserve ();
    slot_t *slot_at (uint32_t index_) const noexcept;
    void release (slot_t *slot_) noexcept;
    void retire (slot_t *slot_) noexcept;
    template <typename Visit> void for_each_live (Visit visit_) noexcept;
    size_t drain_impl (completion_entry_t *inline_target_);
    void release_consumer () noexcept;

    const std::shared_ptr<socket_handle_t> _socket;
    std::array<std::atomic<slot_t *>, segment_count> _segments{};
    std::atomic<uint32_t> _allocated{};
    // Free slot stack: (change count << 32) | (index + 1); index + 1 == 0 is empty.
    std::atomic<uint64_t> _free{};
    std::atomic<int> _shutdown{};
    std::atomic<const void *> _public_owner{};
    std::atomic<bool> _draining{};
    std::atomic<unsigned> _blocking{};
};

} // namespace zlink::detail

#endif
