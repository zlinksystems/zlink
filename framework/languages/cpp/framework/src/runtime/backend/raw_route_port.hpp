/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once
#include <zlink/framework/contracts/dispatch/request_task.hpp>

#include <span>

#include "runtime/foundation/operation_terminal.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"
#include "runtime/mesh/service_liveness_registry.hpp"

#include <chrono>
#include <cstddef>
#include <exception>
#include <new>
#include <type_traits>
#include <utility>
#include <cstdint>
#include <functional>
#include <memory>
#include <atomic>
#include <mutex>
#include <optional>
#include <vector>
#include <string_view>

#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/request_result.hpp>
#include <zlink/Contracts/Messaging/received.hpp>
#include <zlink/Contracts/Sockets/results.hpp>
#include <zlink/framework/contracts/dispatch/task.hpp>

#include "runtime/eventing/runtime_wake_timer.hpp"

namespace zlink
{
class router_socket_t;
}

namespace zlink::framework::detail::backend
{

using raw_bytes_t = std::vector<std::uint8_t>;
using raw_message_t = std::vector<raw_bytes_t>;
using raw_send_stage_trace_t = std::function<void (std::string_view, std::string_view)>;

inline void encode_route_connection_id (std::uint64_t value, std::span<std::uint8_t> result)
{
    for (std::size_t index = 0; index < result.size (); ++index) {
        const auto shift = static_cast<unsigned int> ((result.size () - index - 1) * 8);
        result[index] = static_cast<std::uint8_t> ((value >> shift) & 0xffu);
    }
}

inline raw_bytes_t route_connection_id (std::uint64_t value)
{
    raw_bytes_t result (sizeof (value));
    encode_route_connection_id (value, result);
    return result;
}

inline bool is_route_connection (const raw_bytes_t &identity, std::uint64_t generation) noexcept
{
    if (identity.size () != sizeof (generation))
        return false;
    std::uint64_t value = 0;
    for (const auto byte : identity)
        value = (value << 8) | byte;
    return value == generation;
}

using raw_received_t = zlink::received_t;

enum class raw_request_failure_phase_t
{
    initial_admission,
    completion_terminal
};

struct raw_request_failure_t
{
    raw_request_failure_phase_t phase;
    std::optional<zlink::submit_result_t> submit_result;
    int internal_errno = 0;
};

struct raw_request_completion_t
{
    zlink::request_result_t terminal = zlink::request_result_t::internal_error;
    std::vector<zlink::message_t> parts;
    std::optional<raw_request_failure_t> failure;
};

// Raw request callbacks are a closed set of submit/terminal captures. Keep them
// in the existing observer frame; oversize captures fail at compile time.
class raw_request_callback_t
{
    using result_type = result_t<raw_request_completion_t>;
    struct operations_t
    {
        void (*invoke) (void *, result_type);
        void (*copy) (void *, const void *);
        void (*move) (void *, void *) noexcept;
        void (*destroy) (void *) noexcept;
    };

  public:
    raw_request_callback_t () = default;
    raw_request_callback_t (std::nullptr_t) noexcept {}
    template <typename TCallback>
        requires (!std::is_same_v<std::decay_t<TCallback>, raw_request_callback_t>)
    raw_request_callback_t (TCallback &&callback)
    {
        using callback_t = std::decay_t<TCallback>;
        static_assert (sizeof (callback_t) <= sizeof (_storage));
        static_assert (alignof (callback_t) <= alignof (std::max_align_t));
        static_assert (std::is_nothrow_move_constructible_v<callback_t>);
        static_assert (std::is_copy_constructible_v<callback_t>);
        static_assert (std::is_invocable_r_v<void, callback_t &, result_type>);
        if constexpr (std::is_same_v<callback_t, std::function<void (result_type)>>
                      || std::is_pointer_v<callback_t> || std::is_member_pointer_v<callback_t>) {
            if (!callback)
                return;
        }
        static constexpr operations_t operations{
          [] (void *data, result_type result) {
              std::invoke (*std::launder (reinterpret_cast<callback_t *> (data)),
                           std::move (result));
          },
          [] (void *destination, const void *source) {
              std::construct_at (reinterpret_cast<callback_t *> (destination),
                                 *std::launder (reinterpret_cast<const callback_t *> (source)));
          },
          [] (void *destination, void *source) noexcept {
              auto *original = std::launder (reinterpret_cast<callback_t *> (source));
              std::construct_at (reinterpret_cast<callback_t *> (destination),
                                 std::move (*original));
              std::destroy_at (original);
          },
          [] (void *data) noexcept {
              std::destroy_at (std::launder (reinterpret_cast<callback_t *> (data)));
          }};
        std::construct_at (reinterpret_cast<callback_t *> (_storage),
                           std::forward<TCallback> (callback));
        _operations = &operations;
    }
    raw_request_callback_t (const raw_request_callback_t &other)
    {
        if (other._operations) {
            other._operations->copy (_storage, other._storage);
            _operations = other._operations;
        }
    }
    raw_request_callback_t (raw_request_callback_t &&other) noexcept { *this = std::move (other); }
    raw_request_callback_t &operator= (const raw_request_callback_t &other)
    {
        if (this != &other) {
            raw_request_callback_t copy (other);
            *this = std::move (copy);
        }
        return *this;
    }
    raw_request_callback_t &operator= (raw_request_callback_t &&other) noexcept
    {
        if (this != &other) {
            reset ();
            if (other._operations) {
                const auto *operations = std::exchange (other._operations, nullptr);
                operations->move (_storage, other._storage);
                _operations = operations;
            }
        }
        return *this;
    }
    ~raw_request_callback_t () { reset (); }
    explicit operator bool () const noexcept { return _operations != nullptr; }
    void operator() (result_type result) const
    {
        if (!_operations)
            throw std::bad_function_call ();
        _operations->invoke (_storage, std::move (result));
    }

  private:
    void reset () noexcept
    {
        if (const auto *operations = std::exchange (_operations, nullptr))
            operations->destroy (_storage);
    }
    alignas (std::max_align_t) mutable std::byte _storage[128];
    const operations_t *_operations = nullptr;
};

// A send that the binding accepts immediately has its terminal admission
// result now.  Only a DONTWAIT rejection needs the binding-owned completion
// task that retries on writable readiness.
enum class raw_send_submission_state_t
{
    immediate,
    pending_backpressure
};

struct raw_send_submission_t
{
    raw_send_submission_state_t state;
    std::optional<result_t<zlink::submit_result_t>> immediate_result;
    std::shared_ptr<task_t<zlink::submit_result_t>> pending_completion;
};

enum class raw_reply_outcome_t
{
    delivered,
    message_too_large,
    no_room,     // the connection has no room now; the same reply can be submitted again
    target_gone, // the connection ended; no later submit can succeed
    terminated,  // the socket is closing or closed
    failed
};

// A binding completion can outlive both the selected route and the port.
// Only the first accepted send matters, even when the exchange is retried.
class raw_send_receipt_t
{
  public:
    explicit raw_send_receipt_t (std::shared_ptr<std::atomic_uint64_t> reads) :
        _reads (std::move (reads))
    {
    }

    void accept () noexcept
    {
        std::uint64_t unset = 0;
        _first_read.compare_exchange_strong (unset, _reads->load () + 1);
    }

    bool accepted_before (std::uint64_t read) const noexcept
    {
        const auto first = _first_read.load ();
        return first != 0 && first <= read;
    }

  private:
    std::shared_ptr<std::atomic_uint64_t> _reads;
    std::atomic_uint64_t _first_read{0};
};

class raw_route_port_t
{
  public:
    std::shared_ptr<raw_send_receipt_t> track_send () const
    {
        return std::make_shared<raw_send_receipt_t> (_reads);
    }

    explicit raw_route_port_t (
      zlink::router_socket_t &socket,
      std::shared_ptr<std::mutex> shared_socket_mutex = {},
      zlink::poll_event_flag_t receive_events = zlink::poll_event_flag_t::pollin,
      zlink::poller_t *shared_poller = nullptr,
      std::uintptr_t poller_slot = 1);

    raw_send_submission_t submit_send (std::span<const std::uint8_t> target_routing_id,
                                       raw_message_t parts,
                                       raw_send_stage_trace_t trace = {});
    raw_send_submission_t submit_send (std::span<const std::uint8_t> target_routing_id,
                                       std::vector<zlink::message_t> parts,
                                       raw_send_stage_trace_t trace = {});
    raw_send_submission_t submit_send (std::span<const std::uint8_t> target_routing_id,
                                       std::span<zlink::message_t> parts,
                                       raw_send_stage_trace_t trace = {},
                                       std::shared_ptr<raw_send_receipt_t> receipt = {});
    task_t<zlink::submit_result_t> send_result (const raw_bytes_t &target_routing_id,
                                                raw_message_t parts,
                                                raw_send_stage_trace_t trace = {});
    task_t<bool> send (const raw_bytes_t &target_routing_id, raw_message_t parts);
    void set_request_receive_source (
      std::function<runtime::mesh::service_liveness_registry_t::connection_t (
        std::span<const std::uint8_t>)> source)
    {
        _request_receive_source = std::move (source);
    }
    // Returns the submission only while it waits for admission. The caller that
    // decides the operation's deadline and cancellation withdraws it.
    using waiting_request_t = std::unique_ptr<runtime::foundation::waiting_submission_t>;
    waiting_request_t
    request (std::span<const std::uint8_t> target_routing_id,
             raw_message_t &&parts,
             std::chrono::milliseconds timeout,
             raw_request_callback_t completion,
             runtime::mesh::service_liveness_registry_t::connection_t admission = {},
             std::shared_ptr<task_completion_source_t<void>> admitted = {});
    waiting_request_t
    request (std::span<const std::uint8_t> target_routing_id,
             std::vector<zlink::message_t> &&parts,
             std::chrono::milliseconds timeout,
             raw_request_callback_t completion,
             runtime::mesh::service_liveness_registry_t::connection_t admission = {},
             std::shared_ptr<task_completion_source_t<void>> admitted = {});
    task_t<raw_request_completion_t>
    request (const raw_bytes_t &target_routing_id,
             raw_message_t parts,
             std::chrono::milliseconds timeout,
             runtime::mesh::service_liveness_registry_t::connection_t admission = {},
             std::shared_ptr<task_completion_source_t<void>> admitted = {});
    std::optional<zlink::poll_event_flag_t> poll (std::chrono::milliseconds timeout,
                                                  bool accept_application_receive = true);
    // For an owner that waits on the shared poller itself; poll() sets its own interest.
    // Only the waiting thread may change it. A failure leaves the poller as it was, so the
    // owner must stop waiting on this port. A closed port differs from nothing.
    bool pollin_differs (bool enabled);
    void set_pollin_enabled (bool enabled);
    // Armed at construction. Belongs to the thread that polls, like poll().
    // False when the poller did not take the change; the earlier setting stays.
    bool set_pollout_enabled (bool enabled) noexcept;
    void signal_activity () noexcept;
    bool receive_if_ready (zlink::received_t &record,
                           zlink::poll_event_flag_t revents,
                           std::uint64_t *read = nullptr);
    std::optional<raw_received_t> receive_if_ready (zlink::poll_event_flag_t revents);
    std::optional<raw_received_t> try_receive ();
    bool reply (const raw_received_t &request, raw_message_t parts);
    bool reply (const raw_received_t &request, std::vector<zlink::message_t> messages);
    bool reply (const zlink::routing_id_t &source,
                const zlink::reply_token_t &token,
                raw_message_t parts);
    bool reply (const zlink::routing_id_t &source,
                const zlink::reply_token_t &token,
                std::vector<zlink::message_t> parts);
    raw_reply_outcome_t reply_with_outcome (const zlink::routing_id_t &source,
                                            const zlink::reply_token_t &token,
                                            std::vector<zlink::message_t> parts);
    // Keeps the message for another submit unless it was delivered.
    raw_reply_outcome_t reply_with_outcome (const zlink::routing_id_t &source,
                                            const zlink::reply_token_t &token,
                                            zlink::message_t &message,
                                            std::exception_ptr &error);
    // Disconnects the peer when `route_generation` is still its selected route. False when that
    // connection already ended or another connection of the RID took its place. Belongs to the
    // thread that polls. Core may wait up to 10 s here; replies of other threads go on meanwhile.
    bool disconnect_route (const zlink::routing_id_t &peer, std::uint64_t route_generation);
    void close ();

  private:
    template <typename Parts>
    raw_send_submission_t submit_send_impl (std::span<const std::uint8_t> target_routing_id,
                                            Parts parts,
                                            raw_send_stage_trace_t trace,
                                            std::shared_ptr<raw_send_receipt_t> receipt = {});
    template <typename Parts>
    waiting_request_t
    request_impl (std::span<const std::uint8_t> target_routing_id,
                  Parts &&parts,
                  std::chrono::milliseconds timeout,
                  raw_request_callback_t completion,
                  runtime::mesh::service_liveness_registry_t::connection_t admission,
                  std::shared_ptr<task_completion_source_t<void>> admitted);

    void set_pollin_enabled_locked (bool enabled);
    std::function<runtime::mesh::service_liveness_registry_t::connection_t (
      std::span<const std::uint8_t>)>
      _request_receive_source;
    std::unique_ptr<zlink::poller_t> _owned_poller;
    zlink::poller_t *_poller;
    std::uintptr_t _poller_slot;
    zlink::router_socket_t *_socket;
    // Poller registration/wait/close have their own resource lifetime. A
    // blocking wait must not hold the independent socket submission gate.
    std::shared_ptr<std::atomic_uint64_t> _reads = std::make_shared<std::atomic_uint64_t> (0);
    std::mutex _poller_mutex;
    std::shared_ptr<std::mutex> _socket_mutex;
    zlink::poll_event_flag_t _receive_events;
    // The interest the poller holds now.
    bool _pollin_enabled = true;
    bool _pollout_enabled = true;
    runtime::eventing::runtime_wake_timer_t _wake_timer;
};

} // namespace zlink::framework::detail::backend
