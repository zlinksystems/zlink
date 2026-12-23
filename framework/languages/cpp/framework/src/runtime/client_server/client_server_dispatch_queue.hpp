/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/messaging/envelope_codec.hpp"

#include <zlink/Contracts/Messaging/received.hpp>
#include <zlink/framework/contracts/messaging/message_context.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

namespace zlink::framework::runtime::client_server
{

// Per-message dispatch record owned by a ClientServer server.
// Carries only the fields required for ClientServer dispatch: received message, decoded
// ChannelHeader, payload position, execution permit, and UTC receive time.
struct client_server_record_t
{
    zlink::received_t received;
    messaging::envelope_header_t header{.content_type = {}};
    std::optional<zlink::framework::detail::payload_slice_t> payload;
    application_job_queue_t::permit_t permit;
    std::chrono::system_clock::time_point received_at{};
};

// Traces `received` and `admitted` for one record as it enters the queue of `channel_name`.
void trace_record_admission (const dispatch_options_t &options,
                             const std::string &channel_name,
                             client_server_record_t &record);

// Single-owner FIFO dispatch queue for one ClientServer server.
// Under one mutex this queue maintains:
//  - atomic closed check + permit mark_queued + FIFO enqueue
//  - atomic FIFO pop + in-flight count increment (pending + in_flight never drops to 0
//    while an accepted record is being dispatched or awaited)
//  - one wake rule: outside a receive turn, pending records always have exactly one
//    scheduled drain; the executor decides which worker runs it
//  - bounded wait_until_drained(deadline) for graceful shutdown
class client_server_dispatch_queue_t
{
    struct state_t;

  public:
    using utc_clock_t = std::function<std::chrono::system_clock::time_point ()>;

    // Move-only RAII token keeping one popped record accounted as in-flight until
    // its physical terminal completes.
    class active_guard_t
    {
      public:
        active_guard_t () noexcept = default;
        active_guard_t (active_guard_t &&other) noexcept;
        active_guard_t &operator= (active_guard_t &&other) noexcept;
        active_guard_t (const active_guard_t &) = delete;
        active_guard_t &operator= (const active_guard_t &) = delete;
        ~active_guard_t () noexcept;

        void reset () noexcept;
        explicit operator bool () const noexcept { return static_cast<bool> (_state); }

      private:
        friend class client_server_dispatch_queue_t;
        explicit active_guard_t (std::shared_ptr<state_t> state) noexcept;
        std::shared_ptr<state_t> _state;
    };

    struct active_record_t
    {
        client_server_record_t record;
        active_guard_t active;
    };

    explicit client_server_dispatch_queue_t (utc_clock_t utc_clock = {});
    ~client_server_dispatch_queue_t () noexcept = default;

    client_server_dispatch_queue_t (const client_server_dispatch_queue_t &) = delete;
    client_server_dispatch_queue_t &operator= (const client_server_dispatch_queue_t &) = delete;

    using dispatch_callback_t = std::function<bool ()>;
    using reject_callback_t = std::function<void (client_server_record_t &)>;

    void bind_dispatch (dispatch_callback_t on_ready, reject_callback_t on_reject = {});

    void begin_receive_turn () noexcept;
    void end_receive_turn ();

    // Atomically checks closed, stamps received_at if unset (outside the mutex),
    // marks permit queued, runs optional on_admitted hook before publication,
    // and appends to FIFO. Returns false without modifying `record` when closed.
    bool try_enqueue (client_server_record_t &record,
                      const std::function<void (client_server_record_t &)> &on_admitted = {});

    // Batch form of try_enqueue: stamps received_at outside the mutex, then commits
    // all records under one lock and coalesces worker notification.
    // Returns 0 without modifying `records` when closed.
    std::size_t
    try_enqueue_batch (std::vector<client_server_record_t> &records,
                       const std::function<void (client_server_record_t &)> &on_admitted = {});

    // Atomically pops the front record and increments in_flight_count. The worker that runs a
    // scheduled drain passes entering_drain on its first pop: that consumes the scheduled drain
    // and schedules the next one while records remain, so a blocked handler never strands them.
    std::optional<active_record_t> try_pop (bool entering_drain = false);

    void close () noexcept;
    bool is_closed () const noexcept;

    std::size_t pending_count () const noexcept;
    std::size_t in_flight_count () const noexcept;

    bool wait_until_drained (std::chrono::steady_clock::time_point deadline) noexcept;

  private:
    using dispatch_ref_t = std::shared_ptr<const dispatch_callback_t>;
    using reject_ref_t = std::shared_ptr<const reject_callback_t>;

    std::optional<active_record_t> try_pop_for_rejection () noexcept;
    dispatch_ref_t take_ready_locked () noexcept;
    static void finish_active (state_t &state) noexcept;
    void invoke_ready (const dispatch_ref_t &notify);

    std::shared_ptr<state_t> _state;
};

} // namespace zlink::framework::runtime::client_server
