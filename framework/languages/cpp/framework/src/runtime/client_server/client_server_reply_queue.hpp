/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/messaging/request_receipt.hpp"

#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Messaging/received.hpp>
#include <zlink/framework/contracts/errors/error.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <list>
#include <map>
#include <mutex>
#include <optional>
#include <string_view>
#include <unordered_map>
#include <utility>

namespace zlink::framework::runtime::client_server
{

// The Client connection a request came from. The route generation separates two connections that
// use one RID.
struct reply_connection_t
{
    zlink::routing_id_t client;
    std::uint64_t route_generation = 0;

    friend bool operator== (const reply_connection_t &a, const reply_connection_t &b) noexcept
    {
        return a.route_generation == b.route_generation && a.client == b.client;
    }
};

using messaging::request_receipt_t;

// The end of ChannelHeader.deadline on the monotonic clock. A missing, unreadable or already past
// deadline gives nullopt: such a request has no deadline.
std::optional<std::chrono::steady_clock::time_point>
request_deadline (std::optional<std::string_view> text, const request_receipt_t &receipt) noexcept;

enum class reply_submit_t
{
    sent,
    no_room,
    target_gone,
    terminated,
    too_large,
    failed
};

// What happened to a reply that did not simply go out.
enum class reply_event_t
{
    target_gone, // dropped: the connection ended
    shutdown,    // dropped: the Server stops
    expired,     // a DeadlineExceeded error reply took its place
    too_large,   // a Rejected error reply took its place
    failed       // an InternalFailure error reply took its place
};

enum class reply_issue_t
{
    sent,
    waiting,
    dropped
};

// Gives an owned header of the request. Read only when its reply does not go out at once.
using request_header_t = std::function<messaging::envelope_header_t ()>;

/*
 * Spec 03-client-server-channel.ko.md §5.4: every reply of one ClientServer Server ROUTER.
 *
 * issue() submits a reply, or queues it when its connection has no room or already has waiting
 * replies. The thread that receives from the socket calls flush(). One mutex covers each submit
 * together with the queue change that follows from its result, so replies of one connection keep
 * their order, no reply is submitted twice, and finish() cannot drop a reply that is being
 * submitted. The socket uses SNDTIMEO 0; no submit waits.
 */
class client_server_reply_queue_t
{
  public:
    using clock_t = std::chrono::steady_clock;

    static constexpr std::chrono::milliseconds retry_interval{5};
    // Allowance for the clock difference of the two hosts.
    static constexpr std::chrono::seconds deadline_allowance{2};
    // A connection that accepts no reply for this long is disconnected (#reply-wait-stall).
    static constexpr std::chrono::seconds stall_limit{60};

    struct hooks_t
    {
        // Keeps the message valid unless the result is `sent`. Runs under the queue mutex.
        std::function<reply_submit_t (const reply_connection_t &,
                                      const zlink::reply_token_t &,
                                      zlink::message_t &,
                                      std::exception_ptr &)>
          submit;
        // Read when a reply starts to wait and right after a failed disconnect returns.
        std::function<clock_t::time_point ()> now;
        // The first reply started to wait: the receiving thread has to read retry() again.
        std::function<void ()> wake;
        // Job memory, by payload bytes. Charging runs under the queue mutex; releasing does not,
        // because it can hand a permit to a waiting receiver.
        std::function<void (std::uint64_t)> charge_memory;
        std::function<void (std::uint64_t)> release_memory;
        // Ends a stalled connection. True when it has ended, false to try again after stall_limit.
        // The receiving thread calls it without the queue mutex.
        std::function<bool (const reply_connection_t &)> disconnect;
        // The one place that records replies, for each event once. Runs without the queue mutex.
        std::function<void (const messaging::envelope_header_t &request,
                            reply_event_t event,
                            const std::exception_ptr &error)>
          report;
        // Optional hook run before building an error reply (e.g. to inject a failure).
        std::function<void ()> before_error_reply = {};
    };

    // How the receiving thread waits: no value means that no reply waits.
    struct retry_t
    {
        std::optional<clock_t::time_point> at;
        // False after a round that moved nothing: a POLLOUT that stays ready must not end the wait,
        // and a flush() before `at` submits nothing.
        bool watch_pollout = false;
    };

    explicit client_server_reply_queue_t (hooks_t hooks);
    client_server_reply_queue_t (const client_server_reply_queue_t &) = delete;
    client_server_reply_queue_t &operator= (const client_server_reply_queue_t &) = delete;

    reply_issue_t issue (const reply_connection_t &connection,
                         const zlink::reply_token_t &token,
                         zlink::message_t message,
                         const request_header_t &request,
                         const request_receipt_t &receipt);

    // Both belong to the receiving thread, which calls them each time it wakes.
    void flush (clock_t::time_point now);
    retry_t retry (clock_t::time_point now);

    // True when nothing waits any more. At the deadline it calls finish().
    bool wait_empty_until (clock_t::time_point deadline);
    // Drops every waiting reply. A later reply is dropped without a submit.
    void finish ();

    friend struct client_server_location_runtime_test_access_t;

    std::size_t waiting () const noexcept { return _waiting.load (std::memory_order_acquire); }
    // Waiting replies that still have a deadline: all that an expiry pass can look at.
    std::size_t waiting_with_deadline ();

  private:
    struct connection_hash_t
    {
        std::size_t operator() (const reply_connection_t &value) const noexcept
        {
            return std::hash<zlink::routing_id_t>{}(value.client)
                   ^ (std::hash<std::uint64_t>{}(value.route_generation) * 0x9e3779b97f4a7c15ULL);
        }
    };

    struct waiting_reply_t;
    struct connection_replies_t;
    using replies_t = std::list<waiting_reply_t>;

    struct expiry_t
    {
        std::pair<const reply_connection_t, connection_replies_t> *connection;
        replies_t::iterator reply;
    };
    // The replies that have a deadline, earliest first.
    using expiries_t = std::multimap<clock_t::time_point, expiry_t>;

    struct waiting_reply_t
    {
        zlink::reply_token_t token;
        zlink::message_t message;
        messaging::envelope_header_t request;
        std::uint64_t bytes = 0;
        // Set by enqueue_locked(). A replaced reply keeps the place of the original.
        std::uint64_t order = 0;
        std::optional<expiries_t::iterator> expiry;
        bool replaced = false;
        // Reported by settle(). Nothing when the reply was sent.
        std::optional<reply_event_t> event;
        std::exception_ptr error;
    };

    struct connection_replies_t
    {
        replies_t replies;
        std::uint64_t visited_round = 0;
        // Core accepted the last reply, the first one started to wait, or a disconnect failed.
        clock_t::time_point stalled_since;
        bool stalled = false;
    };
    using connections_t =
      std::unordered_map<reply_connection_t, connection_replies_t, connection_hash_t>;

    reply_submit_t submit_locked (const reply_connection_t &connection,
                                  const zlink::reply_token_t &token,
                                  zlink::message_t &message,
                                  std::exception_ptr &error) noexcept;
    void enqueue_locked (const reply_connection_t &connection,
                         waiting_reply_t &&reply,
                         std::optional<clock_t::time_point> expires_at,
                         clock_t::time_point now);
    void forget_expiry_locked (waiting_reply_t &reply) noexcept;
    // Moves the reply out of its queue; settle() completes it without the mutex.
    void end_locked (replies_t &replies,
                     replies_t::iterator reply,
                     std::optional<reply_event_t> event,
                     replies_t &ended) noexcept;
    void end_all_locked (replies_t &replies, reply_event_t event, replies_t &ended) noexcept;
    // Puts a small error reply in the same place. False when there is no memory for one: the
    // original then stays.
    bool replace_locked (replies_t &replies,
                         replies_t::iterator reply,
                         reply_event_t event,
                         replies_t &ended) noexcept;
    void expire_locked (clock_t::time_point now, replies_t &ended) noexcept;
    void run_round_locked (clock_t::time_point now, replies_t &ended) noexcept;
    void disconnect_stalled (replies_t &ended);
    void settle (replies_t &ended);

    const hooks_t _hooks;
    std::mutex _mutex;
    std::condition_variable _empty;
    connections_t _connections;
    expiries_t _expiries;
    // Written under the mutex; the receiving thread reads it alone while no reply waits.
    std::atomic<std::size_t> _waiting{0};
    std::optional<clock_t::time_point> _retry_at;
    bool _watch_pollout = true;
    std::uint64_t _next_order = 0;
    std::uint64_t _round = 0;
    // The round goes on in the next call. It sends only replies older than _round_end.
    bool _round_open = false;
    std::uint64_t _round_end = 0;
    bool _round_progressed = false;
    bool _round_cut = false;
    bool _replace_failed = false;
    std::size_t _stalled = 0;
    bool _finished = false;
};

} // namespace zlink::framework::runtime::client_server
