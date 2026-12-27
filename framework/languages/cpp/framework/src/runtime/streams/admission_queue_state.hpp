/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/streams/admission_queue_messages.hpp"

#include <chrono>
#include <deque>
#include <map>
#include <memory>
#include <set>
#include <unordered_map>

namespace zlink::framework::runtime::admission_queue
{

struct queue_time_t
{
    std::chrono::steady_clock::time_point steady;
    std::uint64_t unix_ms;

    static queue_time_t now ();
};

class queue_state_t
{
  public:
    queue_state_t (std::shared_ptr<const ticket_signer_t> tickets,
                   std::optional<std::int32_t> global_limit,
                   std::uint64_t epoch = random_nonzero_u64 ());
    queue_state_t (const queue_state_t &) = delete;
    queue_state_t &operator= (const queue_state_t &) = delete;
    queue_state_t (queue_state_t &&) = default;
    queue_state_t &operator= (queue_state_t &&) = default;

    enqueue_reply_t enqueue (connection_t connection, queue_time_t now);
    std::set<owner_t> accept_report (const node_report_t &report, queue_time_t now);
    report_reply_t
    finish_report (const node_t &node, queue_time_t now, const std::set<owner_t> &expired = {});
    std::uint64_t admit (const admit_request_t &request, queue_time_t now);
    void release (const release_t &release);
    std::set<owner_t> permit_owners_at_limit (const admit_request_t &request,
                                              queue_time_t now) const;
    void owner_lease_ended (const owner_t &owner);

    static std::int32_t estimate_wait_ms (std::int32_t position, std::size_t issued);

  private:
    friend struct queue_fixture_t;
    using steady_time_t = std::chrono::steady_clock::time_point;

    enum class ticket_delivery_t
    {
        pending,
        delivered,
        used
    };

    struct waiter_t
    {
        connection_t connection;
        std::optional<issued_ticket_t> ticket;
        std::uint64_t expiration{};
        std::optional<position_t> last_position;
        ticket_delivery_t ticket_delivery = ticket_delivery_t::pending;
        steady_time_t last_push;

        bool is_queued () const noexcept { return ticket_delivery != ticket_delivery_t::used; }
    };

    // Position in the mesh-wide FIFO. A waiter put back in front of another one of its node takes
    // that waiter's arrival and a lower returned value, so it stays between the same neighbours.
    struct order_t
    {
        std::uint64_t arrival{};
        std::int64_t returned{};
        auto operator<=> (const order_t &) const = default;
    };
    using waiters_t = std::map<order_t, waiter_t>;

    struct node_queue_t
    {
        std::set<order_t> queued;
        std::set<order_t> without_ticket;
    };

    struct connection_hash_t
    {
        std::size_t operator() (const connection_t &connection) const noexcept;
    };

    struct report_state_t
    {
        steady_time_t received;
        std::int32_t budget;
    };

    struct permit_t
    {
        node_t node;
        owner_t owner;
        std::uint64_t request_seq;
    };

    waiters_t::iterator add (connection_t connection);
    void remove (waiters_t::iterator place);
    void set_ticket (waiters_t::iterator place, issued_ticket_t ticket, std::uint64_t expiration);
    void return_to_node_front (waiters_t::iterator place);
    void link (waiters_t::iterator place);
    void unlink (waiters_t::iterator place);
    waiters_t::iterator find (const connection_t &connection);
    std::size_t rank_of (waiters_t::const_iterator place) const;
    void expire (queue_time_t now);
    bool issue (queue_time_t now);
    std::set<owner_t> permit_owners () const;
    std::size_t global_budget () const;
    bool permit_limit_reached () const;
    static bool valid_ticket (const waiter_t &waiter, std::uint64_t now) noexcept;
    position_t position_of (std::size_t position) const;
    delivery_t deliver (waiter_t &waiter, position_t position, steady_time_t now);

    std::shared_ptr<const ticket_signer_t> _tickets;
    std::optional<std::int32_t> _global_limit;
    std::uint64_t _epoch;
    waiters_t _waiters;
    // Views of _waiters. link () and unlink () are the only writers of the last two.
    std::unordered_map<connection_t, waiters_t::iterator, connection_hash_t> _by_connection;
    std::map<node_t, node_queue_t> _node_queues;
    std::set<std::pair<std::uint64_t, order_t>> _expirations;
    std::uint64_t _last_order = 0;
    std::map<node_t, report_state_t> _reports;
    std::map<std::uint64_t, permit_t> _permits;
    std::deque<steady_time_t> _issued_at;
};

} // namespace zlink::framework::runtime::admission_queue
