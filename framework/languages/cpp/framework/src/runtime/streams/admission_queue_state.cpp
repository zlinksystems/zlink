/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/streams/admission_queue_state.hpp"

#include <algorithm>
#include <limits>

namespace zlink::framework::runtime::admission_queue
{
namespace
{
constexpr auto report_validity = std::chrono::seconds (3);
constexpr auto position_interval = std::chrono::seconds (5);
constexpr std::chrono::milliseconds rate_window = std::chrono::seconds (30);
}

queue_time_t queue_time_t::now ()
{
    const auto wall = std::chrono::duration_cast<std::chrono::milliseconds> (
      std::chrono::system_clock::now ().time_since_epoch ());
    return {std::chrono::steady_clock::now (), static_cast<std::uint64_t> (wall.count ())};
}

queue_state_t::queue_state_t (std::shared_ptr<const ticket_signer_t> tickets,
                              std::optional<std::int32_t> global_limit,
                              std::uint64_t epoch) :
    _tickets (std::move (tickets)), _global_limit (global_limit), _epoch (epoch)
{
}

enqueue_reply_t queue_state_t::enqueue (connection_t connection, queue_time_t now)
{
    expire (now);
    auto place = find (connection);
    if (place == _waiters.end ())
        place = add (std::move (connection));
    issue (now);
    return {_epoch, deliver (place->second, position_of (rank_of (place)), now.steady)};
}

std::set<owner_t> queue_state_t::accept_report (const node_report_t &report, queue_time_t now)
{
    expire (now);
    const std::set held (report.held.begin (), report.held.end ());
    std::erase_if (_permits, [&] (const auto &entry) {
        const auto &[id, permit] = entry;
        return permit.node == report.node && permit.request_seq <= report.resolved_request_seq
               && !held.contains (id);
    });
    _reports.insert_or_assign (
      report.node, report_state_t{now.steady, std::max (0, report.limit - report.in_flight)});
    for (const auto &session : report.ended) {
        if (const auto place = find (connection_of (report.node, session));
            place != _waiters.end ())
            remove (place);
    }
    for (const auto &session : report.used) {
        const auto place = find (connection_of (report.node, session));
        if (place == _waiters.end ())
            continue;
        if (!place->second.ticket) {
            remove (place);
            continue;
        }
        unlink (place);
        place->second.ticket_delivery = ticket_delivery_t::used;
        link (place);
    }
    return issue (now) ? permit_owners () : std::set<owner_t>{};
}

report_reply_t queue_state_t::finish_report (const node_t &node,
                                             queue_time_t now,
                                             const std::set<owner_t> &expired)
{
    if (!expired.empty ()) {
        for (const auto &owner : expired)
            owner_lease_ended (owner);
        expire (now);
        (void) issue (now);
    }
    report_reply_t reply{_epoch, {}};
    std::size_t rank = 0;
    for (auto &[order, waiter] : _waiters) {
        if (!waiter.ticket)
            ++rank;
        if (node_of (waiter.connection) != node)
            continue;
        if (waiter.ticket) {
            if (waiter.ticket_delivery == ticket_delivery_t::pending)
                reply.deliveries.push_back (deliver (waiter, {}, now.steady));
        } else {
            const auto position = position_of (rank);
            if (waiter.last_position != position
                || now.steady - waiter.last_push >= position_interval)
                reply.deliveries.push_back (deliver (waiter, position, now.steady));
        }
    }
    return reply;
}

std::uint64_t queue_state_t::admit (const admit_request_t &request, queue_time_t now)
{
    expire (now);
    const auto place = find (request.connection);
    if (place == _waiters.end () || !valid_ticket (place->second, now.unix_ms))
        return 0;

    if (request.epoch == _epoch && _global_limit && !permit_limit_reached ()) {
        std::uint64_t id;
        do {
            id = random_nonzero_u64 ();
        } while (_permits.contains (id));
        _permits.emplace (
          id, permit_t{node_of (request.connection), request.owner, request.request_seq});
        return id;
    }
    return_to_node_front (place);
    return 0;
}

void queue_state_t::release (const release_t &release)
{
    const auto permit = _permits.find (release.permit_id);
    if (permit != _permits.end () && permit->second.node == release.node)
        _permits.erase (permit);
}

bool queue_state_t::permit_limit_reached () const
{
    return _global_limit && _permits.size () >= static_cast<std::size_t> (*_global_limit);
}

std::set<owner_t> queue_state_t::permit_owners_at_limit (const admit_request_t &request,
                                                         queue_time_t now) const
{
    if (request.epoch != _epoch || !permit_limit_reached ())
        return {};
    const auto found = _by_connection.find (request.connection);
    if (found == _by_connection.end () || !valid_ticket (found->second->second, now.unix_ms))
        return {};
    return permit_owners ();
}

std::set<owner_t> queue_state_t::permit_owners () const
{
    std::set<owner_t> result;
    for (const auto &[id, permit] : _permits)
        result.insert (permit.owner);
    return result;
}

void queue_state_t::owner_lease_ended (const owner_t &owner)
{
    std::erase_if (_permits, [&] (const auto &entry) { return entry.second.owner == owner; });
}

std::size_t
queue_state_t::connection_hash_t::operator() (const connection_t &connection) const noexcept
{
    const auto text = [] (const bytes_t &bytes) {
        return std::string_view (reinterpret_cast<const char *> (bytes.data ()), bytes.size ());
    };
    auto seed = std::hash<std::string_view>{}(text (connection.session_rid));
    constexpr std::size_t hash_mix_constant = 0x9e3779b9U;
    for (const auto value : {std::hash<std::string_view>{}(text (connection.node_rid)),
                             std::hash<std::uint64_t>{}(connection.node_generation),
                             std::hash<std::string>{}(connection.stream_name)})
        seed ^= value + hash_mix_constant + (seed << 6U) + (seed >> 2U);
    return seed;
}

queue_state_t::waiters_t::iterator queue_state_t::find (const connection_t &connection)
{
    const auto found = _by_connection.find (connection);
    return found == _by_connection.end () ? _waiters.end () : found->second;
}

queue_state_t::waiters_t::iterator queue_state_t::add (connection_t connection)
{
    const auto place = _waiters.emplace_hint (_waiters.end (), order_t{.arrival = ++_last_order},
                                              waiter_t{.connection = std::move (connection)});
    _by_connection.emplace (place->second.connection, place);
    link (place);
    return place;
}

void queue_state_t::remove (waiters_t::iterator place)
{
    unlink (place);
    _by_connection.erase (place->second.connection);
    _waiters.erase (place);
}

void queue_state_t::set_ticket (waiters_t::iterator place,
                                issued_ticket_t ticket,
                                std::uint64_t expiration)
{
    unlink (place);
    place->second.ticket = std::move (ticket);
    place->second.expiration = expiration;
    link (place);
}

void queue_state_t::return_to_node_front (waiters_t::iterator place)
{
    unlink (place);
    auto &waiter = place->second;
    waiter.ticket.reset ();
    waiter.last_position.reset ();
    waiter.ticket_delivery = ticket_delivery_t::pending;
    const auto queue = _node_queues.find (node_of (waiter.connection));
    if (queue != _node_queues.end () && *queue->second.queued.begin () < place->first) {
        auto entry = _waiters.extract (place);
        entry.key () = {queue->second.queued.begin ()->arrival,
                        -static_cast<std::int64_t> (++_last_order)};
        place = _waiters.insert (std::move (entry)).position;
        _by_connection.find (place->second.connection)->second = place;
    }
    link (place);
}

void queue_state_t::link (waiters_t::iterator place)
{
    const auto &[order, waiter] = *place;
    if (waiter.ticket)
        _expirations.emplace (waiter.expiration, order);
    if (!waiter.is_queued ())
        return;
    auto &queue = _node_queues[node_of (waiter.connection)];
    queue.queued.insert (queue.queued.end (), order);
    if (!waiter.ticket)
        queue.without_ticket.insert (queue.without_ticket.end (), order);
}

void queue_state_t::unlink (waiters_t::iterator place)
{
    const auto &[order, waiter] = *place;
    if (waiter.ticket)
        _expirations.erase ({waiter.expiration, order});
    const auto queue = _node_queues.find (node_of (waiter.connection));
    if (queue == _node_queues.end ())
        return;
    queue->second.queued.erase (order);
    queue->second.without_ticket.erase (order);
    if (queue->second.queued.empty ())
        _node_queues.erase (queue);
}

std::size_t queue_state_t::rank_of (waiters_t::const_iterator place) const
{
    // Counted from the back, where a new waiter is.
    std::size_t waiting = 0;
    for (const auto &[node, queue] : _node_queues)
        waiting += queue.without_ticket.size ();
    const auto behind = std::count_if (std::next (place), _waiters.end (),
                                       [] (const auto &entry) { return !entry.second.ticket; });
    return waiting - static_cast<std::size_t> (behind);
}

bool queue_state_t::valid_ticket (const waiter_t &waiter, std::uint64_t now) noexcept
{
    return waiter.ticket && now < waiter.expiration;
}

void queue_state_t::expire (queue_time_t now)
{
    while (!_expirations.empty ()) {
        const auto place = _waiters.find (_expirations.begin ()->second);
        if (valid_ticket (place->second, now.unix_ms))
            break;
        remove (place);
    }
    std::erase_if (_reports, [&] (const auto &entry) {
        return now.steady - entry.second.received > report_validity;
    });
    while (!_issued_at.empty () && now.steady - _issued_at.front () >= rate_window)
        _issued_at.pop_front ();
}

std::size_t queue_state_t::global_budget () const
{
    if (!_global_limit)
        return _waiters.size ();
    auto outstanding = _permits.size ();
    for (const auto &[node, queue] : _node_queues)
        outstanding += queue.queued.size () - queue.without_ticket.size ();
    const auto limit = static_cast<std::size_t> (*_global_limit);
    return limit > outstanding ? limit - outstanding : 0;
}

bool queue_state_t::issue (queue_time_t now)
{
    auto available = global_budget ();
    if (!available && _permits.empty ())
        return false;
    for (;; --available) {
        const node_queue_t *next = nullptr;
        report_state_t *next_report = nullptr;
        for (const auto &[node, queue] : _node_queues) {
            if (queue.without_ticket.empty ()
                || (next && *next->without_ticket.begin () < *queue.without_ticket.begin ()))
                continue;
            const auto report = _reports.find (node);
            if (report == _reports.end () || !report->second.budget)
                continue;
            next = &queue;
            next_report = &report->second;
        }
        if (!next)
            return false;
        if (!available)
            return !_permits.empty ();
        const auto place = _waiters.find (*next->without_ticket.begin ());
        const auto expiration = now.unix_ms + ticket_lifetime_ms;
        set_ticket (place,
                    {_tickets->issue (place->second.connection, _epoch, expiration),
                     static_cast<std::int32_t> (ticket_lifetime_ms)},
                    expiration);
        --next_report->budget;
        _issued_at.push_back (now.steady);
    }
}

std::int32_t queue_state_t::estimate_wait_ms (std::int32_t position, std::size_t issued)
{
    const auto numerator =
      static_cast<std::uint64_t> (position) * (issued ? rate_window.count () : 1000);
    const auto denominator = issued ? issued : 1;
    const auto delay = numerator / denominator + (numerator % denominator != 0);
    return static_cast<std::int32_t> (
      std::min<std::uint64_t> (delay, std::numeric_limits<std::int32_t>::max ()));
}

position_t queue_state_t::position_of (std::size_t position) const
{
    const auto rank = static_cast<std::int32_t> (
      std::min (position, static_cast<std::size_t> (std::numeric_limits<std::int32_t>::max ())));
    return {rank, estimate_wait_ms (rank, _issued_at.size ())};
}

delivery_t queue_state_t::deliver (waiter_t &waiter, position_t position, steady_time_t now)
{
    if (waiter.ticket) {
        if (waiter.ticket_delivery == ticket_delivery_t::pending)
            waiter.ticket_delivery = ticket_delivery_t::delivered;
        return {session_of (waiter.connection), *waiter.ticket};
    }
    waiter.last_position = position;
    waiter.last_push = now;
    return {session_of (waiter.connection), position};
}

} // namespace zlink::framework::runtime::admission_queue
