/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/mesh/service_liveness_registry.hpp"

#include <algorithm>
#include <limits>
#include <stdexcept>
#include <utility>

namespace zlink::framework::runtime::mesh
{

service_liveness_registry_t::service_liveness_registry_t (runtime::state_lane_t &lane,
                                                          std::chrono::milliseconds probe_interval,
                                                          std::chrono::milliseconds peer_timeout) :
    _probe_interval (probe_interval), _peer_timeout (peer_timeout), _lane (lane)
{
    if (_probe_interval <= std::chrono::milliseconds::zero () || _peer_timeout <= _probe_interval) {
        throw std::invalid_argument (
          "service liveness requires a positive probe interval and larger timeout");
    }
}

bool service_liveness_registry_t::byte_vector_less_t::operator() (
  const std::vector<std::uint8_t> &left, const std::vector<std::uint8_t> &right) const noexcept
{
    return std::lexicographical_compare (left.begin (), left.end (), right.begin (), right.end ());
}

service_liveness_registry_t::connection_t
service_liveness_registry_t::admit (std::vector<std::uint8_t> node_routing_id,
                                    std::vector<std::uint8_t> connection_id,
                                    clock_t::time_point now)
{
    return _lane
      .run (
        [&] { return admit_owned (std::move (node_routing_id), std::move (connection_id), now); })
      .get ();
}

service_liveness_registry_t::connection_t
service_liveness_registry_t::admit_owned (std::vector<std::uint8_t> node_routing_id,
                                          std::vector<std::uint8_t> connection_id,
                                          clock_t::time_point now)
{
    if (node_routing_id.empty () || connection_id.empty ()) {
        throw std::invalid_argument (
          "service liveness admission requires node and connection identities");
    }

    const auto found = _peers.find (node_routing_id);
    if (found != _peers.end () && found->second->connection_id == connection_id)
        return found->second;
    auto peer = std::make_shared<peer_t> (std::move (connection_id), now, _peer_timeout);
    // This peer cannot be read either, so none of its time passes until it is.
    if (_receive_state.load (std::memory_order_relaxed) == receive_state_t::blocked)
        pause_owned (*peer, now);
    _peers.insert_or_assign (std::move (node_routing_id), peer);
    // A new peer is due for its first probe at once.
    _next_due.store (unknown_due, std::memory_order_release);
    return peer;
}

service_liveness_registry_t::connection_t
service_liveness_registry_t::connection (const std::vector<std::uint8_t> &node_routing_id) const
{
    return _lane
      .run ([&, this] {
          const auto found = _peers.find (node_routing_id);
          return found == _peers.end () ? connection_t{} : found->second;
      })
      .get ();
}

bool service_liveness_registry_t::disconnect (const std::vector<std::uint8_t> &node_routing_id,
                                              const std::vector<std::uint8_t> &connection_id)
{
    return _lane.run ([&] { return disconnect_owned (node_routing_id, connection_id); }).get ();
}

bool service_liveness_registry_t::disconnect_owned (
  const std::vector<std::uint8_t> &node_routing_id, const std::vector<std::uint8_t> &connection_id)
{
    const auto found = _peers.find (node_routing_id);
    if (found == _peers.end () || found->second->connection_id != connection_id) {
        return false;
    }
    _peers.erase (found);
    return true;
}

std::optional<std::uint64_t>
service_liveness_registry_t::acknowledge (const std::vector<std::uint8_t> &node_routing_id,
                                          std::span<const std::uint8_t> connection_id,
                                          std::uint64_t probe_id,
                                          clock_t::time_point now)
{
    return _lane
      .run ([&] { return acknowledge_owned (node_routing_id, connection_id, probe_id, now); })
      .get ();
}

std::optional<std::uint64_t>
service_liveness_registry_t::acknowledge_owned (const std::vector<std::uint8_t> &node_routing_id,
                                                std::span<const std::uint8_t> connection_id,
                                                std::uint64_t probe_id,
                                                clock_t::time_point now)
{
    const auto found = _peers.find (node_routing_id);
    if (found == _peers.end ()
        || !std::equal (found->second->connection_id.begin (), found->second->connection_id.end (),
                        connection_id.begin (), connection_id.end ()))
        return std::nullopt;
    found->second->record_received (now);
    if (!found->second->outstanding_probe || *found->second->outstanding_probe != probe_id)
        return std::nullopt;
    found->second->outstanding_probe.reset ();
    return std::exchange (found->second->confirmation, 0);
}

std::optional<service_probe_t>
service_liveness_registry_t::confirm (const std::vector<std::uint8_t> &node_routing_id,
                                      std::span<const std::uint8_t> connection_id,
                                      std::uint64_t confirmation,
                                      clock_t::time_point now)
{
    return _lane
      .run ([&] { return confirm_owned (node_routing_id, connection_id, confirmation, now); })
      .get ();
}

std::optional<service_probe_t>
service_liveness_registry_t::confirm_owned (const std::vector<std::uint8_t> &node_routing_id,
                                            std::span<const std::uint8_t> connection_id,
                                            std::uint64_t confirmation,
                                            clock_t::time_point now)
{
    const auto found = _peers.find (node_routing_id);
    if (found == _peers.end ())
        return std::nullopt;
    auto &peer = *found->second;
    if (!std::ranges::equal (peer.connection_id, connection_id)
        || (peer.outstanding_probe && peer.confirmation >= confirmation))
        return std::nullopt;
    peer.outstanding_probe = take_probe_id_owned ();
    peer.confirmation = confirmation;
    peer.next_probe = now + _probe_interval;
    publish_next_due_owned ();
    return service_probe_t{node_routing_id, peer.connection_id, *peer.outstanding_probe};
}

// The wire has no probe ID 0.
std::uint64_t service_liveness_registry_t::take_probe_id_owned () noexcept
{
    if (_next_probe_id == 0)
        _next_probe_id = 1;
    return _next_probe_id++;
}

std::optional<service_probe_t>
service_liveness_registry_t::acknowledge_probe (const std::vector<std::uint8_t> &node_routing_id,
                                                std::span<const std::uint8_t> connection_id,
                                                std::uint64_t probe_id) const
{
    return _lane
      .run ([&] { return acknowledge_probe_owned (node_routing_id, connection_id, probe_id); })
      .get ();
}

std::optional<service_probe_t> service_liveness_registry_t::acknowledge_probe_owned (
  const std::vector<std::uint8_t> &node_routing_id,
  std::span<const std::uint8_t> connection_id,
  std::uint64_t probe_id) const
{
    if (probe_id == 0) {
        return std::nullopt;
    }

    const auto found = _peers.find (node_routing_id);
    if (found == _peers.end ()
        || !std::equal (found->second->connection_id.begin (), found->second->connection_id.end (),
                        connection_id.begin (), connection_id.end ())) {
        return std::nullopt;
    }
    return service_probe_t{node_routing_id,
                           std::vector<std::uint8_t> (connection_id.begin (), connection_id.end ()),
                           probe_id};
}

void service_liveness_registry_t::set_admission_pending (bool pending)
{
    _lane.run ([this, pending] { set_admission_pending_owned (pending); }).get ();
}

void service_liveness_registry_t::set_admission_pending_owned (bool pending)
{
    if (pending) {
        if (!_admission_activity)
            _admission_activity = clock_t::now ();
    } else {
        _admission_activity.reset ();
    }
    publish_next_due_owned ();
}

void service_liveness_registry_t::pause_owned (peer_t &peer, clock_t::time_point now)
{
    // A deadline that already passed is an expiry, not a pause.
    if (peer._paused.load (std::memory_order_relaxed)
        || peer.deadline.load (std::memory_order_relaxed) <= now)
        return;
    peer._paused_at = now;
    peer._paused.store (true, std::memory_order_release);
}

void service_liveness_registry_t::resume_owned (peer_t &peer, clock_t::time_point now)
{
    if (!peer._paused.load (std::memory_order_relaxed))
        return;
    const auto shift = std::max (now - peer._paused_at, clock_t::duration::zero ());
    const auto latest = now + peer._timeout;
    // A record of another lane can move the deadline at the same time; it
    // never moves back, and never past a full timeout from now.
    auto previous = peer.deadline.load (std::memory_order_relaxed);
    while (previous < latest
           && !peer.deadline.compare_exchange_weak (previous, std::min (previous + shift, latest),
                                                    std::memory_order_relaxed)) {
    }
    peer._paused.store (false, std::memory_order_release);
}

bool service_liveness_registry_t::begin_receive_turn (bool readable, clock_t::time_point now)
{
    const auto state = _receive_state.load (std::memory_order_acquire);
    if (readable && state != receive_state_t::blocked)
        return state == receive_state_t::first_read;
    if (!readable && state == receive_state_t::blocked)
        return true;
    _lane.run_sync ([this, readable, now] {
        if (readable) {
            ++_read_phase;
            _receive_state.store (receive_state_t::first_read, std::memory_order_release);
            return;
        }
        _receive_state.store (receive_state_t::blocked, std::memory_order_release);
        for (const auto &[_, peer] : _peers)
            pause_owned (*peer, now);
        publish_next_due_owned ();
    });
    return true;
}

bool service_liveness_registry_t::received (peer_t &peer, clock_t::time_point now)
{
    if (_receive_state.load (std::memory_order_acquire) == receive_state_t::reading) {
        peer.record_received (now);
        return false;
    }
    return _lane.run_sync ([this, &peer, now] { return received_owned (peer, now); });
}

bool service_liveness_registry_t::received_owned (peer_t &peer, clock_t::time_point now)
{
    peer.record_received (now);
    if (_receive_state.load (std::memory_order_relaxed) != receive_state_t::first_read)
        return false;
    // The deadline is now a full timeout away, later than the next probe that
    // _next_due already covers.
    resume_owned (peer, now);
    return std::exchange (peer._read_phase, _read_phase) == _read_phase;
}

void service_liveness_registry_t::restart_first_read_owned ()
{
    ++_read_phase;
}

void service_liveness_registry_t::receive_drained (clock_t::time_point now)
{
    if (_receive_state.load (std::memory_order_acquire) != receive_state_t::first_read)
        return;
    _lane.run_sync ([this, now] { receive_drained_owned (now); });
}

void service_liveness_registry_t::receive_drained_owned (clock_t::time_point now)
{
    for (const auto &[_, peer] : _peers)
        resume_owned (*peer, now);
    _receive_state.store (receive_state_t::reading, std::memory_order_release);
    publish_next_due_owned ();
}

bool service_liveness_registry_t::due (clock_t::time_point now) const noexcept
{
    const auto next = _next_due.load (std::memory_order_acquire);
    return next == unknown_due || now.time_since_epoch ().count () >= next;
}

void service_liveness_registry_t::publish_next_due_owned () const
{
    const auto admission_due =
      _admission_activity ? (*_admission_activity + _probe_interval).time_since_epoch ().count ()
                          : never_due;
    auto next = admission_due;
    for (const auto &[_, peer] : _peers) {
        const auto candidate =
          peer->_paused.load (std::memory_order_relaxed)
            ? peer->next_probe
            : std::min (peer->deadline.load (std::memory_order_relaxed), peer->next_probe);
        next = std::min (next, candidate.time_since_epoch ().count ());
    }
    _next_due.store (next, std::memory_order_release);
}

service_liveness_tick_t service_liveness_registry_t::tick (clock_t::time_point now)
{
    if (!due (now))
        return {};
    return _lane.run ([&] { return tick_owned (now); }).get ();
}

service_liveness_tick_t service_liveness_registry_t::tick_owned (clock_t::time_point now)
{
    if (!due (now))
        return {};

    service_liveness_tick_t result;
    for (auto entry = _peers.begin (); entry != _peers.end ();) {
        // A peer whose deadline had passed when the block began can be answered by a reply since.
        if (_receive_state.load (std::memory_order_relaxed) == receive_state_t::blocked)
            pause_owned (*entry->second, now);
        if (!entry->second->_paused.load (std::memory_order_relaxed)
            && entry->second->deadline.load (std::memory_order_relaxed) <= now) {
            result.timed_out_nodes.push_back (entry->first);
            entry = _peers.erase (entry);
            continue;
        }
        if (entry->second->next_probe <= now) {
            if (!entry->second->outstanding_probe)
                entry->second->outstanding_probe = take_probe_id_owned ();
            result.probes.push_back (service_probe_t{entry->first, entry->second->connection_id,
                                                     *entry->second->outstanding_probe});
            do {
                entry->second->next_probe += _probe_interval;
            } while (entry->second->next_probe <= now);
        }
        ++entry;
    }
    if (_admission_activity)
        _admission_activity = now;
    publish_next_due_owned ();
    return result;
}

std::optional<service_liveness_registry_t::clock_t::time_point>
service_liveness_registry_t::next_activity () const
{
    const auto next = _next_due.load (std::memory_order_acquire);
    if (next == unknown_due)
        return _lane.run ([this] { return next_activity_owned (); }).get ();
    return activity_from_due (next);
}

std::optional<service_liveness_registry_t::clock_t::time_point>
service_liveness_registry_t::next_activity_owned () const
{
    auto next = _next_due.load (std::memory_order_acquire);
    if (next == unknown_due) {
        publish_next_due_owned ();
        next = _next_due.load (std::memory_order_acquire);
    }
    return activity_from_due (next);
}

std::optional<service_liveness_registry_t::clock_t::time_point>
service_liveness_registry_t::activity_from_due (clock_t::rep next)
{
    if (next == never_due)
        return std::nullopt;
    return clock_t::time_point (clock_t::duration (next));
}

std::size_t service_liveness_registry_t::size () const
{
    return _lane.run ([this] { return _peers.size (); }).get ();
}

} // namespace zlink::framework::runtime::mesh
