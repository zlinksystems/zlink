/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/store_observation.hpp"
#include "runtime/locations/location_store_write.hpp"

#include <algorithm>

namespace zlink::framework::runtime
{
namespace
{
// Empty for an unreadable counter. It does not show that the Store went back; its reader reports
// the damage.
std::optional<std::int64_t> counter_value (const std::vector<std::byte> &bytes)
{
    return parse_location_counter ({reinterpret_cast<const char *> (bytes.data ()), bytes.size ()});
}
} // namespace

std::int64_t store_observation_t::known_store_t::last (counter_t counter, const std::string &key)
{
    const std::lock_guard lock (mutex);
    if (counter == counter_t::owner)
        return owner_counter;
    const auto found = by_key.find (key);
    if (found == by_key.end ())
        return 0;
    id_counters.splice (id_counters.begin (), id_counters, found->second);
    return found->second->second;
}

void store_observation_t::known_store_t::remember (counter_t counter,
                                                   const std::string &key,
                                                   std::int64_t value)
{
    const std::lock_guard lock (mutex);
    if (counter == counter_t::owner) {
        owner_counter = std::max (owner_counter, value);
        return;
    }
    if (const auto found = by_key.find (key); found != by_key.end ()) {
        found->second->second = std::max (found->second->second, value);
        return;
    }
    id_counters.emplace_front (key, value);
    by_key.emplace (key, id_counters.begin ());
    if (id_counters.size () > remembered_id_counters) {
        by_key.erase (id_counters.back ().first);
        id_counters.pop_back ();
    }
}

store_observation_t::store_observation_t (counter_t (*classify) (const store_key_t &),
                                          peer_decoders_t decoders) :
    _classify (classify), _decoders (decoders)
{
}

void store_observation_t::listen (std::shared_ptr<const listener_t> listener)
{
    const std::lock_guard lock (_mutex);
    _listener = std::move (listener);
}

void store_observation_t::observe_peer_owners (std::shared_ptr<peer_owner_observer_t> observer)
{
    const std::lock_guard lock (_mutex);
    _peer_observer = std::move (observer);
}

std::shared_ptr<peer_owner_observer_t> store_observation_t::peer_owner_observer () const
{
    const std::lock_guard lock (_mutex);
    return _peer_observer;
}

void store_observation_t::identified (const store_id_t &store_id)
{
    const std::lock_guard lock (_mutex);
    if (!_current || _current->id != store_id)
        _current = std::make_shared<known_store_t> (store_id);
}

void store_observation_t::forget ()
{
    const std::lock_guard lock (_mutex);
    _current.reset ();
}

bool store_observation_t::left (const store_id_t &store_id) const
{
    const std::lock_guard lock (_mutex);
    return !_current || _current->id != store_id;
}

store_observation_t::asked_t store_observation_t::started () const
{
    asked_t asked;
    const std::lock_guard lock (_mutex);
    asked.store = _current;
    return asked;
}

store_observation_t::asked_t store_observation_t::read_started (const store_key_t &key) const
{
    asked_t asked;
    std::shared_ptr<peer_owner_observer_t> peer_observer;
    {
        const std::lock_guard lock (_mutex);
        asked.store = _current;
        peer_observer = _peer_observer;
    }
    if (asked.store) {
        asked.counter = _classify (key);
        if (asked.counter != counter_t::none)
            asked.before = asked.store->last (asked.counter, key.value);
    }
    if (peer_observer) {
        if (key.value.starts_with (owner_lease_prefix)) {
            asked.peer_watch = peer_watch_t::owner_lease;
            asked.read_identity = owner_lease_read_order_t::begin (peer_observer->store_epoch ());
            asked.peer_observer = std::move (peer_observer);
        } else if (key.value.starts_with (mesh_node_prefix)) {
            asked.peer_watch = peer_watch_t::mesh_node;
            asked.read_identity = owner_lease_read_order_t::begin (peer_observer->store_epoch ());
            asked.peer_observer = std::move (peer_observer);
        }
    }
    return asked;
}

std::string store_observation_t::scan_cursor_key (std::string_view prefix, std::string_view cursor)
{
    std::string key;
    const auto prefix_size = std::to_string (prefix.size ());
    key.reserve (prefix_size.size () + 1 + prefix.size () + cursor.size ());
    key.append (prefix_size);
    key.push_back (':');
    key.append (prefix);
    key.append (cursor);
    return key;
}

std::optional<owner_lease_read_order_t::read_identity_t>
store_observation_t::capture_scan_identity (std::string_view prefix,
                                            const std::optional<std::string> &cursor,
                                            const std::shared_ptr<peer_owner_observer_t> &observer)
{
    if (!observer)
        return std::nullopt;
    if (cursor) {
        const auto key = scan_cursor_key (prefix, *cursor);
        const std::lock_guard lock (_scan_cursors_mutex);
        const auto found = _scan_cursors_by_key.find (key);
        if (found == _scan_cursors_by_key.end ())
            return std::nullopt;
        const auto identity = found->second->second;
        _scan_cursor_order.erase (found->second);
        _scan_cursors_by_key.erase (found);
        return identity;
    }
    return owner_lease_read_order_t::begin (observer->store_epoch ());
}

void store_observation_t::remember_scan_cursor (
  std::string_view prefix,
  const std::string &cursor,
  owner_lease_read_order_t::read_identity_t read_identity)
{
    const auto key = scan_cursor_key (prefix, cursor);
    const std::lock_guard lock (_scan_cursors_mutex);
    if (const auto found = _scan_cursors_by_key.find (key); found != _scan_cursors_by_key.end ()) {
        found->second->second = read_identity;
        _scan_cursor_order.splice (_scan_cursor_order.begin (), _scan_cursor_order, found->second);
        return;
    }
    _scan_cursor_order.emplace_front (key, read_identity);
    _scan_cursors_by_key.emplace (key, _scan_cursor_order.begin ());
    if (_scan_cursor_order.size () > remembered_scan_cursors) {
        _scan_cursors_by_key.erase (_scan_cursor_order.back ().first);
        _scan_cursor_order.pop_back ();
    }
}

void store_observation_t::forget_scan_cursor (std::string_view prefix, const std::string &cursor)
{
    const auto key = scan_cursor_key (prefix, cursor);
    const std::lock_guard lock (_scan_cursors_mutex);
    if (const auto found = _scan_cursors_by_key.find (key); found != _scan_cursors_by_key.end ()) {
        _scan_cursor_order.erase (found->second);
        _scan_cursors_by_key.erase (found);
    }
}

store_observation_t::asked_t store_observation_t::scan_started (const store_scan_request_t &request)
{
    asked_t asked;
    std::shared_ptr<peer_owner_observer_t> peer_observer;
    {
        const std::lock_guard lock (_mutex);
        asked.store = _current;
        peer_observer = _peer_observer;
    }
    if (peer_observer && request.prefix.starts_with (owner_lease_prefix)) {
        const auto cursor =
          request.cursor ? std::optional<std::string>{request.cursor->value} : std::nullopt;
        asked.peer_watch = peer_watch_t::owner_lease_scan;
        asked.scan_prefix = request.prefix;
        asked.read_identity = capture_scan_identity (request.prefix, cursor, peer_observer);
        asked.peer_observer = std::move (peer_observer);
    }
    return asked;
}

void store_observation_t::answered (const asked_t &asked,
                                    const store_key_t &key,
                                    const store_read_result_t &answer)
{
    if (asked.store) {
        const auto *found = std::get_if<store_found_t> (&answer);
        received (asked,
                  found ? found->value.store_now : std::get<store_missing_t> (answer).store_now);
        if (asked.counter != counter_t::none) {
            // No counter is ever deleted, so a missing one is smaller than any value read before.
            const auto value = found ? counter_value (found->value.bytes) : std::int64_t{0};
            if (value) {
                if (*value < asked.before)
                    went_back (asked);
                else if (found)
                    asked.store->remember (asked.counter, key.value, *value);
            }
        }
    }
    if (asked.peer_observer && asked.read_identity
        && asked.read_identity->store_epoch == asked.peer_observer->store_epoch ()) {
        if (asked.peer_watch == peer_watch_t::owner_lease)
            notify_owner_lease (asked, key, answer);
        else if (asked.peer_watch == peer_watch_t::mesh_node)
            notify_mesh_node (asked, answer);
    }
}

void store_observation_t::answered (const asked_t &asked,
                                    const store_write_request_t &request,
                                    const store_write_result_t &answer)
{
    if (!asked.store)
        return;
    received (asked, std::visit ([] (const auto &result) { return result.store_now; }, answer));
    if (!std::holds_alternative<store_write_applied_t> (answer))
        return;
    for (const auto &mutation : request.mutations) {
        const auto *put = std::get_if<store_put_t> (&mutation);
        if (!put)
            continue;
        const auto counter = _classify (put->key);
        if (counter == counter_t::none)
            continue;
        if (const auto value = counter_value (put->bytes))
            asked.store->remember (counter, put->key.value, *value);
    }
}

void store_observation_t::answered (const asked_t &asked, const store_scan_result_t &answer)
{
    const auto *page = std::get_if<store_scan_page_t> (&answer);
    if (!page)
        return;
    if (asked.store)
        received (asked, page->store_now);
    if (asked.peer_watch != peer_watch_t::owner_lease_scan)
        return;
    if (page->next_cursor) {
        if (asked.read_identity)
            remember_scan_cursor (asked.scan_prefix, page->next_cursor->value,
                                  *asked.read_identity);
        else
            forget_scan_cursor (asked.scan_prefix, page->next_cursor->value);
    }
    if (asked.peer_observer && asked.read_identity
        && asked.read_identity->store_epoch == asked.peer_observer->store_epoch ()) {
        notify_owner_lease_scan (asked, *page);
    }
}

void store_observation_t::notify_owner_lease (const asked_t &asked,
                                              const store_key_t &key,
                                              const store_read_result_t &answer) const
{
    try {
        const auto owner_id = key.value.substr (owner_lease_prefix.size ());
        if (const auto *missing = std::get_if<store_missing_t> (&answer)) {
            asked.peer_observer->on_owner_lease_read (owner_id, *asked.read_identity,
                                                      owner_lease_missing_t{missing->store_now});
            return;
        }
        const auto *found = std::get_if<store_found_t> (&answer);
        if (!found || !found->value.expires_at || !_decoders.decode_owner_lease)
            return;
        const auto decoded = _decoders.decode_owner_lease (*found);
        if (decoded && decoded->token.owner_id == owner_id)
            asked.peer_observer->on_owner_lease_read (owner_id, *asked.read_identity, *decoded);
    }
    catch (...) {
        // Observation must not delay or fail callers; readers report corrupt records.
    }
}

void store_observation_t::notify_mesh_node (const asked_t &asked,
                                            const store_read_result_t &answer) const
{
    const auto *found = std::get_if<store_found_t> (&answer);
    if (!found || !_decoders.decode_mesh_node)
        return;
    try {
        if (auto descriptor = _decoders.decode_mesh_node (found->value.bytes))
            asked.peer_observer->on_mesh_nodes_read (*asked.read_identity, {*descriptor});
    }
    catch (...) {
        // Observation must not delay or fail callers; readers report corrupt records.
    }
}

void store_observation_t::notify_owner_lease_scan (const asked_t &asked,
                                                   const store_scan_page_t &page) const
{
    if (!_decoders.decode_owner_lease)
        return;
    for (const auto &item : page.items) {
        if (!item.key.value.starts_with (owner_lease_prefix) || !item.value.expires_at)
            continue;
        try {
            store_found_t found{item.value};
            if (found.value.store_now == std::chrono::system_clock::time_point{})
                found.value.store_now = page.store_now;
            const auto decoded = _decoders.decode_owner_lease (found);
            if (!decoded)
                continue;
            const auto expected_key = std::string (owner_lease_prefix) + decoded->token.owner_id;
            if (item.key.value == expected_key)
                asked.peer_observer->on_owner_lease_read (decoded->token.owner_id,
                                                          *asked.read_identity, *decoded);
        }
        catch (...) {
            // Readers report corrupt records.
        }
    }
}

bool store_observation_t::is_current (const asked_t &asked) const
{
    return asked.store && asked.store == _current;
}

void store_observation_t::received (const asked_t &asked,
                                    std::chrono::system_clock::time_point store_now) const
{
    std::shared_ptr<const listener_t> listener;
    {
        const std::lock_guard lock (_mutex);
        if (is_current (asked))
            listener = _listener;
    }
    if (listener && listener->answered)
        listener->answered ({asked.store->id, store_now});
}

void store_observation_t::went_back (const asked_t &asked)
{
    std::shared_ptr<const listener_t> listener;
    {
        const std::lock_guard lock (_mutex);
        // Only the first of the answers that show it is reported.
        if (!is_current (asked))
            return;
        _current.reset ();
        listener = _listener;
    }
    if (listener && listener->went_back)
        listener->went_back ();
}

} // namespace zlink::framework::runtime
