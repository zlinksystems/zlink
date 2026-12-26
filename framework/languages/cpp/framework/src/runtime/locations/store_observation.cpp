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

store_observation_t::store_observation_t (counter_t (*classify) (const store_key_t &)) :
    _classify (classify)
{
}

void store_observation_t::listen (std::shared_ptr<const listener_t> listener)
{
    const std::lock_guard lock (_mutex);
    _listener = std::move (listener);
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
    auto asked = started ();
    if (!asked.store)
        return asked;
    asked.counter = _classify (key);
    if (asked.counter != counter_t::none)
        asked.before = asked.store->last (asked.counter, key.value);
    return asked;
}

void store_observation_t::answered (const asked_t &asked,
                                    const store_key_t &key,
                                    const store_read_result_t &answer)
{
    if (!asked.store)
        return;
    const auto *found = std::get_if<store_found_t> (&answer);
    received (asked, found ? found->value.store_now : std::get<store_missing_t> (answer).store_now);
    if (asked.counter == counter_t::none)
        return;
    // No counter is ever deleted, so a missing one is smaller than any value read before.
    const auto value = found ? counter_value (found->value.bytes) : std::int64_t{0};
    if (!value)
        return;
    if (*value < asked.before)
        went_back (asked);
    else if (found)
        asked.store->remember (asked.counter, key.value, *value);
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
    if (const auto *page = std::get_if<store_scan_page_t> (&answer); page && asked.store)
        received (asked, page->store_now);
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
