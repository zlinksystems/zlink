/* SPDX-License-Identifier: Elastic-2.0 */
#include <zlink/framework/contracts/locations/in_memory_location_store.hpp>

#include "runtime/execution/state_lane.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_repository.hpp"
#include "runtime/locations/location_store_limits.hpp"
#include "runtime/locations/location_store_write.hpp"
#include "service_wire_validator.generated.hpp"

#include <openssl/rand.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <list>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace zlink::framework
{

namespace
{

constexpr std::chrono::minutes scan_retention{1};
constexpr std::string_view generation_floor_key = "zlink:v12:generation-floor";
constexpr std::string_view owner_counter_key = "zlink:v11:owner-counter";
constexpr std::size_t max_scan_page_bytes = runtime::location_store_limits::scan_page_bytes;

struct utf8_byte_less_t
{
    bool operator() (const std::string &left, const std::string &right) const noexcept
    {
        const auto min_size = std::min (left.size (), right.size ());
        const int cmp = min_size == 0 ? 0 : std::memcmp (left.data (), right.data (), min_size);
        return cmp != 0 ? cmp < 0 : left.size () < right.size ();
    }
};

std::string random_hex_16 ()
{
    static constexpr char hex[] = "0123456789abcdef";
    std::array<unsigned char, 16> bytes{};
    if (RAND_bytes (bytes.data (), static_cast<int> (bytes.size ())) != 1)
        throw std::runtime_error ("location store random identifier generation failed");
    std::string out;
    out.reserve (32);
    for (const auto b : bytes) {
        out.push_back (hex[(b >> 4) & 0x0fu]);
        out.push_back (hex[b & 0x0fu]);
    }
    return out;
}

std::vector<std::byte> to_utf8_bytes (std::string_view text)
{
    std::vector<std::byte> bytes (text.size ());
    for (std::size_t i = 0; i < text.size (); ++i)
        bytes[i] = static_cast<std::byte> (static_cast<unsigned char> (text[i]));
    return bytes;
}

void validate_key (const std::string &key)
{
    if (key.empty () || key.size () > runtime::location_store_limits::key_bytes)
        throw std::invalid_argument ("location store key must contain 1..1024 bytes");
}

void validate_prefix (const std::string &prefix)
{
    if (prefix.size () > runtime::location_store_limits::key_bytes)
        throw std::invalid_argument ("location scan prefix must contain at most 1024 bytes");
}
// A retained scan pins immutable versions. Only the outgoing page owns byte copies.
struct snapshot_item_t
{
    store_key_t key;
    std::shared_ptr<const store_value_t> value;
};

std::size_t encoded_scan_item_size (const snapshot_item_t &item) noexcept
{
    return item.key.value.size () + item.value->version.value.size () + item.value->bytes.size ();
}

bool parse_cursor (std::string_view raw, std::string &snapshot_id, std::size_t &offset) noexcept
{
    const auto sep = raw.rfind (':');
    if (sep == std::string_view::npos || sep == 0 || sep + 1 >= raw.size ())
        return false;
    const auto encoded_offset = raw.substr (sep + 1);
    if (encoded_offset.size () > 1 && encoded_offset[0] == '0')
        return false;
    std::uint64_t parsed = 0;
    const auto [ptr, ec] = std::from_chars (
      encoded_offset.data (), encoded_offset.data () + encoded_offset.size (), parsed);
    if (ec != std::errc{} || ptr != encoded_offset.data () + encoded_offset.size ()
        || parsed > std::numeric_limits<std::size_t>::max ())
        return false;
    snapshot_id.assign (raw.substr (0, sep));
    offset = static_cast<std::size_t> (parsed);
    return true;
}

std::chrono::system_clock::time_point
checked_add_retention (std::chrono::system_clock::time_point now,
                       std::chrono::milliseconds retention)
{
    using sys_duration_t = std::chrono::system_clock::duration;
    constexpr auto max_tp = std::chrono::system_clock::time_point::max ();
    constexpr auto max_ms =
      std::chrono::duration_cast<std::chrono::milliseconds> (sys_duration_t::max ()).count ();
    if (retention.count () > max_ms)
        throw std::overflow_error ("location store retention overflows time_point");
    const auto delta = std::chrono::duration_cast<sys_duration_t> (retention);
    if (now.time_since_epoch () > max_tp.time_since_epoch () - delta)
        throw std::overflow_error ("location store retention overflows time_point");
    return now + delta;
}

} // namespace

struct in_memory_location_store_t::impl_t
{
    using wall_clock_t = std::function<std::chrono::system_clock::time_point ()>;
    using monotonic_clock_t = std::function<std::chrono::steady_clock::time_point ()>;

    struct scan_snapshot_t
    {
        std::string id;
        std::string prefix;
        std::vector<snapshot_item_t> items;
        std::chrono::system_clock::time_point store_now{};
        std::chrono::system_clock::time_point expires_at{};
    };

    impl_t (wall_clock_t wall_clock,
            monotonic_clock_t monotonic_clock,
            bool seed_initial_counters) :
        _origin_wall (wall_clock ()),
        _origin_steady (monotonic_clock ()),
        _monotonic_clock (std::move (monotonic_clock)),
        _version_prefix (random_hex_16 ())
    {
        if (seed_initial_counters) {
            const auto origin_ms = std::chrono::duration_cast<std::chrono::milliseconds> (
                                     _origin_wall.time_since_epoch ())
                                     .count ();
            const auto initial_value = std::max<std::int64_t> (1, origin_ms);
            const auto initial_bytes = to_utf8_bytes (std::to_string (initial_value));
            for (const auto key : {generation_floor_key, owner_counter_key})
                _values.emplace (key,
                                 std::make_shared<const store_value_t> (
                                   initial_bytes, store_version_t{version_at (++_next_version)},
                                   std::nullopt, _origin_wall));
        }
    }

    std::chrono::system_clock::time_point now () const
    {
        if (_store_now_override)
            return _store_now_override ();
        const auto elapsed = _monotonic_clock () - _origin_steady;
        return _origin_wall
               + std::chrono::duration_cast<std::chrono::system_clock::duration> (elapsed);
    }

    std::string version_at (std::uint64_t sequence) const
    {
        return _version_prefix + ":" + std::to_string (sequence);
    }

    void remove_expired (std::chrono::system_clock::time_point current)
    {
        while (!_expiry_index.empty () && _expiry_index.begin ()->first <= current) {
            const auto earliest = _expiry_index.begin ();
            _values.erase (earliest->second);
            _expiry_index.erase (earliest);
        }
    }

    void remove_expired_snapshots (std::chrono::system_clock::time_point current)
    {
        while (!_snapshot_list.empty () && _snapshot_list.front ().expires_at < current) {
            _snapshots.erase (_snapshot_list.front ().id);
            _snapshot_list.pop_front ();
        }
    }

    void delete_entry (const std::string &key)
    {
        const auto existing = _values.find (key);
        if (existing == _values.end ())
            return;
        if (existing->second->expires_at)
            _expiry_index.erase ({*existing->second->expires_at, key});
        _values.erase (existing);
    }

    static store_scan_page_t make_page (const std::vector<snapshot_item_t> &items,
                                        std::size_t offset,
                                        std::size_t end,
                                        std::chrono::system_clock::time_point store_now)
    {
        store_scan_page_t page;
        page.store_now = store_now;
        page.items.reserve (end - offset);
        for (auto i = offset; i < end; ++i) {
            auto value = *items[i].value;
            value.store_now = store_now;
            page.items.push_back ({items[i].key, std::move (value)});
        }
        return page;
    }


    static std::size_t
    slice_end (const std::vector<snapshot_item_t> &items, std::size_t offset, std::size_t limit)
    {
        auto end = offset;
        std::size_t encoded_size = 0;
        while (end < items.size () && end - offset < limit) {
            const auto item_size = encoded_scan_item_size (items[end]);
            if (end != offset && encoded_size + item_size > max_scan_page_bytes)
                break;
            encoded_size += item_size;
            ++end;
        }
        return end;
    }

    std::chrono::system_clock::time_point _origin_wall;
    std::chrono::steady_clock::time_point _origin_steady;
    monotonic_clock_t _monotonic_clock;
    wall_clock_t _store_now_override;
    std::string _version_prefix;
    runtime::state_lane_t _lane;
    std::map<std::string, std::shared_ptr<const store_value_t>, utf8_byte_less_t> _values;
    std::set<std::pair<std::chrono::system_clock::time_point, std::string>> _expiry_index;
    std::list<scan_snapshot_t> _snapshot_list;
    std::unordered_map<std::string, std::list<scan_snapshot_t>::iterator> _snapshots;
    std::uint64_t _next_version = 0;
};

in_memory_location_store_t::in_memory_location_store_t () :
    _impl (std::make_shared<impl_t> (
      std::chrono::system_clock::now, std::chrono::steady_clock::now, true))
{
}

in_memory_location_store_t::in_memory_location_store_t (std::shared_ptr<impl_t> impl) :
    _impl (std::move (impl))
{
}

in_memory_location_store_t::~in_memory_location_store_t () = default;

task_t<store_read_result_t> in_memory_location_store_t::read (store_key_t key)
{
    validate_key (key.value);
    return _impl->_lane.run_task ([impl = _impl, key = std::move (key)] {
        const auto current = impl->now ();
        impl->remove_expired (current);
        impl->remove_expired_snapshots (current);
        const auto found = impl->_values.find (key.value);
        if (found == impl->_values.end ())
            return store_read_result_t{store_missing_t{current}};
        auto copy = *found->second;
        copy.store_now = current;
        return store_read_result_t{store_found_t{std::move (copy)}};
    });
}

task_t<store_write_result_t> in_memory_location_store_t::write (store_write_request_t request)
{
    runtime::validate_location_write (request, validate_key);
    return _impl->_lane.run_task ([impl = _impl, request = std::move (request)] () mutable {
        const auto current = impl->now ();
        impl->remove_expired (current);
        impl->remove_expired_snapshots (current);

        const auto live_value = [&] (const store_key_t &key) -> const store_value_t * {
            const auto found = impl->_values.find (key.value);
            return found == impl->_values.end () ? nullptr : found->second.get ();
        };
        const auto counter = [&] (const store_key_t &key) -> std::optional<std::int64_t> {
            const auto *value = live_value (key);
            if (!value)
                return 0;
            if (value->bytes.empty ())
                return std::nullopt;
            return runtime::parse_location_counter (
              {reinterpret_cast<const char *> (value->bytes.data ()), value->bytes.size ()});
        };

        for (const auto &condition : request.conditions) {
            const auto result = std::visit (
              [&] (const auto &item) {
                  using T = std::decay_t<decltype (item)>;
                  if constexpr (std::is_same_v<T, store_sum_at_most_condition_t>) {
                      return runtime::evaluate_location_sum (item, counter);
                  } else {
                      const auto *value = live_value (item.key);
                      bool matches = false;
                      if constexpr (std::is_same_v<T, store_missing_condition_t>)
                          matches = !value;
                      else if constexpr (std::is_same_v<T, store_version_condition_t>)
                          matches = value && value->version.value == item.expected.value;
                      else
                          matches = value && value->bytes == item.expected;
                      return matches ? runtime::location_sum_result_t::matches
                                     : runtime::location_sum_result_t::exceeds;
                  }
              },
              condition);
            if (result == runtime::location_sum_result_t::corrupt)
                return store_write_result_t{store_write_corrupt_t{current}};
            if (result == runtime::location_sum_result_t::exceeds)
                return store_write_result_t{store_write_conflict_t{current}};
        }

        for (auto &mutation : request.mutations) {
            if (const auto *add = std::get_if<store_add_t> (&mutation)) {
                auto put = runtime::prepare_location_add (*add, counter (add->key));
                if (!put)
                    return store_write_result_t{store_write_corrupt_t{current}};
                mutation = std::move (*put);
            }
        }

        // Validation guarantees one mutation per key. Save iterators while the live maps
        // are unchanged, including the old expiry keys whose construction can allocate.
        decltype (impl->_values) replacements;
        decltype (impl->_expiry_index) expiries;
        std::vector<decltype (impl->_values.begin ())> old_values;
        std::vector<decltype (impl->_expiry_index.begin ())> old_expiries;
        auto sequence = impl->_next_version;
        store_write_applied_t applied;
        applied.store_now = current;
        applied.put_versions.reserve (request.mutations.size ());
        for (auto &mutation : request.mutations) {
            auto *put = std::get_if<store_put_t> (&mutation);
            const auto &key = put ? put->key.value : std::get<store_delete_t> (mutation).key.value;
            if (const auto existing = impl->_values.find (key); existing != impl->_values.end ()) {
                old_values.push_back (existing);
                if (const auto expiry = existing->second->expires_at)
                    old_expiries.push_back (impl->_expiry_index.find ({*expiry, key}));
            }
            if (!put)
                continue;

            std::optional<std::chrono::system_clock::time_point> expires_at;
            if (put->retention) {
                expires_at = checked_add_retention (current, *put->retention);
                expiries.emplace (*expires_at, key);
            }
            store_version_t version{impl->version_at (++sequence)};
            replacements.emplace (key, std::make_shared<const store_value_t> (
                                         std::move (put->bytes), version, expires_at, current));
            applied.put_versions.push_back ({std::move (put->key), std::move (version)});
        }

        // The lane serializes the commit. Erase by iterator and transfer prepared nodes
        // between containers with the same allocator, without copying keys or values.
        for (auto it : old_expiries)
            impl->_expiry_index.erase (it);
        for (auto it : old_values)
            impl->_values.erase (it);
        impl->_values.merge (replacements);
        impl->_expiry_index.merge (expiries);
        impl->_next_version = sequence;
        return store_write_result_t{std::move (applied)};
    });
}

task_t<store_scan_result_t> in_memory_location_store_t::scan (store_scan_request_t request)
{
    validate_prefix (request.prefix);
    if (request.limit == 0 || request.limit > runtime::location_store_limits::scan_page_items)
        throw std::invalid_argument ("location scan limit must be 1..1000");
    if (request.cursor)
        runtime::location_store_limits::validate_scan_cursor (request.cursor->value);

    return _impl->_lane.run_task ([impl = _impl, request = std::move (request)] {
        const auto current = impl->now ();
        impl->remove_expired (current);
        impl->remove_expired_snapshots (current);

        if (request.cursor) {
            std::string snapshot_id;
            std::size_t offset = 0;
            if (!parse_cursor (request.cursor->value, snapshot_id, offset))
                return store_scan_result_t{store_scan_expired_t{}};
            const auto found = impl->_snapshots.find (snapshot_id);
            if (found == impl->_snapshots.end () || found->second->prefix != request.prefix
                || offset == 0 || offset >= found->second->items.size ())
                return store_scan_result_t{store_scan_expired_t{}};

            const auto it = found->second;
            const auto &items = it->items;
            const auto end = impl_t::slice_end (items, offset, request.limit);
            auto page = impl_t::make_page (items, offset, end, it->store_now);
            if (end < items.size ()) {
                page.next_cursor = store_scan_cursor_t{it->id + ":" + std::to_string (end)};
            } else {
                impl->_snapshots.erase (found);
                impl->_snapshot_list.erase (it);
            }
            return store_scan_result_t{std::move (page)};
        }

        std::vector<snapshot_item_t> items;
        for (auto it = impl->_values.lower_bound (request.prefix);
             it != impl->_values.end () && it->first.starts_with (request.prefix); ++it)
            items.push_back ({{it->first}, it->second});

        const auto end = impl_t::slice_end (items, 0, request.limit);
        auto page = impl_t::make_page (items, 0, end, current);
        if (end < items.size ()) {
            const auto id = random_hex_16 ();
            page.next_cursor = store_scan_cursor_t{id + ":" + std::to_string (end)};
            impl->_snapshot_list.push_back (impl_t::scan_snapshot_t{
              id, request.prefix, std::move (items), current, impl->now () + scan_retention});
            auto last = std::prev (impl->_snapshot_list.end ());
            impl->_snapshots.emplace (id, last);
        }
        return store_scan_result_t{std::move (page)};
    });
}

namespace detail
{

std::unique_ptr<in_memory_location_store_t> in_memory_location_store_access_t::create (
  std::function<std::chrono::system_clock::time_point ()> wall_clock,
  std::function<std::chrono::steady_clock::time_point ()> monotonic_clock,
  bool seed_initial_counters)
{
    auto impl = std::make_shared<in_memory_location_store_t::impl_t> (
      std::move (wall_clock), std::move (monotonic_clock), seed_initial_counters);
    return std::unique_ptr<in_memory_location_store_t> (
      new in_memory_location_store_t (std::move (impl)));
}

std::unique_ptr<in_memory_location_store_t> in_memory_location_store_access_t::create_empty ()
{
    return create (std::chrono::system_clock::now, std::chrono::steady_clock::now, false);
}

runtime::state_lane_t &in_memory_location_store_access_t::lane (in_memory_location_store_t &store)
{
    return store._impl->_lane;
}

void in_memory_location_store_access_t::set_clock_override (
  in_memory_location_store_t &store, std::function<std::chrono::system_clock::time_point ()> clock)
{
    store._impl->_lane.run_sync ([&] { store._impl->_store_now_override = std::move (clock); });
}

void in_memory_location_store_access_t::expire_owner_lease (in_memory_location_store_t &store,
                                                            const std::string &owner)
{
    store._impl->_lane
      .run ([&] {
          const auto key = std::string ("owner-lease") + '\0' + owner;
          store._impl->delete_entry (key);
      })
      .get ();
}

std::size_t in_memory_location_store_access_t::entry_count (in_memory_location_store_t &store)
{
    return store._impl->_lane.run ([&] { return store._impl->_values.size (); }).get ();
}

std::size_t
in_memory_location_store_access_t::expiry_index_count (in_memory_location_store_t &store)
{
    return store._impl->_lane.run ([&] { return store._impl->_expiry_index.size (); }).get ();
}

std::size_t
in_memory_location_store_access_t::active_snapshot_count (in_memory_location_store_t &store)
{
    return store._impl->_lane.run ([&] { return store._impl->_snapshots.size (); }).get ();
}

} // namespace detail

} // namespace zlink::framework
