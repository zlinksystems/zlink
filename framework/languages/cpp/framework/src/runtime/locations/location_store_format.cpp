/* SPDX-License-Identifier: Elastic-2.0 */

#include "provider_location_repository.hpp"
#include "runtime/locations/store_location_resolvers.hpp"

#include "runtime/execution/task_result.hpp"
#include "runtime/locations/location_store_id.hpp"
#include "runtime/locations/location_store_write.hpp"
#include <nlohmann/json.hpp>

#include <openssl/rand.h>

#include <charconv>
#include <iostream>
#include <limits>
#include <syncstream>

namespace zlink::framework
{

std::optional<std::string> authority_object_id (const authority_key_t &key)
{
    auto decoded = runtime::authority_key_codec_detail::decode_authority_key (key.value);
    if (!decoded)
        return std::nullopt;
    return std::move (decoded->object_id);
}

} // namespace zlink::framework

namespace zlink::framework::runtime
{
namespace
{
[[noreturn]] void unreadable_authority_payload (std::string_view kind,
                                                std::string_view id,
                                                const authority_key_t &key)
{
    const auto diagnostic = "Unreadable authority record kind=" + std::string (kind)
                            + " id=" + nlohmann::json (id).dump () + " store_key=" + key.value;
    std::osyncstream (std::clog) << diagnostic << '\n';
    throw framework_exception_t (framework_error_kind_t::data_lost, diagnostic);
}

user_spot_authority_state_t read_active_spot_state (const authority_snapshot_t &snapshot,
                                                    std::string_view spot_id)
{
    switch (snapshot.allocation.object_kind) {
        case placement_object_kind_t::user_spot:
            if (const auto user = decode_direct_user_spot_authority_payload (snapshot.payload);
                user && user->spot_id == spot_id
                && user->state != user_spot_authority_state_t::creating)
                return user->state;
            break;
        case placement_object_kind_t::instance_spot:
            if (const auto instance = decode_instance_spot_authority_payload (snapshot.payload);
                instance && instance->spot_id == spot_id) {
                if (instance->state == instance_spot_authority_state_t::ready)
                    return user_spot_authority_state_t::ready;
                if (instance->state == instance_spot_authority_state_t::closing)
                    return user_spot_authority_state_t::closing;
            }
            break;
        case placement_object_kind_t::actor:
            break;
    }
    unreadable_authority_payload ("spot", spot_id, spot_authority_key (spot_id));
}
} // namespace

void unreadable_actor_authority (std::string_view actor_id)
{
    unreadable_authority_payload ("actor", actor_id, actor_authority_key (actor_id));
}

namespace
{
const store_key_t store_id_key{"store-id"};

std::optional<store_id_t> decode_store_id (const store_read_result_t &read)
{
    const auto *found = std::get_if<store_found_t> (&read);
    if (!found)
        return std::nullopt;
    store_id_t id;
    if (found->value.bytes.size () != id.bytes.size ())
        throw framework_exception_t (framework_error_kind_t::data_lost,
                                     "The Location Store ID is not 16 bytes");
    std::ranges::copy (found->value.bytes, id.bytes.begin ());
    return id;
}
} // namespace

store_id_t new_store_id ()
{
    store_id_t id;
    if (RAND_bytes (reinterpret_cast<unsigned char *> (id.bytes.data ()),
                    static_cast<int> (id.bytes.size ()))
        != 1)
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     "Could not generate a Location Store ID");
    return id;
}

store_condition_t store_id_condition (const store_id_t &id)
{
    return store_value_condition_t{store_id_key, {id.bytes.begin (), id.bytes.end ()}};
}

task_t<std::optional<store_id_t>> read_store_id (location_store_t &store)
{
    co_return decode_store_id (co_await store.read (store_id_key));
}

task_t<store_id_t> read_or_create_store_id (location_store_t &store)
{
    for (;;) {
        if (const auto current = co_await read_store_id (store))
            co_return *current;
        const auto candidate = new_store_id ();
        store_write_request_t create{
          {store_missing_condition_t{store_id_key}},
          {store_put_t{
            store_id_key, {candidate.bytes.begin (), candidate.bytes.end ()}, std::nullopt}}};
        const auto result = co_await await_result (store.write (std::move (create)));
        if (result && std::holds_alternative<store_write_applied_t> (result.value ()))
            co_return candidate;
        if (result && std::holds_alternative<store_write_conflict_t> (result.value ()))
            continue;
        // A lost response may hide a stored ID. Only the Store can tell.
        if (const auto stored = co_await read_store_id (store))
            co_return *stored;
        (void) result.value ();
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     "The Location Store rejected the Store ID");
    }
}

class provider_location_repository_t::store_format_t
{
  public:
    store_format_t (location_store_t &store,
                    const store_id_t &store_id,
                    std::stop_token cancellation) :
        _store (store), _store_id (store_id), _cancellation (cancellation)
    {
    }

    bool store_changed () const noexcept { return _store_changed; }

    static void validate_marker (const std::vector<std::byte> &bytes);
    static std::uint64_t generation_floor (const store_read_result_t &row)
    {
        const auto *found = std::get_if<store_found_t> (&row);
        if (!found)
            return 1;
        const auto value = parse_location_counter (to_string (found->value.bytes));
        if (!value || *value == 0)
            invalid_format ("Invalid Location Store generation floor input");
        return static_cast<std::uint64_t> (*value);
    }

    task_t<std::uint64_t> initialize ()
    {
        const auto marker = co_await read (format_key);
        if (const auto *found = std::get_if<store_found_t> (&marker))
            validate_marker (found->value.bytes);
        else
            co_await initialize_marker ();
        const auto floor = co_await read (generation_floor_key);
        co_return generation_floor (floor);
    }

  private:
    inline static const store_key_t format_key{"zlink:v12:format"};
    static constexpr std::string_view single_store = "single-store";
    // Framework 0.36 and earlier left this value.
    static constexpr std::string_view before_single_store = "converted";

    [[noreturn]] static void invalid_format (std::string message)
    {
        throw framework_exception_t (framework_error_kind_t::protocol_error, std::move (message));
    }

    void check_cancelled () const
    {
        if (_cancellation.stop_requested ())
            std::rethrow_exception (
              detail::make_cancellation_exception ("Location Store preparation was cancelled"));
    }

    task_t<store_read_result_t> read (store_key_t key)
    {
        check_cancelled ();
        return _store.read (std::move (key));
    }

    task_t<void> initialize_marker ()
    {
        const store_write_request_t request{
          {store_missing_condition_t{format_key}, store_id_condition (_store_id)},
          {store_put_t{format_key, to_bytes (single_store), std::nullopt}}};
        for (;;) {
            check_cancelled ();
            const auto result = co_await await_result (_store.write (request));
            if (result) {
                if (std::holds_alternative<store_write_applied_t> (result.value ()))
                    co_return;
                if (std::holds_alternative<store_write_corrupt_t> (result.value ()))
                    invalid_format ("The Location Store rejected the format marker");
            } else if (detail::failure_kind (result) != framework_error_kind_t::unavailable) {
                (void) result.value ();
            }

            // A conflicting or unacknowledged write may belong to a replaced Store.
            check_cancelled ();
            const auto current = co_await runtime::read_store_id (_store);
            if (current != _store_id) {
                _store_changed = true;
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "The Location Store changed during its preparation");
            }
            const auto marker = co_await read (format_key);
            if (const auto *found = std::get_if<store_found_t> (&marker)) {
                validate_marker (found->value.bytes);
                co_return;
            }
            // Only a known conflict permits another write.
            (void) result.value ();
        }
    }

    location_store_t &_store;
    const store_id_t _store_id;
    std::stop_token _cancellation;
    bool _store_changed = false;
};

void provider_location_repository_t::store_format_t::validate_marker (
  const std::vector<std::byte> &bytes)
{
    const auto value = to_string (bytes);
    if (value == before_single_store)
        invalid_format ("The Location Store was used by Framework 0.36 or earlier. Stop every "
                        "server, empty the store, and start again.");
    if (value != single_store)
        invalid_format ("The Location Store format is unrecognized");
}

task_t<void> provider_location_repository_t::validate_existing_format (std::stop_token cancellation)
{
    if (cancellation.stop_requested ())
        std::rethrow_exception (
          detail::make_cancellation_exception ("Location Store preparation was cancelled"));
    const auto marker = co_await _store.read ({"zlink:v12:format"}, cancellation);
    if (const auto *found = std::get_if<store_found_t> (&marker)) {
        store_format_t::validate_marker (found->value.bytes);
        if (cancellation.stop_requested ())
            std::rethrow_exception (
              detail::make_cancellation_exception ("Location Store preparation was cancelled"));
        const auto floor = co_await _store.read (generation_floor_key, cancellation);
        store_format_t::generation_floor (floor);
    }
}

task_t<store_format_result_t>
provider_location_repository_t::ensure_store_format (std::stop_token cancellation)
{
    return ensure_store_format (cancellation, std::nullopt);
}

task_t<store_format_result_t>
provider_location_repository_t::ensure_store_format (std::stop_token cancellation,
                                                     std::optional<store_id_t> expected_store_id)
{
    store_id_t store_id;
    if (expected_store_id) {
        const auto joined = current_joined_store ();
        if (!joined || joined->store_id != *expected_store_id)
            co_return store_format_result_t::store_changed;
        if (joined->generation_floor != 0)
            co_return store_format_result_t::ready;
        store_id = joined->store_id;
    } else {
        if (const auto joined = current_joined_store (); joined && joined->generation_floor != 0)
            co_return store_format_result_t::ready;
        store_id = co_await join_store (cancellation);
    }
    store_format_t format (_store, store_id, cancellation);
    const auto floor = co_await await_result (format.initialize ());
    if (format.store_changed ())
        co_return store_format_result_t::store_changed;
    const auto resolved_floor = floor.value ();
    {
        const std::lock_guard lock (_store_id_mutex);
        if (!_joined_store || _joined_store->store_id != store_id)
            co_return store_format_result_t::store_changed;
        _joined_store->generation_floor = resolved_floor;
    }
    co_return store_format_result_t::ready;
}

std::optional<provider_location_repository_t::joined_store_t>
provider_location_repository_t::current_joined_store () const
{
    const std::lock_guard lock (_store_id_mutex);
    return _joined_store;
}

std::optional<store_id_t> provider_location_repository_t::remembered_store_id () const
{
    const auto joined = current_joined_store ();
    return joined ? std::optional<store_id_t>{joined->store_id} : std::nullopt;
}

task_t<std::optional<store_id_t>>
provider_location_repository_t::read_store_id (location_store_cancellation_t cancellation)
{
    co_return decode_store_id (co_await _store.read (store_id_key, cancellation));
}

task_t<store_id_t> provider_location_repository_t::join_store (std::stop_token cancellation)
{
    if (const auto joined = current_joined_store ())
        co_return joined->store_id;
    co_await validate_existing_format (cancellation);
    const auto joined = co_await read_or_create_store_id (_store);
    const std::lock_guard lock (_store_id_mutex);
    // A concurrent first use may have joined already; its conditions decide which Store is current.
    if (!_joined_store) {
        _joined_store = joined_store_t{joined, 0};
        _store_join_generation->fetch_add (1, std::memory_order_acq_rel);
        _observation.identified (joined);
    }
    co_return _joined_store->store_id;
}

void provider_location_repository_t::forget_store ()
{
    {
        const std::lock_guard lock (_store_id_mutex);
        _joined_store.reset ();
        _store_join_generation->fetch_add (1, std::memory_order_acq_rel);
        _isolation_attempt_sequence->fetch_add (1, std::memory_order_acq_rel);
        _latest_renewal_number->store (0, std::memory_order_release);
        _observation.forget ();
    }
    forget_isolation_waits ();
    location_repository_t::forget_store ();
}

store_location_runtime_query_t::store_location_runtime_query_t (
  location_repository_t &store,
  location_runtime_t &runtime,
  const location_options_t &options,
  std::shared_ptr<actor_location_observer_t> actor_locations) :
    _owned_reader (std::make_unique<live_location_reader_t> (store, options)),
    _store (_owned_reader.get ()),
    _runtime (&runtime),
    _options (options),
    _actor_locations (std::move (actor_locations))
{
}

store_location_runtime_query_t::store_location_runtime_query_t (
  live_location_reader_t &store,
  location_runtime_t &runtime,
  const location_options_t &options,
  std::shared_ptr<actor_location_observer_t> actor_locations) :
    _store (&store),
    _runtime (&runtime),
    _options (options),
    _actor_locations (std::move (actor_locations))
{
}

task_t<location_runtime_status_t> store_location_runtime_query_t::get_status ()
{
    location_runtime_status_t value;
    value.watch_enabled = false;
    value.polling_interval = _options.polling_interval;
    value.owner_lease_healthy = _runtime->owner_lease_healthy ();
    value.owner_lease_renewed_at = _runtime->owner_lease_renewed_at ();
    value.last_refresh_at = value.owner_lease_renewed_at;
    value.last_error = _runtime->last_error ();
    value.store_healthy = !value.last_error.has_value ();
    return completed (std::move (value));
}

task_t<location_page_t<location_topology_entry_t>>
store_location_runtime_query_t::list_topology (location_topology_filter_t filter,
                                               location_page_request_t page)
{
    auto rows =
      co_await _store->live_page (_store->query_mesh_nodes (filter.mesh_name.value_or (""), {}));
    std::vector<location_topology_entry_t> entries;
    entries.reserve (rows.items.size ());
    for (const auto &row : rows.items) {
        const auto state = topology_state (row.state);
        location_topology_entry_t entry{.mesh_name = row.mesh_name,
                                        .node_rid = row.rid,
                                        .endpoint = row.endpoint,
                                        .draining =
                                          row.state == framework_runtime_state_t::draining,
                                        .state = state,
                                        .updated_at = row.updated_at};
        if (matches (entry, filter))
            entries.push_back (std::move (entry));
    }
    co_return page_in_memory (std::move (entries), page);
}

task_t<location_page_t<location_service_summary_t>>
store_location_runtime_query_t::list_service_summaries (location_service_summary_filter_t filter,
                                                        location_page_request_t page)
{
    using summary_page_t = location_page_t<location_service_summary_t>;
    std::map<std::string, location_service_summary_t> grouped;
    location_page_request_t descriptor_page;
    do {
        auto listed = co_await await_result (
          _store->query_mesh_nodes (filter.mesh_name.value_or (""), descriptor_page));
        if (!listed.has_value ())
            co_return detail::propagate_failure<summary_page_t> (
              listed, "Location Store MeshNode lookup failed");
        auto descriptors = std::move (listed).value ();
        for (const auto &descriptor : descriptors.items) {
            /* Location runtime §7.4: the owner lease alone classifies a
                 * descriptor, and a lease lookup failure fails the query. */
            location_owner_token_t owner{descriptor.owner_id, descriptor.lease_generation};
            auto live = co_await await_result (_store->owner_available (std::move (owner)));
            if (!live.has_value ())
                co_return detail::propagate_failure<summary_page_t> (
                  live, "Location Store owner lease lookup failed");
            auto &summary = grouped[descriptor.mesh_name];
            summary.mesh_name = descriptor.mesh_name;
            ++summary.total_count;
            if (live.value ())
                ++summary.ready_count;
            else
                ++summary.stopped_count;
            summary.last_updated_at = std::max (summary.last_updated_at, descriptor.updated_at);
        }
        descriptor_page.continuation_token = descriptors.continuation_token;
    } while (descriptor_page.continuation_token);
    std::vector<location_service_summary_t> result;
    result.reserve (grouped.size ());
    for (auto &[_, summary] : grouped) {
        result.push_back (std::move (summary));
    }
    co_return page_in_memory (std::move (result), page);
}

task_t<std::optional<location_object_entry_t>>
store_location_runtime_query_t::find_actor_location (actor_id_t actor_id)
{
    return find_object (actor_authority_key (actor_id.value ()), std::string (actor_id.value ()));
}

task_t<std::optional<location_object_entry_t>>
store_location_runtime_query_t::find_spot_location (spot_id_t spot_id)
{
    zlink::framework::detail::require_spot_id (spot_id);
    auto key = spot_authority_key (spot_id);
    return find_object (std::move (key), std::move (spot_id));
}

task_t<location_page_t<location_object_entry_t>>
store_location_runtime_query_t::list_object_locations (location_object_filter_t filter,
                                                       location_page_request_t page)
{
    validate_page (page);
    if (filter.object_kind != location_object_kind_t::actor
        && filter.object_kind != location_object_kind_t::user_spot
        && filter.object_kind != location_object_kind_t::instance_spot) {
        throw std::invalid_argument ("location object kind is invalid");
    }
    return scan_object_locations (std::move (filter), std::move (page));
}

task_t<location_page_t<location_object_entry_t>>
store_location_runtime_query_t::scan_object_locations (location_object_filter_t filter,
                                                       location_page_request_t page)
{
    const auto authority_kind = filter.object_kind == location_object_kind_t::actor ? 'a' : 's';
    std::optional<authority_scan_cursor_t> cursor;
    if (page.continuation_token)
        cursor.emplace (*page.continuation_token);
    location_page_t<location_object_entry_t> output;
    output.items.reserve (static_cast<std::size_t> (page.page_size));
    std::vector<std::pair<std::optional<authority_scan_cursor_t>, std::size_t>> item_rows;
    const auto prefix = std::string (authority_key_codec_detail::prefix) + authority_kind + ":";
    std::size_t encoded_items_bytes = 0;
    do {
        const auto batch_cursor = cursor;
        const auto remaining = static_cast<std::size_t> (page.page_size) - output.items.size ();
        auto read = co_await _store->list_authorities (prefix, batch_cursor, remaining);
        const auto *stored_page = std::get_if<authority_page_t> (&read);
        if (stored_page == nullptr)
            co_return co_await unavailable<location_page_t<location_object_entry_t>> (
              "Location Store object scan cursor expired");
        std::size_t index = 0;
        for (; index < stored_page->items.size ()
               && output.items.size () < static_cast<std::size_t> (page.page_size);
             ++index) {
            const auto &item = stored_page->items[index];
            const auto decoded = authority_key_codec_detail::decode_authority_key (item.key.value);
            if (!decoded || decoded->kind != authority_kind || !matches (item.snapshot, filter))
                continue;
            auto projected = co_await project_object (decoded->object_id, item.snapshot);
            const auto entry_bytes = encoded_object_size (projected);
            const auto candidate_items_bytes = encoded_items_bytes + entry_bytes;
            const auto continuation =
              stored_page->next_cursor
                ? std::optional<std::string_view> (stored_page->next_cursor->encoded ())
                : std::nullopt;
            if (!encoded_object_page_fits (candidate_items_bytes, output.items.size () + 1,
                                           continuation)) {
                if (output.items.empty ())
                    co_return co_await unavailable<location_page_t<location_object_entry_t>> (
                      "Location Store encoded object entry exceeds 4 MiB");
                break;
            }
            output.items.push_back (std::move (projected));
            item_rows.emplace_back (batch_cursor, index + 1);
            encoded_items_bytes = candidate_items_bytes;
        }
        cursor = stored_page->next_cursor;
        if (index < stored_page->items.size ()) {
            if (index == 0)
                cursor = batch_cursor;
            else {
                auto consumed = co_await _store->list_authorities (prefix, batch_cursor, index);
                const auto *consumed_page = std::get_if<authority_page_t> (&consumed);
                if (consumed_page == nullptr)
                    co_return co_await unavailable<location_page_t<location_object_entry_t>> (
                      "Location Store object scan cursor expired");
                cursor = consumed_page->next_cursor;
            }
            while (!encoded_object_page_fits (
              encoded_items_bytes, output.items.size (),
              cursor ? std::optional<std::string_view> (cursor->encoded ()) : std::nullopt)) {
                const auto entry_bytes = encoded_object_size (output.items.back ());
                output.items.pop_back ();
                encoded_items_bytes -= entry_bytes;
                const auto [start, rows] = item_rows.back ();
                item_rows.pop_back ();
                if (output.items.empty ())
                    co_return co_await unavailable<location_page_t<location_object_entry_t>> (
                      "Location Store encoded object entry exceeds 4 MiB");
                if (rows == 1) {
                    cursor = start;
                    continue;
                }
                auto prior = co_await _store->list_authorities (prefix, start, rows - 1);
                const auto *prior_page = std::get_if<authority_page_t> (&prior);
                if (prior_page == nullptr)
                    co_return co_await unavailable<location_page_t<location_object_entry_t>> (
                      "Location Store object scan cursor expired");
                cursor = prior_page->next_cursor;
            }
            break;
        }
    } while (output.items.size () < static_cast<std::size_t> (page.page_size) && cursor);
    if (cursor)
        output.continuation_token = std::string (cursor->encoded ());
    co_return std::move (output);
}

task_t<std::optional<location_object_entry_t>>
store_location_runtime_query_t::find_object (authority_key_t key, std::string global_id)
{
    auto read = co_await _store->query_authority (std::move (key));
    const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
    if (snapshot == nullptr)
        co_return std::optional<location_object_entry_t>{};
    auto projected = co_await project_object (std::move (global_id), *snapshot);
    co_return std::optional<location_object_entry_t>{std::move (projected)};
}

task_t<location_object_entry_t>
store_location_runtime_query_t::project_object (std::string global_id,
                                                authority_snapshot_t snapshot)
{
    if (snapshot.allocation.state == placement_allocation_state_t::reserved) {
        co_return location_object_entry_t{.global_id = std::move (global_id),
                                          .object_generation = snapshot.object_generation,
                                          .mesh_name = snapshot.allocation.target.mesh_name,
                                          .node_rid = zlink::routing_id_t::from (std::string (
                                            snapshot.allocation.target.node_rid.value ())),
                                          .state = location_object_state_t::creating,
                                          .stable_type = snapshot.allocation.stable_type};
    }
    auto owner = co_await _store->owner_available (snapshot.owner);
    co_return location_object_entry_t{
      .global_id = std::move (global_id),
      .object_generation = snapshot.object_generation,
      .mesh_name = snapshot.allocation.target.mesh_name,
      .node_rid =
        zlink::routing_id_t::from (std::string (snapshot.allocation.target.node_rid.value ())),
      .state = owner ? location_object_state_t::ready : location_object_state_t::unavailable,
      .stable_type = snapshot.allocation.stable_type};
}

std::size_t store_location_runtime_query_t::json_string_size (std::string_view value)
{
    std::size_t bytes = value.size () + 2;
    for (const auto character : value) {
        const auto byte = static_cast<unsigned char> (character);
        if (byte == '"' || byte == '\\')
            ++bytes;
        else if (byte < 0x20)
            bytes +=
              byte == '\b' || byte == '\t' || byte == '\n' || byte == '\f' || byte == '\r' ? 1 : 5;
    }
    return bytes;
}

std::string_view store_location_runtime_query_t::object_state_name (location_object_state_t state)
{
    switch (state) {
        case location_object_state_t::creating:
            return "creating";
        case location_object_state_t::ready:
            return "ready";
        case location_object_state_t::unavailable:
            return "unavailable";
    }
    return "unavailable";
}

std::size_t
store_location_runtime_query_t::encoded_object_size (const location_object_entry_t &entry)
{
    const auto rid = entry.node_rid.to_string ();
    return std::string_view ("{\"globalId\":").size () + json_string_size (entry.global_id)
           + std::string_view (",\"objectGeneration\":").size ()
           + std::to_string (entry.object_generation).size ()
           + std::string_view (",\"meshName\":").size () + json_string_size (entry.mesh_name)
           + std::string_view (",\"nodeRid\":").size () + json_string_size (rid)
           + std::string_view (",\"state\":").size ()
           + json_string_size (object_state_name (entry.state))
           + std::string_view (",\"stableType\":").size () + json_string_size (entry.stable_type)
           + 1;
}

bool store_location_runtime_query_t::encoded_object_page_fits (
  std::size_t encoded_items_bytes,
  std::size_t item_count,
  std::optional<std::string_view> continuation_token)
{
    return std::string_view ("{\"items\":[").size () + encoded_items_bytes
             + (item_count == 0 ? 0 : item_count - 1)
             + std::string_view ("],\"continuationToken\":").size ()
             + (continuation_token ? json_string_size (*continuation_token) : 4) + 1
           <= 4u * 1024u * 1024u;
}

bool store_location_runtime_query_t::matches (const authority_snapshot_t &snapshot,
                                              const location_object_filter_t &filter)
{
    const auto expected_kind = [&] {
        switch (filter.object_kind) {
            case location_object_kind_t::actor:
                return placement_object_kind_t::actor;
            case location_object_kind_t::user_spot:
                return placement_object_kind_t::user_spot;
            case location_object_kind_t::instance_spot:
                return placement_object_kind_t::instance_spot;
        }
        return placement_object_kind_t::actor;
    }();
    return snapshot.allocation.object_kind == expected_kind
           && (!filter.stable_type || snapshot.allocation.stable_type == *filter.stable_type)
           && (!filter.mesh_name || snapshot.allocation.target.mesh_name == *filter.mesh_name);
}

void store_location_runtime_query_t::validate_page (const location_page_request_t &page)
{
    if (page.page_size < 1 || page.page_size > location_page_item_limit)
        throw std::invalid_argument ("location query page size must be between 1 and 1000");
}

bool store_location_runtime_query_t::matches (const location_topology_entry_t &entry,
                                              const location_topology_filter_t &filter)
{
    return (!filter.mesh_name || entry.mesh_name == *filter.mesh_name)
           && (!filter.node_rid || entry.node_rid == *filter.node_rid)
           && (!filter.state || entry.state == *filter.state);
}

location_topology_state_t
store_location_runtime_query_t::topology_state (framework_runtime_state_t state)
{
    switch (state) {
        case framework_runtime_state_t::serving:
        case framework_runtime_state_t::draining:
            return location_topology_state_t::ready;
        case framework_runtime_state_t::stopped:
            return location_topology_state_t::stopped;
        case framework_runtime_state_t::error:
            return location_topology_state_t::error;
        default:
            return location_topology_state_t::discovered;
    }
}

std::size_t store_location_runtime_query_t::parse_offset (const std::string &value)
{
    try {
        return static_cast<std::size_t> (std::stoull (value));
    }
    catch (...) {
        return 0;
    }
}

task_t<std::vector<mesh_node_descriptor_t>>
store_location_resolvers_t::list_live_mesh_nodes (std::string mesh_name)
{
    try {
        std::vector<mesh_node_descriptor_t> descriptors;
        location_page_request_t page;
        do {
            auto current_result = co_await await_result (_store->list_mesh_nodes (mesh_name, page));
            if (!current_result.has_value ()) {
                co_return detail::propagate_failure<std::vector<mesh_node_descriptor_t>> (
                  current_result, "live MeshNode lookup failed");
            }
            auto current = std::move (current_result).value ();
            for (auto &descriptor : current.items) {
                if (descriptor.state == framework_runtime_state_t::stopped
                    || descriptor.state == framework_runtime_state_t::error)
                    continue;
                location_owner_token_t owner{descriptor.owner_id, descriptor.lease_generation};
                if (co_await _store->owner_admission_lifetime (std::move (owner)))
                    descriptors.push_back (std::move (descriptor));
            }
            page.continuation_token = current.continuation_token;
        } while (page.continuation_token);
        co_return std::move (descriptors);
    }
    catch (const std::invalid_argument &error) {
        co_return result_t<std::vector<mesh_node_descriptor_t>>::failure (
          framework_error_kind_t::internal_failure, error.what ());
    }
}

task_t<std::optional<spot_address_t>>
store_location_resolvers_t::resolve_spot_address (std::string mesh_name, std::string spot_id)
{
    return resolve_spot_address (std::move (mesh_name), std::move (spot_id), false);
}

namespace
{

detail::task_scheduler_t make_spot_joiner_scheduler (const void *owner_token)
{
    auto held_turn = detail::current_held_serial_turn ();
    auto turn_scheduler = held_turn ? detail::held_serial_turn_scheduler (std::move (held_turn))
                                    : detail::task_scheduler_t{};
    detail::completion_dispatcher_borrow_t dispatcher{};
    auto runtime_scheduler = detail::capture_runtime_native_continuation_scheduler (&dispatcher);
    if (!dispatcher) {
        try {
            dispatcher = detail::borrow_completion_dispatcher ();
        }
        catch (const framework_exception_t &) {
        }
    }
    auto ambient = detail::capture_ambient_context ();
    return [dispatcher = std::move (dispatcher), turn_scheduler = std::move (turn_scheduler),
            runtime_scheduler = std::move (runtime_scheduler), ambient = std::move (ambient),
            owner_token] (std::function<void ()> work) mutable {
        auto resume = [ambient, work = std::move (work)] () mutable {
            const auto ambient_guard = detail::enter_ambient_context (ambient);
            if (work)
                work ();
        };
        std::function<void ()> dispatch = [turn_scheduler, resume = std::move (resume)] () mutable {
            if (turn_scheduler) {
                turn_scheduler (std::move (resume));
            } else {
                resume ();
            }
        };
        if (runtime_scheduler) {
            try {
                runtime_scheduler (std::move (dispatch));
                return;
            }
            catch (const framework_exception_t &error) {
                if (error.kind () != framework_error_kind_t::shutting_down)
                    throw;
            }
        }
        if (dispatcher) {
            try {
                detail::dispatch_completion (std::move (dispatch), false, owner_token, dispatcher);
                return;
            }
            catch (const framework_exception_t &error) {
                if (error.kind () != framework_error_kind_t::shutting_down)
                    throw;
            }
        }
        if (dispatch)
            dispatch ();
    };
}

} // namespace

task_t<std::optional<spot_address_t>> store_location_resolvers_t::resolve_spot_address (
  std::string mesh_name, std::string spot_id, bool instance_intent)
{
    for (;;) {
        const auto confirmed = _store->confirmed_store_time ();
        const auto read_started_at = std::chrono::steady_clock::now ();
        route_lookup_t lookup;
        std::uint64_t start_recovery_generation = 0;
        std::uint64_t read_sequence = 0;
        std::shared_ptr<spot_in_flight_read_t> joined;
        std::shared_ptr<spot_in_flight_read_t> leader;

        _lane
          .run ([&] {
              const auto generation = current_recovery_generation_owned ();
              lookup =
                _spot_routes.lookup (spot_id, read_started_at, _options, generation, confirmed);
              if (lookup.action == route_cache_action_t::hit
                  || lookup.action == route_cache_action_t::use_retained_during_outage) {
                  return;
              }
              const auto max_age = _options.route_cache_max_age;
              if (const auto it = _spot_in_flight.find (spot_id);
                  it != _spot_in_flight.end () && it->second.joinable) {
                  if (max_age > std::chrono::milliseconds::zero ()
                      && (read_started_at - it->second.joinable->started_at) < max_age) {
                      if (lookup.handle)
                          (void) _spot_routes.release_retry (spot_id, lookup.handle);
                      joined = it->second.joinable;
                      return;
                  }
                  it->second.joinable.reset ();
              }
              start_recovery_generation =
                lookup.handle.has_entry () ? lookup.handle.recovery_generation : generation;
              read_sequence = owner_lease_read_order_t::begin (0).sequence;
              leader = std::make_shared<spot_in_flight_read_t> ();
              leader->spot_id = spot_id;
              leader->started_at = read_started_at;
              leader->start_recovery_generation = start_recovery_generation;
              leader->read_sequence = read_sequence;
              auto &state = _spot_in_flight[spot_id];
              state.active.push_back (leader);
              if (max_age > std::chrono::milliseconds::zero ())
                  state.joinable = leader;
          })
          .get ();

        if (lookup.action == route_cache_action_t::hit
            || lookup.action == route_cache_action_t::use_retained_during_outage) {
            co_return lookup.value;
        }

        if (joined) {
            auto joiner_scheduler = make_spot_joiner_scheduler (joined->completion.get ());
            auto waited = co_await await_result (detail::with_task_resume_scheduler (
              joined->completion->task (), std::move (joiner_scheduler)));
            if (!waited.has_value ()) {
                co_return detail::propagate_failure<std::optional<spot_address_t>> (
                  waited, "spot authority lookup failed");
            }
            auto &outcome = waited.value ();
            if (outcome.failure)
                co_return std::move (*outcome.failure);
            if (outcome.ready)
                co_return std::move (outcome.address);
            continue;
        }

        struct spot_leader_guard_t
        {
            store_location_resolvers_t *self;
            std::string spot_id;
            route_revalidation_handle_t handle;
            std::shared_ptr<spot_in_flight_read_t> entry;
            spot_in_flight_outcome_t outcome{
              false, std::nullopt,
              result_t<std::optional<spot_address_t>>::failure (
                framework_error_kind_t::shutting_down, "spot authority lookup cancelled")};
            bool finished = false;

            void set_outcome (spot_in_flight_outcome_t value) { outcome = std::move (value); }

            void finish () noexcept
            {
                if (finished)
                    return;
                finished = true;
                try {
                    self->_lane
                      .run ([&] {
                          if (handle)
                              (void) self->_spot_routes.release_retry (spot_id, handle);
                          self->finish_spot_in_flight_owned (entry);
                      })
                      .get ();
                }
                catch (...) {
                }
                if (entry && entry->completion) {
                    entry->completion->complete (
                      result_t<spot_in_flight_outcome_t>::success (std::move (outcome)));
                }
            }

            ~spot_leader_guard_t () noexcept { finish (); }
        } leader_guard{this, spot_id, lookup.handle, leader};

        auto snapshot_result = co_await await_result (
          _store->read_authority (spot_authority_key (spot_id), read_sequence));
        if (!snapshot_result.has_value ()) {
            if (auto fallback = fallback_after_failure (_spot_routes, spot_id, lookup.handle,
                                                        detail::failure_kind (snapshot_result))) {
                leader_guard.set_outcome ({true, fallback, std::nullopt});
                leader_guard.finish ();
                co_return fallback;
            }
            auto failure = detail::propagate_failure<std::optional<spot_address_t>> (
              snapshot_result, "spot authority lookup failed");
            leader_guard.set_outcome ({false, std::nullopt, failure});
            leader_guard.finish ();
            co_return failure;
        }
        auto snapshot_read = std::move (snapshot_result.value ());
        bool saw_new_authority = false;
        if (const auto *snapshot = std::get_if<authority_snapshot_t> (&snapshot_read)) {
            _lane
              .run ([&] {
                  if (leader->externally_observed && leader->observed_version
                      && !route_cache_policy_t::store_versions_equal (*leader->observed_version,
                                                                      snapshot->store_version)) {
                      leader->superseded = true;
                      if (const auto it = _spot_in_flight.find (spot_id);
                          it != _spot_in_flight.end () && it->second.joinable == leader) {
                          it->second.joinable.reset ();
                      }
                  } else {
                      leader->observed_version = snapshot->store_version;
                  }
              })
              .get ();
            saw_new_authority = authority_changed (lookup, *snapshot);
            if (saw_new_authority) {
                observe_route_version (_spot_routes, spot_id, start_recovery_generation,
                                       snapshot->store_version, read_sequence, &lookup.handle);
            }
            if (instance_intent
                && snapshot->allocation.object_kind == placement_object_kind_t::instance_spot
                && snapshot->allocation.state == placement_allocation_state_t::reserved
                && snapshot->pending_creation) {
                const auto &target = snapshot->allocation.target;
                if (co_await creation_target_is_live (target)) {
                    observe_route_version (_spot_routes, spot_id, start_recovery_generation,
                                           std::nullopt, read_sequence);
                    if (lookup.handle)
                        evict_route_if_matches (_spot_routes, spot_id, lookup.handle);
                    spot_address_t address{
                      target.mesh_name,
                      zlink::routing_id_t::from (std::string (target.node_rid.value ())), spot_id,
                      snapshot->object_generation};
                    address.node_generation = target.node_lifecycle_generation;
                    address.store_version = snapshot->store_version;
                    address.stable_type = snapshot->allocation.stable_type;
                    address.authority_state = user_spot_authority_state_t::creating;
                    leader_guard.set_outcome ({false, std::nullopt, std::nullopt});
                    leader_guard.finish ();
                    co_return std::optional<spot_address_t>{std::move (address)};
                }
            }
        }
        auto authority_result = co_await await_result (
          admit_ready_authority (std::move (snapshot_read), spot_id, instance_intent));
        if (!authority_result.has_value ()) {
            if (!saw_new_authority) {
                if (auto fallback =
                      fallback_after_failure (_spot_routes, spot_id, lookup.handle,
                                              detail::failure_kind (authority_result))) {
                    leader_guard.set_outcome ({true, fallback, std::nullopt});
                    leader_guard.finish ();
                    co_return fallback;
                }
            }
            auto failure = detail::propagate_failure<std::optional<spot_address_t>> (
              authority_result, "spot owner lease lookup failed");
            leader_guard.set_outcome ({false, std::nullopt, failure});
            leader_guard.finish ();
            co_return failure;
        }
        if (authority_result.value ().owner_lease_invalid) {
            observe_route_version (_spot_routes, spot_id, start_recovery_generation, std::nullopt,
                                   read_sequence);
            if (lookup.handle)
                evict_route_if_matches (_spot_routes, spot_id, lookup.handle);
            leader_guard.set_outcome ({false, std::nullopt, std::nullopt});
            leader_guard.finish ();
            co_return result_t<std::optional<spot_address_t>>::failure (
              framework_error_kind_t::unavailable, "Location authority owner lease is unavailable");
        }
        if (const auto &authority = authority_result.value ().authority) {
            const auto &snapshot = authority->snapshot;
            auto address = spot_address_t{snapshot.allocation.target.mesh_name,
                                          zlink::routing_id_t::from (std::string (
                                            snapshot.allocation.target.node_rid.value ())),
                                          spot_id, snapshot.object_generation};
            address.node_generation = snapshot.allocation.target.node_lifecycle_generation;
            apply_authority (address, snapshot);
            if (snapshot.authority_owner_generation == 0) {
                observe_route_version (_spot_routes, spot_id, start_recovery_generation,
                                       std::nullopt, read_sequence);
                if (lookup.handle)
                    evict_route_if_matches (_spot_routes, spot_id, lookup.handle);
                address.stable_type = snapshot.allocation.stable_type;
                leader_guard.set_outcome ({false, std::nullopt, std::nullopt});
                leader_guard.finish ();
                co_return std::optional<spot_address_t>{std::move (address)};
            }
            address.authority_state = *authority->spot_state;
            if (address.authority_state == user_spot_authority_state_t::ready) {
                const bool superseded = _lane.run ([&] { return leader->superseded; }).get ();
                bool use_resolved = false;
                if (superseded) {
                    use_resolved =
                      _lane
                        .run ([&] {
                            const auto generation =
                              current_recovery_generation_owned (start_recovery_generation);
                            if (start_recovery_generation != generation)
                                return false;
                            using publication_t =
                              route_cache_table_t<spot_address_t>::publication_t;
                            const auto publication =
                              _spot_routes.publication (spot_id, read_sequence);
                            if (publication == publication_t::missing)
                                return false;
                            return !lookup.handle.has_entry () && !_spot_routes.contains (spot_id);
                        })
                        .get ();
                } else {
                    use_resolved = co_await cache_ready_route (
                      _spot_routes, spot_id, address, authority->owner_lease_expires_at,
                      start_recovery_generation, read_sequence, read_started_at, lookup.handle);
                }
                if (!use_resolved) {
                    if (const auto current =
                          find_cached_route (_spot_routes, spot_id, start_recovery_generation)) {
                        leader_guard.set_outcome ({true, current, std::nullopt});
                        leader_guard.finish ();
                        co_return current;
                    }
                    leader_guard.set_outcome ({false, std::nullopt, std::nullopt});
                    leader_guard.finish ();
                    co_return result_t<std::optional<spot_address_t>>::failure (
                      framework_error_kind_t::unavailable,
                      "spot route was invalidated during resolution");
                }
                leader_guard.set_outcome (
                  superseded ? spot_in_flight_outcome_t{false, std::nullopt, std::nullopt}
                             : spot_in_flight_outcome_t{true, address, std::nullopt});
                leader_guard.finish ();
                co_return std::optional<spot_address_t>{std::move (address)};
            }
            observe_route_version (_spot_routes, spot_id, start_recovery_generation, std::nullopt,
                                   read_sequence);
            if (lookup.handle)
                evict_route_if_matches (_spot_routes, spot_id, lookup.handle);
            leader_guard.set_outcome ({false, std::nullopt, std::nullopt});
            leader_guard.finish ();
            co_return std::optional<spot_address_t>{std::move (address)};
        }
        observe_route_version (_spot_routes, spot_id, start_recovery_generation, std::nullopt,
                               read_sequence);
        if (lookup.handle)
            evict_route_if_matches (_spot_routes, spot_id, lookup.handle);
        leader_guard.set_outcome ({false, std::nullopt, std::nullopt});
        leader_guard.finish ();
        if (!mesh_name.empty ()) {
            const auto descriptors = co_await _store->list_mesh_nodes (mesh_name, {});
            const auto found =
              std::find_if (descriptors.items.begin (), descriptors.items.end (),
                            [&] (const mesh_node_descriptor_t &descriptor) {
                                return descriptor.entry_spot_id
                                       && *descriptor.entry_spot_id == spot_id
                                       && descriptor.state != framework_runtime_state_t::stopped
                                       && descriptor.state != framework_runtime_state_t::error;
                            });
            if (found != descriptors.items.end ())
                co_return std::optional<spot_address_t>{
                  spot_address_t{found->mesh_name,
                                 found->rid,
                                 spot_id,
                                 found->lifecycle_generation,
                                 {},
                                 0,
                                 0,
                                 {},
                                 found->lifecycle_generation}};
        }
        co_return std::optional<spot_address_t>{};
    }
}

task_t<std::optional<spot_address_t>>
store_location_resolvers_t::resolve_actor_address (std::string actor_id)
{
    const auto lookup = lookup_route (_actor_routes, actor_id);
    if (lookup.action == route_cache_action_t::hit
        || lookup.action == route_cache_action_t::use_retained_during_outage) {
        co_return lookup.value;
    }
    route_retry_guard_t guard{this, _actor_routes, actor_id, lookup.handle};

    const auto start_recovery_generation =
      lookup.handle.has_entry ()
        ? lookup.handle.recovery_generation
        : _lane.run ([&] { return current_recovery_generation_owned (); }).get ();
    const auto read_started_at = std::chrono::steady_clock::now ();
    const auto read_sequence = owner_lease_read_order_t::begin (0).sequence;
    auto read_result = co_await await_result (
      _store->read_authority (actor_authority_key (actor_id), read_sequence));
    if (!read_result.has_value ()) {
        if (auto fallback = fallback_after_failure (_actor_routes, actor_id, lookup.handle,
                                                    detail::failure_kind (read_result)))
            co_return fallback;
        co_return detail::propagate_failure<std::optional<spot_address_t>> (
          read_result, "actor authority lookup failed");
    }
    bool saw_new_authority = false;
    if (const auto *snapshot = std::get_if<authority_snapshot_t> (&read_result.value ());
        snapshot) {
        saw_new_authority = authority_changed (lookup, *snapshot);
        if (saw_new_authority) {
            observe_route_version (_actor_routes, actor_id, start_recovery_generation,
                                   snapshot->store_version, read_sequence, &lookup.handle);
        }
    }
    auto resolved_result =
      co_await await_result (project_actor_address (actor_id, std::move (read_result.value ())));
    if (!resolved_result.has_value ()) {
        if (!saw_new_authority) {
            if (auto fallback = fallback_after_failure (_actor_routes, actor_id, lookup.handle,
                                                        detail::failure_kind (resolved_result)))
                co_return fallback;
        }
        co_return detail::propagate_failure<std::optional<spot_address_t>> (
          resolved_result, "actor owner lease lookup failed");
    }
    if (resolved_result.value ().owner_lease_invalid) {
        observe_route_version (_actor_routes, actor_id, start_recovery_generation, std::nullopt,
                               read_sequence);
        if (lookup.handle)
            evict_route_if_matches (_actor_routes, actor_id, lookup.handle);
        co_return result_t<std::optional<spot_address_t>>::failure (
          framework_error_kind_t::unavailable, "Location authority owner lease is unavailable");
    }
    auto &resolved = resolved_result.value ().resolved;
    if (!resolved) {
        observe_route_version (_actor_routes, actor_id, start_recovery_generation, std::nullopt,
                               read_sequence);
        if (lookup.handle)
            evict_route_if_matches (_actor_routes, actor_id, lookup.handle);
        co_return std::optional<spot_address_t>{};
    }
    const bool use_resolved = co_await cache_ready_route (
      _actor_routes, actor_id, resolved->address, resolved->owner_lease_expires_at,
      start_recovery_generation, read_sequence, read_started_at, lookup.handle);
    if (!use_resolved) {
        if (const auto current =
              find_cached_route (_actor_routes, actor_id, start_recovery_generation))
            co_return current;
        co_return result_t<std::optional<spot_address_t>>::failure (
          framework_error_kind_t::unavailable, "actor route was invalidated during resolution");
    }
    co_return std::optional<spot_address_t>{std::move (resolved->address)};
}

task_t<std::optional<spot_address_t>>
store_location_resolvers_t::resolve_actor_session_binding_address (actor_ref_t actor)
{
    const auto matches_actor = [&actor] (const spot_address_t &address) {
        return address.node_rid
                 == zlink::routing_id_t::from (std::string (actor.node_rid ().value ()))
               && (actor.mesh_name ().empty () || address.mesh_name == actor.mesh_name ())
               && address.authority_owner_generation != 0 && address.node_generation != 0
               && address.owner.lease_generation > 0;
    };
    const auto start_recovery_generation =
      _lane.run ([&] { return current_recovery_generation_owned (); }).get ();
    const auto read_started_at = std::chrono::steady_clock::now ();
    const auto read_sequence = owner_lease_read_order_t::begin (0).sequence;
    const auto actor_id = std::string (actor.actor_id ().value ());
    auto read = co_await _store->read_authority (actor_authority_key (actor_id), read_sequence);
    if (std::holds_alternative<authority_missing_t> (read)) {
        throw framework_exception_t (framework_error_kind_t::not_found,
                                     "Actor session binding authority was not found");
    }
    auto projected = co_await project_actor_address (actor_id, std::move (read));
    if (projected.owner_lease_invalid) {
        throw framework_exception_t (framework_error_kind_t::unavailable,
                                     "Location authority owner lease is unavailable");
    }
    auto &resolved = projected.resolved;
    if (resolved && resolved->address.object_generation != actor.object_generation ()) {
        throw framework_exception_t (
          framework_error_kind_t::invalid_operation,
          "Actor session binding ObjectGeneration differs from the current Actor");
    }
    if (!resolved || !matches_actor (resolved->address))
        co_return std::nullopt;
    const bool use_resolved = co_await cache_ready_route (
      _actor_routes, actor_id, resolved->address, resolved->owner_lease_expires_at,
      start_recovery_generation, read_sequence, read_started_at);
    if (!use_resolved) {
        if (const auto current =
              find_cached_route (_actor_routes, actor_id, start_recovery_generation);
            current && current->object_generation == actor.object_generation ()
            && matches_actor (*current)) {
            co_return current;
        }
        throw framework_exception_t (
          framework_error_kind_t::unavailable,
          "Actor session binding route was invalidated during resolution");
    }
    co_return std::optional<spot_address_t>{std::move (resolved->address)};
}

task_t<bool> store_location_resolvers_t::is_peer_ready (std::string mesh_name,
                                                        location_role_t role,
                                                        std::optional<zlink::routing_id_t> node_rid)
{
    auto descriptors = co_await await_result (list_live_mesh_nodes (std::move (mesh_name)));
    if (!descriptors || (role != location_role_t::router && role != location_role_t::spot))
        co_return false;
    co_return std::any_of (descriptors.value ().begin (), descriptors.value ().end (),
                           [&] (const auto &descriptor) {
                               return !node_rid || descriptor.rid.to_hex () == node_rid->to_hex ();
                           });
}

task_t<store_location_resolvers_t::project_actor_result_t>
store_location_resolvers_t::project_actor_address (std::string actor_id,
                                                   authority_read_result_t read)
{
    const auto admitted = co_await admit_ready_authority (std::move (read), std::nullopt);
    if (admitted.owner_lease_invalid)
        co_return project_actor_result_t{std::nullopt, true};
    const auto &authority = admitted.authority;
    if (!authority)
        co_return project_actor_result_t{};
    const auto &snapshot = authority->snapshot;
    const auto projection =
      decode_actor_authority_payload (snapshot.payload, snapshot.object_generation, actor_id);
    if (!projection)
        co_return project_actor_result_t{};
    auto address = spot_address_t{
      snapshot.allocation.target.mesh_name,
      zlink::routing_id_t::from (std::string (snapshot.allocation.target.node_rid.value ())),
      projection->spot_id, projection->spot_generation};
    address.node_generation = snapshot.allocation.target.node_lifecycle_generation;
    apply_authority (address, snapshot);
    co_return project_actor_result_t{
      resolved_actor_address_t{std::move (address), authority->owner_lease_expires_at}, false};
}

std::uint64_t store_location_resolvers_t::current_recovery_generation_owned (
  std::optional<std::uint64_t> expected) const
{
    const auto generation =
      _store_recovery_generation + (_store ? _store->store_recovery_generation () : 0);
    if (expected && *expected != generation)
        throw framework_exception_t (framework_error_kind_t::unavailable,
                                     "Store changed during route resolution");
    return generation;
}

store_location_resolvers_t::route_lookup_t
store_location_resolvers_t::lookup_route (route_cache_table_t<spot_address_t> &routes,
                                          std::string_view key)
{
    if (_options.route_cache_max_age <= std::chrono::milliseconds::zero ())
        return {};
    const auto confirmed = _store->confirmed_store_time ();
    const auto now = std::chrono::steady_clock::now ();
    return _lane
      .run ([&] () -> route_lookup_t {
          return routes.lookup (key, now, _options, current_recovery_generation_owned (),
                                confirmed);
      })
      .get ();
}

std::optional<spot_address_t>
store_location_resolvers_t::find_cached_route (route_cache_table_t<spot_address_t> &routes,
                                               std::string_view key,
                                               std::optional<std::uint64_t> expected_generation)
{
    if (_options.route_cache_max_age <= std::chrono::milliseconds::zero ())
        return std::nullopt;
    const auto confirmed = _store->confirmed_store_time ();
    const auto now = std::chrono::steady_clock::now ();
    return _lane
      .run ([&] () -> std::optional<spot_address_t> {
          const auto generation = current_recovery_generation_owned (expected_generation);
          return routes.find_live_value (key, now, _options, generation, confirmed);
      })
      .get ();
}

bool store_location_resolvers_t::authority_changed (const route_lookup_t &lookup,
                                                    const authority_snapshot_t &snap)
{
    if (lookup.handle.has_entry ()
        && !route_cache_policy_t::store_versions_equal (lookup.handle.store_version,
                                                        snap.store_version))
        return true;
    if (!lookup.value)
        return false;
    const auto &cached = *lookup.value;
    const auto rid =
      zlink::routing_id_t::from (std::string (snap.allocation.target.node_rid.value ()));
    return cached.mesh_name != snap.allocation.target.mesh_name || cached.node_rid != rid
           || cached.node_generation != snap.allocation.target.node_lifecycle_generation
           || cached.object_generation != snap.object_generation
           || cached.authority_owner_generation != snap.authority_owner_generation
           || cached.owner.owner_id != snap.owner.owner_id
           || cached.owner.lease_generation != snap.owner.lease_generation;
}

std::optional<spot_address_t>
store_location_resolvers_t::fallback_after_failure (route_cache_table_t<spot_address_t> &routes,
                                                    std::string_view key,
                                                    const route_revalidation_handle_t &handle,
                                                    framework_error_kind_t kind)
{
    if (!handle.has_entry () || !route_cache_policy_t::is_communication_failure (kind))
        return std::nullopt;
    const auto confirmed = _store->confirmed_store_time ();
    const auto now = std::chrono::steady_clock::now ();
    return _lane
      .run ([&] {
          return routes.record_retry_failed (key, handle, now, _options,
                                             current_recovery_generation_owned (), confirmed);
      })
      .get ();
}

void store_location_resolvers_t::release_route_retry (route_cache_table_t<spot_address_t> &routes,
                                                      std::string_view key,
                                                      const route_revalidation_handle_t &handle)
{
    _lane.run ([&] { (void) routes.release_retry (key, handle); }).get ();
}

void store_location_resolvers_t::evict_route_if_matches (
  route_cache_table_t<spot_address_t> &routes,
  std::string_view key,
  const route_revalidation_handle_t &handle)
{
    _lane.run ([&] { (void) routes.evict_if_matches (key, handle); }).get ();
}

void store_location_resolvers_t::observe_route_version (
  route_cache_table_t<spot_address_t> &routes,
  std::string_view key,
  std::uint64_t start_recovery_generation,
  const std::optional<std::string> &version,
  std::uint64_t read_sequence,
  const route_revalidation_handle_t *evict_handle)
{
    _lane
      .run ([&] {
          const auto current_gen = current_recovery_generation_owned ();
          if (start_recovery_generation != current_gen)
              return;
          const bool evicted = routes.observe_version (key, current_gen, version, read_sequence);
          if (!evicted && evict_handle && version
              && route_cache_policy_t::store_versions_equal (evict_handle->store_version,
                                                             *version)) {
              (void) routes.evict_if_matches (key, *evict_handle);
          }
      })
      .get ();
}

task_t<bool> store_location_resolvers_t::cache_ready_route (
  route_cache_table_t<spot_address_t> &routes,
  std::string key,
  spot_address_t address,
  std::optional<std::chrono::system_clock::time_point> owner_lease_expires_at,
  std::uint64_t start_recovery_generation,
  std::uint64_t read_sequence,
  std::chrono::steady_clock::time_point read_started_at,
  route_revalidation_handle_t handle)
{
    co_return _lane
      .run ([&] {
          const auto generation = current_recovery_generation_owned (start_recovery_generation);
          using publication_t = route_cache_table_t<spot_address_t>::publication_t;
          const auto publication = routes.publication (key, read_sequence);
          if (publication == publication_t::missing)
              return false;
          // A later version prevents publication. A verified cold read can still serve
          // its caller unless a current route is already available.
          if (publication != publication_t::current)
              return !handle.has_entry () && !routes.contains (key);
          const auto max_age = _options.route_cache_max_age;
          if (max_age <= std::chrono::milliseconds::zero () || address.store_version.empty ()
              || address.object_generation == 0 || address.authority_owner_generation == 0
              || address.owner.owner_id.empty () || address.owner.lease_generation <= 0
              || !owner_lease_expires_at)
              return true;
          auto store_version = address.store_version;
          return routes.commit (
            std::move (key), std::move (address), read_started_at, max_age, owner_lease_expires_at,
            std::move (store_version), start_recovery_generation, generation, read_sequence,
            handle ? std::optional<route_revalidation_handle_t>{handle} : std::nullopt);
      })
      .get ();
}

task_t<bool>
store_location_resolvers_t::creation_target_is_live (const object_creation_target_t &target)
{
    // A reservation remains live up to lease expiry. Ready route admission
    // stops earlier at the fencing margin.
    if (!co_await _store->owner_available (target.owner))
        co_return false;
    const auto rid = zlink::routing_id_t::from (std::string (target.node_rid.value ()));
    location_page_request_t page;
    do {
        const auto descriptors =
          co_await _store->list_mesh_nodes_without_lease (target.mesh_name, page);
        if (std::any_of (
              descriptors.items.begin (), descriptors.items.end (), [&] (const auto &descriptor) {
                  return descriptor.rid == rid
                         && descriptor.lifecycle_generation == target.node_lifecycle_generation;
              }))
            co_return true;
        page.continuation_token = descriptors.continuation_token;
    } while (page.continuation_token);
    co_return false;
}

task_t<store_location_resolvers_t::admit_authority_result_t>
store_location_resolvers_t::admit_ready_authority (authority_read_result_t read,
                                                   std::optional<std::string_view> spot_id,
                                                   bool instance_intent)
{
    auto *snapshot = std::get_if<authority_snapshot_t> (&read);
    if (snapshot == nullptr)
        co_return admit_authority_result_t{};
    const auto expected_kind = snapshot->allocation.object_kind;
    if (snapshot->allocation.state != placement_allocation_state_t::active)
        co_return admit_authority_result_t{};
    std::optional<user_spot_authority_state_t> spot_state;
    if (spot_id)
        spot_state = read_active_spot_state (*snapshot, *spot_id);
    const auto owner_lease_result = co_await _store->owner_lease_window (snapshot->owner);
    const auto *owner_lease =
      std::get_if<live_location_reader_t::owner_lease_window_t> (&owner_lease_result);
    if (owner_lease == nullptr) {
        if (instance_intent && expected_kind == placement_object_kind_t::instance_spot
            && spot_state == user_spot_authority_state_t::ready) {
            snapshot->store_version.clear ();
            snapshot->object_generation = 0;
            snapshot->authority_owner_generation = 0;
            snapshot->owner = {};
            co_return admit_authority_result_t{
              ready_authority_t{std::move (*snapshot), std::nullopt, spot_state}, false};
        }
        co_return admit_authority_result_t{std::nullopt, true};
    }
    co_return admit_authority_result_t{
      ready_authority_t{std::move (*snapshot), owner_lease->expires_at, spot_state}, false};
}

void store_location_resolvers_t::apply_authority (spot_address_t &address,
                                                  const authority_snapshot_t &authority)
{
    address.store_version = authority.store_version;
    address.object_generation = authority.object_generation;
    address.authority_owner_generation = authority.authority_owner_generation;
    address.owner = authority.owner;
}

std::string store_location_resolvers_t::router_channel_for (const location_options_t &options,
                                                            const std::string &mesh_name)
{
    const auto found = options.spot_router_channels.find (mesh_name);
    return found == options.spot_router_channels.end () ? mesh_name : found->second;
}

std::string store_location_resolvers_t::router_channel_for (const std::string &mesh_name) const
{
    return router_channel_for (_options, mesh_name);
}

} // namespace zlink::framework::runtime
