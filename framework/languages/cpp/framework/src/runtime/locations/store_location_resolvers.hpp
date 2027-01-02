/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <runtime/locations/location_repository.hpp>

#include "runtime/execution/state_lane.hpp"
#include "runtime/locations/relocation_authority_payload.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/location_key_codec.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/route_cache_policy.hpp"
#include "runtime/locations/spot_address_resolvers.hpp"

#include <zlink/framework/contracts/locations/resolvers.hpp>
#include <zlink/framework/contracts/locations/runtime_query.hpp>

#include <algorithm>
#include <chrono>
#include <map>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>

namespace zlink::framework::runtime
{

class actor_location_observer_t
{
  public:
    bool accepts (const actor_location_t &row);

  private:
    state_lane_t _lane;
    std::map<std::string, std::pair<std::uint64_t, std::uint64_t>> _generations;
};

class store_location_resolvers_t final : public spot_address_resolver_t,
                                         public actor_address_resolver_t,
                                         public location_readiness_t
{
    std::function<std::chrono::steady_clock::time_point ()> _route_now =
      std::chrono::steady_clock::now;
    decltype (&detail::capture_runtime_native_continuation_scheduler) _capture_joiner =
      &detail::capture_runtime_native_continuation_scheduler;
    friend struct auto_connect_cache_test_access_t;

  public:
    explicit store_location_resolvers_t (
      location_repository_t &store,
      location_options_t options = {},
      std::shared_ptr<actor_location_observer_t> actor_locations =
        std::make_shared<actor_location_observer_t> ());

    explicit store_location_resolvers_t (
      live_location_reader_t &store,
      location_options_t options = {},
      std::shared_ptr<actor_location_observer_t> actor_locations =
        std::make_shared<actor_location_observer_t> ());

    ~store_location_resolvers_t () override;

    task_t<std::vector<mesh_node_descriptor_t>> list_live_mesh_nodes (std::string mesh_name);

    task_t<std::optional<spot_address_t>> resolve_spot_address (std::string mesh_name,
                                                                std::string spot_id) override;

    task_t<std::optional<spot_address_t>> resolve_spot_address (std::string mesh_name,
                                                                std::string spot_id,
                                                                bool instance_intent) override;

    void invalidate_spot_address (std::string_view spot_id) override;

    bool invalidate_spot_address_if_matches (std::string_view spot_id,
                                             const spot_address_t &expected) override;

    void observe_authority_version (const authority_key_t &key,
                                    std::optional<std::string> version,
                                    std::optional<std::uint64_t> read_sequence = std::nullopt);

    void invalidate_all_routes_after_store_recovery () override;

    task_t<void> invalidate_all_routes_after_store_recovery_async ();

    task_t<std::optional<spot_address_t>> resolve_actor_address (std::string actor_id) override;

    task_t<std::optional<spot_address_t>>
    resolve_actor_session_binding_address (actor_ref_t actor) override;

    void invalidate_actor_address (std::string_view actor_id) override;

    bool invalidate_actor_address_if_matches (std::string_view actor_id,
                                              const spot_address_t &expected) override;

    task_t<bool> invalidate_actor_address_if_matches_async (std::string actor_id,
                                                            spot_address_t expected) override;

    task_t<bool>
    is_peer_ready (std::string mesh_name,
                   location_role_t role,
                   std::optional<zlink::routing_id_t> node_rid = std::nullopt) override;

  private:
    void invalidate_routes_after_recovery_owned ();

    struct ready_authority_t
    {
        authority_snapshot_t snapshot;
        std::optional<std::chrono::system_clock::time_point> owner_lease_expires_at;
        std::optional<user_spot_authority_state_t> spot_state;
    };

    struct admit_authority_result_t
    {
        std::optional<ready_authority_t> authority;
        bool owner_lease_invalid = false;
    };

    struct resolved_actor_address_t
    {
        spot_address_t address;
        std::optional<std::chrono::system_clock::time_point> owner_lease_expires_at;
    };

    struct project_actor_result_t
    {
        std::optional<resolved_actor_address_t> resolved;
        bool owner_lease_invalid = false;
    };

    task_t<project_actor_result_t> project_actor_address (std::string actor_id,
                                                          authority_read_result_t read);

    using route_lookup_t = route_cache_table_t<spot_address_t>::lookup_result_t;

    std::uint64_t
    current_recovery_generation_owned (std::optional<std::uint64_t> expected = std::nullopt) const;

    route_lookup_t lookup_route (route_cache_table_t<spot_address_t> &routes, std::string_view key);

    std::optional<spot_address_t>
    find_cached_route (route_cache_table_t<spot_address_t> &routes,
                       std::string_view key,
                       std::optional<std::uint64_t> expected_generation = std::nullopt);

    static bool authority_changed (const route_lookup_t &lookup, const authority_snapshot_t &snap);

    std::optional<spot_address_t>
    fallback_after_failure (route_cache_table_t<spot_address_t> &routes,
                            std::string_view key,
                            const route_revalidation_handle_t &handle,
                            framework_error_kind_t kind);

    void release_route_retry (route_cache_table_t<spot_address_t> &routes,
                              std::string_view key,
                              const route_revalidation_handle_t &handle);

    struct route_retry_guard_t
    {
        store_location_resolvers_t *self;
        route_cache_table_t<spot_address_t> &routes;
        const std::string &key;
        const route_revalidation_handle_t &handle;

        ~route_retry_guard_t () noexcept
        {
            if (handle)
                self->release_route_retry (routes, key, handle);
        }
    };

    void evict_route_if_matches (route_cache_table_t<spot_address_t> &routes,
                                 std::string_view key,
                                 const route_revalidation_handle_t &handle);

    void observe_route_version (route_cache_table_t<spot_address_t> &routes,
                                std::string_view key,
                                std::uint64_t start_recovery_generation,
                                const std::optional<std::string> &version,
                                std::uint64_t read_sequence,
                                const route_revalidation_handle_t *evict_handle = nullptr);

    struct spot_in_flight_outcome_t
    {
        bool ready = false;
        std::optional<spot_address_t> address;
        std::optional<result_t<std::optional<spot_address_t>>> failure;
    };

    struct spot_in_flight_read_t
    {
        std::string spot_id;
        std::chrono::steady_clock::time_point started_at{};
        std::uint64_t start_recovery_generation = 0;
        std::uint64_t read_sequence = 0;
        std::optional<std::string> observed_version;
        bool externally_observed = false;
        bool superseded = false;
        std::shared_ptr<task_completion_source_t<spot_in_flight_outcome_t>> completion =
          std::make_shared<task_completion_source_t<spot_in_flight_outcome_t>> ();
    };

    struct spot_in_flight_state_t
    {
        std::shared_ptr<spot_in_flight_read_t> joinable;
        std::vector<std::shared_ptr<spot_in_flight_read_t>> active;
    };

    void detach_spot_in_flight_owned (std::string_view spot_id, bool mark_superseded = false);
    void detach_spot_in_flight_on_observation_owned (std::string_view spot_id,
                                                     const std::optional<std::string> &version);
    void finish_spot_in_flight_owned (const std::shared_ptr<spot_in_flight_read_t> &entry);

    task_t<bool>
    cache_ready_route (route_cache_table_t<spot_address_t> &routes,
                       std::string key,
                       spot_address_t address,
                       std::optional<std::chrono::system_clock::time_point> owner_lease_expires_at,
                       std::uint64_t start_recovery_generation,
                       std::uint64_t read_sequence,
                       std::chrono::steady_clock::time_point read_started_at,
                       route_revalidation_handle_t handle = {});

    task_t<bool> creation_target_is_live (const object_creation_target_t &target);

    task_t<admit_authority_result_t> admit_ready_authority (authority_read_result_t read,
                                                            std::optional<std::string_view> spot_id,
                                                            bool instance_intent = false);

    static void apply_authority (spot_address_t &address, const authority_snapshot_t &authority);

    static std::string router_channel_for (const location_options_t &options,
                                           const std::string &mesh_name);

    std::string router_channel_for (const std::string &mesh_name) const;

    std::unique_ptr<live_location_reader_t> _owned_reader;
    live_location_reader_t *_store;
    location_options_t _options;
    std::shared_ptr<actor_location_observer_t> _actor_locations;

    mutable state_lane_t _lane;
    route_cache_table_t<spot_address_t> _spot_routes;
    route_cache_table_t<spot_address_t> _actor_routes;
    std::map<std::string, spot_in_flight_state_t, std::less<>> _spot_in_flight;
    std::uint64_t _store_recovery_generation = 0;
};

class store_location_runtime_query_t final : public location_runtime_query_t
{
  public:
    store_location_runtime_query_t (location_repository_t &store,
                                    location_runtime_t &runtime,
                                    const location_options_t &options,
                                    std::shared_ptr<actor_location_observer_t> actor_locations =
                                      std::make_shared<actor_location_observer_t> ());

    store_location_runtime_query_t (live_location_reader_t &store,
                                    location_runtime_t &runtime,
                                    const location_options_t &options,
                                    std::shared_ptr<actor_location_observer_t> actor_locations =
                                      std::make_shared<actor_location_observer_t> ());

    task_t<location_runtime_status_t> get_status () override;

    task_t<location_page_t<location_topology_entry_t>>
    list_topology (location_topology_filter_t filter, location_page_request_t page = {}) override;

    task_t<location_page_t<location_service_summary_t>>
    list_service_summaries (location_service_summary_filter_t filter,
                            location_page_request_t page = {}) override;

    task_t<std::optional<location_object_entry_t>>
    find_actor_location (actor_id_t actor_id) override;

    task_t<std::optional<location_object_entry_t>> find_spot_location (spot_id_t spot_id) override;

    task_t<location_page_t<location_object_entry_t>>
    list_object_locations (location_object_filter_t filter,
                           location_page_request_t page = {}) override;

  private:
    friend struct store_location_runtime_query_test_access_t;

    // Argument errors above throw at the call; the Store scan runs as a coroutine.
    task_t<location_page_t<location_object_entry_t>>
    scan_object_locations (location_object_filter_t filter, location_page_request_t page);

    template <typename T> static task_t<T> completed (T value)
    {
        return task_t<T> (result_t<T>::success (std::move (value)));
    }

    std::unique_ptr<live_location_reader_t> _owned_reader;
    live_location_reader_t *_store;
    location_runtime_t *_runtime;
    location_options_t _options;
    std::shared_ptr<actor_location_observer_t> _actor_locations;

    task_t<std::optional<location_object_entry_t>> find_object (authority_key_t key,
                                                                std::string global_id);

    task_t<location_object_entry_t> project_object (std::string global_id,
                                                    authority_snapshot_t snapshot);

    static std::size_t json_string_size (std::string_view value);

    static std::string_view object_state_name (location_object_state_t state);

    static std::size_t encoded_object_size (const location_object_entry_t &entry);

    static bool encoded_object_page_fits (std::size_t encoded_items_bytes,
                                          std::size_t item_count,
                                          std::optional<std::string_view> continuation_token);

    static bool matches (const authority_snapshot_t &snapshot,
                         const location_object_filter_t &filter);

    static void validate_page (const location_page_request_t &page);

    template <typename T> static task_t<T> unavailable (std::string message)
    {
        return task_t<T> (
          result_t<T>::failure (framework_error_kind_t::unavailable, std::move (message)));
    }

    static bool matches (const location_topology_entry_t &entry,
                         const location_topology_filter_t &filter);

    static location_topology_state_t topology_state (framework_runtime_state_t state);

    template <typename T>
    static location_page_t<T> page_in_memory (std::vector<T> entries,
                                              const location_page_request_t &page)
    {
        location_page_t<T> result;
        const auto offset = page.continuation_token ? parse_offset (*page.continuation_token) : 0;
        const auto page_size =
          page.page_size > 0 ? static_cast<std::size_t> (page.page_size) : entries.size ();
        for (std::size_t i = offset; i < entries.size () && result.items.size () < page_size; ++i) {
            result.items.push_back (std::move (entries[i]));
        }
        const auto next = offset + result.items.size ();
        if (next < entries.size ()) {
            result.continuation_token = std::to_string (next);
        }
        return result;
    }

    static std::size_t parse_offset (const std::string &value);
};

} // namespace zlink::framework::runtime
