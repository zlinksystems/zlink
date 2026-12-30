/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/locations/provider_location_repository_internal.hpp"

#include "runtime/diagnostics/runtime_metrics.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/aggregate_commit_payload.hpp"
#include "runtime/locations/aggregate_inventory.hpp"
#include "runtime/locations/authority_aggregate_relocation.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/base64.hpp"
#include "runtime/locations/location_record_fields.hpp"
#include "runtime/locations/location_store_write.hpp"
#include "runtime/locations/relocation_authority_payload.hpp"
#include "runtime/locations/sha256.hpp"
#include "runtime/transport/endpoint_notation.hpp"
#include "runtime/utils/uuid.hpp"

#include <zlink/framework/detail/binary_text_codec.hpp>

#include <nlohmann/json.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace zlink::framework::runtime
{
task_t<aggregate_prepare_result_t>
provider_location_repository_t::prepare_aggregate_core (aggregate_prepare_request_t request,
                                                        std::stop_token cancellation)
{
    if (cancellation.stop_requested ())
        co_return co_await cancelled<aggregate_prepare_result_t> ();
    if (request.aggregate_generation == 0 || request.participants.empty ()
        || request.aggregate_id.value == aggregate_id_t{}.value
        || request.target_owner.owner_id.empty () || request.target_owner.lease_generation <= 0
        || request.capacity_bundle.spot_slots != 1 || !request.capacity_bundle.spot_type
        || request.capacity_bundle.spot_type->object_kind != placement_object_kind_t::user_spot)
        co_return aggregate_prepare_conflict_t{};
    std::string_view previous;
    for (const auto &participant : request.participants) {
        if (participant.key.value <= previous || participant.expected_store_version.empty ()
            || (participant.owner_transition != authority_generation_transition_t::new_owner
                && participant.owner_transition != authority_generation_transition_t::preserve)
            || !participant.membership_mutation.empty ()
            || participant.authority_payload.size () > location_store_limits::value_bytes)
            co_return aggregate_prepare_conflict_t{};
        previous = participant.key.value;
    }

    const auto inventory = aggregate_inventory::build_tree (request.participants);
    const aggregate_fence_t fence{
      request.aggregate_id,
      request.aggregate_generation,
      inventory_digest_t{unhex_array<32> (
        inventory.root.at (location_record_fields::digestSha256).get<std::string> ())},
      {},
      request.relocation_attempt};
    const auto key = key_aggregate (fence);
    const auto prepared = encode_aggregate (request, aggregate_status::prepared, inventory);
    const auto target = decode_aggregate_target (prepared);
    if (fence.relocation_attempt) {
        const auto attempt = co_await aggregate_attempt_condition (fence, target, false);
        if (!attempt)
            co_return aggregate_prepare_conflict_t{};
    }
    auto preparing = prepared;
    preparing[location_record_fields::state] = aggregate_status::preparing;
    auto current = co_await _store.read (key);
    if (std::holds_alternative<store_missing_t> (current)) {
        auto conditions = writing_owner_conditions ();
        if (!co_await write_inventory (fence, request.participants, inventory, conditions))
            co_return aggregate_prepare_conflict_t{};
        conditions.push_back (missing_condition (key));
        store_write_request_t claim{std::move (conditions),
                                    {store_put_t{key, to_bytes (preparing.dump ()), std::nullopt}}};
        if (!(co_await guard_authorities (claim, request.participants)))
            co_return aggregate_prepare_conflict_t{};
        (void) co_await write_async (std::move (claim));
        current = co_await _store.read (key);
    }
    const auto *found = std::get_if<store_found_t> (&current);
    if (!found)
        co_return aggregate_prepare_conflict_t{};
    auto record = parse_json (found->value.bytes);
    const auto state = record.at (location_record_fields::state).get<std::string> ();
    record[location_record_fields::state] = aggregate_status::prepared;
    if (record != prepared || state == aggregate_status::aborted)
        co_return aggregate_prepare_stale_t{};
    if (state == aggregate_status::prepared || state == aggregate_status::committed)
        co_return aggregate_already_prepared_t{fence};
    if (state != aggregate_status::preparing)
        co_return aggregate_prepare_stale_t{};

    const auto descriptor = co_await read_target_descriptor_async (target);
    bool target_live = false;
    if (descriptor)
        target_live = co_await owner_is_live_async (target.owner);
    if (!target_live) {
        (void) co_await abort_aggregate (fence, cancellation);
        co_return aggregate_prepare_conflict_t{};
    }

    placement_capacity_bundle_t total;
    std::vector<std::uint64_t> target_owner_generations (request.participants.size (), 0);
    for (std::size_t index = 0; index != request.participants.size (); ++index) {
        if (cancellation.stop_requested ())
            co_return co_await cancelled<aggregate_prepare_result_t> ();
        const auto &participant = request.participants[index];
        const bool moves_owner =
          participant.owner_transition == authority_generation_transition_t::new_owner;
        const auto authority_key = key_authority (participant.key.value);
        const auto marker = aggregate_inventory::entry (participant, index);
        bool marked = false;
        while (!marked) {
            auto read = co_await _store.read (authority_key);
            const auto observed = co_await resolve_authority_async (authority_key, read);
            if (!observed)
                break;
            const auto *row = &std::get<store_found_t> (read);
            const auto &snapshot = observed->snapshot;
            if (observed->participation) {
                if (!matches_aggregate_marker (snapshot.aggregate->encoded, fence, marker))
                    break;
                target_owner_generations[index] =
                  std::stoull (snapshot.aggregate->encoded
                                 .at (location_record_fields::targetAuthorityOwnerGeneration)
                                 .get_ref<const std::string &> ());
            } else {
                if (snapshot.store_version != participant.qualification_store_version ()
                    || snapshot.allocation.state != placement_allocation_state_t::active)
                    break;
                store_write_request_t install{
                  {version_condition (key, found->value.version),
                   version_condition (authority_key, row->value.version)},
                  {}};
                auto generation = std::optional{snapshot.authority_owner_generation};
                if (moves_owner)
                    generation =
                      co_await issue_generation (authority_key, generation_kind_t::owner, install);
                if (!generation) {
                    (void) co_await abort_aggregate (fence, cancellation);
                    co_return authority_generation_exhausted_t{};
                }
                auto aggregate = marker;
                aggregate.erase (location_record_fields::authorityKey);
                aggregate[location_record_fields::aggregateId] =
                  aggregate_inventory::uuid (fence.aggregate_id);
                aggregate[location_record_fields::aggregateGeneration] =
                  std::to_string (fence.aggregate_generation);
                aggregate[location_record_fields::targetAuthorityOwnerGeneration] =
                  std::to_string (*generation);
                if (snapshot.aggregate && snapshot.aggregate->relocation)
                    aggregate[location_record_fields::relocation] =
                      snapshot.aggregate->encoded.at (location_record_fields::relocation);
                auto next = snapshot;
                next.aggregate = authority_aggregate_codec::read (std::move (aggregate));
                install.mutations.push_back (store_put_t{
                  authority_key, encode_authority (next, snapshot.store_version), std::nullopt});
                if (!std::holds_alternative<store_write_applied_t> (
                      co_await write_async (std::move (install)))) {
                    const auto aggregate_after = co_await _store.read (key);
                    const auto *updated = std::get_if<store_found_t> (&aggregate_after);
                    if (!updated || updated->value.version.value != found->value.version.value) {
                        if (updated && updated->value.bytes == to_bytes (prepared.dump ()))
                            co_return aggregate_already_prepared_t{
                              fence, std::move (target_owner_generations)};
                        co_return aggregate_prepare_conflict_t{};
                    }
                    continue;
                }
                target_owner_generations[index] = *generation;
            }
            if (moves_owner) {
                const auto &capacity = snapshot.allocation.capacity_bundle;
                total.actor_slots += capacity.actor_slots;
                total.spot_slots += capacity.spot_slots;
                if (capacity.spot_type)
                    total.spot_type = capacity.spot_type;
            }
            marked = true;
        }
        if (!marked) {
            (void) co_await abort_aggregate (fence, cancellation);
            co_return aggregate_prepare_conflict_t{};
        }
    }
    if (encode_bundle (total) != encode_bundle (request.capacity_bundle)) {
        (void) co_await abort_aggregate (fence, cancellation);
        co_return aggregate_prepare_conflict_t{};
    }
    auto qualified = descriptor;
    while (qualified) {
        if (cancellation.stop_requested ())
            co_return co_await cancelled<aggregate_prepare_result_t> ();
        capacity_changes_t capacity;
        if (!capacity.reserve (target, request.capacity_bundle, qualified->descriptor))
            break;
        store_write_request_t publish{
          {version_condition (key, found->value.version),
           version_condition (qualified->key, qualified->provider_version),
           owner_condition (target.owner)},
          {store_put_t{key, to_bytes (prepared.dump ()), std::nullopt}}};
        if (fence.relocation_attempt) {
            const auto attempt = co_await aggregate_attempt_condition (fence, target, false);
            if (!attempt)
                co_return aggregate_prepare_conflict_t{};
            publish.conditions.push_back (*attempt);
        }
        if (!(co_await guard_authorities (publish, request.participants)))
            co_return aggregate_prepare_conflict_t{};
        capacity.append_to (publish);
        if (std::holds_alternative<store_write_applied_t> (
              co_await write_async (std::move (publish))))
            co_return aggregate_prepared_t{fence, std::move (target_owner_generations)};
        const auto after = co_await _store.read (key);
        if (!matches_store_version (after, found->value.version)) {
            if (const auto *applied = std::get_if<store_found_t> (&after)) {
                auto durable = parse_json (applied->value.bytes);
                const auto durable_state = durable.at (location_record_fields::state);
                durable[location_record_fields::state] = aggregate_status::prepared;
                if (durable == prepared
                    && (durable_state == aggregate_status::prepared
                        || durable_state == aggregate_status::committed))
                    co_return aggregate_already_prepared_t{fence,
                                                           std::move (target_owner_generations)};
            }
            co_return aggregate_prepare_conflict_t{};
        }
        auto refreshed = co_await read_target_descriptor_async (target);
        if (refreshed && refreshed->provider_version == qualified->provider_version) {
            if (!co_await capacity_still_available (capacity))
                break;
        }
        qualified = std::move (refreshed);
    }
    (void) co_await abort_aggregate (fence, cancellation);
    co_return aggregate_prepare_conflict_t{};
}

task_t<std::optional<store_version_condition_t>>
provider_location_repository_t::aggregate_attempt_condition (const aggregate_fence_t &fence,
                                                             const object_creation_target_t &target,
                                                             bool committed)
{
    const auto &attempt = *fence.relocation_attempt;
    auto key = key_authority (attempt.representative.value);
    const auto read = co_await _store.read (key);
    const auto *row = std::get_if<store_found_t> (&read);
    if (!row)
        co_return std::nullopt;
    const auto decoded = co_await checked_authority_row (key, *row);
    if (!decoded)
        co_return std::nullopt;
    const auto &snapshot = decoded->second;
    if (!authority_aggregate_codec::holds_aggregate_attempt (
          snapshot, aggregate_inventory::uuid (fence.aggregate_id), attempt.generation, target,
          committed))
        co_return std::nullopt;
    co_return store_version_condition_t{std::move (key), row->value.version};
}

task_t<aggregate_commit_result_t>
provider_location_repository_t::commit_aggregate (aggregate_fence_t fence,
                                                  std::stop_token cancellation)
{
    const auto key = key_aggregate (fence);
    for (;;) {
        if (cancellation.stop_requested ())
            co_return co_await cancelled<aggregate_commit_result_t> ();
        const auto current = co_await _store.read (key);
        const auto *found = std::get_if<store_found_t> (&current);
        if (!found)
            co_return aggregate_commit_result_t::stale;
        auto record = parse_json (found->value.bytes);
        if (!matches_aggregate_fence (record, fence))
            co_return aggregate_commit_result_t::stale;
        const auto state = record.at (location_record_fields::state).get<std::string> ();
        if (state != aggregate_status::prepared && state != aggregate_status::committed)
            co_return aggregate_commit_result_t::stale;
        const auto target = decode_aggregate_target (record);
        std::optional<store_version_condition_t> attempt;
        if (fence.relocation_attempt) {
            attempt = co_await aggregate_attempt_condition (fence, target,
                                                            state == aggregate_status::committed);
            if (!attempt)
                co_return aggregate_commit_result_t::stale;
        }
        if (state == aggregate_status::committed)
            co_return aggregate_commit_result_t::already_committed;
        inventory_rejection_t rejection;
        const auto participants = co_await read_inventory (
          fence, record.at (location_record_fields::inventoryDigestSha256).get<std::string> (),
          &rejection);
        if (!participants) {
            if (rejection.reason == inventory_rejection_t::reason_t::missing_record) {
                const auto latest = co_await _store.read (key);
                if (!matches_store_version (latest, found->value.version))
                    co_return aggregate_commit_result_t::stale;
            }
            throw framework_exception_t (framework_error_kind_t::data_lost,
                                         "Unreadable aggregate inventory at "
                                           + rejection.key.value);
        }
        if (participants->size ()
            != record.at (location_record_fields::participantCount).get<std::size_t> ())
            throw framework_exception_t (framework_error_kind_t::data_lost,
                                         "Aggregate inventory participant count differs at "
                                           + key.value);
        if (!(co_await owner_is_live_async (target.owner)))
            co_return aggregate_commit_result_t::stale;
        std::map<std::string, stored_target_t> descriptors;
        capacity_changes_t capacity;
        capacity.change (target, decode_bundle (record.at (location_record_fields::capacity)), -1,
                         1);

        record[location_record_fields::state] = aggregate_status::committed;
        store_write_request_t commit{
          {version_condition (key, found->value.version), owner_condition (target.owner)},
          {store_put_t{key, to_bytes (record.dump ()), std::nullopt}}};
        if (attempt)
            commit.conditions.push_back (*attempt);
        if (!(co_await guard_authorities (commit, *participants)))
            co_return aggregate_commit_result_t::stale;
        for (std::size_t index = 0; index != participants->size (); ++index) {
            const auto &participant = (*participants)[index];
            const auto authority_key = key_authority (participant.key.value);
            const auto read = co_await _store.read (authority_key);
            const auto *row = std::get_if<store_found_t> (&read);
            if (!row)
                co_return aggregate_commit_result_t::stale;
            const auto decoded = co_await checked_authority_row (authority_key, *row);
            if (!decoded)
                co_return aggregate_commit_result_t::stale;
            const auto &snapshot = decoded->second;
            if (!snapshot.aggregate
                || !matches_aggregate_marker (snapshot.aggregate->encoded, fence,
                                              aggregate_inventory::entry (participant, index)))
                co_return aggregate_commit_result_t::stale;
            (void) aggregate_commit_payload (participant, snapshot.allocation.object_kind, target,
                                             fence.relocation_attempt.has_value ());
            if (participant.owner_transition != authority_generation_transition_t::new_owner)
                continue;
            const auto &source_target = snapshot.allocation.target;
            const auto source = co_await read_target_descriptor_async (source_target, false, false);
            if (source) {
                auto [position, inserted] = descriptors.emplace (source->key.value, *source);
                if (!inserted && position->second.provider_version != source->provider_version)
                    co_return aggregate_commit_result_t::stale;
            }
            capacity.change (source_target, snapshot.allocation.capacity_bundle, 0, -1);
        }
        for (const auto &[name, value] : descriptors)
            commit.conditions.push_back (version_condition (value.key, value.provider_version));
        capacity.append_to (commit);
        relocation_completion::append_accepted (commit, fence.relocation_replies);
        if (!batch_fits (commit))
            co_return aggregate_commit_result_t::relocation_reply_batch_rejected;
        if (std::holds_alternative<store_write_applied_t> (
              co_await write_async (std::move (commit))))
            co_return aggregate_commit_result_t::committed;
    }
}

task_t<aggregate_abort_result_t>
provider_location_repository_t::abort_aggregate (aggregate_fence_t fence,
                                                 std::stop_token cancellation)
{
    if (cancellation.stop_requested ())
        co_return co_await cancelled<aggregate_abort_result_t> ();
    const auto key = key_aggregate (fence);
    const auto current = co_await _store.read (key);
    const auto *found = std::get_if<store_found_t> (&current);
    if (!found)
        co_return aggregate_abort_result_t::stale;
    auto record = parse_json (found->value.bytes);
    if (!matches_aggregate_fence (record, fence))
        co_return aggregate_abort_result_t::stale;
    const auto state = record.at (location_record_fields::state).get<std::string> ();
    if (state == aggregate_status::aborted)
        co_return aggregate_abort_result_t::already_aborted;
    if (state != aggregate_status::preparing && state != aggregate_status::prepared)
        co_return aggregate_abort_result_t::stale;
    store_write_request_t abort;
    if (fence.relocation_attempt) {
        const auto attempt =
          co_await aggregate_attempt_condition (fence, decode_aggregate_target (record), false);
        if (!attempt)
            co_return aggregate_abort_result_t::stale;
        abort.conditions.push_back (*attempt);
    }
    if (!(co_await guard_authorities (abort, {}, &record)))
        co_return aggregate_abort_result_t::stale;
    append_aggregate_abort (abort,
                            stored_aggregate_t{key, found->value.version, std::move (record)});
    co_return std::holds_alternative<store_write_applied_t> (
      co_await write_async (std::move (abort)))
      ? aggregate_abort_result_t::aborted
      : aggregate_abort_result_t::stale;
}

task_t<std ::optional<std ::vector<aggregate_participant_t>>>
provider_location_repository_t::read_aggregate_participants (aggregate_fence_t fence,
                                                             std::stop_token cancellation)
{
    if (cancellation.stop_requested ())
        co_return co_await cancelled<std::optional<std::vector<aggregate_participant_t>>> ();
    const auto current = co_await _store.read (key_aggregate (fence));
    const auto *found = std::get_if<store_found_t> (&current);
    if (found) {
        const auto record = parse_json (found->value.bytes);
        if (matches_aggregate_fence (record, fence))
            co_return co_await read_inventory (
              fence, record.at (location_record_fields::inventoryDigestSha256).get<std::string> ());
    }
    co_return std::nullopt;
}

task_t<bool> provider_location_repository_t::seal_relocation_inventory (
  aggregate_fence_t fence, std::string digest, std::vector<aggregate_participant_t> participants)
{
    const auto inventory = aggregate_inventory::build_tree (participants);
    if (inventory.root.at (location_record_fields::digestSha256) != digest)
        co_return false;
    co_return co_await write_inventory (fence, participants, inventory,
                                        writing_owner_conditions ());
}

task_t<std ::optional<std ::vector<aggregate_participant_t>>>
provider_location_repository_t::read_relocation_inventory (aggregate_fence_t fence,
                                                           std::string digest)
{
    co_return co_await read_inventory (fence, digest);
}

task_t<std::optional<std::vector<aggregate_participant_t>>>
provider_location_repository_t::read_relocation_inventory (aggregate_fence_t fence,
                                                           std::string digest,
                                                           inventory_rejection_t &rejection)
{
    co_return co_await read_inventory (fence, digest, &rejection);
}

task_t<bool> provider_location_repository_t::delete_relocation_inventory (
  aggregate_fence_t fence, location_store_cancellation_t cancellation)
{
    for (std::size_t restart = 0; restart <= inventory_scan_restart_limit; ++restart) {
        const auto aggregate_key = key_aggregate (fence);
        const auto aggregate = co_await _store.read (aggregate_key, cancellation);
        const auto condition = condition_for (aggregate_key, aggregate);
        const auto *stored_aggregate = std::get_if<store_found_t> (&aggregate);
        const auto root = key_inventory_root (fence);
        const auto prefix = inventory_prefix (aggregate_inventory::key_suffix (fence)) + ":";
        std::vector<store_scan_item_t> records;
        std::optional<store_scan_cursor_t> cursor;
        bool scan_expired = false;
        do {
            auto result =
              co_await _store.scan ({prefix, cursor, inventory_scan_page_items}, cancellation);
            auto *page = std::get_if<store_scan_page_t> (&result);
            if (!page) {
                scan_expired = true;
                break;
            }
            for (auto &item : page->items) {
                item.value.bytes.clear ();
                item.value.expires_at.reset ();
                item.value.store_now = {};
                records.push_back (std::move (item));
            }
            cursor = std::move (page->next_cursor);
        } while (cursor);
        if (scan_expired)
            continue;

        if (stored_aggregate) {
            try {
                const auto record = parse_json (stored_aggregate->value.bytes);
                if (!matches_aggregate_fence (record, fence))
                    co_return false;
                const auto state = record.at (location_record_fields::state);
                const bool terminal =
                  state == aggregate_status::committed || state == aggregate_status::aborted;
                std::ranges::sort (records, {},
                                   [] (const auto &row) -> const auto & { return row.key.value; });
                inventory_rejection_t rejection;
                cleanup_validation_t cleanup{records};
                const auto participants = co_await read_inventory (
                  fence,
                  record.at (location_record_fields::inventoryDigestSha256).get<std::string> (),
                  &rejection, &cleanup, cancellation);
                if (cleanup.version_changed)
                    continue;
                if (!participants) {
                    if (!terminal
                        || rejection.reason != inventory_rejection_t::reason_t::missing_record)
                        throw framework_exception_t (framework_error_kind_t::data_lost,
                                                     "Unreadable aggregate inventory at "
                                                       + rejection.key.value);
                } else {
                    if (participants->size ()
                        != record.at (location_record_fields::participantCount).get<std::size_t> ())
                        throw framework_exception_t (
                          framework_error_kind_t::data_lost,
                          "Aggregate inventory participant count differs at "
                            + aggregate_key.value);
                    if (!terminal)
                        co_return true;
                    const auto id = aggregate_inventory::uuid (fence.aggregate_id);
                    bool all_normalized = true;
                    for (std::size_t index = 0; index < participants->size (); ++index) {
                        const auto &participant = (*participants)[index];
                        const auto key = key_authority (participant.key.value);
                        auto row = co_await _store.read (key, cancellation);
                        const auto observed =
                          co_await resolve_authority_async (key, row, cancellation);
                        if (!observed)
                            continue;
                        const auto &snapshot = observed->snapshot;
                        if (snapshot.aggregate && snapshot.aggregate->relocation
                            && snapshot.aggregate->relocation->relocation_id == id) {
                            all_normalized = false;
                            continue;
                        }
                        const auto &found = std::get<store_found_t> (row);
                        const auto authority = parse_json (found.value.bytes);
                        const auto marker = authority.find (location_record_fields::aggregate);
                        if (marker == authority.end ()
                            || marker->value (location_record_fields::aggregateId, "") != id
                            || marker->at (location_record_fields::aggregateGeneration)
                                 != std::to_string (fence.aggregate_generation))
                            continue;
                        if (!matches_aggregate_marker (*marker, fence, cleanup.entries[index])) {
                            all_normalized = false;
                            continue;
                        }
                        // Detach the authority before deleting the records that its marker references.
                        if (cancellation.stop_requested ())
                            co_return co_await cancelled<bool> ();
                        store_write_request_t normalize{
                          {condition, version_condition (key, found.value.version)},
                          {store_put_t{key, encode_authority (snapshot), std::nullopt}}};
                        if (!std::holds_alternative<store_write_applied_t> (co_await write_async (
                              std::move (normalize), nullptr, {}, "compare_exchange",
                              std::chrono::steady_clock::time_point::max (), cancellation)))
                            all_normalized = false;
                    }
                    if (!all_normalized)
                        co_return false;
                }
            }
            catch (const nlohmann::json::exception &) {
                throw framework_exception_t (framework_error_kind_t::data_lost,
                                             "Unreadable aggregate record at "
                                               + aggregate_key.value);
            }
        }

        std::ranges::sort (records, [&root] (const auto &left, const auto &right) {
            if (left.key.value == root.value)
                return false;
            if (right.key.value == root.value)
                return true;
            return left.key.value > right.key.value;
        });
        bool cleanup_conflict = false;
        for (const auto &record : records) {
            if (cancellation.stop_requested ())
                co_return co_await cancelled<bool> ();
            store_write_request_t remove{
              {condition, version_condition (record.key, record.value.version)},
              {store_delete_t{record.key}}};
            if (std::holds_alternative<store_write_applied_t> (co_await write_async (
                  std::move (remove), nullptr, {}, "compare_exchange",
                  std::chrono::steady_clock::time_point::max (), cancellation)))
                continue;
            const auto current = co_await _store.read (record.key, cancellation);
            if (!std::holds_alternative<store_missing_t> (current)) {
                cleanup_conflict = true;
                break;
            }
        }
        if (cleanup_conflict)
            continue;
        if (stored_aggregate) {
            if (cancellation.stop_requested ())
                co_return co_await cancelled<bool> ();
            store_write_request_t remove{{condition}, {store_delete_t{aggregate_key}}};
            const auto written =
              co_await write_async (std::move (remove), nullptr, {}, "compare_exchange",
                                    std::chrono::steady_clock::time_point::max (), cancellation);
            if (!std::holds_alternative<store_write_applied_t> (written)) {
                if (std::holds_alternative<store_missing_t> (
                      co_await _store.read (aggregate_key, cancellation)))
                    co_return true;
                cleanup_conflict = true;
            }
        }
        if (cleanup_conflict)
            continue;
        co_return true;
    }
    throw framework_exception_t (framework_error_kind_t::unavailable,
                                 "Aggregate inventory scan restart limit exceeded");
}

} // namespace zlink::framework::runtime
