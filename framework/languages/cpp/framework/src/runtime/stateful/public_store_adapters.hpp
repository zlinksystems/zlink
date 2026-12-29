/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/authority_aggregate_relocation.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/aggregate_authority_payload.hpp"
#include "runtime/locations/aggregate_inventory.hpp"

#include "runtime/stateful/maintenance_runtime.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/location_record_fields.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/diagnostic_stderr.hpp"

#include <zlink/framework/contracts/locations/stores.hpp>

#include <charconv>
#include <cstdlib>
#include <memory>
#include <map>
#include <mutex>
#include <stdexcept>
#include <string_view>

namespace zlink::framework::runtime::stateful
{

class public_aggregate_authority_adapter_t;

class public_relocation_store_adapter_t final : public relocation_store_port_t
{
  public:
    explicit public_relocation_store_adapter_t (
      std::shared_ptr<zlink::framework::relocation_repository_t> store) :
        public_relocation_store_adapter_t (required (store))
    {
        _owner = std::move (store);
    }

    explicit public_relocation_store_adapter_t (zlink::framework::relocation_repository_t &store) :
        _store (&store)
    {
    }

    relocation_stored_t put (const std::vector<std::uint8_t> &payload,
                             std::chrono::hours retention,
                             std::chrono::steady_clock::time_point operation_deadline) override
    {
        std::vector<std::byte> public_payload;
        public_payload.reserve (payload.size ());
        for (const auto value : payload)
            public_payload.push_back (static_cast<std::byte> (value));
        const auto stored = infrastructure_result ([&] {
                                return _store->put_relocation (std::move (public_payload),
                                                               retention, operation_deadline);
                            }).value ();
        return {stored.reference, stored.checksum_crc32c};
    }

    std::optional<std::vector<std::uint8_t>> get (const std::string &reference) override
    {
        const auto read =
          infrastructure_result ([&] { return _store->get_relocation (reference); }).value ();
        const auto *found = std::get_if<zlink::framework::relocation_found_t> (&read);
        if (!found)
            return std::nullopt;
        std::vector<std::uint8_t> payload;
        payload.reserve (found->payload.size ());
        for (const auto value : found->payload)
            payload.push_back (std::to_integer<std::uint8_t> (value));
        return payload;
    }

    void remove (const std::string &reference) override
    {
        (void) infrastructure_result ([&] {
            return _store->delete_relocation (reference);
        }).value ();
    }

  private:
    static zlink::framework::relocation_repository_t &
    required (const std::shared_ptr<zlink::framework::relocation_repository_t> &store)
    {
        if (!store)
            throw std::invalid_argument ("relocation store must not be null");
        return *store;
    }

    std::shared_ptr<zlink::framework::relocation_repository_t> _owner;
    zlink::framework::relocation_repository_t *_store;
};

class public_authority_store_adapter_t final : public authority_relocation_port_t
{
  public:
    explicit public_authority_store_adapter_t (zlink::framework::location_repository_t &store,
                                               std::optional<logger_t<>> logger = {}) noexcept :
        _store (&store), _logger (std::move (logger))
    {
    }

    relocation_completion::repository_t *relocation_replies () noexcept override
    {
        return _store->relocation_replies ();
    }

    authority_publish_result_t
    publish (const object_ref_t &source,
             const object_ref_t &target,
             location_owner_token_t target_owner,
             object_creation_target_t target_placement,
             std::string relocation_reference,
             std::uint32_t checksum_crc32c,
             inventory_digest_t inventory_digest,
             std::string expected_store_version = {},
             protocol::relocation_id_t relocation = {},
             location_owner_token_t source_owner = {},
             const protocol::relocation_prepare_t *prepare = nullptr,
             const std::optional<actor_relocation_spot_t> &target_spot = {},
             std::vector<std::byte> target_application_payload = {},
             std::span<const store_put_t> replies = {}) override
    {
        if (target.kind != source.kind || target.key != source.key
            || target.object_generation != source.object_generation
            || target.authority_owner_generation != source.authority_owner_generation
            || target.mesh_name.empty () || target.node_id.empty ())
            return {authority_publish_status_t::failed, std::nullopt};
        const auto key = relocation_authority_key (source);
        const auto read =
          infrastructure_result ([&] { return _store->read_authority (key); }).value ();
        const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
        if (!snapshot || snapshot->object_generation != source.object_generation
            || snapshot->authority_owner_generation != source.authority_owner_generation) {
            if (std::getenv ("ZLINK_CPP_AUTO_CONNECT_TRACE") != nullptr) {
                framework::detail::format_diagnostic_stderr (
                  [&] (std::ostream &line) {
                      line << "zlink authority-publish stage=snapshot-mismatch key=" << source.key
                           << " expected-object=" << source.object_generation
                           << " expected-owner=" << source.authority_owner_generation;
                      if (snapshot) {
                          line << " snapshot-object=" << snapshot->object_generation
                               << " snapshot-owner=" << snapshot->authority_owner_generation;
                      } else {
                          line << " snapshot=absent";
                      }
                  },
                  _logger ? framework::detail::diagnostic_event_sink_t::log_registration (*_logger)
                          : 0);
            }
            return {authority_publish_status_t::conflict, decode_current (read)};
        }

        if (target_placement.mesh_name != target.mesh_name
            || target_placement.node_rid.value () != target.node_id
            || !same_owner (target_placement.owner, target_owner))
            return {authority_publish_status_t::failed, std::nullopt};
        // A Spot Actor join commit fences only the source StoreVersion
        // (05-spot-actor-membership :48); a relocation carries its coordinator fence
        // (04-relocation-flow §3, §4.5).
        const bool relocating = relocation.high != 0 || relocation.low != 0;
        const relocation_authority_fence_t fence =
          prepare ? relocation_authority_fence_t::from_prepare (source, *prepare)
                  : relocation_authority_fence_t{source.kind,  source.key,   expected_store_version,
                                                 source_owner, target_owner, relocation};
        const bool prepare_matches =
          !prepare
          || (source_claim_matches (*prepare) && fence.relocation == relocation
              && fence.expected_store_version == expected_store_version
              && same_owner (fence.source_owner, source_owner)
              && same_owner (fence.target_owner, target_owner)
              && fence.target_node_generation == target_placement.node_lifecycle_generation
              && zlink::routing_id_t::from (fence.target_node_routing_id).to_string ()
                   == target.node_id);
        if (relocating ? !prepare_matches || !holds_target_precommit_fence (*snapshot, fence)
                       : !expected_store_version.empty ()
                           && snapshot->store_version != expected_store_version)
            return {authority_publish_status_t::conflict, decode_current (read)};
        if (prepare && source.kind == object_kind_t::actor) {
            if (!snapshot->aggregate || !snapshot->aggregate->relocation)
                return {authority_publish_status_t::conflict, decode_current (read)};
            auto projected =
              target_authority_payload (source.kind, *snapshot, target_placement, target_spot);
            if (!projected)
                return {authority_publish_status_t::failed, std::nullopt};
            target_application_payload = std::move (*projected);
        } else if (source.kind == object_kind_t::instance_spot) {
            auto payload =
              target_authority_payload (source.kind, *snapshot, target_placement, target_spot);
            if (!payload)
                return {authority_publish_status_t::conflict, decode_current (read)};
            target_application_payload = std::move (*payload);
        }
        authority_relocation_reference_t reference{source,
                                                   source,
                                                   relocation_reference,
                                                   checksum_crc32c,
                                                   inventory_digest,
                                                   target_owner,
                                                   target_application_payload.empty ()
                                                     ? snapshot->payload
                                                     : std::move (target_application_payload)};
        reference.target = target;
        if (source.kind == object_kind_t::actor) {
            const auto projection = runtime::decode_actor_authority_payload (
              reference.application_payload, snapshot->object_generation);
            if (!projection || projection->actor.actor_id ().value () != source.key
                || projection->actor.node_rid ().value () != target.node_id
                || projection->actor.mesh_name () != target.mesh_name
                || projection->actor.object_generation () != target.object_generation)
                return {authority_publish_status_t::failed, std::nullopt};
        }
        if (source.kind == object_kind_t::user_spot) {
            auto placed =
              target_authority_payload (source.kind, *snapshot, target_placement, target_spot);
            if (!placed)
                return {authority_publish_status_t::failed, std::nullopt};
            reference.application_payload = std::move (*placed);
        }
        authority_retarget_t mutation{std::move (reference.application_payload), target_placement};
        if (prepare) {
            mutation.relocation_replies.assign (replies.begin (), replies.end ());
            mutation.replace_aggregate = authority_aggregate_codec::replace (
              snapshot->aggregate, target_record (*snapshot, *prepare, "committed"));
        }
        const auto exchanged = infrastructure_result ([&] {
                                   return exchange_relocation_authority (
                                     key, *snapshot, std::move (mutation), source.kind, relocation);
                               }).value ();
        if (std::holds_alternative<relocation_reply_batch_rejected_t> (exchanged))
            return {authority_publish_status_t::reply_batch_rejected, std::nullopt};
        if (const auto *stored = std::get_if<authority_stored_t> (&exchanged)) {
            if (source.kind == object_kind_t::actor && !prepare) {
                reference.application_payload = stored->snapshot.payload;
                reference.ready = stored->snapshot;
                if (!same_owner (stored->snapshot.owner, target_owner))
                    return {authority_publish_status_t::failed, std::nullopt};
                reference.target.authority_owner_generation =
                  stored->snapshot.authority_owner_generation;
                return {authority_publish_status_t::published, std::move (reference)};
            }
            auto current = decode_current (authority_read_result_t{stored->snapshot});
            if (!current || !same_owner (stored->snapshot.owner, target_owner)) {
                if (std::getenv ("ZLINK_CPP_AUTO_CONNECT_TRACE") != nullptr) {
                    framework::detail::format_diagnostic_stderr (
                      [&] (std::ostream &line) {
                          line << "zlink authority-publish stage=stored-owner-mismatch key="
                               << source.key << " decoded=" << (current ? 1 : 0);
                      },
                      _logger
                        ? framework::detail::diagnostic_event_sink_t::log_registration (*_logger)
                        : 0);
                }
                return {authority_publish_status_t::failed, std::move (current)};
            }
            return {authority_publish_status_t::published, std::move (current)};
        }
        const auto *conflict = std::get_if<authority_conflict_t> (&exchanged);
        if (conflict == nullptr)
            return {authority_publish_status_t::failed, std::nullopt};
        return {authority_publish_status_t::conflict, decode_current (conflict->current)};
    }
    task_t<std::optional<std::string>>
    begin_source_capture (const std::vector<object_ref_t> &participants,
                          const relocation_authority_fence_t &fence,
                          std::uint64_t application_version) override
    {
        try {
            const auto &primary = relocation_primary (participants);
            const bool standalone_actor =
              participants.size () == 1 && primary.kind == object_kind_t::actor;
            std::optional<authority_snapshot_t> original;
            std::vector<aggregate_participant_t> inventory;
            inventory.reserve (participants.size ());
            for (const auto &participant : participants) {
                const auto key = relocation_authority_key (participant);
                auto read = co_await _store->read_authority (key);
                auto *snapshot = std::get_if<authority_snapshot_t> (&read);
                if (snapshot && snapshot->aggregate && snapshot->aggregate->relocation
                    && snapshot->aggregate->relocation->phase == "aborted")
                    snapshot->aggregate =
                      authority_aggregate_codec::replace (snapshot->aggregate, nullptr);
                if (!snapshot || snapshot->aggregate
                    || (&participant == &primary
                        && snapshot->store_version != fence.expected_store_version)
                    || snapshot->object_generation != participant.object_generation
                    || snapshot->authority_owner_generation
                         != participant.authority_owner_generation
                    || !holds_source_fence (*snapshot, participant.key, fence.relocation,
                                            fence.source_owner, fence.expected_store_version,
                                            fence.source_node_routing_id,
                                            fence.source_node_generation, &participant == &primary))
                    co_return std::optional<std::string>{};
                if (!standalone_actor) {
                    inventory.push_back ({key,
                                          snapshot->store_version,
                                          authority_generation_transition_t::new_owner,
                                          snapshot->payload,
                                          {}});
                }
                if (&participant == &primary)
                    original = std::move (*snapshot);
            }
            std::ranges::sort (inventory, {}, [] (const auto &entry) { return entry.key.value; });
            const auto digest = standalone_actor ? aggregate_inventory::standalone_actor_digest (
                                                     relocation_authority_key (primary),
                                                     original->store_version, original->payload)
                                                 : aggregate_inventory::build_tree (inventory)
                                                     .root.at (location_record_fields::digestSha256)
                                                     .get<std::string> ();
            if (!standalone_actor) {
                const auto sealed = co_await _store->seal_relocation_inventory (
                  sealed_inventory_fence (fence.relocation), digest, std::move (inventory));
                if (!sealed)
                    co_return std::optional<std::string>{};
            }
            const auto coordinator = protocol::relocation_coordinator_fence_t{
              .owner_id = fence.source_owner.owner_id,
              .lease_generation = static_cast<std::uint64_t> (fence.source_owner.lease_generation),
              .node_routing_id = fence.source_node_routing_id,
              .node_generation = fence.source_node_generation,
              .expected_authority_store_version = fence.expected_store_version};
            auto record = relocation_record (fence.relocation, coordinator, digest,
                                             application_version, "preparing");
            const auto result = co_await write_relocation (
              relocation_authority_key (primary), std::move (*original), std::move (record));
            if (const auto *stored = std::get_if<authority_stored_t> (&result))
                co_return std::optional{stored->snapshot.store_version};
            co_return std::optional<std::string>{};
        }
        catch (const std::exception &) {
            co_return std::optional<std::string>{};
        }
    }

    task_t<bool> capture_source (const object_ref_t &primary,
                                 const std::string &preparing_version) override
    {
        try {
            const auto key = relocation_authority_key (primary);
            auto read = co_await _store->read_authority (key);
            auto *snapshot = std::get_if<authority_snapshot_t> (&read);
            if (!snapshot || snapshot->store_version != preparing_version || !snapshot->aggregate
                || !snapshot->aggregate->relocation
                || snapshot->aggregate->relocation->phase != "preparing")
                co_return false;
            auto record = snapshot->aggregate->encoded.at ("relocation");
            record["phase"] = "captured";
            co_return std::holds_alternative<authority_stored_t> (
              co_await write_relocation (key, std::move (*snapshot), std::move (record)));
        }
        catch (const std::exception &) {
            co_return false;
        }
    }

    task_t<void>
    verify_target_restore_source (const object_ref_t &source,
                                  const protocol::relocation_prepare_t &prepare) override
    {
        const auto key = relocation_authority_key (source);
        const auto read = co_await _store->read_authority (key);
        const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
        const auto fence = relocation_authority_fence_t::from_prepare (source, prepare);
        if (!snapshot || snapshot->object_generation != source.object_generation
            || snapshot->authority_owner_generation != source.authority_owner_generation
            || !snapshot->aggregate || !snapshot->aggregate->relocation
            || !source_claim_matches (prepare)
            || !holds_target_precommit_fence (*snapshot, fence, true))
            throw framework_exception_t (framework_error_kind_t::data_lost,
                                         "Relocation Restore source authority does not match");
        co_return;
    }

    task_t<bool> record_target_prepared (const object_ref_t &source,
                                         const protocol::relocation_prepare_t &prepare,
                                         std::string *version = nullptr) override
    {
        const auto prepared = [version] (const authority_snapshot_t &row) {
            if (version)
                *version = row.store_version;
            return true;
        };
        const auto key = relocation_authority_key (source);
        auto read = co_await _store->read_authority (key);
        auto *snapshot = std::get_if<authority_snapshot_t> (&read);
        const auto fence = relocation_authority_fence_t::from_prepare (source, prepare);
        if (!snapshot || snapshot->object_generation != source.object_generation
            || snapshot->authority_owner_generation != source.authority_owner_generation
            || !source_claim_matches (prepare) || !snapshot->aggregate
            || !snapshot->aggregate->relocation
            || !holds_target_precommit_fence (*snapshot, fence, true))
            co_return false;
        auto record = snapshot->aggregate->encoded.at (location_record_fields::relocation);
        if (snapshot->aggregate->relocation->phase == "prepared") {
            if (prepared_target_matches (*snapshot, fence))
                co_return prepared (*snapshot);
            record["target"]["attemptGeneration"] =
              std::to_string (prepare.target_attempt_generation);
        } else {
            record = target_record (*snapshot, prepare, "prepared");
        }
        const auto written =
          co_await write_relocation (key, std::move (*snapshot), std::move (record));
        if (const auto *stored = std::get_if<authority_stored_t> (&written))
            co_return prepared (stored->snapshot);
        const auto *conflict = std::get_if<authority_conflict_t> (&written);
        const auto *current =
          conflict ? std::get_if<authority_snapshot_t> (&conflict->current) : nullptr;
        co_return current && current->object_generation == source.object_generation
          && current->authority_owner_generation == source.authority_owner_generation
          && current->aggregate && current->aggregate->relocation
          && current->aggregate->relocation->phase == "prepared"
          && holds_target_precommit_fence (*current, fence) && prepared (*current);
    }

    task_t<relocation_authority_t> abort_prepared_actor (const relocation_authority_fence_t &fence,
                                                         const std::string &version,
                                                         std::stop_token stop) override
    {
        const auto key = actor_authority_key (fence.key);
        auto read = co_await _store->read_authority (key, stop);
        const auto *row = std::get_if<authority_snapshot_t> (&read);
        const auto observed = settlement_of (read, fence);
        if (!row || observed != relocation_authority_t::unsettled)
            co_return observed;
        if (row->store_version != version)
            co_return relocation_authority_t::source_preserved;
        if (stop.stop_requested () || !row->aggregate || !row->aggregate->relocation
            || row->aggregate->relocation->phase != "prepared"
            || !holds_target_precommit_fence (*row, fence))
            co_return relocation_authority_t::unsettled;
        authority_put_t put{row->payload};
        put.replace_aggregate = authority_aggregate_codec::read (
          authority_aggregate_codec::aborted_participant_record (*row->aggregate));
        const auto result =
          co_await _store->compare_exchange_authority (key, version, std::move (put), stop);
        if (std::holds_alternative<authority_stored_t> (result))
            co_return relocation_authority_t::source_preserved;
        // A conflict can be auxiliary. Reconcile against the exact version on retry.
        co_return relocation_authority_t::unsettled;
    }

    task_t<bool> cancel_source_capture (const relocation_authority_fence_t &fence) override
    {
        try {
            const auto key =
              relocation_authority_key (object_ref_t{.kind = fence.kind, .key = fence.key});
            const auto read = co_await _store->read_authority (key);
            const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
            if (!snapshot || !snapshot->aggregate || !snapshot->aggregate->relocation) {
                co_await delete_relocation_inventory_after_progress_removal (fence.kind,
                                                                             fence.relocation);
                co_return true;
            }
            const auto &record = *snapshot->aggregate->relocation;
            if (record.relocation_id
                != authority_aggregate_codec::wire_uuid (fence.relocation.high,
                                                         fence.relocation.low)) {
                co_await delete_relocation_inventory_after_progress_removal (fence.kind,
                                                                             fence.relocation);
                co_return true;
            }
            if (!source_precommit (record.phase))
                co_return true;
            if (!holds_source_fence (*snapshot, fence.key, fence.relocation, fence.source_owner,
                                     fence.expected_store_version, fence.source_node_routing_id,
                                     fence.source_node_generation))
                co_return false;
            const auto result = co_await preserve_source (key, *snapshot, fence);
            co_return std::holds_alternative<authority_stored_t> (result);
        }
        catch (const std::exception &) {
            co_return false;
        }
    }

    bool finish_relocation (const object_ref_t &target,
                            const protocol::relocation_prepare_t &prepare) override
    {
        const auto key = relocation_authority_key (target);
        const location_owner_token_t target_owner{
          prepare.target.target_owner_id,
          static_cast<std::int64_t> (prepare.target.target_owner_lease_generation)};
        const auto is_same_fence = [&] (const authority_snapshot_t &current) {
            return current.object_generation == target.object_generation
                   && current.authority_owner_generation == target.authority_owner_generation
                   && same_owner (current.owner, target_owner);
        };
        const auto is_normalized = [&] (const authority_snapshot_t &current) {
            return is_same_fence (current)
                   && (!current.aggregate || !current.aggregate->relocation);
        };
        const auto matches_relocation = [&] (const authority_snapshot_t &current) {
            if (!is_same_fence (current) || !current.aggregate || !current.aggregate->relocation)
                return false;
            const auto &record = *current.aggregate->relocation;
            const auto &durable_target = current.aggregate->encoded.at ("relocation").at ("target");
            return record.relocation_id
                     == authority_aggregate_codec::wire_uuid (prepare.relocation.high,
                                                              prepare.relocation.low)
                   && (record.phase == "committed" || record.phase == "completed")
                   && authority_aggregate_codec::number (durable_target, "attemptGeneration")
                        == prepare.target_attempt_generation;
        };
        const auto read =
          infrastructure_result ([&] { return _store->read_authority (key); }).value ();
        const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
        if (!snapshot)
            return false;
        if (is_normalized (*snapshot))
            return true;
        if (!matches_relocation (*snapshot))
            return false;
        auto completed = *snapshot;
        if (completed.aggregate->relocation->phase != "completed") {
            auto state = completed.aggregate->encoded.at ("relocation");
            state["phase"] = "completed";
            const auto marked = infrastructure_result ([&] {
                                    return write_relocation (key, completed, std::move (state));
                                }).value ();
            if (const auto *stored = std::get_if<authority_stored_t> (&marked)) {
                completed = stored->snapshot;
            } else {
                const auto *conflict = std::get_if<authority_conflict_t> (&marked);
                const auto *current =
                  conflict ? std::get_if<authority_snapshot_t> (&conflict->current) : nullptr;
                if (current && is_normalized (*current))
                    return true;
                if (!current || !matches_relocation (*current)
                    || current->aggregate->relocation->phase != "completed")
                    return false;
                completed = *current;
            }
        }
        const auto result =
          infrastructure_result ([&] {
              return preserve_source (key, completed,
                                      relocation_authority_fence_t::from_prepare (target, prepare));
          }).value ();
        if (std::holds_alternative<authority_stored_t> (result))
            return true;
        const auto *conflict = std::get_if<authority_conflict_t> (&result);
        if (!conflict)
            return false;
        if (const auto *current = std::get_if<authority_snapshot_t> (&conflict->current))
            return is_normalized (*current);
        if (std::holds_alternative<authority_missing_t> (conflict->current))
            return false;
        const auto rechecked =
          infrastructure_result ([&] { return _store->read_authority (key); }).value ();
        const auto *latest = std::get_if<authority_snapshot_t> (&rechecked);
        return latest != nullptr && is_normalized (*latest);
    }

    std::optional<std::vector<relocation_participant_identity_t>>
    list_participant_identities () override
    {
        try {
            std::vector<relocation_participant_identity_t> output;
            std::optional<authority_scan_cursor_t> cursor;
            for (;;) {
                const auto result = infrastructure_result ([&] {
                                        return _store->list_authorities ("", cursor, 1000);
                                    }).value ();
                const auto *page = std::get_if<authority_page_t> (&result);
                if (!page)
                    return std::nullopt;
                for (const auto &entry : page->items) {
                    const auto decoded_key =
                      runtime::authority_key_codec_detail::decode_authority_key (entry.key.value);
                    if (!decoded_key)
                        continue;
                    const auto &snapshot = entry.snapshot;
                    relocation_participant_identity_t identity;
                    const auto kind =
                      decoded_key->kind == 'a' ? object_kind_t::actor
                      : snapshot.allocation.object_kind == placement_object_kind_t::instance_spot
                        ? object_kind_t::instance_spot
                        : object_kind_t::user_spot;
                    identity.owner = current_owner (snapshot, kind, decoded_key->object_id);
                    identity.stable_type = snapshot.allocation.stable_type;
                    if (kind == object_kind_t::actor) {
                        const auto projection = runtime::decode_actor_authority_payload (
                          snapshot.payload, snapshot.object_generation);
                        if (projection) {
                            identity.spot_membership = std::pair{std::string (projection->spot_id),
                                                                 projection->spot_generation};
                            if (identity.stable_type.empty ())
                                identity.stable_type =
                                  ::zlink::framework::detail::actor_ref_access_t::actor_type (
                                    projection->actor);
                        }
                    }
                    output.push_back (std::move (identity));
                }
                if (!page->next_cursor)
                    return output;
                cursor = page->next_cursor;
            }
        }
        catch (...) {
            return std::nullopt;
        }
    }

    relocation_authority_t observe_relocation (const relocation_authority_fence_t &fence) override
    {
        return observe_target (fence, false);
    }
    relocation_authority_t
    observe_contended_relocation (const relocation_authority_fence_t &fence) override
    {
        return observe_target (fence, true);
    }
    relocation_authority_t observe_target (const relocation_authority_fence_t &fence,
                                           bool contended)
    {
        try {
            const auto key =
              relocation_authority_key (object_ref_t{.kind = fence.kind, .key = fence.key});
            const auto primary = [&] {
                return infrastructure_result ([&] { return _store->read_authority (key); })
                  .value ();
            };
            const auto read = primary ();
            const auto observed = settlement_of (read, fence);
            if (!contended || observed != relocation_authority_t::unsettled
                || fence.kind != object_kind_t::user_spot)
                return observed;
            const auto &row = std::get<authority_snapshot_t> (read);
            if (!row.aggregate || !row.aggregate->relocation
                || row.aggregate->relocation->phase != "prepared")
                return observed;
            const auto &digest = row.aggregate->encoded.at (location_record_fields::relocation)
                                   .at (location_record_fields::sourceInventorySha256)
                                   .get_ref<const std::string &> ();
            const auto sealed = infrastructure_result ([&] {
                                    return _store->read_relocation_inventory (
                                      sealed_inventory_fence (fence.relocation), digest);
                                }).value ();
            if (!sealed)
                return observed;
            for (const auto &member : *sealed) {
                if (member.key.value == key.value)
                    continue;
                const auto current = infrastructure_result ([&] {
                                         return _store->read_authority (member.key);
                                     }).value ();
                const auto *actor = std::get_if<authority_snapshot_t> (&current);
                if (actor && actor->store_version == member.expected_store_version)
                    continue;
                // An aggregate commit can fall between the two reads.
                const auto latest = primary ();
                const auto *confirmed = std::get_if<authority_snapshot_t> (&latest);
                if (!confirmed || confirmed->store_version != row.store_version)
                    return settlement_of (latest, fence);
                return actor ? relocation_authority_t::source_preserved
                             : relocation_authority_t::source_lease_expired;
            }
            return observed;
        }
        catch (...) {
            return relocation_authority_t::unsettled;
        }
    }

    task_t<source_relocation_settlement_t>
    settle_source_relocation (relocation_authority_fence_t fence,
                              std::vector<object_ref_t> participants,
                              bool preserve,
                              location_store_cancellation_t cancellation = {}) override
    {
        try {
            if (cancellation.stop_requested ())
                co_return source_relocation_settlement_t{};
            const auto &primary = relocation_primary (participants);
            const auto key = relocation_authority_key (primary);
            auto read = co_await _store->read_authority (key, cancellation);
            if (cancellation.stop_requested ())
                co_return source_relocation_settlement_t{};
            auto result = source_settlement_of (read, fence, primary);
            if (result.outcome == relocation_authority_t::unsettled && preserve) {
                const auto live =
                  co_await owner_lease_live_async (fence.source_owner, cancellation);
                if (!live || cancellation.stop_requested ())
                    co_return source_relocation_settlement_t{};
                if (!*live)
                    co_return source_relocation_settlement_t{
                      relocation_authority_t::source_lease_expired, {}};
                const auto &snapshot = std::get<authority_snapshot_t> (read);
                const auto exchanged =
                  co_await preserve_source (key, snapshot, fence, cancellation);
                // exchange_relocation_authority checks the deadline at the CAS
                // reply. Subsequent inventory cleanup cannot undo that decision.
                if (std::holds_alternative<authority_stored_t> (exchanged))
                    co_return source_relocation_settlement_t{
                      relocation_authority_t::source_preserved, {}};
                if (cancellation.stop_requested ())
                    co_return source_relocation_settlement_t{};
                if (const auto *conflict = std::get_if<authority_conflict_t> (&exchanged)) {
                    read = conflict->current;
                    result = source_settlement_of (read, fence, primary);
                } else
                    co_return source_relocation_settlement_t{};
            }
            if (result.outcome == relocation_authority_t::source_preserved) {
                const auto live =
                  co_await owner_lease_live_async (fence.source_owner, cancellation);
                if (!live || cancellation.stop_requested ())
                    co_return source_relocation_settlement_t{};
                if (!*live)
                    co_return source_relocation_settlement_t{
                      relocation_authority_t::source_lease_expired, {}};
            }
            if (result.outcome == relocation_authority_t::target_committed) {
                for (const auto &participant : participants) {
                    const authority_read_result_t *observed = &read;
                    std::optional<authority_read_result_t> participant_read;
                    if (participant.kind != primary.kind || participant.key != primary.key) {
                        if (cancellation.stop_requested ())
                            co_return source_relocation_settlement_t{};
                        participant_read.emplace (co_await _store->read_authority (
                          relocation_authority_key (participant), cancellation));
                        observed = &*participant_read;
                    }
                    const auto *current = std::get_if<authority_snapshot_t> (observed);
                    if (current && current->object_generation == participant.object_generation
                        && current->authority_owner_generation
                             > participant.authority_owner_generation
                        && current->authority_owner_generation
                             <= static_cast<std::uint64_t> (INT64_MAX)
                        && same_owner (current->owner, fence.target_owner))
                        result.follow_generations.emplace (
                          std::pair{participant.kind, participant.key},
                          current->authority_owner_generation);
                }
            }
            co_return cancellation.stop_requested () ? source_relocation_settlement_t{} : result;
        }
        catch (...) {
            co_return source_relocation_settlement_t{};
        }
    }

    std::optional<bool> owner_lease_live (const location_owner_token_t &owner,
                                          location_store_cancellation_t cancellation = {}) override
    {
        try {
            return infrastructure_result (
                     [&] { return owner_lease_live_async (owner, cancellation); })
              .value ();
        }
        catch (...) {
            return std::nullopt;
        }
    }

    task_t<owner_lease_observation_t>
    observe_owner_lease (location_owner_token_t owner,
                         location_store_cancellation_t cancellation = {}) override
    {
        try {
            const auto read_started_at = std::chrono::steady_clock::now ();
            const auto lease = co_await _store->read_owner_lease (owner.owner_id, cancellation);
            const auto *found = std::get_if<owner_lease_found_t> (&lease);
            if (!found || found->token.owner_id != owner.owner_id
                || found->token.lease_generation != owner.lease_generation
                || found->lease_expires_at <= found->store_now) {
                co_return owner_lease_observation_t{owner_lease_state_t::expired,
                                                    std::chrono::steady_clock::time_point::min ()};
            }
            const auto remaining = std::chrono::duration_cast<std::chrono::steady_clock::duration> (
              found->lease_expires_at - found->store_now);
            co_return owner_lease_observation_t{owner_lease_state_t::live,
                                                read_started_at + remaining};
        }
        catch (...) {
            co_return owner_lease_observation_t{};
        }
    }

    std::optional<authority_relocation_reference_t> read (object_kind_t kind,
                                                          const std::string &key) override
    {
        const auto result = infrastructure_result ([&] {
                                return _store->read_authority (relocation_authority_key (
                                  object_ref_t{.kind = kind, .key = key}));
                            }).value ();
        if (auto relocation = decode_current (result))
            return relocation;
        const auto *snapshot = std::get_if<authority_snapshot_t> (&result);
        if (!snapshot || kind != object_kind_t::user_spot)
            return std::nullopt;
        const auto ready = runtime::decode_ready_user_spot_authority_payload (snapshot->payload);
        if (!ready || ready->spot_id != key)
            return std::nullopt;
        const auto current = current_owner (*snapshot, kind, key);
        // Steady authority names the current owner; it carries no predecessor claim.
        return authority_relocation_reference_t{.source = current,
                                                .target = current,
                                                .target_owner = snapshot->owner,
                                                .application_payload = snapshot->payload,
                                                .ready = *snapshot};
    }

  private:
    friend class public_aggregate_authority_adapter_t;
    task_t<std::optional<bool>> owner_lease_live_async (const location_owner_token_t &owner,
                                                        location_store_cancellation_t cancellation)
    {
        try {
            live_location_reader_t reader (*_store);
            co_return co_await reader.owner_available (owner, cancellation);
        }
        catch (...) {
            co_return std::optional<bool>{};
        }
    }

    static void clear_legacy_capture (std::vector<std::byte> &payload)
    {
        const auto actor = runtime::decode_direct_actor_authority_payload (payload);
        if (actor && actor->has_relocation_state)
            payload = runtime::encode_actor_authority_payload (*actor);
    }

    task_t<authority_compare_exchange_result_t>
    preserve_source (const authority_key_t &key,
                     const authority_snapshot_t &snapshot,
                     const relocation_authority_fence_t &fence,
                     location_store_cancellation_t cancellation = {})
    {
        authority_put_t preserved{snapshot.payload};
        if (snapshot.aggregate && snapshot.aggregate->relocation) {
            preserved.replace_aggregate =
              authority_aggregate_codec::preserve_source_replacement (*snapshot.aggregate);
        } else {
            clear_legacy_capture (preserved.payload);
        }
        co_return co_await exchange_relocation_authority (
          key, snapshot, std::move (preserved), fence.kind, fence.relocation, cancellation);
    }

    static bool same_owner (const location_owner_token_t &left,
                            const location_owner_token_t &right) noexcept
    {
        return left.owner_id == right.owner_id && left.lease_generation == right.lease_generation;
    }

    static std::optional<std::vector<std::byte>>
    target_authority_payload (object_kind_t kind,
                              const authority_snapshot_t &source,
                              const object_creation_target_t &target,
                              const std::optional<actor_relocation_spot_t> &target_spot)
    {
        if (kind == object_kind_t::actor) {
            auto payload = runtime::decode_direct_actor_authority_payload (source.payload);
            if (!payload)
                return std::nullopt;
            payload->state = actor_authority_state_t::ready;
            if (target_spot) {
                payload->current_spot_id = target_spot->id;
                payload->current_spot_generation = target_spot->generation;
                payload->current_spot_kind = target_spot->kind;
            }
            set_authority_owner_location (*payload, target);
            return runtime::encode_actor_authority_payload (*payload);
        }
        if (kind == object_kind_t::user_spot) {
            auto payload = runtime::decode_direct_user_spot_authority_payload (source.payload);
            if (!payload)
                return std::nullopt;
            set_authority_owner_location (*payload, target);
            return runtime::encode_user_spot_authority_payload (*payload);
        }
        if (kind == object_kind_t::instance_spot) {
            auto payload = runtime::decode_instance_spot_authority_payload (source.payload);
            if (!payload || payload->state != runtime::instance_spot_authority_state_t::ready)
                return std::nullopt;
            set_authority_owner_location (*payload, target);
            return runtime::encode_instance_spot_authority_payload (*payload);
        }
        return std::nullopt;
    }

    static authority_aggregate_codec::json_t encoded_fence (const std::vector<std::uint8_t> &rid,
                                                            std::uint64_t generation,
                                                            const std::string &owner,
                                                            std::uint64_t lease)
    {
        return {{"nodeRid", zlink::routing_id_t::from (rid).to_hex ()},
                {"nodeGeneration", std::to_string (generation)},
                {"ownerId", owner},
                {"ownerLeaseGeneration", std::to_string (lease)}};
    }

    static bool source_claim_matches (const protocol::relocation_prepare_t &prepare)
    {
        return prepare.source_node_routing_id == prepare.coordinator.node_routing_id
               && prepare.source_node_generation == prepare.coordinator.node_generation;
    }

    static authority_aggregate_codec::json_t
    relocation_record (const protocol::relocation_id_t &relocation,
                       const protocol::relocation_coordinator_fence_t &coordinator,
                       std::string digest,
                       std::uint64_t application_version,
                       std::string_view phase)
    {
        auto source = encoded_fence (coordinator.node_routing_id, coordinator.node_generation,
                                     coordinator.owner_id, coordinator.lease_generation);
        auto coordinator_record = source;
        coordinator_record["expectedStoreVersion"] = coordinator.expected_authority_store_version;
        return {
          {"relocationId", authority_aggregate_codec::wire_uuid (relocation.high, relocation.low)},
          {"phase", phase},
          {"source", std::move (source)},
          {"target", nullptr},
          {"coordinator", std::move (coordinator_record)},
          {"sourceInventorySha256", std::move (digest)},
          {"applicationVersion", std::to_string (application_version)}};
    }

    static authority_aggregate_codec::json_t
    encoded_target (const protocol::relocation_prepare_t &prepare)
    {
        auto target = encoded_fence (
          prepare.target.target_node_routing_id, prepare.target.target_node_generation,
          prepare.target.target_owner_id, prepare.target.target_owner_lease_generation);
        target["attemptGeneration"] = std::to_string (prepare.target_attempt_generation);
        return target;
    }

    static authority_aggregate_codec::json_t
    target_record (const authority_snapshot_t &snapshot,
                   const protocol::relocation_prepare_t &prepare,
                   std::string_view phase)
    {
        auto record = snapshot.aggregate->encoded.at (location_record_fields::relocation);
        record["phase"] = phase;
        record["target"] = encoded_target (prepare);
        return record;
    }

    task_t<authority_compare_exchange_result_t>
    write_relocation (const authority_key_t &key,
                      authority_snapshot_t snapshot,
                      authority_aggregate_codec::json_t record)
    {
        authority_put_t put{std::move (snapshot.payload)};
        put.replace_aggregate =
          authority_aggregate_codec::replace (snapshot.aggregate, std::move (record));
        return _store->compare_exchange_authority (key, std::move (snapshot.store_version),
                                                   std::move (put));
    }

    static aggregate_fence_t sealed_inventory_fence (const protocol::relocation_id_t &relocation)
    {
        aggregate_id_t id;
        for (std::size_t index = 0; index != 8; ++index) {
            id.value[index] = static_cast<std::byte> (relocation.high >> ((7 - index) * 8));
            id.value[index + 8] = static_cast<std::byte> (relocation.low >> ((7 - index) * 8));
        }
        return {id, aggregate_inventory::sealed_inventory_generation, {}};
    }

    template <typename Mutation>
    task_t<authority_compare_exchange_result_t>
    exchange_relocation_authority (const authority_key_t &key,
                                   const authority_snapshot_t &snapshot,
                                   Mutation mutation,
                                   object_kind_t kind,
                                   const protocol::relocation_id_t &relocation,
                                   location_store_cancellation_t cancellation = {})
    {
        const bool removes_progress =
          snapshot.aggregate && snapshot.aggregate->relocation && mutation.replace_aggregate
          && (!*mutation.replace_aggregate || !(*mutation.replace_aggregate)->relocation);
        auto result = co_await _store->compare_exchange_authority (
          key, snapshot.store_version, std::move (mutation), cancellation);
        if (std::holds_alternative<authority_stored_t> (result)) {
            // The CAS settles authority before any inventory cleanup can suspend.
            if (cancellation.stop_requested ())
                std::rethrow_exception (detail::make_cancellation_exception (
                  "relocation authority CAS missed Stop deadline"));
            if (removes_progress)
                co_await delete_relocation_inventory_after_progress_removal (kind, relocation,
                                                                             cancellation);
        }
        co_return result;
    }

    task_t<void> delete_relocation_inventory_after_progress_removal (
      object_kind_t kind,
      const protocol::relocation_id_t &relocation,
      location_store_cancellation_t cancellation = {})
    {
        if (kind == object_kind_t::actor)
            co_return;
        const auto fence = sealed_inventory_fence (relocation);
        std::string error;
        try {
            if (co_await _store->delete_relocation_inventory (fence, cancellation))
                co_return;
            error = "Location Store rejected inventory deletion";
        }
        catch (...) {
            error = detail::diagnostic_event_sink_t::exception_summary (std::current_exception ())
                      .message;
        }
        detail::diagnostic_event_sink_t::log_if_configured (
          _logger, log_level_t::warn, "relocation_inventory_delete_failed",
          {{"inventory", aggregate_inventory::key_suffix (fence)}, {"error", std::move (error)}});
    }

    static bool source_precommit (std::string_view phase)
    {
        return phase == "preparing" || phase == "captured" || phase == "prepared";
    }

    static bool prepared_target_matches (const authority_snapshot_t &snapshot,
                                         const relocation_authority_fence_t &fence,
                                         bool accept_next = false)
    {
        if (!snapshot.aggregate || !snapshot.aggregate->relocation
            || snapshot.aggregate->relocation->phase != "prepared")
            return !accept_next
                   || authority_aggregate_codec::next_target_attempt (
                     0, fence.target_attempt_generation);
        const auto &target = snapshot.aggregate->encoded.at ("relocation").at ("target");
        const auto durable = authority_aggregate_codec::read_fence (target);
        const auto current = authority_aggregate_codec::number (target, "attemptGeneration");
        return durable.owner_id == fence.target_owner.owner_id
               && durable.owner_lease_generation
                    == static_cast<std::uint64_t> (fence.target_owner.lease_generation)
               && (current == fence.target_attempt_generation
                   || (accept_next
                       && authority_aggregate_codec::next_target_attempt (
                         current, fence.target_attempt_generation)))
               && (fence.target_node_routing_id.empty ()
                   || durable.node_rid_hex
                        == zlink::routing_id_t::from (fence.target_node_routing_id).to_hex ())
               && (fence.target_node_generation == 0
                   || durable.node_generation == fence.target_node_generation);
    }

    static bool holds_target_precommit_fence (const authority_snapshot_t &snapshot,
                                              const relocation_authority_fence_t &fence,
                                              bool accept_next = false)
    {
        return holds_source_fence (snapshot, fence.key, fence.relocation, fence.source_owner,
                                   fence.expected_store_version, fence.source_node_routing_id,
                                   fence.source_node_generation, true)
               && (!snapshot.aggregate || !snapshot.aggregate->relocation
                   || snapshot.aggregate->relocation->phase != "preparing")
               && prepared_target_matches (snapshot, fence, accept_next)
               && holds_standalone_actor_inventory (snapshot, fence);
    }

    static bool holds_standalone_actor_inventory (const authority_snapshot_t &snapshot,
                                                  const relocation_authority_fence_t &fence)
    {
        return fence.kind != object_kind_t::actor || !snapshot.aggregate
               || !snapshot.aggregate->relocation
               || snapshot.aggregate->encoded.contains (location_record_fields::aggregateGeneration)
               || snapshot.aggregate->encoded.at (location_record_fields::relocation)
                      .at (location_record_fields::sourceInventorySha256)
                    == aggregate_inventory::standalone_actor_digest (
                      actor_authority_key (fence.key), fence.expected_store_version,
                      snapshot.payload);
    }

    static bool holds_source_fence (const authority_snapshot_t &snapshot,
                                    std::string_view actor_id,
                                    const protocol::relocation_id_t &relocation,
                                    const location_owner_token_t &source_owner,
                                    std::string_view original_version,
                                    std::span<const std::uint8_t> expected_node = {},
                                    std::uint64_t expected_node_generation = 0,
                                    bool require_steady_version = true)
    {
        if (source_owner.owner_id.empty () || source_owner.lease_generation <= 0
            || !same_owner (snapshot.owner, source_owner))
            return false;
        if (snapshot.allocation.object_kind == placement_object_kind_t::instance_spot
            && runtime::decode_instance_closing_state (snapshot))
            return false;
        const auto &placement = snapshot.allocation.target;
        const auto rid = placement.node_rid.value ();
        const auto rid_bytes = std::as_bytes (std::span{rid.data (), rid.size ()});
        if ((!expected_node.empty ()
             && !std::ranges::equal (std::as_bytes (expected_node), rid_bytes))
            || (expected_node_generation != 0
                && expected_node_generation != placement.node_lifecycle_generation))
            return false;
        const auto lease = static_cast<std::uint64_t> (source_owner.lease_generation);
        const authority_relocation_fence_t source{zlink::framework::detail::encode_hex (rid_bytes),
                                                  placement.node_lifecycle_generation,
                                                  source_owner.owner_id, lease};
        if (snapshot.aggregate && snapshot.aggregate->relocation) {
            const auto &record = *snapshot.aggregate->relocation;
            return source_precommit (record.phase)
                   && record.relocation_id
                        == authority_aggregate_codec::wire_uuid (relocation.high, relocation.low)
                   && record.source == source && record.coordinator == source
                   && record.expected_store_version == original_version;
        }
        runtime::actor_authority_detail::relocation_capture_identity_t identity;
        const auto actor =
          runtime::decode_direct_actor_authority_payload (snapshot.payload, &identity);
        if (!actor || !actor->has_relocation_state)
            return !require_steady_version || snapshot.store_version == original_version;
        return actor->actor_id == actor_id
               && actor->relocation_phase
                    == runtime::actor_authority_detail::captured_relocation_phase
               && identity.high == relocation.high && identity.low == relocation.low
               && actor->owner_id == source_owner.owner_id && actor->owner_lease_generation == lease
               && identity.source_owner_id == source_owner.owner_id
               && identity.source_owner_lease_generation == lease
               && identity.coordinator_owner_id == source_owner.owner_id
               && identity.coordinator_lease_generation == lease
               && identity.source_node_rid == placement.node_rid.value ()
               && identity.source_node_generation == placement.node_lifecycle_generation
               && identity.coordinator_node_rid == placement.node_rid.value ()
               && identity.coordinator_node_generation == placement.node_lifecycle_generation
               && actor->relocation_expected_store_version == original_version;
    }

    /* Target-side current-CAS observation (01 §6.1, §10): target-owned means
     * committed; a changed source fence excludes this target CAS. Source
     * settlement separately recognizes historical commits below. */
    static relocation_authority_t settlement_of (const authority_read_result_t &read,
                                                 const relocation_authority_fence_t &fence)
    {
        const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
        // Location runtime §10: Missing has no source fence and ends the expired owner.
        if (snapshot == nullptr)
            return relocation_authority_t::source_lease_expired;
        const auto conflict = snapshot->store_version == fence.expected_store_version
                                ? relocation_authority_t::unsettled
                                : relocation_authority_t::source_preserved;
        if (same_owner (snapshot->owner, fence.target_owner)) {
            if (!snapshot->aggregate || !snapshot->aggregate->relocation)
                return relocation_authority_t::target_committed;
            const auto &record = *snapshot->aggregate->relocation;
            if (record.relocation_id
                  != authority_aggregate_codec::wire_uuid (fence.relocation.high,
                                                           fence.relocation.low)
                || record.expected_store_version != fence.expected_store_version
                || (record.phase != "committed" && record.phase != "activating"
                    && record.phase != "activated" && record.phase != "cleaning"
                    && record.phase != "completed"))
                return conflict;
            const auto &target = snapshot->aggregate->encoded.at ("relocation").at ("target");
            const auto &placement = snapshot->allocation.target;
            const auto rid = placement.node_rid.value ();
            const authority_relocation_fence_t actual{
              zlink::framework::detail::encode_hex (
                std::as_bytes (std::span{rid.data (), rid.size ()})),
              placement.node_lifecycle_generation, snapshot->owner.owner_id,
              static_cast<std::uint64_t> (snapshot->owner.lease_generation)};
            return authority_aggregate_codec::read_fence (target) == actual
                       && (fence.target_attempt_generation == 0
                           || authority_aggregate_codec::number (target, "attemptGeneration")
                                == fence.target_attempt_generation)
                     ? relocation_authority_t::target_committed
                     : conflict;
        }
        return holds_source_fence (*snapshot, fence.key, fence.relocation, fence.source_owner,
                                   fence.expected_store_version, fence.source_node_routing_id,
                                   fence.source_node_generation)
                   && prepared_target_matches (*snapshot, fence)
                 ? relocation_authority_t::unsettled
                 : conflict;
    }

    static source_relocation_settlement_t
    source_settlement_of (const authority_read_result_t &read,
                          const relocation_authority_fence_t &fence,
                          const object_ref_t &source)
    {
        const auto *current = std::get_if<authority_snapshot_t> (&read);
        if (!current)
            return {relocation_authority_t::source_lease_expired, {}, true};
        if (current->object_generation == source.object_generation
            && current->authority_owner_generation > source.authority_owner_generation
            && current->authority_owner_generation <= static_cast<std::uint64_t> (INT64_MAX)
            && !same_owner (current->owner, fence.source_owner))
            return {relocation_authority_t::target_committed, {}};
        if (current->object_generation != source.object_generation
            || current->authority_owner_generation != source.authority_owner_generation
            || !same_owner (current->owner, fence.source_owner))
            return {relocation_authority_t::data_lost, {}};
        if (source.kind == object_kind_t::instance_spot) {
            const auto closing = runtime::decode_instance_closing_state (*current);
            if (current->allocation.object_kind == placement_object_kind_t::instance_spot && closing
                && closing->spot_id == source.key
                && closing->stable_type == current->allocation.stable_type
                && closing->object_generation == source.object_generation
                && closing->authority_owner_generation == source.authority_owner_generation)
                return {relocation_authority_t::closed_before_relocation, {}};
        }
        // Host relocation §12: a Closing payload on this incarnation fences
        // the unit out before the source fence is established.
        if (source.kind == object_kind_t::actor
            && current->allocation.object_kind == placement_object_kind_t::actor) {
            const auto closing = runtime::decode_direct_actor_authority_payload (current->payload);
            if (closing && closing->state == runtime::actor_authority_state_t::closing
                && closing->actor_id == source.key
                && closing->stable_type == current->allocation.stable_type)
                return {relocation_authority_t::closed_before_relocation, {}};
        }
        if (source.kind == object_kind_t::user_spot
            && current->allocation.object_kind == placement_object_kind_t::user_spot) {
            const auto closing =
              runtime::decode_direct_user_spot_authority_payload (current->payload);
            if (closing && closing->state == runtime::user_spot_authority_state_t::closing
                && closing->spot_id == source.key
                && closing->stable_type == current->allocation.stable_type)
                return {relocation_authority_t::closed_before_relocation, {}};
        }
        return {holds_source_fence (*current, fence.key, fence.relocation, fence.source_owner,
                                    fence.expected_store_version, fence.source_node_routing_id,
                                    fence.source_node_generation)
                  ? relocation_authority_t::unsettled
                  : relocation_authority_t::source_preserved,
                {}};
    }

  private:
    static object_ref_t
    current_owner (const authority_snapshot_t &snapshot, object_kind_t kind, const std::string &key)
    {
        return {kind,
                key,
                snapshot.object_generation,
                snapshot.authority_owner_generation,
                snapshot.allocation.target.mesh_name,
                std::string (snapshot.allocation.target.node_rid.value ())};
    }

    static std::optional<authority_relocation_reference_t>
    decode_current (const authority_read_result_t &current)
    {
        const auto *snapshot = std::get_if<authority_snapshot_t> (&current);
        if (!snapshot)
            return std::nullopt;
        if (!snapshot->aggregate || !snapshot->aggregate->relocation) {
            if (auto actor = authority_relocation_payload_codec_t::decode (*snapshot))
                return actor;
            if (snapshot->allocation.object_kind == placement_object_kind_t::user_spot) {
                const auto ready =
                  runtime::decode_direct_user_spot_authority_payload (snapshot->payload);
                if (!ready || ready->state != runtime::user_spot_authority_state_t::ready)
                    return std::nullopt;
                const object_ref_t current{object_kind_t::user_spot,
                                           ready->spot_id,
                                           snapshot->object_generation,
                                           snapshot->authority_owner_generation,
                                           ready->mesh_name,
                                           std::string (ready->node_rid.value ())};
                return authority_relocation_reference_t{.source = current,
                                                        .target = current,
                                                        .target_owner = snapshot->owner,
                                                        .application_payload = snapshot->payload,
                                                        .ready = *snapshot};
            }
            if (snapshot->allocation.object_kind != placement_object_kind_t::instance_spot)
                return std::nullopt;
            const auto ready = runtime::decode_instance_spot_authority_payload (snapshot->payload);
            if (!ready || ready->state != runtime::instance_spot_authority_state_t::ready)
                return std::nullopt;
            const object_ref_t current{object_kind_t::instance_spot,
                                       ready->spot_id,
                                       snapshot->object_generation,
                                       snapshot->authority_owner_generation,
                                       snapshot->allocation.target.mesh_name,
                                       std::string (snapshot->allocation.target.node_rid.value ())};
            return authority_relocation_reference_t{.source = current,
                                                    .target = current,
                                                    .target_owner = snapshot->owner,
                                                    .application_payload = snapshot->payload,
                                                    .ready = *snapshot};
        }
        const auto kind = snapshot->allocation.object_kind == placement_object_kind_t::actor
                            ? object_kind_t::actor
                          : snapshot->allocation.object_kind == placement_object_kind_t::user_spot
                            ? object_kind_t::user_spot
                            : object_kind_t::instance_spot;
        std::string key;
        if (kind == object_kind_t::actor) {
            if (auto actor = runtime::decode_direct_actor_authority_payload (snapshot->payload))
                key = actor->actor_id;
        } else if (kind == object_kind_t::user_spot) {
            if (auto spot = runtime::decode_direct_user_spot_authority_payload (snapshot->payload))
                key = spot->spot_id;
        } else if (auto spot = runtime::decode_instance_spot_authority_payload (snapshot->payload))
            key = spot->spot_id;
        if (key.empty ())
            return std::nullopt;
        if (auto committed =
              authority_relocation_payload_codec_t::decode_committed (*snapshot, kind, key))
            return committed;
        return authority_relocation_payload_codec_t::decode (*snapshot);
    }

    zlink::framework::location_repository_t *_store;
    std::optional<logger_t<>> _logger;
};

class public_aggregate_authority_adapter_t final : public aggregate_authority_port_t
{
  public:
    explicit public_aggregate_authority_adapter_t (
      zlink::framework::location_repository_t &store) noexcept :
        _store (&store)
    {
    }

    aggregate_publish_result_t prepare (const std::vector<object_ref_t> &sources,
                                        std::string target_node_id,
                                        location_owner_token_t target_owner,
                                        std::string,
                                        std::uint32_t,
                                        inventory_digest_t,
                                        relocation_authority_fence_t source_fence,
                                        std::span<const store_put_t> replies = {}) override
    {
        if (sources.size () < 2 || target_node_id.empty () || target_owner.owner_id.empty ()
            || target_owner.lease_generation <= 0 || source_fence.expected_store_version.empty ())
            return {};
        const auto &primary = relocation_primary (sources);
        const auto primary_key = relocation_authority_key (primary);
        const auto primary_read =
          infrastructure_result ([&] { return _store->read_authority (primary_key); }).value ();
        const auto *representative = std::get_if<authority_snapshot_t> (&primary_read);
        if (!representative || representative->object_generation != primary.object_generation
            || representative->authority_owner_generation != primary.authority_owner_generation
            || !representative->aggregate || !representative->aggregate->relocation
            || representative->aggregate->relocation->phase != "prepared"
            || !public_authority_store_adapter_t::holds_target_precommit_fence (*representative,
                                                                                source_fence))
            return {aggregate_publish_status_t::conflict, {}, {}};

        const auto &sealed_digest =
          representative->aggregate->encoded.at (location_record_fields::relocation)
            .at (location_record_fields::sourceInventorySha256)
            .get_ref<const std::string &> ();
        const auto fence =
          public_authority_store_adapter_t::sealed_inventory_fence (source_fence.relocation);
        const auto sealed = infrastructure_result ([&] {
                                return _store->read_relocation_inventory (fence, sealed_digest);
                            }).value ();
        if (!sealed || sealed->size () != sources.size ())
            return {aggregate_publish_status_t::conflict, {}, {}};

        std::vector<aggregate_participant_t> participants;
        participants.reserve (sources.size ());
        placement_capacity_bundle_t capacity;
        for (const auto &source : sources) {
            const auto key = relocation_authority_key (source);
            const auto entry = std::ranges::lower_bound (
              *sealed, key.value, {}, [] (const auto &item) { return item.key.value; });
            if (entry == sealed->end () || entry->key.value != key.value)
                return {aggregate_publish_status_t::conflict, {}, {}};
            const auto read =
              &source == &primary
                ? primary_read
                : infrastructure_result ([&] { return _store->read_authority (key); }).value ();
            const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
            if (!snapshot || snapshot->object_generation != source.object_generation
                || snapshot->authority_owner_generation != source.authority_owner_generation
                || !public_authority_store_adapter_t::same_owner (snapshot->owner,
                                                                  source_fence.source_owner))
                return {aggregate_publish_status_t::conflict, {}, {}};
            auto &participant = participants.emplace_back (*entry);
            if (&source == &primary) {
                if (participant.expected_store_version != source_fence.expected_store_version)
                    return {aggregate_publish_status_t::conflict, {}, {}};
                participant.prepared_store_version = representative->store_version;
            }
            capacity.actor_slots += snapshot->allocation.capacity_bundle.actor_slots;
            capacity.spot_slots += snapshot->allocation.capacity_bundle.spot_slots;
            if (snapshot->allocation.capacity_bundle.spot_type)
                capacity.spot_type = snapshot->allocation.capacity_bundle.spot_type;
        }
        const auto nodes = infrastructure_result ([&] {
                               return _store->list_mesh_nodes (sources.front ().mesh_name);
                           }).value ();
        const auto target_node = std::find_if (
          nodes.items.begin (), nodes.items.end (), [&] (const mesh_node_descriptor_t &node) {
              return node.rid.to_string () == target_node_id
                     && node.owner_id == target_owner.owner_id
                     && node.lease_generation == target_owner.lease_generation
                     && node.lifecycle_generation == source_fence.target_node_generation;
          });
        if (target_node == nodes.items.end ())
            return {};

        std::sort (
          participants.begin (), participants.end (),
          [] (const auto &left, const auto &right) { return left.key.value < right.key.value; });
        zlink::framework::inventory_digest_t public_digest;
        if (sealed_digest.size () != public_digest.value.size () * 2)
            return {aggregate_publish_status_t::conflict, {}, {}};
        for (std::size_t index = 0; index != public_digest.value.size (); ++index) {
            const auto first = sealed_digest.data () + index * 2;
            unsigned value = 0;
            const auto parsed = std::from_chars (first, first + 2, value, 16);
            if (parsed.ec != std::errc{} || parsed.ptr != first + 2)
                return {aggregate_publish_status_t::conflict, {}, {}};
            public_digest.value[index] = static_cast<std::byte> (value);
        }
        aggregate_prepare_request_t request;
        request.aggregate_id = fence.aggregate_id;
        request.aggregate_generation = fence.aggregate_generation;
        request.participants = std::move (participants);
        request.inventory_digest = public_digest;
        request.target_descriptor = {sources.front ().mesh_name, target_node->rid};
        request.target_descriptor_lifecycle_generation = target_node->lifecycle_generation;
        request.capacity_bundle = capacity;
        request.target_owner = target_owner;
        request.relocation_attempt =
          aggregate_relocation_attempt_t{primary_key, source_fence.target_attempt_generation};
        const auto prepared = infrastructure_result ([&] {
                                  return _store->prepare_aggregate (std::move (request));
                              }).value ();
        const auto *created = std::get_if<aggregate_prepared_t> (&prepared);
        const auto *existing = std::get_if<aggregate_already_prepared_t> (&prepared);
        if (!created && !existing)
            return {aggregate_publish_status_t::conflict, {}, {}};
        auto public_fence = created ? created->fence : existing->fence;
        public_fence.relocation_replies.assign (replies.begin (), replies.end ());
        return {aggregate_publish_status_t::prepared,
                aggregate_relocation_fence_t{public_fence.aggregate_generation, public_fence},
                {}};
    }

    /* Check the committed participant against the projection of its sealed bytes. */
    aggregate_publish_result_t commit (aggregate_relocation_fence_t fence) override
    {
        if (fence.value == 0 || fence.durable_fence.aggregate_generation == 0)
            return {};
        const auto participants =
          infrastructure_result ([&] {
              return _store->read_aggregate_participants (fence.durable_fence);
          }).value ();
        if (!participants)
            return {};
        const auto committed = infrastructure_result ([&] {
                                   return _store->commit_aggregate (fence.durable_fence);
                               }).value ();
        if (committed == aggregate_commit_result_t::relocation_reply_batch_rejected)
            return {aggregate_publish_status_t::reply_batch_rejected, fence, {}};
        if (committed != aggregate_commit_result_t::committed
            && committed != aggregate_commit_result_t::already_committed)
            return {aggregate_publish_status_t::conflict, fence, {}};
        std::vector<authority_relocation_reference_t> current;
        current.reserve (participants->size ());
        for (const auto &participant : *participants) {
            const auto read = infrastructure_result ([&] {
                                  return _store->read_authority (participant.key);
                              }).value ();
            const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
            const auto key =
              runtime::authority_key_codec_detail::decode_authority_key (participant.key.value);
            if (!snapshot || !key
                || snapshot->payload
                     != project_aggregate_authority_payload (participant.authority_payload,
                                                             snapshot->allocation.object_kind,
                                                             snapshot->allocation.target))
                return {};
            authority_relocation_reference_t placement;
            placement.target = {key->kind == 'a' ? object_kind_t::actor : object_kind_t::user_spot,
                                key->object_id,
                                snapshot->object_generation,
                                snapshot->authority_owner_generation,
                                snapshot->allocation.target.mesh_name,
                                std::string (snapshot->allocation.target.node_rid.value ())};
            placement.target_owner = snapshot->owner;
            placement.application_payload = snapshot->payload;
            placement.ready = *snapshot;
            current.push_back (std::move (placement));
        }
        return {aggregate_publish_status_t::committed, fence, std::move (current)};
    }

    void abort (aggregate_relocation_fence_t fence) override
    {
        if (fence.value != 0 && fence.durable_fence.aggregate_generation != 0)
            (void) infrastructure_result ([&] {
                return _store->abort_aggregate (fence.durable_fence);
            }).value ();
    }

  private:
    zlink::framework::location_repository_t *_store;
};

} // namespace zlink::framework::runtime::stateful
