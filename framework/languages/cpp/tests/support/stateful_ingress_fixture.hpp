/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"

namespace zlink::framework::test
{
inline std::vector<zlink::message_t>
stateful_route_frames (const std::variant<runtime::protocol::actor_message_header_t,
                                          runtime::protocol::spot_message_header_t,
                                          runtime::protocol::bound_session_send_t> &route,
                       const runtime::protocol::application_payload_t &application)
{
    namespace wire = runtime::protocol;
    auto body = wire::encode_service_payload_frame (application);
    auto head = std::visit (
      [&] (const auto &value) {
          if constexpr (std::is_same_v<std::decay_t<decltype (value)>,
                                       wire::actor_message_header_t>)
              return wire::encode_route_mesh_actor (value, application, body.size ());
          else if constexpr (std::is_same_v<std::decay_t<decltype (value)>,
                                            wire::spot_message_header_t>)
              return wire::encode_route_mesh_spot (value, application, body.size ());
          else
              return wire::encode_bound_session_service_send (value, application, body.size ());
      },
      route);
    std::vector<zlink::message_t> frames;
    frames.push_back (std::move (head));
    frames.push_back (std::move (body));
    return frames;
}

inline std::optional<runtime::stateful::retained_relocation_source_t>
retained_ingress_snapshot (runtime::stateful::stateful_object_runtime_t &objects,
                           const runtime::stateful::object_ref_t &owner)
{
    std::optional<runtime::stateful::retained_relocation_source_t> retained;
    (void) objects.find (owner.kind, owner.key, std::nullopt, &retained);
    return retained;
}

// Claims the published records as one prefix; outstanding () observes their settlement.
inline std::shared_ptr<runtime::mesh::service_mailbox_claim_t>
publish_stateful_claims (runtime::mesh::raw_mesh_node_owner_t &transport,
                         const runtime::stateful::object_ref_t &owner,
                         std::vector<runtime::mesh::service_mailbox_record_t> records)
{
    auto &mailbox = transport.mailbox ();
    const auto key = runtime::mesh::service_mailbox_t::application_owner (
      owner.kind == runtime::stateful::object_kind_t::actor ? runtime::host::owner_kind_t::actor
                                                            : runtime::host::owner_kind_t::spot,
      owner.key);
    mailbox.begin_application_receive_turn ();
    for (auto &record : records) {
        record.owner = key;
        record.domain = runtime::mesh::service_mailbox_domain_t::application;
        if (!mailbox.try_enqueue (std::move (record)))
            throw std::runtime_error ("fixture mailbox publication failed");
    }
    auto claim =
      mailbox.try_claim_owner (runtime::mesh::service_mailbox_domain_t::application, key,
                               records.size (), runtime::dispatch_limits::receive_batch_bytes);
    mailbox.end_application_receive_turn ();
    if (!claim || claim->claimed_messages != records.size ())
        throw std::runtime_error ("fixture mailbox claim failed");
    return claim;
}

inline runtime::mesh::service_mailbox_t::claim_handle_t
publish_stateful_claim (runtime::mesh::raw_mesh_node_owner_t &transport,
                        const runtime::stateful::object_ref_t &owner,
                        runtime::mesh::service_mailbox_record_t record)
{
    std::vector<runtime::mesh::service_mailbox_record_t> records;
    records.push_back (std::move (record));
    return {publish_stateful_claims (transport, owner, std::move (records)), 0};
}

inline task_t<runtime::stateful::stateful_error_t>
ingest_stateful_mailbox_record (runtime::stateful::stateful_object_runtime_t &objects,
                                runtime::mesh::raw_mesh_node_owner_t &transport,
                                runtime::stateful::raw_stateful_dispatch_t &dispatch,
                                runtime::stateful::object_ref_t owner)
{
    const auto key = runtime::mesh::service_mailbox_t::application_owner (
      owner.kind == runtime::stateful::object_kind_t::actor ? runtime::host::owner_kind_t::actor
                                                            : runtime::host::owner_kind_t::spot,
      owner.key);
    auto claim =
      transport.mailbox ().try_claim_owner (runtime::mesh::service_mailbox_domain_t::application,
                                            key, 1, runtime::dispatch_limits::receive_batch_bytes);
    if (!claim)
        co_return runtime::stateful::stateful_error_t::not_found;
    co_return co_await dispatch.ingest_claimed (
      owner, runtime::mesh::service_mailbox_t::claim_handle_t{claim, 0},
      retained_ingress_snapshot (objects, owner));
}
} // namespace zlink::framework::test
