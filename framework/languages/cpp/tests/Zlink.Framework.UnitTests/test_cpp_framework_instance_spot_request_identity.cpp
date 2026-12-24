/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/m6c_task.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <iostream>
#include <memory>
#include <optional>

namespace wire_pb = ::zlink::framework::service::v1;

namespace
{
using namespace std::chrono_literals;
namespace fw = zlink::framework;
namespace mesh = fw::runtime::mesh;
namespace wire = fw::runtime::protocol;
using m6c_test::await_task;

struct test_context_t
{
    std::atomic_int failures{0};

    void require (bool condition, const char *message)
    {
        if (!condition) {
            ++failures;
            std::cerr << message << '\n';
        }
    }
};

void test_instance_spot_request_identity (test_context_t &test)
{
    mesh::raw_mesh_node_owner_t requester (mesh::raw_mesh_node_options_t{
      .descriptor = {"mesh",
                     {'c', 'l', 'i', 'e', 'n', 't'},
                     7,
                     1,
                     "tcp://127.0.0.1:0",
                     {},
                     mesh::service_node_state_t::preparing},
      .runtime_failures = std::make_shared<fw::runtime::runtime_failure_collector_t> ()});
    auto lease = std::make_shared<const fw::location_owner_token_t> (
      fw::location_owner_token_t{"client-owner", 11});
    requester.configure_request_sources (nullptr, [lease] { return lease; });
    requester.start ();
    const auto local = requester.topology ().local_descriptor ();
    wire::instance_spot_activation_header_t request;
    request.target.target_node_routing_id = local.node_routing_id;
    request.target.target_node_generation = local.lifecycle_generation;
    request.target.spot_id = "instance-spot";
    request.target.mesh_name = "mesh";
    request.target.stable_type = "spot-request";
    request.target.descriptor_version = "descriptor-1";
    request.target.deadline_unix_ms =
      static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                    std::chrono::system_clock::now ().time_since_epoch () + 2s)
                                    .count ());
    request.source_node_generation = local.lifecycle_generation;
    request.source_node_routing_id = local.node_routing_id;
    request.request = true;
    request.operation = {local.lifecycle_generation, 1};
    using completion_t = std::pair<fw::runtime::foundation::operation_terminal_t,
                                   fw::runtime::foundation::completion_payload_t>;
    std::promise<completion_t> completion;
    auto completed = completion.get_future ();
    const auto submitted = await_task (requester.request_instance_spot_activation (
      request.target.target_node_routing_id, request, std::nullopt,
      wire::application_payload_t{"spot-request", "application/octet-stream", {1}}, 2s,
      fw::runtime::foundation::completion_sink_t::with_reply (
        [&] (auto value, auto payload) { completion.set_value ({value, std::move (payload)}); })));
    const wire::wire_operation_id_t operation{local.lifecycle_generation, 1};
    const auto source = requester.relocated_request_source (operation, 1);
    test.require (submitted && source && source->owner_id == lease->owner_id
                    && source->lease_generation == 11,
                  "Instance Spot request registration must retain its wire identity and lease");
    const std::vector<std::uint8_t> reply_bytes (4096, 9);
    auto reply_body = zlink::message_t::from (reply_bytes);
    const auto *reply_address = reply_body.data ();
    const auto replied = requester.complete_relocated_request (
      wire::reply_relay_t{operation,
                          1,
                          {1, 2},
                          1,
                          {},
                          1,
                          1,
                          wire_pb::REQUEST_TERMINAL_RESULT_OK,
                          wire::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
      wire::application_payload_t::from_service_frame ("spot-reply", "application/octet-stream",
                                                       std::move (reply_body)));
    bool has_infrastructure_reply = false;
    if (completed.wait_for (1s) == std::future_status::ready) {
        const auto [terminal, payload] = completed.get ();
        if (terminal == fw::runtime::foundation::operation_terminal_t::completed
            && payload.frame ()) {
            const auto *header = payload.reply_status ();
            has_infrastructure_reply =
              header && header->correlation == 1 && payload.application ()
              && payload.application ()->service_frame ()
              && payload.application ()->service_frame ()->data () == reply_address
              && payload.application ()->payload_bytes () == reply_bytes;
        }
    }
    test.require (replied && has_infrastructure_reply,
                  "relocated Instance Spot reply must complete the original callback");

    const auto reservation = await_task (requester.prepare_local_operation_async ());
    bool actor_keeps_application_payload = false;
    if (reservation) {
        using actor_completion_t = std::pair<fw::runtime::foundation::operation_terminal_t,
                                             fw::runtime::foundation::completion_payload_t>;
        std::promise<actor_completion_t> actor_completion;
        auto actor_completed = actor_completion.get_future ();
        const auto deadline = fw::runtime::foundation::operation_registry_t::clock_t::now () + 2s;
        const auto registered = requester.register_prepared_local_operation (
          *reservation, deadline,
          fw::runtime::foundation::completion_sink_t::with_reply (
            [&] (auto terminal, auto payload) {
                actor_completion.set_value ({terminal, std::move (payload)});
            }),
          fw::runtime::mesh_request_surface_t::actor);
        if (registered) {
            const auto &id = reservation->first;
            wire::reply_relay_t actor_relay;
            actor_relay.operation = {id.high, id.low};
            actor_relay.reply_route_id = id.low;
            const wire::application_payload_t actor_reply{
              "actor-reply", "application/octet-stream", {8, 9}};
            const auto actor_replied =
              requester.complete_relocated_request (actor_relay, actor_reply);
            if (actor_completed.wait_for (1s) == std::future_status::ready) {
                const auto [terminal, payload] = actor_completed.get ();
                if (terminal == fw::runtime::foundation::operation_terminal_t::completed
                    && payload.application ())
                    actor_keeps_application_payload =
                      payload.application ()->payload_bytes () == std::vector<std::uint8_t>{8, 9};
            }
            actor_keeps_application_payload = actor_replied && actor_keeps_application_payload;
        }
    }
    test.require (actor_keeps_application_payload,
                  "relocated Actor reply must keep the application payload completion format");
    requester.close ();
}
} // namespace

int main (int, char **)
{
    fw::completion_owner_t completion_owner;
    test_context_t test;
    test_instance_spot_request_identity (test);
    std::cerr << "instance-spot-request-identity failures=" << test.failures << '\n';
    return test.failures == 0 ? 0 : 1;
}
