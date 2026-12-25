/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/client_server/raw_client_server_owner.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "test_completion_poller_driver.hpp"
#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <vector>
#include <zlink/framework.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Sockets/message_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/socket_options.hpp>
#include <zlink_enum.h>

namespace
{
std::atomic_size_t flow_calls{0};
std::function<zlink_connect_result_t ()> replace_disconnect;
bool refuse_poller_modify = false;
}

extern "C" zlink_connect_result_t __real_zlink_disconnect_rid (void *, const zlink_routing_id_t *);
extern "C" zlink_connect_result_t __wrap_zlink_disconnect_rid (void *socket,
                                                               const zlink_routing_id_t *peer)
{
    if (replace_disconnect) {
        const auto result = replace_disconnect ();
        if (result != ZLINK_CONNECT_OK)
            return result;
    }
    return __real_zlink_disconnect_rid (socket, peer);
}

extern "C" zlink_config_result_t __real_zlink_poller_modify (void *, void *, short);
extern "C" zlink_config_result_t
__wrap_zlink_poller_modify (void *poller, void *socket, short events)
{
    if (refuse_poller_modify)
        return ZLINK_CONFIG_INTERNAL_ERROR;
    return __real_zlink_poller_modify (poller, socket, events);
}

extern "C" zlink_config_result_t
__real_zlink_socket_set_receive_flow_state (void *, zlink_receive_flow_state_t);
extern "C" zlink_config_result_t
__wrap_zlink_socket_set_receive_flow_state (void *socket, zlink_receive_flow_state_t state)
{
    ++flow_calls;
    return __real_zlink_socket_set_receive_flow_state (socket, state);
}

TEST (ClientReceivePressure, OnlyServerReceivesHostPressure)
{
    using namespace zlink::framework::runtime;
    application_job_queue_configuration_t configuration;
    configuration.effective_max_queued_application_jobs = 1;
    configuration.pause_threshold_percent = 100;
    auto jobs = std::make_shared<application_job_queue_t> (configuration);
    auto context = std::make_shared<zlink::context_t> ();
    auto failures = std::make_shared<runtime_failure_collector_t> ();
    client_server::raw_client_server_client_options_t options;
    options.client_routing_id = {'c'};
    options.channel_name = "pressure";
    options.runtime_failures = failures;
    client_server::raw_client_server_client_t client (options, context);
    flow_calls = 0;
    client.start ();
    client.connect_endpoint ("inproc://client-receive-pressure");
    auto permit = jobs->try_reserve_supply (
      zlink::framework::runtime::application_job_queue_t::source_kind_t::pausable);
    ASSERT_TRUE (permit);
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               jobs->snapshot ().pressure_state);
    permit->mark_queued (0);
    EXPECT_EQ (0u, flow_calls.load ());
    jobs->publish_pressure ();
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused,
               jobs->snapshot ().pressure_state);
    EXPECT_EQ (0u, flow_calls.load ());
    permit.reset ();
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               jobs->snapshot ().pressure_state);
    EXPECT_EQ (0u, flow_calls.load ());
    client.close ();

    client_server::raw_client_server_server_options_t server_options;
    server_options.descriptor.channel_name = "pressure";
    server_options.descriptor.server_routing_id = {'s'};
    server_options.descriptor.advertised_endpoint = "inproc://client-receive-pressure";
    server_options.application_jobs = jobs;
    server_options.runtime_failures = failures;
    client_server::raw_client_server_server_t server (server_options, context);
    flow_calls = 0;
    server.start ();
    EXPECT_EQ (1u, flow_calls.load ());
    permit = jobs->try_reserve_supply (
      zlink::framework::runtime::application_job_queue_t::source_kind_t::pausable);
    ASSERT_TRUE (permit);
    EXPECT_EQ (1u, flow_calls.load ());
    permit->mark_queued (0);
    EXPECT_EQ (1u, flow_calls.load ());
    jobs->publish_pressure ();
    EXPECT_EQ (2u, flow_calls.load ());
    permit.reset ();
    EXPECT_EQ (3u, flow_calls.load ());
    server.close ();
    mesh::raw_mesh_node_options_t mesh_options;
    mesh_options.descriptor.mesh_name = "pressure";
    mesh_options.descriptor.node_routing_id = {'n'};
    mesh_options.descriptor.lifecycle_generation = 1;
    mesh_options.descriptor.descriptor_revision = 1;
    mesh_options.descriptor.advertised_endpoint = "inproc://mesh-receive-pressure";
    mesh_options.application_jobs = jobs;
    mesh_options.runtime_failures = failures;
    mesh::raw_mesh_node_owner_t node (mesh_options, context);
    flow_calls = 0;
    node.start ();
    EXPECT_EQ (1u, flow_calls.load ());
    permit = jobs->try_reserve_supply (
      zlink::framework::runtime::application_job_queue_t::source_kind_t::pausable);
    ASSERT_TRUE (permit);
    EXPECT_EQ (1u, flow_calls.load ());
    permit->mark_queued (0);
    EXPECT_EQ (1u, flow_calls.load ());
    jobs->publish_pressure ();
    EXPECT_EQ (2u, flow_calls.load ());
    permit.reset ();
    EXPECT_EQ (3u, flow_calls.load ());
    node.close ();
}

namespace
{
using namespace std::chrono_literals;
namespace backend = zlink::framework::detail::backend;

zlink::framework::task_t<std::vector<zlink::message_t>>
await_reply (zlink::async_result_t<std::vector<zlink::message_t>> pending)
{
    co_return co_await std::move (pending);
}

// The Server socket of a ClientServer channel and two Clients with one request each.
class ClientServerRoutePort : public ::testing::Test
{
  protected:
    struct client_t
    {
        client_t (zlink::context_t &context, const std::string &endpoint, const char *rid) :
            dealer (context), completions (std::in_place, dealer)
        {
            dealer.options ().linger (0ms);
            dealer.set_routing_id (zlink::routing_id_t::from (std::string (rid)));
            dealer.connect (endpoint);
            auto message = zlink::message_t::from (std::string ("request"));
            pending.emplace (
              await_reply (dealer.request ().message (message).timeout (20s).async ().reply));
        }

        ~client_t ()
        {
            completions.reset ();
            dealer.close ();
        }

        zlink::dealer_socket_t dealer;
        std::optional<zlink::framework::test::completion_poller_driver_t> completions;
        std::optional<zlink::framework::task_t<std::vector<zlink::message_t>>> pending;
    };

    void SetUp () override
    {
        router.options ().linger (0ms);
        router.options ().send_timeout (0ms);
        router.bind ("tcp://127.0.0.1:*");
        port.emplace (router);
    }

    void TearDown () override
    {
        replace_disconnect = {};
        refuse_poller_modify = false;
        port->close ();
        router.close ();
    }

    std::optional<zlink::received_t> receive ()
    {
        zlink::received_t received;
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        while (std::chrono::steady_clock::now () < deadline) {
            const auto ready = port->poll (10ms);
            if (ready && port->receive_if_ready (received, *ready))
                return received;
        }
        return std::nullopt;
    }

    zlink::context_t context;
    zlink::router_socket_t router{context};
    std::optional<backend::raw_route_port_t> port;
};

// Core 1.34.2 may wait up to 10 s in the disconnect of a stalled Client (03-client-server-channel
// §5.4). Handler threads still have to send replies to the other Clients.
TEST_F (ClientServerRoutePort, RepliesOfOtherClientsGoOutWhileCoreWaitsInTheDisconnect)
{
    const auto endpoint = router.options ().last_endpoint ();
    client_t stalled (context, endpoint, "stalled");
    const auto stalled_request = receive ();
    ASSERT_TRUE (stalled_request);
    client_t other (context, endpoint, "other");
    const auto other_request = receive ();
    ASSERT_TRUE (other_request);

    std::promise<void> entered;
    std::promise<void> release;
    replace_disconnect = [&, released = release.get_future ().share ()] {
        entered.set_value ();
        released.wait ();
        return ZLINK_CONNECT_OK;
    };
    auto disconnecting = std::async (std::launch::async, [&] {
        return port->disconnect_route (*stalled_request->routing_id (),
                                       stalled_request->route_generation ());
    });
    const bool waiting = entered.get_future ().wait_for (5s) == std::future_status::ready;
    auto message = zlink::message_t::from (std::string ("reply"));
    std::exception_ptr error;
    auto replying = std::async (std::launch::async, [&] {
        return port->reply_with_outcome (*other_request->routing_id (),
                                         *other_request->reply_token (), message, error);
    });
    const bool went_out = replying.wait_for (5s) == std::future_status::ready;
    release.set_value ();
    EXPECT_TRUE (waiting);
    EXPECT_TRUE (went_out) << "the reply waited for the disconnect of another Client";
    EXPECT_EQ (backend::raw_reply_outcome_t::delivered, replying.get ());
    EXPECT_TRUE (disconnecting.get ());
    const auto arrived = other.pending->result_for (5s);
    ASSERT_TRUE (arrived && *arrived && arrived->value ().size () == 1);
    EXPECT_EQ ("reply", arrived->value ().front ().to_string ());
}

TEST_F (ClientServerRoutePort, DisconnectThatCoreRefusesIsNotTakenForAnEndedClient)
{
    client_t client (context, router.options ().last_endpoint (), "client");
    const auto request = receive ();
    ASSERT_TRUE (request);
    replace_disconnect = [] { return ZLINK_CONNECT_BUSY; };
    EXPECT_THROW (port->disconnect_route (*request->routing_id (), request->route_generation ()),
                  zlink::connect_error_t);
    replace_disconnect = {};
    EXPECT_TRUE (port->disconnect_route (*request->routing_id (), request->route_generation ()));
}

TEST_F (ClientServerRoutePort, PolloutChangeThatFailsIsReportedAndCanBeRepeated)
{
    refuse_poller_modify = true;
    EXPECT_FALSE (port->set_pollout_enabled (false));
    EXPECT_TRUE (port->set_pollout_enabled (true)) << "the earlier setting has to stay";
    refuse_poller_modify = false;
    EXPECT_TRUE (port->set_pollout_enabled (false));
}
} // namespace
