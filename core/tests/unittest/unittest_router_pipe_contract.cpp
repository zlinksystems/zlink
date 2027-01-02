/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"
#include "api/socket/socket_api_internal.hpp"
#include "core/command.hpp"
#include "core/ctx_physical_queue_registry.hpp"
#include "core/flow_state_frame.hpp"
#include "core/i_mailbox.hpp"
#include "core/object.hpp"
#include "core/pipe.hpp"
#include "protocol/wire.hpp"
#include "protocol/zmp_decoder.hpp"
#include "sockets/internal/dist.hpp"
#include "sockets/internal/lb.hpp"
#include "sockets/dealer/dealer.hpp"
#include "sockets/router/router.hpp"
#include "sockets/common/socket_runtime.hpp"

#include <unity.h>
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

void setUp ()
{
    setup_test_context ();
}

void tearDown ()
{
    teardown_test_context ();
}

namespace zlink
{
class session_termination_test_access_t
{
  public:
    static uint64_t out_generation (const pipe_t *pipe_)
    {
        return pipe_->_out_generation.load (std::memory_order_acquire);
    }
};

class routing_socket_test_access_t
{
  public:
    static void check_outbound_routes (routing_socket_base_t &router_,
                                       const std::vector<pipe_t *> &pipes_)
    {
        std::vector<blob_t> ids;
        for (unsigned int i = 0; i < 128; ++i) {
            const unsigned char bytes[] = {'r', 0, static_cast<unsigned char> (i)};
            ids.emplace_back (bytes, sizeof (bytes));
        }
        const unsigned char prefix[] = {'r', 0};
        const unsigned char longer[] = {'r', 0, 0, 0};
        const unsigned char different[] = {'r', 1, 0};
        ids.emplace_back (prefix, sizeof (prefix));
        ids.emplace_back (longer, sizeof (longer));
        ids.emplace_back (different, sizeof (different));
        ids.emplace_back ();

        TEST_ASSERT_EQUAL_UINT (ids.size () + 2, pipes_.size ());
        const routing_socket_base_t &const_router = router_;

        for (size_t i = 0; i < ids.size (); ++i) {
            TEST_ASSERT_FALSE (const_router.has_out_pipe (ids[i]));
            TEST_ASSERT_NULL (router_.lookup_out_pipe (ids[i]));
            router_.add_out_pipe (blob_t (ids[i].data (), ids[i].size ()), pipes_[i], false, 1);
        }

        for (size_t i = 0; i < ids.size (); ++i) {
            blob_t key (ids[i].data (), ids[i].size ());
            TEST_ASSERT_TRUE (const_router.has_out_pipe (key));
            const routing_socket_base_t::out_pipe_t *route = const_router.lookup_out_pipe (key);
            TEST_ASSERT_NOT_NULL (route);
            TEST_ASSERT_EQUAL_PTR (pipes_[i], route->pipe);
            TEST_ASSERT_EQUAL_PTR (route, router_.lookup_out_pipe (key));
            TEST_ASSERT_TRUE (route->active);
            TEST_ASSERT_FALSE (route->locally_initiated);
            TEST_ASSERT_EQUAL_UINT32 (1, route->weight);
        }
        TEST_ASSERT_EQUAL_UINT (ids.size (), router_._out_pipes.size ());
        TEST_ASSERT_EQUAL_UINT (ids.size (), router_._writable_weighted_out_pipes);

        // Rehash invalidates iterators, but the reverse pipe index must still
        // refer to the original nodes.
        router_._out_pipes.rehash (router_._out_pipes.bucket_count () * 2);

        for (size_t i = 0; i < ids.size (); i += 2) {
            router_.erase_out_pipe (pipes_[i]);
            TEST_ASSERT_FALSE (const_router.has_out_pipe (ids[i]));
            TEST_ASSERT_NULL (const_router.lookup_out_pipe (ids[i]));
        }
        for (size_t i = 1; i < ids.size (); i += 2) {
            const routing_socket_base_t::out_pipe_t *route = const_router.lookup_out_pipe (ids[i]);
            TEST_ASSERT_NOT_NULL (route);
            TEST_ASSERT_EQUAL_PTR (pipes_[i], route->pipe);
        }

        // Reconnect replaces an erased route with a fresh pipe and state.
        pipe_t *const replacement = pipes_[ids.size ()];
        router_.add_out_pipe (blob_t (ids[0].data (), ids[0].size ()), replacement, true, 42);
        router_.erase_out_pipe (pipes_[0]);
        const routing_socket_base_t::out_pipe_t *route = const_router.lookup_out_pipe (ids[0]);
        TEST_ASSERT_NOT_NULL (route);
        TEST_ASSERT_EQUAL_PTR (replacement, route->pipe);
        TEST_ASSERT_TRUE (route->active);
        TEST_ASSERT_TRUE (route->locally_initiated);
        TEST_ASSERT_EQUAL_UINT32 (42, route->weight);
        TEST_ASSERT_EQUAL_UINT (ids.size () / 2 + 1, router_._writable_weighted_out_pipes);

        router_.erase_out_pipe (replacement);
        TEST_ASSERT_NULL (const_router.lookup_out_pipe (ids[0]));

        // Exercise teardown when a reverse index entry is absent.
        TEST_ASSERT_EQUAL_UINT (1, router_._out_pipe_index.erase (pipes_[1]));
        for (size_t i = 1; i < ids.size (); i += 2)
            router_.erase_out_pipe (pipes_[i]);
        for (size_t i = 0; i < ids.size (); ++i) {
            TEST_ASSERT_FALSE (const_router.has_out_pipe (ids[i]));
            TEST_ASSERT_NULL (const_router.lookup_out_pipe (ids[i]));
        }
        TEST_ASSERT_TRUE (router_._out_pipes.empty ());
        TEST_ASSERT_TRUE (router_._out_pipe_index.empty ());
        TEST_ASSERT_FALSE (router_.has_writable_weighted_out_pipes ());
    }
};
}

namespace
{
class pipe_cleanup_sink_t : public zlink::i_pipe_events
{
  public:
    pipe_cleanup_sink_t () : terminated_count (0), write_activated_count (0) {}

    void read_activated (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void write_activated (zlink::pipe_t *) ZLINK_OVERRIDE
    {
        ++write_activated_count;
    }
    void hiccuped (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void pipe_peer_terminated (zlink::pipe_t *, bool) ZLINK_OVERRIDE {}
    void pipe_terminated (zlink::pipe_t *) ZLINK_OVERRIDE
    {
        ++terminated_count;
    }

    int terminated_count;
    int write_activated_count;
};

void *create_sync_socket (int type_)
{
    void *socket = zlink_socket (get_test_context (), static_cast<zlink_socket_type_t> (type_));
    TEST_ASSERT_NOT_NULL (socket);
    return socket;
}

void close_sync_socket (void *socket_)
{
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (socket_));
}

zlink_auto_hwm_budget_snapshot_t read_budget_snapshot ()
{
    zlink_auto_hwm_budget_snapshot_t snapshot;
    memset (&snapshot, 0, sizeof (snapshot));
    snapshot.abi_version = ZLINK_AUTO_HWM_BUDGET_SNAPSHOT_ABI_V1;
    snapshot.struct_size = sizeof (snapshot);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_ctx_get_auto_hwm_budget_snapshot (get_test_context (), &snapshot));
    return snapshot;
}
}

void process_socket_control_commands (void *socket_)
{
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (socket_, ZLINK_OPT_EVENTS, &events, &events_size));
}

void test_outbound_routing_id_table_contract ()
{
    void *router_handle = create_sync_socket (ZLINK_SOCKET_ROUTER);
    zlink::routing_socket_base_t *const router =
      static_cast<zlink::routing_socket_base_t *> (as_socket_handle (router_handle).socket);
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner =
      static_cast<zlink::object_t *> (as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t hwms[] = {1, 1};
    const bool conflate[] = {false, false};

    // Local pipe objects only: no socket connections, I/O or traffic.
    pipe_cleanup_sink_t cleanup_sink;
    std::vector<zlink::pipe_t *> pipes;
    for (size_t i = 0; i < 67; ++i) {
        zlink::pipe_t *pair[2];
        TEST_ASSERT_SUCCESS_ERRNO (zlink::pipepair (parents, pair, hwms, conflate));
        for (size_t j = 0; j < 2; ++j) {
            pair[j]->set_event_sink (&cleanup_sink);
            pipes.push_back (pair[j]);
        }
    }

    zlink::routing_socket_test_access_t::check_outbound_routes (*router, pipes);

    for (size_t i = 0; i < pipes.size (); ++i)
        pipes[i]->terminate (false);
    process_socket_control_commands (owner_handle);
    TEST_ASSERT_EQUAL_INT (pipes.size (), cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
    close_sync_socket (router_handle);
}

void test_peer_control_does_not_complete_open_application_multipart ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner = static_cast<zlink::object_t *> (
      as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t hwms[] = {4096, 4096};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    zlink::pipepair_options_t pipe_options;
    pipe_options.session_pipe = true;
    pipe_options.session_owner_index = 0;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate, pipe_options));
    pipes[0]->set_transport_pair (zlink::transport_lane_application, 17, 1);
    pipes[1]->set_transport_pair (zlink::transport_lane_application, 17, 1);
    pipes[0]->set_transport_lane_count (1);
    pipes[1]->set_transport_lane_count (1);
    pipes[0]->set_peer_socket_type (ZLINK_CORE_SOCKET_ROUTER);
    pipes[1]->set_peer_socket_type (ZLINK_CORE_SOCKET_DEALER);
    pipes[0]->set_max_message_bytes (12);

    pipe_cleanup_sink_t cleanup_sink;
    pipes[0]->set_event_sink (&cleanup_sink);
    pipes[1]->set_event_sink (&cleanup_sink);

    zlink::msg_t first;
    TEST_ASSERT_SUCCESS_ERRNO (first.init_size (6));
    memset (first.data (), 'a', first.size ());
    first.set_flags (zlink::msg_t::more);
    TEST_ASSERT_TRUE (pipes[0]->write (&first));

    TEST_ASSERT_TRUE (pipes[0]->write_flow_state_control_and_flush (
      zlink::flow_state::receive_flow_paused, 1));
    static const unsigned char weight_command[] = {
      'W', 'E', 'I', 'G', 'H', 'T', 0, 0, 0, 7};
    TEST_ASSERT_TRUE (pipes[0]->write_peer_weight_control_and_flush (7));
    TEST_ASSERT_TRUE (pipes[0]->write_flow_state_control_and_flush (
      zlink::flow_state::receive_flow_running, 2));

    const uint64_t control_bytes =
      2 * sizeof (zlink::msg_t) + sizeof (weight_command)
      + zlink::flow_state::frame_size;
    TEST_ASSERT_EQUAL_UINT64 (0, pipes[0]->get_msgs_written ());
    TEST_ASSERT_EQUAL_UINT64 (0, pipes[0]->get_bytes_written ());

    zlink::msg_t received;
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    // A terminal control must not move ypipe's commit boundary over an open
    // Application multipart. Neither the prefix nor WEIGHT is visible yet.
    TEST_ASSERT_FALSE (pipes[1]->check_read ());
    TEST_ASSERT_FALSE (pipes[1]->read (&received));
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    TEST_ASSERT_EQUAL_UINT64 (0, pipes[1]->get_msgs_read ());
    TEST_ASSERT_EQUAL_UINT64 (0, pipes[1]->get_bytes_read ());

    zlink::msg_t final;
    TEST_ASSERT_SUCCESS_ERRNO (final.init_size (6));
    memset (final.data (), 'b', final.size ());
    TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&final));

    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_TRUE ((received.flags () & zlink::msg_t::more) != 0);
    TEST_ASSERT_EQUAL_UINT64 (6, received.size ());
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    TEST_ASSERT_EQUAL_UINT64 (0, pipes[1]->get_msgs_read ());
    TEST_ASSERT_EQUAL_UINT64 (0, pipes[1]->get_bytes_read ());

    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_FALSE ((received.flags ()
                        & (zlink::msg_t::more | zlink::msg_t::command))
                       != 0);
    TEST_ASSERT_EQUAL_UINT64 (6, received.size ());
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    TEST_ASSERT_EQUAL_UINT64 (1, pipes[1]->get_msgs_read ());

    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_TRUE ((received.flags () & zlink::msg_t::command) != 0);
    TEST_ASSERT_EQUAL_MEMORY (
      weight_command, received.data (), sizeof (weight_command));
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());

    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    zlink::flow_state::frame_t flow_frame;
    TEST_ASSERT_EQUAL_INT (
      zlink::flow_state::decode_ok,
      zlink::flow_state::decode_frame (received, &flow_frame));
    TEST_ASSERT_EQUAL_UINT8 (zlink::flow_state::receive_flow_running,
                             flow_frame.state);
    TEST_ASSERT_EQUAL_UINT64 (2, flow_frame.epoch);
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    TEST_ASSERT_FALSE (pipes[1]->check_read ());

    const uint64_t application_bytes =
      2 * sizeof (zlink::msg_t) + first.size () + final.size ();
    TEST_ASSERT_EQUAL_UINT64 (3, pipes[0]->get_msgs_written ());
    TEST_ASSERT_EQUAL_UINT64 (
      control_bytes + application_bytes, pipes[0]->get_bytes_written ());
    TEST_ASSERT_EQUAL_UINT64 (3, pipes[1]->get_msgs_read ());
    TEST_ASSERT_EQUAL_UINT64 (
      control_bytes + application_bytes, pipes[1]->get_bytes_read ());

    // Rollback removes the unpublished Application prefix, then publishes the
    // deferred absolute control at a standalone boundary. A later fresh record
    // must not inherit any bytes or MORE state from the rolled-back prefix.
    zlink::msg_t rolled_back_prefix;
    TEST_ASSERT_SUCCESS_ERRNO (rolled_back_prefix.init_size (4));
    memset (rolled_back_prefix.data (), 'x', rolled_back_prefix.size ());
    rolled_back_prefix.set_flags (zlink::msg_t::more);
    TEST_ASSERT_TRUE (pipes[0]->write (&rolled_back_prefix));
    TEST_ASSERT_TRUE (pipes[0]->write_peer_weight_control_and_flush (9));
    TEST_ASSERT_FALSE (pipes[1]->check_read ());
    pipes[0]->rollback ();

    static const unsigned char rollback_weight_command[] = {
      'W', 'E', 'I', 'G', 'H', 'T', 0, 0, 0, 9};
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_TRUE ((received.flags () & zlink::msg_t::command) != 0);
    TEST_ASSERT_EQUAL_MEMORY (rollback_weight_command, received.data (),
                              sizeof (rollback_weight_command));
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());

    zlink::msg_t fresh;
    TEST_ASSERT_SUCCESS_ERRNO (fresh.init_size (3));
    memcpy (fresh.data (), "new", fresh.size ());
    TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&fresh));
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_FALSE ((received.flags ()
                        & (zlink::msg_t::more | zlink::msg_t::command))
                       != 0);
    TEST_ASSERT_EQUAL_MEMORY ("new", received.data (), fresh.size ());
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    TEST_ASSERT_FALSE (pipes[1]->check_read ());

    // MAXMSGSIZE is Application admission. A fixed, validated internal WEIGHT
    // still crosses the same session pipe when the Application limit is one.
    pipes[0]->set_max_message_bytes (1);
    TEST_ASSERT_TRUE (pipes[0]->write_peer_weight_control_and_flush (11));
    static const unsigned char small_limit_weight_command[] = {
      'W', 'E', 'I', 'G', 'H', 'T', 0, 0, 0, 11};
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_EQUAL_MEMORY (small_limit_weight_command, received.data (),
                              sizeof (small_limit_weight_command));
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());

    TEST_ASSERT_SUCCESS_ERRNO (first.close ());
    TEST_ASSERT_SUCCESS_ERRNO (final.close ());
    TEST_ASSERT_SUCCESS_ERRNO (rolled_back_prefix.close ());
    TEST_ASSERT_SUCCESS_ERRNO (fresh.close ());
    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events,
                        &events_size));
    TEST_ASSERT_EQUAL_INT (2, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

void test_connection_guarded_write_rejects_stale_generation ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner = static_cast<zlink::object_t *> (
      as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t hwms[] = {4096, 4096};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate));

    pipe_cleanup_sink_t cleanup_sink;
    pipes[0]->set_event_sink (&cleanup_sink);
    pipes[1]->set_event_sink (&cleanup_sink);
    pipes[0]->set_transport_connection_id (41);
    pipes[1]->set_transport_connection_id (41);

    zlink::msg_t payload;
    TEST_ASSERT_SUCCESS_ERRNO (payload.init_size (3));
    memcpy (payload.data (), "one", payload.size ());
    zlink::pipe_message_admission_t admission =
      zlink::pipe_message_admission_invalid;
    TEST_ASSERT_TRUE (pipes[0]->write_and_flush_if_transport_connection (
      &payload, 41, &admission));
    TEST_ASSERT_EQUAL_INT (zlink::pipe_message_admission_ready, admission);

    zlink::msg_t received;
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_EQUAL_MEMORY ("one", received.data (), received.size ());
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());

    pipes[1]->set_transport_connection_id (42);
    admission = zlink::pipe_message_admission_invalid;
    TEST_ASSERT_FALSE (pipes[0]->write_and_flush_if_transport_connection (
      &payload, 41, &admission));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_EQUAL_INT (zlink::pipe_message_admission_inactive, admission);
    TEST_ASSERT_FALSE (pipes[1]->check_read ());

    admission = zlink::pipe_message_admission_invalid;
    TEST_ASSERT_TRUE (pipes[0]->write_and_flush_if_transport_connection (
      &payload, 42, &admission));
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());

    pipes[1]->set_transport_connection_id (0);
    admission = zlink::pipe_message_admission_invalid;
    TEST_ASSERT_FALSE (pipes[0]->write_and_flush_if_transport_connection (
      &payload, 42, &admission));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_EQUAL_INT (zlink::pipe_message_admission_inactive, admission);
    TEST_ASSERT_FALSE (pipes[1]->check_read ());

    TEST_ASSERT_SUCCESS_ERRNO (payload.close ());
    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events,
                        &events_size));
    TEST_ASSERT_EQUAL_INT (2, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

void test_peer_control_slots_reject_non_dealer_router_pipe ()
{
    const int ordinary_peer_types[] = {
      ZLINK_CORE_SOCKET_PAIR, ZLINK_CORE_SOCKET_PUB,
      ZLINK_CORE_SOCKET_SUB,  ZLINK_CORE_SOCKET_XPUB,
      ZLINK_CORE_SOCKET_XSUB, ZLINK_CORE_SOCKET_STREAM};

    for (size_t session_index = 0; session_index != 2; ++session_index) {
        const bool session_pipe = session_index != 0;
        for (size_t type_index = 0;
             type_index
             != sizeof (ordinary_peer_types) / sizeof (ordinary_peer_types[0]);
             ++type_index) {
            void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
            zlink::object_t *owner = static_cast<zlink::object_t *> (
              as_socket_handle (owner_handle).socket);
            zlink::object_t *parents[] = {owner, owner};
            const uint64_t hwms[] = {4096, 4096};
            const bool conflates[] = {false, false};
            zlink::pipe_t *pipes[2];
            zlink::pipepair_options_t pipe_options;
            pipe_options.session_pipe = session_pipe;
            pipe_options.session_owner_index = session_pipe ? 0 : -1;
            TEST_ASSERT_SUCCESS_ERRNO (
              zlink::pipepair (parents, pipes, hwms, conflates, pipe_options));

            pipe_cleanup_sink_t cleanup_sink;
            pipes[0]->set_event_sink (&cleanup_sink);
            pipes[1]->set_event_sink (&cleanup_sink);

            // Even malformed future plumbing that assigns pair-like identity
            // to an ordinary socket must not enable D/R boundary controls.
            // Cover both network/session and inproc owner-command flush paths.
            pipes[0]->set_transport_pair (
              zlink::transport_lane_application, 23, 1);
            pipes[1]->set_transport_pair (
              zlink::transport_lane_application, 23, 1);
            pipes[0]->set_transport_lane_count (1);
            pipes[1]->set_transport_lane_count (1);
            pipes[0]->set_peer_socket_type (
              ordinary_peer_types[type_index]);
            pipes[1]->set_peer_socket_type (
              ordinary_peer_types[type_index]);

            zlink::msg_t first;
            TEST_ASSERT_SUCCESS_ERRNO (first.init_size (3));
            memcpy (first.data (), "ord", first.size ());
            first.set_flags (zlink::msg_t::more);
            TEST_ASSERT_TRUE (pipes[0]->write (&first));

            errno = 0;
            TEST_ASSERT_FALSE (
              pipes[0]->write_peer_weight_control_and_flush (100));
            TEST_ASSERT_EQUAL_INT (EINVAL, errno);
            errno = 0;
            TEST_ASSERT_FALSE (pipes[0]->write_flow_state_control_and_flush (
              zlink::flow_state::receive_flow_paused, 1));
            TEST_ASSERT_EQUAL_INT (EINVAL, errno);

            zlink::msg_t final;
            TEST_ASSERT_SUCCESS_ERRNO (final.init_size (3));
            memcpy (final.data (), "ary", final.size ());
            TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&final));

            zlink::msg_t received;
            TEST_ASSERT_SUCCESS_ERRNO (received.init ());
            TEST_ASSERT_TRUE (pipes[1]->read (&received));
            TEST_ASSERT_TRUE ((received.flags () & zlink::msg_t::more) != 0);
            TEST_ASSERT_FALSE (
              (received.flags () & zlink::msg_t::command) != 0);
            TEST_ASSERT_EQUAL_MEMORY ("ord", received.data (),
                                      received.size ());
            TEST_ASSERT_SUCCESS_ERRNO (received.close ());

            TEST_ASSERT_SUCCESS_ERRNO (received.init ());
            TEST_ASSERT_TRUE (pipes[1]->read (&received));
            TEST_ASSERT_FALSE (
              (received.flags () & (zlink::msg_t::more | zlink::msg_t::command))
              != 0);
            TEST_ASSERT_EQUAL_MEMORY ("ary", received.data (),
                                      received.size ());
            TEST_ASSERT_SUCCESS_ERRNO (received.close ());
            TEST_ASSERT_FALSE (pipes[1]->check_read ());
            TEST_ASSERT_EQUAL_UINT64 (1, pipes[0]->get_msgs_written ());

            TEST_ASSERT_SUCCESS_ERRNO (first.close ());
            TEST_ASSERT_SUCCESS_ERRNO (final.close ());
            pipes[0]->terminate (false);
            pipes[1]->terminate (false);
            int events = 0;
            size_t events_size = sizeof (events);
            TEST_ASSERT_SUCCESS_ERRNO (
              zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events,
                                &events_size));
            TEST_ASSERT_EQUAL_INT (2, cleanup_sink.terminated_count);
            close_sync_socket (owner_handle);
        }
    }
}

void test_weighted_lb_reactivation_keeps_configured_weight ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner = static_cast<zlink::object_t *> (
      as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t hwms[] = {1, 1};
    const bool conflate[] = {false, false};
    zlink::pipe_t *first_pair[2];
    zlink::pipe_t *second_pair[2];
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, first_pair, hwms, conflate));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, second_pair, hwms, conflate));

    pipe_cleanup_sink_t cleanup_sink;
    first_pair[0]->set_event_sink (&cleanup_sink);
    first_pair[1]->set_event_sink (&cleanup_sink);
    second_pair[0]->set_event_sink (&cleanup_sink);
    second_pair[1]->set_event_sink (&cleanup_sink);

    zlink::lb_t lb;
    lb.attach (first_pair[0]);
    lb.attach (second_pair[0]);
    lb.set_weight (first_pair[0], 25);
    lb.set_weight (second_pair[0], 100);

    zlink::msg_t message;
    TEST_ASSERT_SUCCESS_ERRNO (message.init_size (1));
    bool backpressured = false;
    for (int i = 0; i < 16; ++i) {
        if (lb.sendpipe (&message, NULL) != 0) {
            backpressured = true;
            break;
        }
    }
    TEST_ASSERT_TRUE (backpressured);

    // A failed write changes only writability. The configured routing policy
    // must remain available when the pipe reports fresh write credit.
    TEST_ASSERT_EQUAL_UINT32 (25, lb.weight (first_pair[0]));
    TEST_ASSERT_EQUAL_UINT32 (100, lb.weight (second_pair[0]));
    first_pair[0]->refresh_write_credit (1, first_pair[0]->get_bytes_written ());
    second_pair[0]->refresh_write_credit (1, second_pair[0]->get_bytes_written ());
    lb.activated (first_pair[0]);
    lb.activated (second_pair[0]);
    TEST_ASSERT_SUCCESS_ERRNO (lb.sendpipe (&message, NULL));

    TEST_ASSERT_SUCCESS_ERRNO (message.close ());
    lb.pipe_terminated (first_pair[0]);
    lb.pipe_terminated (second_pair[0]);

    // Removing a pipe from lb_t drops only the scheduler reference. Complete
    // the normal peer handshake so command references and both ypipes are
    // released by the same protocol used by runtime-owned pipes.
    first_pair[0]->terminate (false);
    first_pair[1]->terminate (false);
    second_pair[0]->terminate (false);
    second_pair[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events, &events_size));
    TEST_ASSERT_EQUAL_INT (4, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

void test_weight_zero_between_parts_preserves_selected_message ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner = static_cast<zlink::object_t *> (
      as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t hwms[] = {4096, 4096};
    const bool conflate[] = {false, false};
    zlink::pipe_t *first_pair[2];
    zlink::pipe_t *second_pair[2];
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, first_pair, hwms, conflate));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, second_pair, hwms, conflate));

    pipe_cleanup_sink_t cleanup_sink;
    first_pair[0]->set_event_sink (&cleanup_sink);
    first_pair[1]->set_event_sink (&cleanup_sink);
    second_pair[0]->set_event_sink (&cleanup_sink);
    second_pair[1]->set_event_sink (&cleanup_sink);

    zlink::lb_t lb;
    lb.attach (first_pair[0]);
    lb.attach (second_pair[0]);

    zlink::msg_t prefix;
    TEST_ASSERT_SUCCESS_ERRNO (prefix.init_size (1));
    *static_cast<unsigned char *> (prefix.data ()) = 0x41;
    prefix.set_flags (zlink::msg_t::more);
    zlink::pipe_t *selected = NULL;
    TEST_ASSERT_SUCCESS_ERRNO (lb.sendpipe (&prefix, &selected));
    TEST_ASSERT_NOT_NULL (selected);

    // The absolute policy change affects the next message. It must not turn
    // an already accepted prefix into a dropped/corrupt partial record.
    lb.set_weight (selected, 0);
    zlink::msg_t final;
    TEST_ASSERT_SUCCESS_ERRNO (final.init_size (1));
    *static_cast<unsigned char *> (final.data ()) = 0x42;
    zlink::pipe_t *final_selected = NULL;
    TEST_ASSERT_SUCCESS_ERRNO (lb.sendpipe (&final, &final_selected));
    TEST_ASSERT_EQUAL_PTR (selected, final_selected);

    zlink::pipe_t *selected_reader =
      selected == first_pair[0] ? first_pair[1] : second_pair[1];
    zlink::pipe_t *other_writer =
      selected == first_pair[0] ? second_pair[0] : first_pair[0];
    zlink::pipe_t *other_reader =
      selected == first_pair[0] ? second_pair[1] : first_pair[1];
    zlink::msg_t received;
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (selected_reader->read (&received));
    TEST_ASSERT_TRUE ((received.flags () & zlink::msg_t::more) != 0);
    TEST_ASSERT_EQUAL_UINT8 (
      0x41, *static_cast<unsigned char *> (received.data ()));
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (selected_reader->read (&received));
    TEST_ASSERT_FALSE ((received.flags () & zlink::msg_t::more) != 0);
    TEST_ASSERT_EQUAL_UINT8 (
      0x42, *static_cast<unsigned char *> (received.data ()));
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    TEST_ASSERT_FALSE (selected_reader->check_read ());

    zlink::msg_t next;
    TEST_ASSERT_SUCCESS_ERRNO (next.init_size (1));
    *static_cast<unsigned char *> (next.data ()) = 0x43;
    zlink::pipe_t *next_selected = NULL;
    TEST_ASSERT_SUCCESS_ERRNO (lb.sendpipe (&next, &next_selected));
    TEST_ASSERT_EQUAL_PTR (other_writer, next_selected);
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (other_reader->read (&received));
    TEST_ASSERT_EQUAL_UINT8 (
      0x43, *static_cast<unsigned char *> (received.data ()));
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());

    TEST_ASSERT_SUCCESS_ERRNO (prefix.close ());
    TEST_ASSERT_SUCCESS_ERRNO (final.close ());
    TEST_ASSERT_SUCCESS_ERRNO (next.close ());
    lb.pipe_terminated (first_pair[0]);
    lb.pipe_terminated (second_pair[0]);
    first_pair[0]->terminate (false);
    first_pair[1]->terminate (false);
    second_pair[0]->terminate (false);
    second_pair[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events, &events_size));
    TEST_ASSERT_EQUAL_INT (4, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

void test_single_pipe_lb_rolls_back_byte_hwm_rejected_multipart ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner = static_cast<zlink::object_t *> (
      as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t frame_bytes = sizeof (zlink::msg_t) + 1;
    const uint64_t hwms[] = {frame_bytes * 2, frame_bytes * 2};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate));

    pipe_cleanup_sink_t cleanup_sink;
    pipes[0]->set_event_sink (&cleanup_sink);
    pipes[1]->set_event_sink (&cleanup_sink);

    zlink::lb_t lb;
    lb.attach (pipes[0]);

    zlink::msg_t filler;
    TEST_ASSERT_SUCCESS_ERRNO (filler.init_size (1));
    *static_cast<unsigned char *> (filler.data ()) = 0x11;
    TEST_ASSERT_SUCCESS_ERRNO (lb.sendpipe (&filler, NULL));

    zlink::msg_t first_part;
    TEST_ASSERT_SUCCESS_ERRNO (first_part.init_size (1));
    *static_cast<unsigned char *> (first_part.data ()) = 0x22;
    first_part.set_flags (zlink::msg_t::more);
    TEST_ASSERT_SUCCESS_ERRNO (lb.sendpipe (&first_part, NULL));

    zlink::msg_t rejected_final;
    TEST_ASSERT_SUCCESS_ERRNO (rejected_final.init_size (1));
    *static_cast<unsigned char *> (rejected_final.data ()) = 0x33;
    TEST_ASSERT_EQUAL_INT (-2, lb.sendpipe (&rejected_final, NULL));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    lb.rollback ();

    zlink::msg_t received;
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_EQUAL_UINT8 (
      0x11, *static_cast<unsigned char *> (received.data ()));
    TEST_ASSERT_FALSE ((received.flags () & zlink::msg_t::more) != 0);
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());

    pipes[0]->refresh_write_credit (
      pipes[1]->get_msgs_read (), pipes[1]->get_bytes_read ());
    lb.activated (pipes[0]);

    zlink::msg_t after_failure;
    TEST_ASSERT_SUCCESS_ERRNO (after_failure.init_size (1));
    *static_cast<unsigned char *> (after_failure.data ()) = 0x44;
    TEST_ASSERT_SUCCESS_ERRNO (lb.sendpipe (&after_failure, NULL));

    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_EQUAL_UINT8 (
      0x44, *static_cast<unsigned char *> (received.data ()));
    TEST_ASSERT_FALSE ((received.flags () & zlink::msg_t::more) != 0);
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    TEST_ASSERT_FALSE (pipes[1]->check_read ());

    TEST_ASSERT_SUCCESS_ERRNO (filler.close ());
    TEST_ASSERT_SUCCESS_ERRNO (first_part.close ());
    TEST_ASSERT_SUCCESS_ERRNO (rejected_final.close ());
    TEST_ASSERT_SUCCESS_ERRNO (after_failure.close ());
    lb.pipe_terminated (pipes[0]);
    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events, &events_size));
    TEST_ASSERT_EQUAL_INT (2, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

void test_single_pipe_dist_rolls_back_byte_hwm_rejected_multipart ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner = static_cast<zlink::object_t *> (
      as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t frame_bytes = sizeof (zlink::msg_t) + 1;
    const uint64_t hwms[] = {frame_bytes * 2, frame_bytes * 2};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate));

    pipe_cleanup_sink_t cleanup_sink;
    pipes[0]->set_event_sink (&cleanup_sink);
    pipes[1]->set_event_sink (&cleanup_sink);

    zlink::dist_t dist;
    dist.attach (pipes[0]);

    zlink::msg_t filler;
    TEST_ASSERT_SUCCESS_ERRNO (filler.init_size (1));
    *static_cast<unsigned char *> (filler.data ()) = 0x11;
    TEST_ASSERT_SUCCESS_ERRNO (dist.send_to_all (&filler));
    const uint64_t committed_before_failure = pipes[0]->get_bytes_written ();

    zlink::msg_t first_part;
    TEST_ASSERT_SUCCESS_ERRNO (first_part.init_size (1));
    *static_cast<unsigned char *> (first_part.data ()) = 0x22;
    first_part.set_flags (zlink::msg_t::more);
    TEST_ASSERT_SUCCESS_ERRNO (dist.send_to_all (&first_part));

    zlink::msg_t rejected_final;
    TEST_ASSERT_SUCCESS_ERRNO (rejected_final.init_size (1));
    *static_cast<unsigned char *> (rejected_final.data ()) = 0x33;
    TEST_ASSERT_SUCCESS_ERRNO (dist.send_to_all (&rejected_final));
    TEST_ASSERT_EQUAL_UINT64 (
      committed_before_failure, pipes[0]->get_bytes_written ());

    zlink::msg_t received;
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_EQUAL_UINT8 (
      0x11, *static_cast<unsigned char *> (received.data ()));
    TEST_ASSERT_FALSE ((received.flags () & zlink::msg_t::more) != 0);
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    TEST_ASSERT_FALSE (pipes[1]->check_read ());

    pipes[0]->refresh_write_credit (
      pipes[1]->get_msgs_read (), pipes[1]->get_bytes_read ());
    dist.activated (pipes[0]);

    zlink::msg_t after_failure;
    TEST_ASSERT_SUCCESS_ERRNO (after_failure.init_size (1));
    *static_cast<unsigned char *> (after_failure.data ()) = 0x44;
    TEST_ASSERT_SUCCESS_ERRNO (dist.send_to_all (&after_failure));

    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_EQUAL_UINT8 (
      0x44, *static_cast<unsigned char *> (received.data ()));
    TEST_ASSERT_FALSE ((received.flags () & zlink::msg_t::more) != 0);
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    TEST_ASSERT_FALSE (pipes[1]->check_read ());

    TEST_ASSERT_SUCCESS_ERRNO (filler.close ());
    TEST_ASSERT_SUCCESS_ERRNO (first_part.close ());
    TEST_ASSERT_SUCCESS_ERRNO (rejected_final.close ());
    TEST_ASSERT_SUCCESS_ERRNO (after_failure.close ());
    dist.pipe_terminated (pipes[0]);
    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events, &events_size));
    TEST_ASSERT_EQUAL_INT (2, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

void test_pipe_rejects_multipart_before_partial_bytes_exceed_hwm ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner = static_cast<zlink::object_t *> (
      as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t frame_bytes = sizeof (zlink::msg_t) + 1;
    const uint64_t hwms[] = {frame_bytes * 3, frame_bytes * 3};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate));

    pipe_cleanup_sink_t cleanup_sink;
    pipes[0]->set_event_sink (&cleanup_sink);
    pipes[1]->set_event_sink (&cleanup_sink);

    zlink::msg_t filler;
    TEST_ASSERT_SUCCESS_ERRNO (filler.init_size (1));
    TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&filler));
    const uint64_t committed_before_failure = pipes[0]->get_bytes_written ();

    zlink::msg_t first_part;
    TEST_ASSERT_SUCCESS_ERRNO (first_part.init_size (1));
    first_part.set_flags (zlink::msg_t::more);
    TEST_ASSERT_TRUE (pipes[0]->write (&first_part));

    zlink::msg_t second_part;
    TEST_ASSERT_SUCCESS_ERRNO (second_part.init_size (1));
    second_part.set_flags (zlink::msg_t::more);
    TEST_ASSERT_TRUE (pipes[0]->write (&second_part));

    zlink::msg_t rejected_more;
    TEST_ASSERT_SUCCESS_ERRNO (rejected_more.init_size (1));
    rejected_more.set_flags (zlink::msg_t::more);
    TEST_ASSERT_FALSE (pipes[0]->write (&rejected_more));
    TEST_ASSERT_EQUAL_UINT64 (
      committed_before_failure, pipes[0]->get_bytes_written ());
    pipes[0]->rollback ();

    zlink::msg_t received;
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_FALSE ((received.flags () & zlink::msg_t::more) != 0);
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    TEST_ASSERT_FALSE (pipes[1]->check_read ());

    pipes[0]->refresh_write_credit (
      pipes[1]->get_msgs_read (), pipes[1]->get_bytes_read ());

    zlink::msg_t after_failure;
    TEST_ASSERT_SUCCESS_ERRNO (after_failure.init_size (1));
    TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&after_failure));
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_FALSE ((received.flags () & zlink::msg_t::more) != 0);
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    TEST_ASSERT_FALSE (pipes[1]->check_read ());

    TEST_ASSERT_SUCCESS_ERRNO (filler.close ());
    TEST_ASSERT_SUCCESS_ERRNO (first_part.close ());
    TEST_ASSERT_SUCCESS_ERRNO (second_part.close ());
    TEST_ASSERT_SUCCESS_ERRNO (rejected_more.close ());
    TEST_ASSERT_SUCCESS_ERRNO (after_failure.close ());
    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events, &events_size));
    TEST_ASSERT_EQUAL_INT (2, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

void test_empty_pipe_incomplete_multipart_stops_at_max_message_size ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner = static_cast<zlink::object_t *> (
      as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t frame_bytes = sizeof (zlink::msg_t) + 1;
    const uint64_t hwms[] = {frame_bytes * 3, frame_bytes * 3};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate));
    pipes[0]->set_max_message_bytes (3);

    pipe_cleanup_sink_t cleanup_sink;
    pipes[0]->set_event_sink (&cleanup_sink);
    pipes[1]->set_event_sink (&cleanup_sink);

    zlink::msg_t frames[4];
    for (size_t i = 0; i < 4; ++i) {
        TEST_ASSERT_SUCCESS_ERRNO (frames[i].init_size (1));
        frames[i].set_flags (zlink::msg_t::more);
    }
    TEST_ASSERT_TRUE (pipes[0]->write (&frames[0]));
    TEST_ASSERT_TRUE (pipes[0]->write (&frames[1]));
    TEST_ASSERT_TRUE (pipes[0]->write (&frames[2]));
    TEST_ASSERT_FALSE (pipes[0]->write (&frames[3]));
    TEST_ASSERT_EQUAL_INT (EMSGSIZE, errno);
    TEST_ASSERT_FALSE (pipes[1]->check_read ());
    pipes[0]->rollback ();

    for (size_t i = 0; i < 4; ++i)
        TEST_ASSERT_SUCCESS_ERRNO (frames[i].close ());
    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events, &events_size));
    TEST_ASSERT_EQUAL_INT (2, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

void test_empty_pipe_oversize_exception_applies_only_to_complete_message ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner = static_cast<zlink::object_t *> (
      as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t frame_bytes = sizeof (zlink::msg_t) + 1;
    const uint64_t hwms[] = {frame_bytes * 2, frame_bytes * 2};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate));
    pipes[0]->set_max_message_bytes (5);

    pipe_cleanup_sink_t cleanup_sink;
    pipes[0]->set_event_sink (&cleanup_sink);
    pipes[1]->set_event_sink (&cleanup_sink);

    zlink::msg_t frames[3];
    for (size_t i = 0; i < 3; ++i) {
        TEST_ASSERT_SUCCESS_ERRNO (frames[i].init_size (1));
        frames[i].set_flags (zlink::msg_t::more);
    }
    TEST_ASSERT_TRUE (pipes[0]->write (&frames[0]));
    TEST_ASSERT_TRUE (pipes[0]->write (&frames[1]));
    TEST_ASSERT_FALSE (pipes[0]->write (&frames[2]));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_FALSE (pipes[1]->check_read ());
    pipes[0]->rollback ();

    for (size_t i = 0; i < 3; ++i)
        TEST_ASSERT_SUCCESS_ERRNO (frames[i].close ());

    zlink::msg_t complete;
    TEST_ASSERT_SUCCESS_ERRNO (complete.init_size (5));
    TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&complete));
    zlink::msg_t received;
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_FALSE ((received.flags () & zlink::msg_t::more) != 0);
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    TEST_ASSERT_SUCCESS_ERRNO (complete.close ());

    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events, &events_size));
    TEST_ASSERT_EQUAL_INT (2, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

void test_owner_held_complete_record_uses_one_empty_pipe_exception ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::socket_base_t *socket = as_socket_handle (owner_handle).socket;
    zlink::object_t *owner = static_cast<zlink::object_t *> (socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t hwms[] = {16, 16};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (zlink::pipepair (parents, pipes, hwms, conflate));
    pipe_cleanup_sink_t cleanup_sink;
    pipes[0]->set_event_sink (&cleanup_sink);
    pipes[1]->set_event_sink (&cleanup_sink);

    {
        std::optional<zlink::socket_public_send_scope_t> scope;
        TEST_ASSERT_TRUE (socket->begin_complete_send_scope (&scope));
        TEST_ASSERT_TRUE (scope->acquired ());
        const size_t sizes[] = {6, 512, 512};
        zlink::msg_t parts[3];
        for (size_t i = 0; i < 3; ++i) {
            TEST_ASSERT_SUCCESS_ERRNO (parts[i].init_size (sizes[i]));
            memset (parts[i].data (), 'a' + static_cast<int> (i), sizes[i]);
            if (i != 2)
                parts[i].set_flags (zlink::msg_t::more);
        }
        // PAIR's prechecked subset still delegates oversize admission to
        // the generic path, which retains the complete-record scope.
        TEST_ASSERT_FALSE (pipes[0]->try_write_complete_record_and_flush (parts, 3));
        for (size_t i = 0; i < 3; ++i) {
            if (i != 2) {
                TEST_ASSERT_TRUE (
                  pipes[0]->write (&parts[i], NULL, zlink::pipe_write_complete_record));
                pipes[0]->flush ();
                TEST_ASSERT_FALSE (pipes[1]->check_read ());
            } else
                TEST_ASSERT_TRUE (
                  pipes[0]->write_and_flush (&parts[i], NULL, zlink::pipe_write_complete_record));
            TEST_ASSERT_SUCCESS_ERRNO (parts[i].init ());
        }
        zlink::msg_t second;
        TEST_ASSERT_SUCCESS_ERRNO (second.init_size (1024));
        second.set_flags (zlink::msg_t::more);
        TEST_ASSERT_FALSE (pipes[0]->write (&second, NULL, zlink::pipe_write_complete_record));
        TEST_ASSERT_SUCCESS_ERRNO (second.close ());
        for (size_t i = 0; i < 3; ++i) {
            zlink::msg_t received;
            TEST_ASSERT_SUCCESS_ERRNO (received.init ());
            TEST_ASSERT_TRUE (pipes[1]->read (&received));
            TEST_ASSERT_EQUAL_UINT64 (sizes[i], received.size ());
            TEST_ASSERT_EQUAL_INT (i != 2, (received.flags () & zlink::msg_t::more) != 0);
            TEST_ASSERT_EQUAL_INT ('a' + static_cast<int> (i),
                                   *static_cast<char *> (received.data ()));
            TEST_ASSERT_SUCCESS_ERRNO (received.close ());
        }
        TEST_ASSERT_FALSE (pipes[1]->check_read ());
    }

    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    process_socket_control_commands (owner_handle);
    TEST_ASSERT_EQUAL_INT (2, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

void test_complete_record_uses_empty_pipe_exception_once_earlier_record_is_read ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::socket_base_t *socket = as_socket_handle (owner_handle).socket;
    zlink::object_t *owner = static_cast<zlink::object_t *> (socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t hwms[] = {512, 512};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (zlink::pipepair (parents, pipes, hwms, conflate));
    pipe_cleanup_sink_t cleanup_sink;
    pipes[0]->set_event_sink (&cleanup_sink);
    pipes[1]->set_event_sink (&cleanup_sink);
    {
        std::optional<zlink::socket_public_send_scope_t> scope;
        TEST_ASSERT_TRUE (socket->begin_complete_send_scope (&scope));
        TEST_ASSERT_TRUE (scope->acquired ());
        zlink::msg_t queued;
        TEST_ASSERT_SUCCESS_ERRNO (queued.init_size (1));
        TEST_ASSERT_TRUE (
          pipes[0]->write_and_flush (&queued, NULL, zlink::pipe_write_complete_record));
        TEST_ASSERT_SUCCESS_ERRNO (queued.init ());
        zlink::msg_t prefix;
        TEST_ASSERT_SUCCESS_ERRNO (prefix.init_size (6));
        prefix.set_flags (zlink::msg_t::more);
        TEST_ASSERT_TRUE (pipes[0]->write (&prefix, NULL, zlink::pipe_write_complete_record));
        TEST_ASSERT_SUCCESS_ERRNO (prefix.init ());

        // The reader drains the previous record after this record started.
        zlink::msg_t received;
        TEST_ASSERT_SUCCESS_ERRNO (received.init ());
        TEST_ASSERT_TRUE (pipes[1]->read (&received));
        TEST_ASSERT_SUCCESS_ERRNO (received.close ());
        // Only this record is left, so its middle and final parts may exceed the HWM.
        zlink::msg_t middle;
        TEST_ASSERT_SUCCESS_ERRNO (middle.init_size (1024));
        middle.set_flags (zlink::msg_t::more);
        TEST_ASSERT_TRUE (pipes[0]->write (&middle, NULL, zlink::pipe_write_complete_record));
        TEST_ASSERT_SUCCESS_ERRNO (middle.init ());
        zlink::msg_t last;
        TEST_ASSERT_SUCCESS_ERRNO (last.init_size (1024));
        TEST_ASSERT_TRUE (
          pipes[0]->write_and_flush (&last, NULL, zlink::pipe_write_complete_record));
        TEST_ASSERT_SUCCESS_ERRNO (last.init ());

        // The next record waits until this one is read.
        zlink::msg_t next;
        TEST_ASSERT_SUCCESS_ERRNO (next.init_size (1));
        zlink::pipe_message_admission_t admission = zlink::pipe_message_admission_ready;
        TEST_ASSERT_FALSE (
          pipes[0]->write_and_flush (&next, &admission, zlink::pipe_write_complete_record));
        TEST_ASSERT_EQUAL_INT (zlink::pipe_message_admission_hwm_full, admission);
        TEST_ASSERT_SUCCESS_ERRNO (next.close ());
        const size_t sizes[] = {6, 1024, 1024};
        for (size_t i = 0; i < 3; ++i) {
            TEST_ASSERT_SUCCESS_ERRNO (received.init ());
            TEST_ASSERT_TRUE (pipes[1]->read (&received));
            TEST_ASSERT_EQUAL_UINT64 (sizes[i], received.size ());
            TEST_ASSERT_EQUAL_INT (i != 2, (received.flags () & zlink::msg_t::more) != 0);
            TEST_ASSERT_SUCCESS_ERRNO (received.close ());
        }
        TEST_ASSERT_FALSE (pipes[1]->check_read ());
    }
    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    process_socket_control_commands (owner_handle);
    TEST_ASSERT_EQUAL_INT (2, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

void test_drained_pipe_oversize_multipart_uses_fresh_peer_credit ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner = static_cast<zlink::object_t *> (
      as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t hwm = 4096;
    const uint64_t hwms[] = {hwm, hwm};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate));

    pipe_cleanup_sink_t cleanup_sink;
    pipes[0]->set_event_sink (&cleanup_sink);
    pipes[1]->set_event_sink (&cleanup_sink);

    //  Drain several small multipart messages without crossing the reader LWM.
    //  The completed-read snapshot is current, but no credit command updates the
    //  writer's cached value.
    for (size_t i = 0; i < 5; ++i) {
        zlink::msg_t first;
        zlink::msg_t final;
        TEST_ASSERT_SUCCESS_ERRNO (first.init_size (1));
        TEST_ASSERT_SUCCESS_ERRNO (final.init_size (1));
        first.set_flags (zlink::msg_t::more);
        TEST_ASSERT_TRUE (pipes[0]->write (&first));
        TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&final));

        zlink::msg_t received;
        TEST_ASSERT_SUCCESS_ERRNO (received.init ());
        TEST_ASSERT_TRUE (pipes[1]->read (&received));
        TEST_ASSERT_TRUE ((received.flags () & zlink::msg_t::more) != 0);
        TEST_ASSERT_SUCCESS_ERRNO (received.close ());
        TEST_ASSERT_SUCCESS_ERRNO (received.init ());
        TEST_ASSERT_TRUE (pipes[1]->read (&received));
        TEST_ASSERT_FALSE ((received.flags () & zlink::msg_t::more) != 0);
        TEST_ASSERT_SUCCESS_ERRNO (received.close ());
        TEST_ASSERT_FALSE (pipes[1]->check_read ());

        TEST_ASSERT_SUCCESS_ERRNO (first.close ());
        TEST_ASSERT_SUCCESS_ERRNO (final.close ());
    }

    zlink::msg_t first;
    zlink::msg_t oversize_final;
    TEST_ASSERT_SUCCESS_ERRNO (first.init_size (1));
    TEST_ASSERT_SUCCESS_ERRNO (oversize_final.init_size (hwm));
    first.set_flags (zlink::msg_t::more);
    TEST_ASSERT_TRUE (pipes[0]->write (&first));
    TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&oversize_final));

    zlink::msg_t received;
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_TRUE ((received.flags () & zlink::msg_t::more) != 0);
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_FALSE ((received.flags () & zlink::msg_t::more) != 0);
    TEST_ASSERT_EQUAL_UINT64 (hwm, received.size ());
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());

    TEST_ASSERT_SUCCESS_ERRNO (first.close ());
    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events, &events_size));
    TEST_ASSERT_EQUAL_INT (2, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

void test_physical_queue_snapshot_accounts_multipart_once ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner = static_cast<zlink::object_t *> (
      as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t hwms[] = {4096, 4096};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate));
    pipes[0]->set_transport_pair (zlink::transport_lane_application, 1, 1);
    pipes[1]->set_transport_pair (zlink::transport_lane_application, 1, 1);

    pipe_cleanup_sink_t cleanup_sink;
    pipes[0]->set_event_sink (&cleanup_sink);
    pipes[1]->set_event_sink (&cleanup_sink);

    zlink::msg_t first;
    TEST_ASSERT_SUCCESS_ERRNO (first.init_size (5));
    first.set_flags (zlink::msg_t::more);
    TEST_ASSERT_TRUE (pipes[0]->write (&first));
    const zlink_auto_hwm_budget_snapshot_t provisional = read_budget_snapshot ();
    TEST_ASSERT_GREATER_THAN_UINT64 (0,
                                     provisional.provisional_accounted_bytes);
    TEST_ASSERT_EQUAL_UINT64 (provisional.provisional_accounted_bytes,
                              provisional.current_accounted_bytes);
    pipes[0]->rollback ();
    const zlink_auto_hwm_budget_snapshot_t rolled_back = read_budget_snapshot ();
    TEST_ASSERT_EQUAL_UINT64 (0, rolled_back.provisional_accounted_bytes);
    TEST_ASSERT_EQUAL_UINT64 (0, rolled_back.current_accounted_bytes);
    TEST_ASSERT_TRUE (pipes[0]->write (&first));

    zlink::msg_t final;
    TEST_ASSERT_SUCCESS_ERRNO (final.init_size (7));
    TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&final));
    const zlink_auto_hwm_budget_snapshot_t committed = read_budget_snapshot ();
    TEST_ASSERT_EQUAL_UINT64 (0, committed.provisional_accounted_bytes);
    TEST_ASSERT_GREATER_THAN_UINT64 (provisional.current_accounted_bytes,
                                     committed.current_accounted_bytes);
    TEST_ASSERT_EQUAL_UINT64 (committed.current_accounted_bytes,
                              committed.core_queue_accounted_bytes);

    zlink::msg_t received;
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_TRUE ((received.flags () & zlink::msg_t::more) != 0);
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    const zlink_auto_hwm_budget_snapshot_t partial = read_budget_snapshot ();
    TEST_ASSERT_GREATER_THAN_UINT64 (0, partial.current_accounted_bytes);
    TEST_ASSERT_LESS_THAN_UINT64 (committed.current_accounted_bytes,
                                  partial.current_accounted_bytes);

    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_FALSE ((received.flags () & zlink::msg_t::more) != 0);
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    const zlink_auto_hwm_budget_snapshot_t drained = read_budget_snapshot ();
    TEST_ASSERT_EQUAL_UINT64 (0, drained.current_accounted_bytes);
    TEST_ASSERT_GREATER_THAN_UINT64 (0, drained.peak_accounted_bytes);

    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_ctx_reset_auto_hwm_budget_metrics (get_test_context ()));
    const zlink_auto_hwm_budget_snapshot_t reset = read_budget_snapshot ();
    TEST_ASSERT_EQUAL_UINT64 (0, reset.peak_accounted_bytes);

    TEST_ASSERT_SUCCESS_ERRNO (first.close ());
    TEST_ASSERT_SUCCESS_ERRNO (final.close ());
    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events, &events_size));
    TEST_ASSERT_EQUAL_INT (2, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

void test_physical_queue_deferred_shrink_applies_on_drain ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner = static_cast<zlink::object_t *> (
      as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t initial_hwm = 4096;
    const uint64_t hwms[] = {initial_hwm, initial_hwm};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate));
    pipes[0]->set_transport_pair (zlink::transport_lane_application, 1, 1);
    pipes[1]->set_transport_pair (zlink::transport_lane_application, 1, 1);

    pipe_cleanup_sink_t cleanup_sink;
    pipes[0]->set_event_sink (&cleanup_sink);
    pipes[1]->set_event_sink (&cleanup_sink);

    zlink::msg_t first;
    TEST_ASSERT_SUCCESS_ERRNO (first.init_size (256));
    TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&first));

    const uint64_t shrink_target = 64;
    pipes[0]->set_hwms (shrink_target, shrink_target);
    TEST_ASSERT_EQUAL_UINT64 (shrink_target, pipes[0]->planned_out_hwm ());
    TEST_ASSERT_EQUAL_UINT64 (initial_hwm, pipes[0]->applied_out_hwm ());

    zlink::msg_t blocked;
    TEST_ASSERT_SUCCESS_ERRNO (blocked.init_size (1));
    TEST_ASSERT_FALSE (pipes[0]->write_and_flush (&blocked));

    zlink::msg_t received;
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    TEST_ASSERT_EQUAL_UINT64 (shrink_target, pipes[0]->applied_out_hwm ());

    TEST_ASSERT_SUCCESS_ERRNO (blocked.close ());
    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events, &events_size));
    TEST_ASSERT_EQUAL_INT (2, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

void test_deferred_shrink_wakes_writer_at_planned_lwm ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner = static_cast<zlink::object_t *> (
      as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t frame_bytes = sizeof (zlink::msg_t) + 1;
    const uint64_t initial_hwm = frame_bytes * 8;
    const uint64_t shrink_target = frame_bytes * 4;
    const uint64_t hwms[] = {initial_hwm, initial_hwm};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate));

    pipe_cleanup_sink_t cleanup_sink;
    pipes[0]->set_event_sink (&cleanup_sink);
    pipes[1]->set_event_sink (&cleanup_sink);

    for (size_t i = 0; i != 8; ++i) {
        zlink::msg_t frame;
        TEST_ASSERT_SUCCESS_ERRNO (frame.init_size (1));
        TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&frame));
        TEST_ASSERT_SUCCESS_ERRNO (frame.close ());
    }
    TEST_ASSERT_EQUAL_UINT64 (initial_hwm, pipes[0]->get_bytes_written ());

    //  Shrink the direction's target to 4C while 8C is in flight (applied
    //  stays 8C until drained). Both endpoints share the physical queue's
    //  single-owner planned HWM (4C) and planned LWM (2C), so the writer stays
    //  blocked above 4C and wakes at 2C in flight (after 6 reads = 3 * 2C),
    //  whereas an applied-LWM cadence (4C) would not wake until frame 8.
    pipes[1]->set_hwms (shrink_target, initial_hwm);
    TEST_ASSERT_EQUAL_UINT64 (shrink_target, pipes[0]->planned_out_hwm ());
    TEST_ASSERT_EQUAL_UINT64 (initial_hwm, pipes[0]->applied_out_hwm ());
    TEST_ASSERT_EQUAL_UINT64 (shrink_target, pipes[1]->planned_in_hwm ());
    TEST_ASSERT_EQUAL_UINT64 (initial_hwm, pipes[1]->applied_in_hwm ());

    zlink::msg_t blocked;
    TEST_ASSERT_SUCCESS_ERRNO (blocked.init_size (1));
    TEST_ASSERT_FALSE (pipes[0]->write_and_flush (&blocked));

    for (size_t i = 0; i != 4; ++i) {
        zlink::msg_t received;
        TEST_ASSERT_SUCCESS_ERRNO (received.init ());
        TEST_ASSERT_TRUE (pipes[1]->read (&received));
        TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    }
    //  At 4 frames read, in_flight == 4C == shrink_target: applied converges
    //  to 4C, and the writer remains blocked because in_flight is not below 4C.
    process_socket_control_commands (owner_handle);
    TEST_ASSERT_EQUAL_UINT64 (shrink_target, pipes[0]->applied_out_hwm ());
    TEST_ASSERT_EQUAL_INT (0, cleanup_sink.write_activated_count);

    for (size_t i = 4; i != 6; ++i) {
        zlink::msg_t received;
        TEST_ASSERT_SUCCESS_ERRNO (received.init ());
        TEST_ASSERT_TRUE (pipes[1]->read (&received));
        TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    }
    //  Two more frame-charges reach planned LWM (2C) with two frames still in
    //  flight (in_flight == 2C < 4C), waking the writer without draining all 8.
    TEST_ASSERT_TRUE (pipes[1]->check_read ());
    process_socket_control_commands (owner_handle);
    TEST_ASSERT_EQUAL_INT (1, cleanup_sink.write_activated_count);

    TEST_ASSERT_SUCCESS_ERRNO (blocked.close ());
    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events, &events_size));
    TEST_ASSERT_EQUAL_INT (2, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

void test_prefetched_batch_tail_does_not_wake_blocked_writer_before_lwm ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner = static_cast<zlink::object_t *> (
      as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t frame_bytes = sizeof (zlink::msg_t) + 1;
    const uint64_t hwm = frame_bytes * 8;
    const uint64_t hwms[] = {hwm, hwm};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate));

    pipe_cleanup_sink_t cleanup_sink;
    pipes[0]->set_event_sink (&cleanup_sink);
    pipes[1]->set_event_sink (&cleanup_sink);

    // Prefetch the first published batch, then publish the rest of the HWM
    // window as a second batch. Reading the first frame reaches the prefetched
    // batch tail, but the pipe is not drained and credit is still below LWM.
    zlink::msg_t frame;
    TEST_ASSERT_SUCCESS_ERRNO (frame.init_size (1));
    TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&frame));
    TEST_ASSERT_SUCCESS_ERRNO (frame.close ());
    TEST_ASSERT_TRUE (pipes[1]->check_read ());

    for (size_t i = 1; i != 8; ++i) {
        TEST_ASSERT_SUCCESS_ERRNO (frame.init_size (1));
        TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&frame));
        TEST_ASSERT_SUCCESS_ERRNO (frame.close ());
    }

    zlink::msg_t blocked;
    TEST_ASSERT_SUCCESS_ERRNO (blocked.init_size (1));
    TEST_ASSERT_FALSE (pipes[0]->write_and_flush (&blocked));

    zlink::msg_t received;
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    process_socket_control_commands (owner_handle);
    TEST_ASSERT_EQUAL_INT (0, cleanup_sink.write_activated_count);

    // The fourth consumed frame reaches the normal LWM and produces exactly
    // one writer activation while the second published batch remains readable.
    for (size_t i = 1; i != 4; ++i) {
        TEST_ASSERT_SUCCESS_ERRNO (received.init ());
        TEST_ASSERT_TRUE (pipes[1]->read (&received));
        TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    }
    process_socket_control_commands (owner_handle);
    TEST_ASSERT_EQUAL_INT (1, cleanup_sink.write_activated_count);
    TEST_ASSERT_TRUE (pipes[1]->check_read ());

    TEST_ASSERT_SUCCESS_ERRNO (blocked.close ());
    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events, &events_size));
    TEST_ASSERT_EQUAL_INT (2, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

namespace
{
void read_credit_test_frame (void *reader_)
{
    zlink::pipe_t *reader = static_cast<zlink::pipe_t *> (reader_);
    zlink::msg_t received;
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (reader->read (&received));
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
}

void read_two_credit_test_frames (void *reader_)
{
    read_credit_test_frame (reader_);
    read_credit_test_frame (reader_);
}

enum credit_schedule_t
{
    credit_after_refusal,
    partial_credit_after_refusal,
    credit_before_recheck,
    credit_before_older_command,
    credit_after_hwm_increase
};

void run_size_credit_wait (credit_schedule_t schedule_)
{
    void *writer_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    void *reader_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *parents[] = {as_socket_handle (writer_handle).socket,
                                as_socket_handle (reader_handle).socket};
    const uint64_t hwm = 1048576;
    const uint64_t hwms[] = {hwm, hwm};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate));

    pipe_cleanup_sink_t sink;
    pipes[0]->set_event_sink (&sink);
    pipes[1]->set_event_sink (&sink);
    TEST_ASSERT_EQUAL_UINT64 (hwm, pipes[0]->planned_out_hwm ());

    const size_t payload_size = 65536;
    const bool partial_credit = schedule_ == partial_credit_after_refusal;
    for (size_t i = 0; i != 15 + (partial_credit ? 1u : 0u); ++i) {
        size_t size = payload_size;
        if (partial_credit && i == 0)
            size = 512 - sizeof (zlink::msg_t);
        if (partial_credit && i == 15)
            size -= 512;
        zlink::msg_t frame;
        TEST_ASSERT_SUCCESS_ERRNO (frame.init_size (size));
        TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&frame));
    }
    TEST_ASSERT_EQUAL_UINT64 (984000, pipes[0]->get_bytes_written ());
    TEST_ASSERT_EQUAL_UINT64 (0, pipes[1]->get_bytes_read ());

    zlink::msg_t blocked;
    TEST_ASSERT_SUCCESS_ERRNO (blocked.init_size (payload_size));
    const bool before_recheck = schedule_ == credit_before_recheck;
    if (before_recheck)
        zlink::test_set_pipe_credit_wait_hook (&read_credit_test_frame, pipes[1]);
    if (schedule_ == credit_before_older_command) {
        // The first returned frame queues a command; the second makes the
        // snapshot newer than that command. Fill the freed space before the
        // writer processes the old command.
        zlink::test_set_pipe_credit_wait_hook (&read_two_credit_test_frames,
                                               pipes[1]);
        const bool admitted_from_snapshot = pipes[0]->write_and_flush (&blocked);
        zlink::test_set_pipe_credit_wait_hook (NULL, NULL);
        TEST_ASSERT_TRUE (admitted_from_snapshot);
        TEST_ASSERT_SUCCESS_ERRNO (blocked.init_size (payload_size));
        TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&blocked));
        TEST_ASSERT_SUCCESS_ERRNO (blocked.init_size (payload_size));
    }
    const bool admitted = pipes[0]->write_and_flush (&blocked);
    const int admission_errno = errno;
    zlink::test_set_pipe_credit_wait_hook (NULL, NULL);
    TEST_ASSERT_EQUAL_INT (before_recheck, admitted);

    if (!before_recheck) {
        TEST_ASSERT_EQUAL_INT (EAGAIN, admission_errno);
        if (partial_credit) {
            read_credit_test_frame (pipes[1]);
            TEST_ASSERT_EQUAL_UINT64 (512, pipes[1]->get_bytes_read ());
            process_socket_control_commands (writer_handle);
            TEST_ASSERT_EQUAL_INT (0, sink.write_activated_count);
        }
        if (schedule_ == credit_before_older_command) {
            zlink::socket_base_t *writer_core =
              as_socket_handle (writer_handle).socket;
            zlink::command_t command;
            TEST_ASSERT_SUCCESS_ERRNO (writer_core->get_mailbox ()->recv (
              &command, 0));
            TEST_ASSERT_EQUAL_INT (zlink::command_t::activate_write,
                                   command.type);
            TEST_ASSERT_EQUAL_UINT64 (65600,
                                      command.args.activate_write.bytes_read);
            command.destination->process_command (command);
            TEST_ASSERT_EQUAL_INT (0, sink.write_activated_count);
            uint64_t cached_in_flight = 0;
            pipes[0]->test_flow_probe (NULL, NULL, NULL, NULL,
                                        &cached_in_flight);
            TEST_ASSERT_EQUAL_UINT64 (984000, cached_in_flight);
        }
        if (schedule_ == credit_after_hwm_increase) {
            pipes[0]->set_hwms (hwm, 1049600);
            TEST_ASSERT_EQUAL_UINT64 (1049600, pipes[0]->planned_out_hwm ());
            TEST_ASSERT_EQUAL_UINT64 (0, pipes[1]->get_bytes_read ());
        } else {
            read_credit_test_frame (pipes[1]);
            const uint64_t expected_credit =
              schedule_ == credit_before_older_command ? 3 * 65600
                : partial_credit ? 66112 : 65600;
            TEST_ASSERT_EQUAL_UINT64 (expected_credit,
                                      pipes[1]->get_bytes_read ());
        }
    } else {
        TEST_ASSERT_EQUAL_UINT64 (65600, pipes[1]->get_bytes_read ());
    }
    TEST_ASSERT_TRUE (pipes[1]->check_read ());
    process_socket_control_commands (writer_handle);
    const int activations = sink.write_activated_count;
    const bool resubmitted = !before_recheck && activations == 1
                             && pipes[0]->write_and_flush (&blocked);
    process_socket_control_commands (writer_handle);
    const int final_activations = sink.write_activated_count;

    if (!admitted && !resubmitted)
        TEST_ASSERT_SUCCESS_ERRNO (blocked.close ());
    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    process_socket_control_commands (reader_handle);
    process_socket_control_commands (writer_handle);
    process_socket_control_commands (reader_handle);
    TEST_ASSERT_EQUAL_INT (2, sink.terminated_count);
    close_sync_socket (reader_handle);
    close_sync_socket (writer_handle);

    TEST_ASSERT_EQUAL_INT (before_recheck ? 0 : 1, activations);
    TEST_ASSERT_EQUAL_INT (activations, final_activations);
    if (!before_recheck) {
        TEST_ASSERT_TRUE (resubmitted);
    }
}
}

void test_size_credit_wait_wakes_below_lwm ()
{
    run_size_credit_wait (credit_after_refusal);
}

void test_size_credit_wait_ignores_insufficient_credit ()
{
    run_size_credit_wait (partial_credit_after_refusal);
}

void test_size_credit_wait_rechecks_after_arming ()
{
    run_size_credit_wait (credit_before_recheck);
}

void test_size_credit_wait_survives_an_older_command ()
{
    run_size_credit_wait (credit_before_older_command);
}

void test_size_credit_wait_rechecks_hwm_increase ()
{
    run_size_credit_wait (credit_after_hwm_increase);
}

void test_size_credit_wait_shrink_blocks_premature_reader_activate_write ()
{
    void *writer_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    void *reader_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *parents[] = {as_socket_handle (writer_handle).socket,
                                  as_socket_handle (reader_handle).socket};
    const uint64_t hwm = 1048576;
    const uint64_t shrunk_hwm = 524288;
    const uint64_t hwms[] = {hwm, hwm};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (zlink::pipepair (parents, pipes, hwms, conflate));

    pipe_cleanup_sink_t sink;
    pipes[0]->set_event_sink (&sink);
    pipes[1]->set_event_sink (&sink);

    const size_t payload_size = 65536;
    for (size_t i = 0; i != 15; ++i) {
        zlink::msg_t frame;
        TEST_ASSERT_SUCCESS_ERRNO (frame.init_size (payload_size));
        TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&frame));
    }

    zlink::msg_t blocked;
    TEST_ASSERT_SUCCESS_ERRNO (blocked.init_size (payload_size));
    TEST_ASSERT_FALSE (pipes[0]->write_and_flush (&blocked));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);

    // Reader frees one frame (65,600 B >= old required 1,024 B) and queues
    // activate_write(bytes_read = 65,600) ahead of the HWM shrink command.
    read_credit_test_frame (pipes[1]);
    pipes[0]->set_hwms (hwm, shrunk_hwm);
    TEST_ASSERT_EQUAL_UINT64 (shrunk_hwm, pipes[0]->planned_out_hwm ());

    process_socket_control_commands (writer_handle);
    const int wakes_above_shrunk_hwm = sink.write_activated_count;

    // Drain 8 more frames (total 9 * 65,600 = 590,400 B >= new required
    // 525,312 B) so in-flight + 65,600 fits within shrunk_hwm.
    for (size_t i = 0; i != 8; ++i)
        read_credit_test_frame (pipes[1]);
    process_socket_control_commands (writer_handle);
    const int wakes_after_drain = sink.write_activated_count;
    const bool resubmitted = wakes_after_drain == 1 && pipes[0]->write_and_flush (&blocked);
    if (!resubmitted)
        TEST_ASSERT_SUCCESS_ERRNO (blocked.close ());

    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    process_socket_control_commands (reader_handle);
    process_socket_control_commands (writer_handle);
    process_socket_control_commands (reader_handle);
    TEST_ASSERT_EQUAL_INT (2, sink.terminated_count);
    close_sync_socket (reader_handle);
    close_sync_socket (writer_handle);

    TEST_ASSERT_EQUAL_INT (0, wakes_above_shrunk_hwm);
    TEST_ASSERT_EQUAL_INT (1, wakes_after_drain);
    TEST_ASSERT_TRUE (resubmitted);
}

namespace
{
struct hwm_hook_ctx_t
{
    zlink::pipe_t *writer;
    zlink::pipe_t *reader;
    uint64_t in_hwm;
    uint64_t new_out_hwm;
    bool read_one_frame;
};

void change_hwm_in_credit_wait_hook (void *arg_)
{
    hwm_hook_ctx_t *const ctx = static_cast<hwm_hook_ctx_t *> (arg_);
    ctx->writer->set_hwms (ctx->in_hwm, ctx->new_out_hwm);
    if (ctx->read_one_frame)
        read_credit_test_frame (ctx->reader);
}
}

void test_size_credit_wait_rechecks_hwm_change_in_arm_hook ()
{
    for (int mode = 0; mode != 2; ++mode) {
        const bool grow_mode = mode == 0;
        void *writer_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
        void *reader_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
        zlink::object_t *parents[] = {as_socket_handle (writer_handle).socket,
                                      as_socket_handle (reader_handle).socket};
        const uint64_t hwm = 1048576;
        const uint64_t hwms[] = {hwm, hwm};
        const bool conflate[] = {false, false};
        zlink::pipe_t *pipes[2];
        TEST_ASSERT_SUCCESS_ERRNO (zlink::pipepair (parents, pipes, hwms, conflate));

        pipe_cleanup_sink_t sink;
        pipes[0]->set_event_sink (&sink);
        pipes[1]->set_event_sink (&sink);

        const size_t payload_size = 65536;
        for (size_t i = 0; i != 15; ++i) {
            zlink::msg_t frame;
            TEST_ASSERT_SUCCESS_ERRNO (frame.init_size (payload_size));
            TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&frame));
        }

        hwm_hook_ctx_t hook_ctx = {pipes[0], pipes[1], hwm, grow_mode ? 1049600ull : 524288ull,
                                   !grow_mode};
        zlink::test_set_pipe_credit_wait_hook (&change_hwm_in_credit_wait_hook, &hook_ctx);
        zlink::msg_t frame;
        TEST_ASSERT_SUCCESS_ERRNO (frame.init_size (payload_size));
        const bool admitted = pipes[0]->write_and_flush (&frame);
        const int admission_errno = errno;
        zlink::test_set_pipe_credit_wait_hook (NULL, NULL);
        if (!admitted)
            TEST_ASSERT_SUCCESS_ERRNO (frame.close ());

        process_socket_control_commands (writer_handle);
        const int wakes = sink.write_activated_count;

        pipes[0]->terminate (false);
        pipes[1]->terminate (false);
        process_socket_control_commands (reader_handle);
        process_socket_control_commands (writer_handle);
        process_socket_control_commands (reader_handle);
        TEST_ASSERT_EQUAL_INT (2, sink.terminated_count);
        close_sync_socket (reader_handle);
        close_sync_socket (writer_handle);

        if (grow_mode) {
            TEST_ASSERT_TRUE (admitted);
        } else {
            TEST_ASSERT_FALSE (admitted);
            TEST_ASSERT_EQUAL_INT (EAGAIN, admission_errno);
            TEST_ASSERT_EQUAL_INT (0, wakes);
        }
    }
}

namespace
{
bool submit_two_part_record (zlink::pipe_t *writer_, size_t first_size_, size_t final_size_,
                             zlink::pipe_write_mode_t mode_, zlink::pipe_t *read_between_ = NULL)
{
    zlink::msg_t parts[2];
    TEST_ASSERT_SUCCESS_ERRNO (parts[0].init_size (first_size_));
    parts[0].set_flags (zlink::msg_t::more);
    TEST_ASSERT_SUCCESS_ERRNO (parts[1].init_size (final_size_));
    const bool first_written = writer_->write (&parts[0], NULL, mode_);
    if (read_between_)
        read_credit_test_frame (read_between_);
    const bool written = first_written && writer_->write_and_flush (&parts[1], NULL, mode_);
    if (!written) {
        const int submit_errno = errno;
        writer_->rollback ();
        if (!first_written)
            TEST_ASSERT_SUCCESS_ERRNO (parts[0].close ());
        TEST_ASSERT_SUCCESS_ERRNO (parts[1].close ());
        errno = submit_errno;
    }
    return written;
}

enum drain_point_t
{
    drain_between_parts,
    drain_before_wait,
    drain_after_refusal
};

struct drained_record_case_t
{
    size_t first_size;
    size_t final_size;
    zlink::pipe_write_mode_t mode;
    drain_point_t drain;
    bool admitted;
};

//  A record larger than the HWM starts while an earlier record is still queued.
//  A reader that takes the earlier record before it can observe the writer's
//  wait sends no wake, and nothing is left to read after that.
void run_oversize_record_after_drain (const drained_record_case_t &case_)
{
    void *writer_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    void *reader_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *parents[] = {as_socket_handle (writer_handle).socket,
                                  as_socket_handle (reader_handle).socket};
    const uint64_t hwm = 65536;
    const uint64_t hwms[] = {hwm, hwm};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (zlink::pipepair (parents, pipes, hwms, conflate));

    pipe_cleanup_sink_t sink;
    pipes[0]->set_event_sink (&sink);
    pipes[1]->set_event_sink (&sink);

    zlink::msg_t queued;
    TEST_ASSERT_SUCCESS_ERRNO (queued.init_size (16));
    TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&queued));

    if (case_.drain == drain_before_wait)
        zlink::test_set_pipe_before_credit_wait_hook (&read_credit_test_frame, pipes[1]);
    const bool admitted =
      submit_two_part_record (pipes[0], case_.first_size, case_.final_size, case_.mode,
                              case_.drain == drain_between_parts ? pipes[1] : NULL);
    const int admission_errno = errno;
    zlink::test_set_pipe_before_credit_wait_hook (NULL, NULL);
    if (case_.drain == drain_after_refusal)
        read_credit_test_frame (pipes[1]);
    process_socket_control_commands (writer_handle);
    const int wakes = sink.write_activated_count;

    // Whatever became of the large record, a drained pipe takes a small one.
    bool resubmitted = false;
    if (admitted) {
        read_two_credit_test_frames (pipes[1]);
        process_socket_control_commands (writer_handle);
    } else if (case_.mode == zlink::pipe_write_complete_record) {
        resubmitted =
          submit_two_part_record (pipes[0], case_.first_size, case_.final_size, case_.mode);
        if (resubmitted) {
            read_two_credit_test_frames (pipes[1]);
            process_socket_control_commands (writer_handle);
        }
    }
    zlink::msg_t later;
    TEST_ASSERT_SUCCESS_ERRNO (later.init_size (16));
    const bool later_admitted = pipes[0]->write_and_flush (&later);
    if (!later_admitted)
        TEST_ASSERT_SUCCESS_ERRNO (later.close ());

    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    process_socket_control_commands (reader_handle);
    process_socket_control_commands (writer_handle);
    process_socket_control_commands (reader_handle);
    TEST_ASSERT_EQUAL_INT (2, sink.terminated_count);
    close_sync_socket (reader_handle);
    close_sync_socket (writer_handle);

    TEST_ASSERT_TRUE (later_admitted);
    TEST_ASSERT_EQUAL_INT (case_.admitted, admitted);
    if (!admitted) {
        TEST_ASSERT_EQUAL_INT (EAGAIN, admission_errno);
        TEST_ASSERT_EQUAL_INT (case_.drain == drain_after_refusal ? 1 : 0, wakes);
        TEST_ASSERT_EQUAL_INT (case_.mode == zlink::pipe_write_complete_record, resubmitted);
    }
}
}

void test_oversize_final_part_is_admitted_when_the_pipe_drains_between_parts ()
{
    const drained_record_case_t drained = {100, 98304, zlink::pipe_write_complete_record,
                                           drain_between_parts, true};
    run_oversize_record_after_drain (drained);
}

void test_oversize_final_part_is_admitted_when_the_pipe_drains_before_the_wait ()
{
    const drained_record_case_t drained = {100, 98304, zlink::pipe_write_complete_record,
                                           drain_before_wait, true};
    run_oversize_record_after_drain (drained);
}

void test_oversize_first_part_is_admitted_when_the_pipe_drains_before_the_wait ()
{
    const drained_record_case_t drained = {98304, 100, zlink::pipe_write_complete_record,
                                           drain_before_wait, true};
    run_oversize_record_after_drain (drained);
}

void test_oversize_final_part_wakes_when_the_pipe_drains_later ()
{
    const drained_record_case_t drained = {100, 98304, zlink::pipe_write_complete_record,
                                           drain_after_refusal, false};
    run_oversize_record_after_drain (drained);
}

void test_refused_incremental_part_keeps_a_drained_pipe_writable ()
{
    const drained_record_case_t drained = {98304, 100, zlink::pipe_write_incremental,
                                           drain_before_wait, false};
    run_oversize_record_after_drain (drained);
}

void test_completion_pipe_does_not_apply_hwm_admission ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner = static_cast<zlink::object_t *> (
      as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t configured_hwm = 64u * 1024u;
    const uint64_t hwms[] = {configured_hwm, configured_hwm};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    zlink::pipepair_options_t pipe_options;
    pipe_options.lane = zlink::transport_lane_completion;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate, pipe_options));
    pipes[0]->set_transport_pair (zlink::transport_lane_completion, 1, 1);
    pipes[1]->set_transport_pair (zlink::transport_lane_completion, 1, 1);
    pipes[0]->set_hwms (configured_hwm, configured_hwm);

    pipe_cleanup_sink_t cleanup_sink;
    pipes[0]->set_event_sink (&cleanup_sink);
    pipes[1]->set_event_sink (&cleanup_sink);

    size_t admitted = 0;
    for (; admitted < 8; ++admitted) {
        zlink::msg_t frame;
        TEST_ASSERT_SUCCESS_ERRNO (frame.init_size (64u * 1024u));
        const bool written = pipes[0]->write_and_flush (&frame);
        if (!written) {
            TEST_ASSERT_SUCCESS_ERRNO (frame.close ());
            break;
        }
    }
    TEST_ASSERT_EQUAL_UINT64 (8, admitted);

    for (size_t i = 0; i < admitted; ++i) {
        zlink::msg_t received;
        TEST_ASSERT_SUCCESS_ERRNO (received.init ());
        TEST_ASSERT_TRUE (pipes[1]->read (&received));
        TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    }

    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events, &events_size));
    TEST_ASSERT_EQUAL_INT (2, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

void test_session_completion_control_balances_registry_charge ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner = static_cast<zlink::object_t *> (
      as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t hwms[] = {0, 0};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    zlink::pipepair_options_t pipe_options;
    pipe_options.session_pipe = true;
    pipe_options.lane = zlink::transport_lane_completion;
    pipe_options.queue_class = zlink::physical_queue_class_completion;
    pipe_options.session_owner_index = 0;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate, pipe_options));
    pipes[0]->set_transport_pair (zlink::transport_lane_completion, 1, 1);
    pipes[1]->set_transport_pair (zlink::transport_lane_completion, 1, 1);
    pipes[0]->set_transport_lane_count (2);
    pipes[1]->set_transport_lane_count (2);
    pipes[0]->set_peer_socket_type (ZLINK_CORE_SOCKET_ROUTER);
    pipes[1]->set_peer_socket_type (ZLINK_CORE_SOCKET_ROUTER);

    pipe_cleanup_sink_t cleanup_sink;
    pipes[0]->set_event_sink (&cleanup_sink);
    pipes[1]->set_event_sink (&cleanup_sink);

    const bool control_written =
      pipes[0]->write_flow_state_control_and_flush (
        zlink::flow_state::receive_flow_paused, 1);
    const uint64_t expected_charge =
      sizeof (zlink::msg_t) + zlink::flow_state::frame_size;
    const zlink_auto_hwm_budget_snapshot_t queued = read_budget_snapshot ();

    zlink::msg_t received;
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    const bool frame_received = pipes[1]->read (&received);
    zlink::flow_state::frame_t flow_frame;
    const zlink::flow_state::decode_result_t decode_result =
      frame_received
        ? zlink::flow_state::decode_frame (received, &flow_frame)
        : zlink::flow_state::decode_not_flow_frame;
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());

    const zlink_auto_hwm_budget_snapshot_t drained = read_budget_snapshot ();

    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    const int events_rc =
      zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events, &events_size);
    const int terminated_count = cleanup_sink.terminated_count;
    close_sync_socket (owner_handle);

    TEST_ASSERT_TRUE (control_written);
    TEST_ASSERT_EQUAL_UINT64 (
      expected_charge, queued.completion_current_accounted_bytes);
    TEST_ASSERT_EQUAL_UINT64 (1, queued.completion_pending_message_count);
    TEST_ASSERT_TRUE (frame_received);
    TEST_ASSERT_EQUAL_INT (zlink::flow_state::decode_ok, decode_result);
    TEST_ASSERT_EQUAL_UINT8 (zlink::flow_state::receive_flow_paused,
                             flow_frame.state);
    TEST_ASSERT_EQUAL_UINT64 (1, flow_frame.epoch);
    TEST_ASSERT_EQUAL_UINT64 (0,
                              drained.completion_current_accounted_bytes);
    TEST_ASSERT_EQUAL_UINT64 (0, drained.completion_pending_message_count);
    TEST_ASSERT_EQUAL_INT (0, events_rc);
    TEST_ASSERT_EQUAL_INT (2, terminated_count);
}

void test_conflate_replacement_releases_physical_queue_charge ()
{
    void *owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *owner = static_cast<zlink::object_t *> (
      as_socket_handle (owner_handle).socket);
    zlink::object_t *parents[] = {owner, owner};
    const uint64_t hwms[] = {0, 0};
    const bool conflate[] = {true, true};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate));
    pipes[0]->set_transport_pair (zlink::transport_lane_application, 1, 1);
    pipes[1]->set_transport_pair (zlink::transport_lane_application, 1, 1);

    pipe_cleanup_sink_t cleanup_sink;
    pipes[0]->set_event_sink (&cleanup_sink);
    pipes[1]->set_event_sink (&cleanup_sink);

    zlink::msg_t first;
    TEST_ASSERT_SUCCESS_ERRNO (first.init_size (5));
    TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&first));
    const uint64_t first_accounted =
      read_budget_snapshot ().current_accounted_bytes;
    TEST_ASSERT_GREATER_THAN_UINT64 (0, first_accounted);

    zlink::msg_t replacement;
    TEST_ASSERT_SUCCESS_ERRNO (replacement.init_size (19));
    TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&replacement));
    const uint64_t replacement_accounted =
      read_budget_snapshot ().current_accounted_bytes;
    TEST_ASSERT_GREATER_THAN_UINT64 (first_accounted, replacement_accounted);
    TEST_ASSERT_EQUAL_UINT64 (sizeof (zlink::msg_t) + 19,
                              replacement_accounted);

    zlink::msg_t received;
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_EQUAL_UINT64 (19, received.size ());
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    TEST_ASSERT_EQUAL_UINT64 (0,
                              read_budget_snapshot ().current_accounted_bytes);

    TEST_ASSERT_SUCCESS_ERRNO (first.close ());
    TEST_ASSERT_SUCCESS_ERRNO (replacement.close ());
    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (owner_handle, ZLINK_OPT_EVENTS, &events, &events_size));
    TEST_ASSERT_EQUAL_INT (2, cleanup_sink.terminated_count);
    close_sync_socket (owner_handle);
}

namespace
{
const uint64_t weighted_selection_hwm = 64u * 1024u * 1024u;

//  Owns the pipe pairs a weighted-selection scenario attaches to lb_t and
//  performs the peer handshake teardown the runtime would normally drive.
class weighted_selection_harness_t
{
  public:
    weighted_selection_harness_t () : _owner_handle (create_sync_socket (ZLINK_SOCKET_PAIR)) {}

    zlink::pipe_t *add_peer (zlink::lb_t &lb_,
                             const char *routing_id_,
                             uint32_t weight_,
                             uint64_t hwm_ = weighted_selection_hwm)
    {
        zlink::object_t *owner = static_cast<zlink::object_t *> (
          as_socket_handle (_owner_handle).socket);
        zlink::object_t *parents[] = {owner, owner};
        const uint64_t hwms[] = {hwm_, hwm_};
        const bool conflate[] = {false, false};
        zlink::pipe_t *pair[2];
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink::pipepair (parents, pair, hwms, conflate));
        pair[0]->set_event_sink (&_sink);
        pair[1]->set_event_sink (&_sink);
        _endpoints.push_back (pair[0]);
        _endpoints.push_back (pair[1]);

        if (routing_id_) {
            pair[0]->set_peer_routing_id (reinterpret_cast<const unsigned char *> (routing_id_),
                                          strlen (routing_id_));
        }

        lb_.attach (pair[0]);
        lb_.set_weight (pair[0], weight_);
        _attached.push_back (pair[0]);
        return pair[0];
    }

    //  Detaches a peer from the candidate set without terminating it, the way
    //  a disconnect reaches lb_t.
    void detach_peer (zlink::lb_t &lb_, zlink::pipe_t *pipe_)
    {
        lb_.pipe_terminated (pipe_);
        for (size_t i = 0; i < _attached.size (); ++i) {
            if (_attached[i] == pipe_) {
                _attached.erase (_attached.begin () + static_cast<ptrdiff_t> (i));
                break;
            }
        }
    }

    void teardown (zlink::lb_t &lb_)
    {
        for (size_t i = 0; i < _attached.size (); ++i)
            lb_.pipe_terminated (_attached[i]);
        _attached.clear ();

        for (size_t i = 0; i < _endpoints.size (); ++i)
            _endpoints[i]->terminate (false);

        int events = 0;
        size_t events_size = sizeof (events);
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink_get_option (_owner_handle, ZLINK_OPT_EVENTS, &events, &events_size));
        TEST_ASSERT_EQUAL_INT (static_cast<int> (_endpoints.size ()), _sink.terminated_count);
        _endpoints.clear ();
        close_sync_socket (_owner_handle);
        _owner_handle = NULL;
    }

  private:
    void *_owner_handle;
    pipe_cleanup_sink_t _sink;
    std::vector<zlink::pipe_t *> _endpoints;
    std::vector<zlink::pipe_t *> _attached;
};

//  Submits one single-part message and reports the pipe the selection
//  procedure picked, or NULL when the submit was refused.
zlink::pipe_t *submit_one (zlink::lb_t &lb_)
{
    zlink::msg_t message;
    TEST_ASSERT_SUCCESS_ERRNO (message.init_size (1));
    zlink::pipe_t *selected = NULL;
    const int rc = lb_.sendpipe (&message, &selected);
    TEST_ASSERT_SUCCESS_ERRNO (message.close ());
    return rc == 0 ? selected : NULL;
}

//  Renders a selection run as a string so a whole sequence can be compared in
//  one assertion. Unknown pipes render as '?'.
std::string selection_sequence (zlink::lb_t &lb_,
                                size_t count_,
                                zlink::pipe_t *const *pipes_,
                                const char *labels_,
                                size_t pipe_count_)
{
    std::string sequence;
    for (size_t i = 0; i < count_; ++i) {
        zlink::pipe_t *selected = submit_one (lb_);
        char label = '-';
        for (size_t p = 0; p < pipe_count_; ++p) {
            if (pipes_[p] == selected) {
                label = labels_[p];
                break;
            }
        }
        if (label == '-' && selected != NULL)
            label = '?';
        sequence.push_back (label);
    }
    return sequence;
}
}

void test_weighted_selection_spreads_consecutive_picks ()
{
    zlink::lb_t lb;
    weighted_selection_harness_t harness;
    zlink::pipe_t *pipes[2];
    pipes[0] = harness.add_peer (lb, "A", 100);
    pipes[1] = harness.add_peer (lb, "B", 300);

    //  A 1:3 ratio must not hand three consecutive messages to the same peer.
    TEST_ASSERT_EQUAL_STRING ("BABB", selection_sequence (lb, 4, pipes, "AB", 2).c_str ());

    harness.teardown (lb);
}

void test_equal_weights_alternate_through_the_same_procedure ()
{
    zlink::lb_t lb;
    weighted_selection_harness_t harness;
    zlink::pipe_t *pipes[2];
    pipes[0] = harness.add_peer (lb, "A", 100);
    pipes[1] = harness.add_peer (lb, "B", 100);

    //  Equal weights are not a separate code path. The procedure alternates on
    //  its own and starts with the lower identifier.
    TEST_ASSERT_EQUAL_STRING ("ABABAB", selection_sequence (lb, 6, pipes, "AB", 2).c_str ());

    harness.teardown (lb);
}

void test_routed_target_selection_commits_once_before_exact_submit ()
{
    zlink::lb_t lb;
    weighted_selection_harness_t harness;
    zlink::pipe_t *a = harness.add_peer (lb, "A", 100);
    zlink::pipe_t *b = harness.add_peer (lb, "B", 100);

    // Routed target selection is the weighted commit boundary even though it
    // does not reserve pipe credit. Consecutive async snapshots therefore
    // alternate before either exact payload is submitted.
    zlink::pipe_t *first = NULL;
    zlink::pipe_t *second = NULL;
    TEST_ASSERT_SUCCESS_ERRNO (lb.select_connected_pipe (&first));
    TEST_ASSERT_SUCCESS_ERRNO (lb.select_connected_pipe (&second));
    TEST_ASSERT_EQUAL_PTR (a, first);
    TEST_ASSERT_EQUAL_PTR (b, second);

    // Exact submit consumes the already chosen target, not another scheduler
    // step. Abandoning the second snapshot and submitting the first must leave
    // the next selection at A; a second commit in sendpipe_to would choose B.
    zlink::msg_t message;
    TEST_ASSERT_SUCCESS_ERRNO (message.init_size (1));
    TEST_ASSERT_SUCCESS_ERRNO (lb.sendpipe_to (first, &message));
    zlink::pipe_t *third = NULL;
    TEST_ASSERT_SUCCESS_ERRNO (lb.select_connected_pipe (&third));
    TEST_ASSERT_EQUAL_PTR (a, third);
    TEST_ASSERT_SUCCESS_ERRNO (message.close ());

    harness.teardown (lb);
}

void test_weighted_selection_ignores_attach_order ()
{
    zlink::lb_t lb;
    weighted_selection_harness_t harness;
    //  Same peers, reversed attach order. The identifier decides the order,
    //  not the connect sequence.
    zlink::pipe_t *b = harness.add_peer (lb, "B", 300);
    zlink::pipe_t *a = harness.add_peer (lb, "A", 100);
    zlink::pipe_t *pipes[2] = {a, b};

    TEST_ASSERT_EQUAL_STRING ("BABB", selection_sequence (lb, 4, pipes, "AB", 2).c_str ());

    harness.teardown (lb);
}

void test_weighted_selection_keeps_ratio_across_pipe_changes ()
{
    zlink::lb_t lb;
    weighted_selection_harness_t harness;
    zlink::pipe_t *pipes[2];
    pipes[0] = harness.add_peer (lb, "A", 100);
    pipes[1] = harness.add_peer (lb, "B", 300);

    TEST_ASSERT_EQUAL_STRING ("BA", selection_sequence (lb, 2, pipes, "AB", 2).c_str ());

    //  A third peer joins and leaves again without being used. The running
    //  values of the peers that stay must survive the candidate-set change.
    zlink::pipe_t *transient = harness.add_peer (lb, "C", 100);
    harness.detach_peer (lb, transient);

    TEST_ASSERT_EQUAL_STRING ("BB", selection_sequence (lb, 2, pipes, "AB", 2).c_str ());

    //  The full period repeats, so the ratio is unchanged.
    TEST_ASSERT_EQUAL_STRING ("BABB", selection_sequence (lb, 4, pipes, "AB", 2).c_str ());

    harness.teardown (lb);
}

void test_weighted_selection_converges_to_wide_range_ratio ()
{
    zlink::lb_t lb;
    weighted_selection_harness_t harness;
    zlink::pipe_t *pipes[2];
    pipes[0] = harness.add_peer (lb, "A", 5000);
    pipes[1] = harness.add_peer (lb, "B", 10000);

    const std::string sequence = selection_sequence (lb, 300, pipes, "AB", 2);
    size_t first_count = 0;
    size_t second_count = 0;
    for (size_t i = 0; i < sequence.size (); ++i) {
        if (sequence[i] == 'A')
            ++first_count;
        else if (sequence[i] == 'B')
            ++second_count;
    }

    TEST_ASSERT_EQUAL_UINT (100, first_count);
    TEST_ASSERT_EQUAL_UINT (200, second_count);

    harness.teardown (lb);
}

void test_write_failure_restores_candidate_after_recovery ()
{
    zlink::lb_t lb;
    weighted_selection_harness_t harness;
    zlink::pipe_t *pipes[2];
    //  The second peer accepts a single frame before it runs out of credit.
    const uint64_t single_frame_hwm = sizeof (zlink::msg_t) + 1;
    pipes[0] = harness.add_peer (lb, "A", 100);
    pipes[1] = harness.add_peer (lb, "B", 100, single_frame_hwm);

    TEST_ASSERT_EQUAL_STRING ("AB", selection_sequence (lb, 2, pipes, "AB", 2).c_str ());

    //  B has no credit left. The failed write must not consume the message
    //  and must not take A out of the candidate set.
    TEST_ASSERT_EQUAL_STRING ("AA", selection_sequence (lb, 2, pipes, "AB", 2).c_str ());

    //  Fresh write credit returns B to the candidate set.
    pipes[1]->refresh_write_credit (1, pipes[1]->get_bytes_written ());
    lb.activated (pipes[1]);
    const std::string after_recovery = selection_sequence (lb, 2, pipes, "AB", 2);
    TEST_ASSERT_TRUE_MESSAGE (after_recovery.find ('B') != std::string::npos,
                              "recovered pipe did not return to the candidate set");

    harness.teardown (lb);
}

void test_dist_message_preflight_consumes_published_credit_before_owner_wake ()
{
    void *writer_owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    void *reader_owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *writer_owner = static_cast<zlink::object_t *> (
      as_socket_handle (writer_owner_handle).socket);
    zlink::object_t *reader_owner = static_cast<zlink::object_t *> (
      as_socket_handle (reader_owner_handle).socket);
    TEST_ASSERT_NOT_EQUAL (writer_owner->get_tid (), reader_owner->get_tid ());
    zlink::object_t *parents[] = {writer_owner, reader_owner};
    const uint64_t frame_bytes = sizeof (zlink::msg_t) + 1;
    const uint64_t hwms[] = {frame_bytes, frame_bytes};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate));

    class activating_sink_t : public zlink::i_pipe_events
    {
      public:
        activating_sink_t (zlink::dist_t *dist_, zlink::pipe_t *writer_) :
            dist (dist_), writer (writer_), write_activated_count (0),
            terminated_count (0)
        {
        }

        void read_activated (zlink::pipe_t *) ZLINK_OVERRIDE {}
        void write_activated (zlink::pipe_t *pipe_) ZLINK_OVERRIDE
        {
            ++write_activated_count;
            if (pipe_ == writer)
                dist->activated (pipe_);
        }
        void hiccuped (zlink::pipe_t *) ZLINK_OVERRIDE {}
        void pipe_peer_terminated (zlink::pipe_t *, bool) ZLINK_OVERRIDE {}
        void pipe_terminated (zlink::pipe_t *) ZLINK_OVERRIDE
        {
            ++terminated_count;
        }

        zlink::dist_t *dist;
        zlink::pipe_t *writer;
        int write_activated_count;
        int terminated_count;
    };

    zlink::dist_t dist;
    activating_sink_t sink (&dist, pipes[0]);
    pipes[0]->set_event_sink (&sink);
    pipes[1]->set_event_sink (&sink);
    dist.attach (pipes[0]);

    zlink::msg_t first;
    TEST_ASSERT_SUCCESS_ERRNO (first.init_size (1));
    TEST_ASSERT_SUCCESS_ERRNO (dist.send_to_all (&first));
    TEST_ASSERT_SUCCESS_ERRNO (first.close ());

    zlink::msg_t blocked;
    TEST_ASSERT_SUCCESS_ERRNO (blocked.init_size (1));
    bool wait_ended = false;
    const zlink::pipe_message_admission_t blocked_admission =
      dist.check_publish_record_hwm (false, &wait_ended);

    zlink::msg_t received;
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());

    // The peer has published enough byte credit and queued activate_write,
    // but the writer owner has not processed that command yet. dist_t still
    // owns active membership, so its message-aware preflight can recover
    // immediately without waiting for an otherwise redundant mailbox turn.
    const zlink::pipe_message_admission_t recovered_admission =
      dist.check_publish_record_hwm (false, &wait_ended);
    const bool sent_before_owner_wake =
      recovered_admission == zlink::pipe_message_admission_ready;
    if (sent_before_owner_wake)
        TEST_ASSERT_SUCCESS_ERRNO (dist.send_to_matching (&blocked));
    TEST_ASSERT_SUCCESS_ERRNO (blocked.close ());

    bool received_before_owner_wake = false;
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    if (sent_before_owner_wake) {
        received_before_owner_wake = pipes[1]->read (&received);
        if (received_before_owner_wake)
            TEST_ASSERT_SUCCESS_ERRNO (received.close ());
    }
    if (!received_before_owner_wake)
        TEST_ASSERT_SUCCESS_ERRNO (received.close ());

    process_socket_control_commands (writer_owner_handle);
    process_socket_control_commands (writer_owner_handle);
    const int activation_count = sink.write_activated_count;

    dist.pipe_terminated (pipes[0]);
    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    for (int i = 0; i != 3; ++i) {
        process_socket_control_commands (writer_owner_handle);
        process_socket_control_commands (reader_owner_handle);
    }
    TEST_ASSERT_EQUAL_INT (2, sink.terminated_count);
    close_sync_socket (reader_owner_handle);
    close_sync_socket (writer_owner_handle);

    TEST_ASSERT_EQUAL_INT (zlink::pipe_message_admission_hwm_full,
                           blocked_admission);
    TEST_ASSERT_EQUAL_INT (zlink::pipe_message_admission_ready,
                           recovered_admission);
    TEST_ASSERT_TRUE (received_before_owner_wake);
    TEST_ASSERT_EQUAL_INT (0, activation_count);
}

void test_passive_hwm_probe_does_not_consume_write_activation ()
{
    void *writer_owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    void *reader_owner_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::object_t *writer_owner = static_cast<zlink::object_t *> (
      as_socket_handle (writer_owner_handle).socket);
    zlink::object_t *reader_owner = static_cast<zlink::object_t *> (
      as_socket_handle (reader_owner_handle).socket);
    TEST_ASSERT_NOT_EQUAL (writer_owner->get_tid (), reader_owner->get_tid ());
    zlink::object_t *parents[] = {writer_owner, reader_owner};
    const uint64_t frame_bytes = sizeof (zlink::msg_t) + 1;
    const uint64_t hwms[] = {frame_bytes, frame_bytes};
    const bool conflate[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflate));

    class activating_sink_t : public zlink::i_pipe_events
    {
      public:
        explicit activating_sink_t (zlink::lb_t *lb_) :
            lb (lb_), write_activated_count (0), terminated_count (0)
        {
        }

        void read_activated (zlink::pipe_t *) ZLINK_OVERRIDE {}
        void write_activated (zlink::pipe_t *pipe_) ZLINK_OVERRIDE
        {
            ++write_activated_count;
            lb->activated (pipe_);
        }
        void hiccuped (zlink::pipe_t *) ZLINK_OVERRIDE {}
        void pipe_peer_terminated (zlink::pipe_t *, bool) ZLINK_OVERRIDE {}
        void pipe_terminated (zlink::pipe_t *) ZLINK_OVERRIDE
        {
            ++terminated_count;
        }

        zlink::lb_t *lb;
        int write_activated_count;
        int terminated_count;
    };

    zlink::lb_t lb;
    activating_sink_t sink (&lb);
    pipes[0]->set_event_sink (&sink);
    pipes[1]->set_event_sink (&sink);
    lb.attach (pipes[0]);

    zlink::msg_t first;
    TEST_ASSERT_SUCCESS_ERRNO (first.init_size (1));
    TEST_ASSERT_SUCCESS_ERRNO (lb.sendpipe (&first, NULL));
    TEST_ASSERT_SUCCESS_ERRNO (first.close ());

    zlink::msg_t blocked;
    TEST_ASSERT_SUCCESS_ERRNO (blocked.init_size (1));
    zlink::pipe_message_admission_t admission =
      zlink::pipe_message_admission_invalid;
    TEST_ASSERT_EQUAL_INT (-1, lb.sendpipe (&blocked, NULL, &admission));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_EQUAL_INT (zlink::pipe_message_admission_hwm_full, admission);
    TEST_ASSERT_SUCCESS_ERRNO (blocked.close ());

    zlink::msg_t received;
    TEST_ASSERT_SUCCESS_ERRNO (received.init ());
    TEST_ASSERT_TRUE (pipes[1]->read (&received));
    TEST_ASSERT_SUCCESS_ERRNO (received.close ());

    // Model the interval after peer credit publication and before the owner
    // processes its matching activate_write command. This passive all-pipes
    // classification probe must not make the pipe active behind lb_t's back.
    zlink::msg_t probe;
    TEST_ASSERT_SUCCESS_ERRNO (probe.init_size (1));
    admission = zlink::pipe_message_admission_invalid;
    const int probe_rc = lb.sendpipe (&probe, NULL, &admission);
    const int probe_errno = errno;
    const zlink::pipe_message_admission_t probe_admission = admission;
    TEST_ASSERT_SUCCESS_ERRNO (probe.close ());

    process_socket_control_commands (writer_owner_handle);
    process_socket_control_commands (writer_owner_handle);
    const int activation_count = sink.write_activated_count;

    zlink::msg_t recovered;
    TEST_ASSERT_SUCCESS_ERRNO (recovered.init_size (1));
    const int recovered_rc = lb.sendpipe (&recovered, NULL);
    TEST_ASSERT_SUCCESS_ERRNO (recovered.close ());

    lb.pipe_terminated (pipes[0]);
    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    for (int i = 0; i != 3; ++i) {
        process_socket_control_commands (writer_owner_handle);
        process_socket_control_commands (reader_owner_handle);
    }
    TEST_ASSERT_EQUAL_INT (2, sink.terminated_count);
    close_sync_socket (reader_owner_handle);
    close_sync_socket (writer_owner_handle);

    TEST_ASSERT_EQUAL_INT (-1, probe_rc);
    TEST_ASSERT_EQUAL_INT (EAGAIN, probe_errno);
    TEST_ASSERT_EQUAL_INT (zlink::pipe_message_admission_hwm_full,
                           probe_admission);
    TEST_ASSERT_EQUAL_INT (1, activation_count);
    TEST_ASSERT_EQUAL_INT (0, recovered_rc);
}

namespace
{
const uint32_t decoder_wake_payload = 64 * 1024;
const uint64_t decoder_wake_charge = decoder_wake_payload + sizeof (zlink::msg_t);
const uint64_t decoder_wake_hwm = 128 * 1024;
const uint32_t decoder_wake_large_payload = 2 * decoder_wake_hwm;

struct decoder_wake_gate_t
{
    void arrive ()
    {
        std::unique_lock<std::mutex> lock (mutex);
        reached = true;
        changed.notify_all ();
        changed.wait (lock, [&] { return released; });
    }

    bool wait ()
    {
        std::unique_lock<std::mutex> lock (mutex);
        return changed.wait_for (lock, std::chrono::seconds (5),
                                 [&] { return reached; });
    }

    void release ()
    {
        std::lock_guard<std::mutex> lock (mutex);
        released = true;
        changed.notify_all ();
    }

    std::mutex mutex;
    std::condition_variable changed;
    bool reached = false;
    bool released = false;
};

//  Where the reader's drain of A falls in the decoder's refusal of B.
enum decoder_wake_order_t
{
    //  A is drained before the decoder publishes its waiter.
    drain_before_waiter,
    //  The waiter is visible, but the last check has not run yet.
    drain_before_last_check,
    //  The reader has published the drain and looks at the waiter only after
    //  the decoder finished.
    waiter_after_ledger,
    //  The refusal is complete.
    drain_after_last_check
};

struct decoder_wake_turns_t
{
    decoder_wake_turns_t (decoder_wake_order_t order_) :
        hold_before_waiter (order_ == drain_before_waiter
                            || order_ == waiter_after_ledger)
    {
    }

    static void observe (zlink::pipe_t *pipe_,
                         zlink::pipe_decoder_credit_test_point_t point_,
                         void *userdata_)
    {
        decoder_wake_turns_t &self = *static_cast<decoder_wake_turns_t *> (userdata_);
        switch (point_) {
            case zlink::pipe_decoder_before_waiter:
                if (self.hold_before_waiter)
                    self.waiter.arrive ();
                break;
            case zlink::pipe_decoder_after_waiter:
                if (!self.hold_before_waiter)
                    self.waiter.arrive ();
                break;
            case zlink::pipe_decoder_read_ledger_published:
                self.ledger_bytes = pipe_->get_bytes_read ();
                pipe_->get_peer ()->test_flow_probe (
                  NULL, NULL, NULL, &self.waiter_at_ledger);
                self.ledger.arrive ();
                break;
            case zlink::pipe_decoder_before_activate_write:
                ++self.send_count;
                self.before_send.arrive ();
                break;
        }
    }

    const bool hold_before_waiter;
    decoder_wake_gate_t published_a;
    decoder_wake_gate_t waiter;
    decoder_wake_gate_t initial_b_done;
    decoder_wake_gate_t ledger;
    decoder_wake_gate_t before_send;
    uint64_t ledger_bytes = 0;
    bool waiter_at_ledger = false;
    int send_count = 0;
};

class decoder_wake_writer_t : public pipe_cleanup_sink_t
{
  public:
    explicit decoder_wake_writer_t (zlink::pipe_t *pipe_) :
        pipe (pipe_), decoder (decoder_wake_payload, -1),
        processed (0), result (0), error (0)
    {
        decoder.set_frame_admission_handler (reserve, release, this);
    }

    void publish (unsigned char value_, uint32_t payload_ = decoder_wake_payload,
                  bool more_ = false)
    {
        frame.assign (zlink::zmp_header_size + payload_, value_);
        frame[0] = zlink::zmp_magic;
        frame[1] = zlink::zmp_version;
        frame[2] = more_ ? zlink::zmp_flag_more : 0;
        frame[3] = zlink::zmp_kind_data;
        zlink::put_uint32 (frame.data () + 4, payload_);
        result = decoder.decode (frame.data (), frame.size (), processed);
        complete_frame ();
    }

    void write_activated (zlink::pipe_t *pipe_) ZLINK_OVERRIDE
    {
        pipe_cleanup_sink_t::write_activated (pipe_);
        if (!decoder.allocation_backpressured ())
            return;
        result = decoder.retry_frame_admission ();
        if (result == 0) {
            size_t body_processed = 0;
            result = decoder.decode (frame.data () + processed,
                                     frame.size () - processed, body_processed);
            processed += body_processed;
        }
        complete_frame ();
    }

    zlink::pipe_t *const pipe;
    zlink::decoder_frame_reservation_t storage;
    zlink::zmp_decoder_t decoder;
    std::vector<unsigned char> frame;
    size_t processed;
    int result;
    int error;

  private:
    static int reserve (void *subject_, uint32_t bytes_, unsigned char flags_,
                        void **out_)
    {
        decoder_wake_writer_t &self = *static_cast<decoder_wake_writer_t *> (subject_);
        zlink::decoder_frame_reservation_t *reserved = NULL;
        const int rc = self.pipe->reserve_inbound_decoder_frame (
          bytes_, flags_, &self.storage, &reserved);
        *out_ = reserved;
        return rc;
    }

    static void release (void *subject_, void *reservation_)
    {
        decoder_wake_writer_t &self = *static_cast<decoder_wake_writer_t *> (subject_);
        zlink::decoder_frame_reservation_t *reserved =
          static_cast<zlink::decoder_frame_reservation_t *> (reservation_);
        self.pipe->release_decoder_frame_reservation (&reserved);
    }

    void complete_frame ()
    {
        if (result == 1) {
            zlink::decoder_frame_reservation_t *reserved =
              static_cast<zlink::decoder_frame_reservation_t *> (
                *decoder.frame_reservation_slot ());
            result = pipe->write_reserved_decoder_frame (decoder.msg (), &reserved);
            *decoder.frame_reservation_slot () = reserved;
            if (result == 0) {
                decoder.msg ()->init ();
                pipe->flush ();
            }
        }
        error = result < 0 ? errno : 0;
    }
};

bool read_decoder_wake_frame (zlink::pipe_t *pipe_, unsigned char value_,
                              uint32_t payload_ = decoder_wake_payload)
{
    zlink::msg_t frame;
    frame.init ();
    const bool read = pipe_->read (&frame);
    const unsigned char *data = static_cast<const unsigned char *> (frame.data ());
    const bool matches = read && frame.size () == payload_
                         && std::all_of (data, data + frame.size (),
                                         [=] (unsigned char byte_) {
                                             return byte_ == value_;
                                         });
    frame.close ();
    return matches;
}

//  With large_tail_, B is the last frame of a two-part record. It is larger
//  than the HWM and the record started while A was unread.
void test_decoder_admission_wake (decoder_wake_order_t order_, bool shrink_,
                                  bool large_tail_ = false)
{
    //  Only a drain after the refusal needs the wake to finish B. A waiter that
    //  the reader sees before the last check still sends the command.
    const bool refused = order_ == drain_after_last_check;
    const bool command_sent = refused || order_ == drain_before_last_check;
    const uint32_t b_payload =
      large_tail_ ? decoder_wake_large_payload : decoder_wake_payload;
    const uint64_t b_record_charge =
      b_payload + sizeof (zlink::msg_t)
      + (large_tail_ ? 1 + sizeof (zlink::msg_t) : 0);
    void *writer_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    void *reader_handle = create_sync_socket (ZLINK_SOCKET_PAIR);
    zlink::socket_base_t *writer_owner = as_socket_handle (writer_handle).socket;
    zlink::object_t *parents[] = {writer_owner, as_socket_handle (reader_handle).socket};
    const uint64_t hwms[] = {decoder_wake_hwm, decoder_wake_hwm};
    const bool conflate[] = {false, false};
    zlink::pipepair_options_t options;
    options.session_pipe = true;
    options.session_owner_index = 0;
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (zlink::pipepair (parents, pipes, hwms, conflate, options));
    zlink::pipe_t *const reader = pipes[1];
    const uint64_t target = shrink_ ? decoder_wake_charge - 1 : decoder_wake_hwm;

    decoder_wake_writer_t writer (pipes[0]);
    pipe_cleanup_sink_t reader_sink;
    writer.pipe->set_event_sink (&writer);
    reader->set_event_sink (&reader_sink);
    decoder_wake_turns_t turns (order_);
    int a_result = -1;
    int initial_b_result = -1;
    int initial_b_errno = 0;
    bool initial_b_stopped = false;
    uint64_t planned_before = 0;
    uint64_t applied_before = 0;
    const uint64_t out_generation =
      zlink::session_termination_test_access_t::out_generation (writer.pipe);
    uint64_t wake_generation = 0;
    uint64_t wake_bytes = 0;
    uint64_t wake_messages = 0;
    int processed_wakes = 0;
    bool mailbox_empty = false;
    std::thread session_turn ([&] {
        writer.publish ('A');
        a_result = writer.result;
        if (large_tail_ && a_result == 0) {
            writer.publish ('H', 1, true);
            a_result = writer.result;
        }
        turns.published_a.arrive ();
        if (shrink_)
            writer.pipe->set_hwms (decoder_wake_hwm, target);
        planned_before = writer.pipe->planned_out_hwm ();
        applied_before = writer.pipe->applied_out_hwm ();

        zlink::test_set_pipe_decoder_credit_hook (decoder_wake_turns_t::observe, &turns);
        writer.publish ('B', b_payload);
        zlink::test_set_pipe_decoder_credit_hook (NULL, NULL);
        initial_b_result = writer.result;
        initial_b_errno = writer.error;
        initial_b_stopped = writer.decoder.allocation_backpressured ();
        turns.initial_b_done.arrive ();

        // Consume the real command from this pipe owner's mailbox.
        zlink::command_t command;
        zlink::i_mailbox *const mailbox = writer_owner->get_mailbox ();
        while (mailbox->recv (&command, 0) == 0) {
            if (command.type == zlink::command_t::activate_write
                && command.destination == writer.pipe) {
                ++processed_wakes;
                wake_generation = command.args.activate_write.generation;
                wake_messages = command.args.activate_write.msgs_read;
                wake_bytes = command.args.activate_write.bytes_read;
            }
            command.destination->process_command (command);
        }
        mailbox_empty = errno == EAGAIN;
    });

    const bool a_published = turns.published_a.wait ();
    if (shrink_ && a_published)
        reader->set_hwms (target, decoder_wake_hwm);
    turns.published_a.release ();
    const bool waiter_reached = turns.waiter.wait ();
    bool b_finished = false;
    if (refused) {
        turns.waiter.release ();
        b_finished = turns.initial_b_done.wait ();
    }

    bool a_read = false;
    std::thread app_turn ([&] {
        zlink::test_set_pipe_decoder_credit_hook (decoder_wake_turns_t::observe, &turns);
        a_read = read_decoder_wake_frame (reader, 'A');
        zlink::test_set_pipe_decoder_credit_hook (NULL, NULL);
    });
    const bool ledger_reached = turns.ledger.wait ();
    if (order_ == waiter_after_ledger) {
        turns.waiter.release ();
        b_finished = turns.initial_b_done.wait ();
    }
    turns.ledger.release ();
    const bool before_send_reached = command_sent && turns.before_send.wait ();
    turns.before_send.release ();
    app_turn.join ();
    if (order_ == drain_before_waiter || order_ == drain_before_last_check) {
        turns.waiter.release ();
        b_finished = turns.initial_b_done.wait ();
    }
    turns.initial_b_done.release ();
    session_turn.join ();

    const bool stopped = writer.decoder.allocation_backpressured ();
    bool out_active = false, waiter = false;
    uint64_t cached_in_flight = 0;
    writer.pipe->test_flow_probe (&out_active, NULL, NULL, &waiter,
                                  &cached_in_flight);
    const uint64_t applied_after = writer.pipe->applied_out_hwm ();
    const uint64_t written_before_read_b = writer.pipe->get_bytes_written ();
    process_socket_control_commands (reader_handle);
    const bool b_read = (!large_tail_ || read_decoder_wake_frame (reader, 'H', 1))
                        && read_decoder_wake_frame (reader, 'B', b_payload);
    const bool extra = reader->check_read ();
    const uint64_t bytes_read = reader->get_bytes_read ();
    char diagnostics[320];
    snprintf (diagnostics, sizeof diagnostics,
              "decoder remains stopped after credit and mailbox drain: order=%s shrink=%d out_active=%d waiter=%d cached_in_flight=%llu "
              "bytes_written=%llu b_rc=%d b_errno=%d",
              order_ == drain_before_waiter ? "a" : (refused ? "b" : "c"), shrink_, out_active, waiter,
              static_cast<unsigned long long> (cached_in_flight),
              static_cast<unsigned long long> (written_before_read_b),
              writer.result, writer.error);

    writer.decoder.detach_frame_admission ();
    writer.pipe->terminate (false);
    reader->terminate (false);
    for (int i = 0; i != 3; ++i) {
        process_socket_control_commands (writer_handle);
        process_socket_control_commands (reader_handle);
    }
    close_sync_socket (reader_handle);
    close_sync_socket (writer_handle);

    TEST_ASSERT_TRUE (a_published && waiter_reached && b_finished && ledger_reached);
    TEST_ASSERT_EQUAL_INT (0, a_result);
    TEST_ASSERT_TRUE (a_read);
    TEST_ASSERT_EQUAL_UINT64 (target, planned_before);
    TEST_ASSERT_EQUAL_UINT64 (decoder_wake_hwm, applied_before);
    TEST_ASSERT_EQUAL_UINT64 (target, applied_after);
    TEST_ASSERT_EQUAL_UINT64 (decoder_wake_charge, turns.ledger_bytes);
    TEST_ASSERT_EQUAL_INT (command_sent, turns.waiter_at_ledger);
    TEST_ASSERT_EQUAL_INT (command_sent, before_send_reached);
    TEST_ASSERT_EQUAL_INT (command_sent, turns.send_count);
    TEST_ASSERT_EQUAL_INT (command_sent, processed_wakes);
    TEST_ASSERT_EQUAL_INT (refused, writer.write_activated_count);
    TEST_ASSERT_TRUE (mailbox_empty);
    TEST_ASSERT_EQUAL_INT (refused ? -1 : 0, initial_b_result);
    TEST_ASSERT_EQUAL_INT (refused ? EAGAIN : 0, initial_b_errno);
    TEST_ASSERT_EQUAL_INT (refused, initial_b_stopped);
    if (command_sent) {
        TEST_ASSERT_EQUAL_UINT64 (out_generation, wake_generation);
        TEST_ASSERT_EQUAL_UINT64 (1, wake_messages);
        TEST_ASSERT_EQUAL_UINT64 (decoder_wake_charge, wake_bytes);
    }
    TEST_ASSERT_FALSE_MESSAGE (stopped, diagnostics);
    TEST_ASSERT_EQUAL_INT (0, writer.result);
    TEST_ASSERT_TRUE (b_read);
    TEST_ASSERT_FALSE (extra);
    TEST_ASSERT_EQUAL_UINT64 (decoder_wake_charge + b_record_charge, bytes_read);
    TEST_ASSERT_EQUAL_INT (2, writer.terminated_count + reader_sink.terminated_count);
}
}

void test_decoder_admission_drain_first ()
{
    test_decoder_admission_wake (drain_before_waiter, false);
}

void test_decoder_admission_waiter_first ()
{
    test_decoder_admission_wake (drain_after_last_check, false);
}

void test_decoder_admission_shrink_drain_first ()
{
    test_decoder_admission_wake (drain_before_waiter, true);
}

void test_decoder_admission_shrink_waiter_first ()
{
    test_decoder_admission_wake (drain_after_last_check, true);
}

void test_decoder_large_tail_drain_before_waiter ()
{
    test_decoder_admission_wake (drain_before_waiter, false, true);
    test_decoder_admission_wake (drain_before_waiter, true, true);
}

void test_decoder_large_tail_drain_before_last_check ()
{
    test_decoder_admission_wake (drain_before_last_check, false, true);
    test_decoder_admission_wake (drain_before_last_check, true, true);
}

void test_decoder_large_tail_waiter_after_ledger ()
{
    test_decoder_admission_wake (waiter_after_ledger, false, true);
}

void test_decoder_large_tail_drain_after_refusal ()
{
    test_decoder_admission_wake (drain_after_last_check, false, true);
    test_decoder_admission_wake (drain_after_last_check, true, true);
}

int main (int argc, char **argv)
{
    setup_test_environment ();
    UNITY_BEGIN ();
    if (argc == 3 && strcmp (argv[1], "-n") == 0) {
#define RUN_DECODER_WAKE_CASE(test_) \
        if (strcmp (argv[2], #test_) == 0) RUN_TEST (test_);
        RUN_DECODER_WAKE_CASE (test_decoder_admission_drain_first)
        RUN_DECODER_WAKE_CASE (test_decoder_admission_waiter_first)
        RUN_DECODER_WAKE_CASE (test_decoder_admission_shrink_drain_first)
        RUN_DECODER_WAKE_CASE (test_decoder_admission_shrink_waiter_first)
        RUN_DECODER_WAKE_CASE (test_decoder_large_tail_drain_before_waiter)
        RUN_DECODER_WAKE_CASE (test_decoder_large_tail_drain_before_last_check)
        RUN_DECODER_WAKE_CASE (test_decoder_large_tail_waiter_after_ledger)
        RUN_DECODER_WAKE_CASE (test_decoder_large_tail_drain_after_refusal)
#undef RUN_DECODER_WAKE_CASE
        const bool matched = Unity.NumberOfTests == 1;
        const int result = UNITY_END ();
        return matched ? result : 1;
    }
    if (argc != 1)
        return 1;
    RUN_TEST (test_outbound_routing_id_table_contract);
    RUN_TEST (test_peer_control_does_not_complete_open_application_multipart);
    RUN_TEST (test_connection_guarded_write_rejects_stale_generation);
    RUN_TEST (test_peer_control_slots_reject_non_dealer_router_pipe);
    RUN_TEST (test_weighted_lb_reactivation_keeps_configured_weight);
    RUN_TEST (test_weight_zero_between_parts_preserves_selected_message);
    RUN_TEST (test_single_pipe_lb_rolls_back_byte_hwm_rejected_multipart);
    RUN_TEST (test_single_pipe_dist_rolls_back_byte_hwm_rejected_multipart);
    RUN_TEST (test_pipe_rejects_multipart_before_partial_bytes_exceed_hwm);
    RUN_TEST (test_empty_pipe_incomplete_multipart_stops_at_max_message_size);
    RUN_TEST (test_empty_pipe_oversize_exception_applies_only_to_complete_message);
    RUN_TEST (test_owner_held_complete_record_uses_one_empty_pipe_exception);
    RUN_TEST (test_complete_record_uses_empty_pipe_exception_once_earlier_record_is_read);
    RUN_TEST (test_drained_pipe_oversize_multipart_uses_fresh_peer_credit);
    RUN_TEST (test_physical_queue_snapshot_accounts_multipart_once);
    RUN_TEST (test_physical_queue_deferred_shrink_applies_on_drain);
    RUN_TEST (test_deferred_shrink_wakes_writer_at_planned_lwm);
    RUN_TEST (test_prefetched_batch_tail_does_not_wake_blocked_writer_before_lwm);
    RUN_TEST (test_size_credit_wait_wakes_below_lwm);
    RUN_TEST (test_size_credit_wait_ignores_insufficient_credit);
    RUN_TEST (test_size_credit_wait_rechecks_after_arming);
    RUN_TEST (test_size_credit_wait_survives_an_older_command);
    RUN_TEST (test_size_credit_wait_rechecks_hwm_increase);
    RUN_TEST (test_size_credit_wait_shrink_blocks_premature_reader_activate_write);
    RUN_TEST (test_size_credit_wait_rechecks_hwm_change_in_arm_hook);
    RUN_TEST (test_oversize_final_part_is_admitted_when_the_pipe_drains_between_parts);
    RUN_TEST (test_oversize_final_part_is_admitted_when_the_pipe_drains_before_the_wait);
    RUN_TEST (test_oversize_first_part_is_admitted_when_the_pipe_drains_before_the_wait);
    RUN_TEST (test_oversize_final_part_wakes_when_the_pipe_drains_later);
    RUN_TEST (test_refused_incremental_part_keeps_a_drained_pipe_writable);
    RUN_TEST (test_completion_pipe_does_not_apply_hwm_admission);
    RUN_TEST (test_session_completion_control_balances_registry_charge);
    RUN_TEST (test_conflate_replacement_releases_physical_queue_charge);
    RUN_TEST (test_weighted_selection_spreads_consecutive_picks);
    RUN_TEST (test_equal_weights_alternate_through_the_same_procedure);
    RUN_TEST (test_routed_target_selection_commits_once_before_exact_submit);
    RUN_TEST (test_weighted_selection_ignores_attach_order);
    RUN_TEST (test_weighted_selection_keeps_ratio_across_pipe_changes);
    RUN_TEST (test_weighted_selection_converges_to_wide_range_ratio);
    RUN_TEST (test_write_failure_restores_candidate_after_recovery);
    RUN_TEST (test_dist_message_preflight_consumes_published_credit_before_owner_wake);
    RUN_TEST (test_passive_hwm_probe_does_not_consume_write_activation);
    RUN_TEST (test_decoder_admission_drain_first);
    RUN_TEST (test_decoder_admission_waiter_first);
    RUN_TEST (test_decoder_admission_shrink_drain_first);
    RUN_TEST (test_decoder_admission_shrink_waiter_first);
    RUN_TEST (test_decoder_large_tail_drain_before_waiter);
    RUN_TEST (test_decoder_large_tail_drain_before_last_check);
    RUN_TEST (test_decoder_large_tail_waiter_after_ledger);
    RUN_TEST (test_decoder_large_tail_drain_after_refusal);
    return UNITY_END ();
}
