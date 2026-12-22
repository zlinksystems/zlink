/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"
#include "api/socket/socket_request_reply_internal.hpp"

#include <ctype.h>
#include <memory>
#include <new>
#include <string>

#include "core/address.hpp"
#include "core/c_api_copy_internal.hpp"
#include "core/ctx.hpp"
#include "core/ctx_inproc_registry.hpp"
#include "core/endpoint.hpp"
#include "core/io_thread.hpp"
#include "core/pipe.hpp"
#include "core/session_base.hpp"
#include "core/transport_pair_policy.hpp"
#include "protocol/zmp_control.hpp"
#include "utils/random.hpp"
#include "sockets/common/socket_base.hpp"
#include "transports/ipc/ipc_address.hpp"
#include "transports/tcp/tcp_address.hpp"

// ASIO-only build: transport listeners are always included.
#include "transports/tcp/asio_tcp_listener.hpp"
#if defined ZLINK_HAVE_IPC
#include "transports/ipc/asio_ipc_listener.hpp"
#endif
#if defined ZLINK_HAVE_ASIO_SSL
#include "transports/tls/asio_tls_listener.hpp"
#endif

#if defined ZLINK_HAVE_WS
#include "transports/ws/asio_ws_listener.hpp"
#include "transports/ws/ws_address.hpp"
#endif
#ifdef ZLINK_HAVE_WSS
#include "transports/tls/wss_address.hpp"
#endif

namespace
{
uint64_t allocate_transport_pair_id ()
{
    uint64_t pair_id = 0;
    while (pair_id == 0)
        zlink::generate_random_bytes (
          reinterpret_cast<unsigned char *> (&pair_id), sizeof (pair_id));
    return pair_id;
}

//  Creates one lane of an inproc connection. Inproc has no engine that would
//  publish the lane and endpoint identity, so both halves get it here, before
//  either is visible.
int create_inproc_lane (zlink::object_t *connector_, zlink::object_t *binder_,
                        const char *endpoint_uri_, uint64_t pair_id_,
                        const uint64_t hwms_[2], bool conflate_,
                        const zlink::pipepair_options_t &options_,
                        zlink::pipe_t *pipes_[2])
{
    zlink::object_t *parents[2] = {connector_, binder_};
    const bool conflates[2] = {conflate_, conflate_};
    if (zlink::pipepair (parents, pipes_, hwms_, conflates, options_) != 0)
        return -1;

    pipes_[0]->set_locally_initiated (true);
    for (size_t i = 0; i != 2; ++i) {
        pipes_[i]->set_transport_pair (options_.lane, pair_id_, pair_id_ != 0 ? 1 : 0);
        if (pair_id_ != 0 && options_.lane == zlink::transport_lane_application)
            pipes_[i]->hold_writes_until_transport_pair_ready ();
    }
    zlink::endpoint_uri_pair_t connect_endpoint_pair =
      zlink::make_unconnected_connect_endpoint_pair (endpoint_uri_);
    zlink::endpoint_uri_pair_t bind_endpoint_pair =
      zlink::make_unconnected_bind_endpoint_pair (endpoint_uri_);
    bind_endpoint_pair.connection_id = connect_endpoint_pair.connection_id.load ();
    pipes_[0]->set_endpoint_pair (ZLINK_MOVE (connect_endpoint_pair));
    pipes_[1]->set_endpoint_pair (ZLINK_MOVE (bind_endpoint_pair));
    return 0;
}

int create_inproc_completion_lane (zlink::object_t *connector_, zlink::object_t *binder_,
                                   const char *endpoint_uri_, uint64_t pair_id_,
                                   zlink::pipe_t *pipes_[2])
{
    const uint64_t hwms[2] = {0, 0};
    zlink::pipepair_options_t options;
    options.lane = zlink::transport_lane_completion;
    return create_inproc_lane (connector_, binder_, endpoint_uri_, pair_id_, hwms, false,
                               options, pipes_);
}

#ifdef ZLINK_BUILD_TESTS
std::atomic<zlink::transport_pair_owner_after_claim_test_hook_fn>
  owner_after_claim_test_hook (NULL);
std::atomic<void *> owner_after_claim_test_hook_userdata (NULL);

struct deferred_transport_pair_owner_test_request_t
{
    deferred_transport_pair_owner_test_request_t () :
        owner (NULL),
        session (NULL),
        peer_socket_type (0),
        connection_id (0),
        pair_id (0),
        generation (0),
        lane (0),
        active (false)
    {
    }

    zlink::socket_base_t *owner;
    zlink::session_base_t *session;
    int peer_socket_type;
    uint64_t connection_id;
    uint64_t pair_id;
    uint64_t generation;
    unsigned char lane;
    bool active;
};

std::mutex deferred_owner_test_sync;
deferred_transport_pair_owner_test_request_t deferred_owner_test_request;
#endif
}

#ifdef ZLINK_BUILD_TESTS
void zlink::test_set_transport_pair_owner_after_claim_hook (
  transport_pair_owner_after_claim_test_hook_fn hook_, void *userdata_)
{
    if (!hook_) {
        owner_after_claim_test_hook.store (NULL, std::memory_order_release);
        owner_after_claim_test_hook_userdata.store (NULL,
                                                    std::memory_order_release);
        return;
    }
    owner_after_claim_test_hook_userdata.store (userdata_,
                                                std::memory_order_release);
    owner_after_claim_test_hook.store (hook_, std::memory_order_release);
}

bool zlink::socket_base_t::test_resume_deferred_transport_pair_owner_request ()
{
    deferred_transport_pair_owner_test_request_t request;
    {
        std::lock_guard<std::mutex> lock (deferred_owner_test_sync);
        if (!deferred_owner_test_request.active
            || deferred_owner_test_request.owner != this)
            return false;
        request = deferred_owner_test_request;
        deferred_owner_test_request.active = false;
        deferred_owner_test_request.owner = NULL;
        deferred_owner_test_request.session = NULL;
    }

    // Requeue the exact original request. The session's pre-reserved decision
    // seqnum keeps it alive, and the normal handler retires the socket command
    // seqnum plus the owner-progress lease on every stale/canceled path.
    send_transport_pair_owner_request (
      this, request.session, request.peer_socket_type, request.connection_id,
      request.pair_id, request.generation, request.lane);
    return true;
}
#endif

int zlink::socket_base_t::parse_uri (const char *uri_, std::string &scheme_, std::string &path_)
{
    zlink_assert (uri_ != NULL);

    const std::string uri (uri_);
    const std::string::size_type pos = uri.find ("://");
    if (pos == std::string::npos) {
        errno = EINVAL;
        return -1;
    }
    scheme_ = uri.substr (0, pos);
    path_ = uri.substr (pos + 3);

    if (scheme_.empty () || path_.empty ()) {
        errno = EINVAL;
        return -1;
    }
    return 0;
}

int zlink::socket_base_t::check_protocol (const std::string &protocol_) const
{
#ifdef ZLINK_HAVE_UDP
    if (protocol_ == protocol_name::udp && options.type == ZLINK_CORE_SOCKET_STREAM)
        return 0;
#endif
    //  First check out whether the protocol is something we are aware of.
    if (protocol_ != protocol_name::inproc
#if defined ZLINK_HAVE_IPC
        && protocol_ != protocol_name::ipc
#endif
        && protocol_ != protocol_name::tcp
#ifdef ZLINK_HAVE_WS
        && protocol_ != protocol_name::ws
#endif
#ifdef ZLINK_HAVE_WSS
        && protocol_ != protocol_name::wss
#endif
#ifdef ZLINK_HAVE_TLS
        && protocol_ != protocol_name::tls
#endif
    ) {
        errno = EPROTONOSUPPORT;
        return -1;
    }

    return 0;
}

int zlink::socket_base_t::bind (const char *endpoint_uri_)
{
    socket_public_api_scope_t admission (lifecycle_coordinator ());
    if (!admission.acquired ())
        return -1;
    std::vector<socket_base_t *> progress_peers;
    const int rc = bind_internal (endpoint_uri_, &progress_peers);
    progress_inproc_peers (&progress_peers);
    return rc;
}

int zlink::socket_base_t::bind_internal (const char *endpoint_uri_,
                                         std::vector<socket_base_t *> *progress_peers_)
{
    socket_public_api_lock_scope_t guard (lifecycle_coordinator ());

    if (unlikely (_ctx_terminated)) {
        errno = ETERM;
        return -1;
    }

    int rc = process_commands (0, false);
    if (unlikely (rc != 0))
        return -1;

    std::string protocol;
    std::string address;
    if (parse_uri (endpoint_uri_, protocol, address) || check_protocol (protocol)) {
        return -1;
    }

    if (options.type == ZLINK_CORE_SOCKET_STREAM
        && options.stream_recv_mode == ZLINK_STREAM_RECV_MODE_UNSPECIFIED) {
        errno = EINVAL;
        return -1;
    }

    if (protocol == protocol_name::inproc)
        return bind_inproc_endpoint (endpoint_uri_, progress_peers_);

    io_thread_t *io_thread = choose_io_thread (options.affinity);
    if (!io_thread) {
        errno = EMTHREAD;
        return -1;
    }

    return bind_transport_listener (protocol, address, io_thread);
}

int zlink::socket_base_t::connect (const char *endpoint_uri_)
{
    socket_public_api_scope_t admission (lifecycle_coordinator ());
    if (!admission.acquired ())
        return -1;
    socket_public_api_lock_scope_t guard (lifecycle_coordinator ());
    if (unlikely (_ctx_terminated)) {
        errno = ETERM;
        return -1;
    }
    std::lock_guard<std::recursive_mutex> lock (endpoint_runtime ().attempts_sync);
    std::shared_ptr<connection_attempt_result_t> result (new connection_attempt_result_t);
    result->endpoint = endpoint_uri_ ? endpoint_uri_ : "";
    result->row.intent_id = endpoint_runtime ().allocate_attempt_token ();
    result->row.revision = endpoint_runtime ().allocate_attempt_token ();
    options.connection_attempt = result;
    const int rc = connect_internal (endpoint_uri_, false);
    options.connection_attempt.reset ();
    if (rc == 0) {
        result->registration = connection_attempt_result_t::registered;
        endpoint_runtime ().attempt_revision.fetch_add (1, std::memory_order_release);
        static_cast<mailbox_t *> (get_mailbox ())->signal ();
    }
    if (rc != 0)
        result->registration = connection_attempt_result_t::removed;
    return rc;
}

int zlink::socket_base_t::connect_internal (const char *endpoint_uri_,
                                            bool process_pending_commands_)
{
    if (unlikely (_ctx_terminated)) {
        errno = ETERM;
        return -1;
    }

    if (options.type == ZLINK_CORE_SOCKET_STREAM) {
        errno = ENOTSUP;
        return -1;
    }

    int rc = 0;
    if (process_pending_commands_) {
        rc = process_commands (0, false);
        if (unlikely (rc != 0))
            return -1;
    }

    std::string protocol;
    std::string address;
    if (parse_uri (endpoint_uri_, protocol, address) || check_protocol (protocol)) {
        return -1;
    }

    if (protocol == protocol_name::inproc)
        return connect_inproc_endpoint (endpoint_uri_);

    const bool paired_transport =
      options.type == ZLINK_CORE_SOCKET_DEALER || options.type == ZLINK_CORE_SOCKET_ROUTER;
    const uint64_t pair_id = paired_transport ? allocate_transport_pair_id () : 0;
    // Capture the CONNECT_ROUTING_ID alias synchronously, bound to this
    // connect's transport pair id, before a later connect can overwrite the
    // socket-global slot.
    if (paired_transport)
        snapshot_pending_connect_routing_id (pair_id);
    const std::shared_ptr<transport_pair_state_t> pair_state =
      paired_transport ? std::make_shared<transport_pair_state_t> ()
                       : std::shared_ptr<transport_pair_state_t> ();
    options_t lane_options = options;
    if (paired_transport) {
        lane_options.zmp_metadata = true;
        lane_options.transport_lane = transport_lane_application;
        lane_options.transport_lane_count = 0;
        lane_options.transport_pair_id = pair_id;
        lane_options.transport_pair_generation = pair_state->current_generation ();
        lane_options.transport_pair_initiator = true;
        lane_options.transport_pair_state = pair_state;
    }

    const endpoint_uri_pair_t endpoint_pair =
      make_unconnected_connect_endpoint_pair (endpoint_uri_);
    const std::shared_ptr<transport_pair_connect_intent_t> intent =
      paired_transport
        ? std::make_shared<transport_pair_connect_intent_t> (
            endpoint_uri_, protocol, address, options, pair_id, pair_state)
        : std::shared_ptr<transport_pair_connect_intent_t> ();
    io_thread_t *io_thread = choose_io_thread_transport (lane_options.affinity);
    if (!io_thread) {
        errno = EMTHREAD;
        return -1;
    }
    return create_connect_session (protocol, address, endpoint_pair, io_thread,
                                   lane_options, pair_state, intent);
}

int zlink::socket_base_t::connect_inproc_endpoint (const char *endpoint_uri_)
{
    const bool paired_transport =
      options.type == ZLINK_CORE_SOCKET_DEALER || options.type == ZLINK_CORE_SOCKET_ROUTER;
    const uint64_t pair_id = paired_transport ? allocate_transport_pair_id () : 0;
    if (paired_transport)
        snapshot_pending_connect_routing_id (pair_id);

    const endpoint_t bound = find_endpoint (endpoint_uri_);
    const int rc = bound.socket
                     ? connect_bound_inproc_endpoint (endpoint_uri_, pair_id, bound)
                     : pend_inproc_endpoint (endpoint_uri_, pair_id);
    if (rc != 0)
        return -1;

    endpoint_runtime ().set_last_endpoint (endpoint_uri_);
    options.connected = true;
    return 0;
}

int zlink::socket_base_t::create_inproc_application_lane (
  socket_base_t *peer_socket_, const char *endpoint_uri_, uint64_t pair_id_,
  pipe_t *pipes_[2])
{
    const bool conflate = get_effective_conflate_option (options);
    const uint64_t hwms[2] = {conflate ? 0 : options.sndhwm,
                              conflate ? 0 : options.rcvhwm};
    const std::shared_ptr<physical_queue_record_t> no_queue;
    const physical_queue_endpoint_policy_t local_policy =
      make_auto_hwm_queue_policy (no_queue, true);
    physical_queue_endpoint_policy_t peer_policy;
    if (peer_socket_)
        peer_policy = peer_socket_->make_auto_hwm_queue_policy (no_queue, false);
    pipepair_options_t pipe_options;
    pipe_options.role =
      local_policy.role != auto_hwm_role_none ? local_policy.role : peer_policy.role;
    pipe_options.planning_enabled =
      local_policy.planning_enabled || peer_policy.planning_enabled;
    if (options.physical_queue_class == physical_queue_class_monitor
        || (peer_socket_
            && peer_socket_->options.physical_queue_class == physical_queue_class_monitor))
        pipe_options.queue_class = physical_queue_class_monitor;
    if (create_inproc_lane (this, peer_socket_ ? peer_socket_ : this, endpoint_uri_, pair_id_,
                            hwms, conflate, pipe_options, pipes_)
        != 0)
        return -1;

    //  Each endpoint's policy resolves both directions, whichever side plans
    //  first. A bind that comes later adds its own when it attaches.
    ctx_t *const ctx = get_ctx ();
    ctx->record_auto_hwm_endpoint_policy (
      make_auto_hwm_queue_policy (pipes_[0]->out_physical_queue (), true));
    ctx->record_auto_hwm_endpoint_policy (
      make_auto_hwm_queue_policy (pipes_[0]->in_physical_queue (), false));
    if (peer_socket_) {
        ctx->record_auto_hwm_endpoint_policy (
          peer_socket_->make_auto_hwm_queue_policy (pipes_[1]->in_physical_queue (), false));
        ctx->record_auto_hwm_endpoint_policy (
          peer_socket_->make_auto_hwm_queue_policy (pipes_[1]->out_physical_queue (), true));
    }
    return 0;
}

int zlink::socket_base_t::pend_inproc_endpoint (const char *endpoint_uri_, uint64_t pair_id_)
{
    // The peer type is unknown, so only Application exists. The bind adds
    // Completion if it reveals ROUTER-ROUTER.
    pipe_t *pipes[2] = {NULL, NULL};
    if (create_inproc_application_lane (NULL, endpoint_uri_, pair_id_, pipes) != 0)
        return -1;
    const inproc_peer_t local (this, options);
    pipes[0]->set_max_message_bytes (local.max_message_bytes);
    send_routing_id (pipes[0], options);

    const pending_inproc_t pending = {this, local, pipes[0], pipes[1]};
    const endpoint_t bound = get_ctx ()->pend_connection (endpoint_uri_, pending);
    if (bound.socket) {
        // A bind registered the endpoint since we looked for it.
        discard_pipepair (pipes);
        return connect_bound_inproc_endpoint (endpoint_uri_, pair_id_, bound);
    }

    // Only this half is ours now. The bind-side half belongs to whichever
    // socket takes the pending entry, which can already have happened.
    apply_pending_connect_routing_id (pair_id_, pipes[0]);
    endpoint_runtime ().inprocs.emplace (endpoint_uri_, pipes[0], options.connection_attempt);
    attach_pipe (pipes[0], false, true, false);
    return 0;
}

int zlink::socket_base_t::connect_bound_inproc_endpoint (const char *endpoint_uri_,
                                                         uint64_t pair_id_,
                                                         const endpoint_t &peer_)
{
    const bool paired_transport = pair_id_ != 0;
    const unsigned char lane_count =
      paired_transport ? zmp_control::expected_transport_lane_count (
                           options.type, peer_.options.type)
                       : 0;
    if (paired_transport && lane_count == 0) {
        // The registry pinned the bind socket until the first bind command
        // consumes that reservation. No lane is created for an incompatible
        // peer, so release the reservation explicitly.
        send_inproc_connected (peer_.socket);
        errno = EPROTONOSUPPORT;
        return -1;
    }

    const inproc_peer_t local (this, options);
    const inproc_peer_t remote (peer_.socket, peer_.options);
    pipe_t *application_pipe = NULL;
    for (size_t lane_index = 0; lane_index < (lane_count == 2u ? 2u : 1u); ++lane_index) {
        const bool application = lane_index == 0;
        pipe_t *new_pipes[2] = {NULL, NULL};
        const int rc =
          application
            ? create_inproc_application_lane (peer_.socket, endpoint_uri_, pair_id_, new_pipes)
            : create_inproc_completion_lane (this, peer_.socket, endpoint_uri_, pair_id_,
                                             new_pipes);
        if (rc != 0) {
            if (application)
                send_inproc_connected (peer_.socket);
            else
                application_pipe->terminate (false);
            return -1;
        }

        new_pipes[0]->set_inproc_peer (remote, options.type, lane_count);
        new_pipes[1]->set_inproc_peer (local, peer_.options.type, lane_count);
        if (application && remote.receives_routing_id)
            send_routing_id (new_pipes[0], options);
        if (application && local.receives_routing_id)
            send_routing_id (new_pipes[1], peer_.options);

        const int saved_errno = errno;
        const bool peer_progress_started =
          lane_count == 1u && peer_.socket->ensure_async_command_processing () == 0;
        errno = saved_errno;
        const bool bind_sent = send_bind (peer_.socket, new_pipes[1], !application);
        const int bind_errno = errno;
        if (peer_progress_started)
            peer_.socket->request_unowned_async_command_processing_stop ();
        errno = bind_errno;
        if (!bind_sent) {
            if (application)
                send_inproc_connected (peer_.socket);
            new_pipes[0]->terminate (false);
            new_pipes[1]->terminate (false);
            if (application_pipe)
                application_pipe->terminate (false);
            errno = ECANCELED;
            return -1;
        }
        // send_bind() transfers paired pipe admission to the peer's
        // mailbox. Its attach path publishes pair readiness after
        // both lanes are validated and Router RID adoption completes;
        // reading the peer-owned RID here would race that admission.
        if (!paired_transport)
            peer_.socket->emit_inproc_connection_ready (new_pipes[1]);

        endpoint_runtime ().inprocs.emplace (endpoint_uri_, new_pipes[0],
                                             options.connection_attempt);
        admit_inproc_connection (new_pipes[0]);
        if (application)
            application_pipe = new_pipes[0];
    }
    return 0;
}

void zlink::socket_base_t::admit_inproc_connection (pipe_t *pipe_)
{
    // The CONNECT_ROUTING_ID alias is the local route identity of this connect
    // and must win over the identity the peer just published on the pipe.
    if (pipe_->get_transport_lane () == transport_lane_application)
        apply_pending_connect_routing_id (pipe_->get_transport_pair_id (), pipe_);
    attach_pipe (pipe_, false, true, true);
    emit_inproc_connection_ready (pipe_);
}

void zlink::socket_base_t::accept_pending_inprocs (
  const char *endpoint_uri_, std::vector<socket_base_t *> *progress_peers_)
{
    std::vector<pending_inproc_t> pending;
    get_ctx ()->take_pending (endpoint_uri_, NULL, this, &pending);
    // Attaching may replan Auto-HWM and acquire context and socket locks, so
    // it runs after the registry lock is released.
    for (size_t i = 0; i != pending.size (); ++i) {
        // The connector may never call its socket again, yet its READY and
        // connection row must appear. Its executor cannot start while this
        // socket's turn is held.
        if (pending[i].connector->try_inc_mailbox_ref ())
            progress_peers_->push_back (pending[i].connector);
        accept_pending_inproc (endpoint_uri_, pending[i]);
    }
}

void zlink::socket_base_t::accept_pending_inproc (const char *endpoint_uri_,
                                                  const pending_inproc_t &pending_)
{
    pipe_t *const pipe = pending_.bind_pipe;
    const uint64_t pair_id = pipe->get_transport_pair_id ();
    const unsigned char lane_count =
      pair_id != 0 ? zmp_control::expected_transport_lane_count (
                       pending_.connect_peer.socket_type, options.type)
                   : 0;
    pipe_t *completion[2] = {NULL, NULL};
    if ((pair_id != 0 && lane_count == 0)
        || (lane_count == 2u
            && create_inproc_completion_lane (pending_.connector, this, endpoint_uri_, pair_id,
                                              completion)
                 != 0)) {
        // The peers cannot talk. Attaching a pipe that already ends does not
        // admit it; this socket only finishes the termination handshake, and
        // the connector sees an ordinary peer termination on its own half.
        pipe->terminate (false);
        attach_pipe (pipe);
        pending_.connect_pipe->release_lifetime_ref ();
        send_inproc_connected (pending_.connector);
        return;
    }

    // The connector staged its routing ID before it knew who would read it.
    if (!options.recv_routing_id) {
        msg_t msg;
        const bool ok = pipe->read (&msg);
        zlink_assert (ok);
        const int rc = msg.close ();
        errno_assert (rc == 0);
    }
    pipe->set_inproc_peer (pending_.connect_peer, options.type, lane_count);
    if (pending_.connect_peer.receives_routing_id)
        send_routing_id (pipe, options);

    // The connector's admission is queued before ours, as on the direct
    // connect path. Admission here may retire the pipe at once (REJECT); its
    // termination then follows in the connector's mailbox, so the connector
    // admits the pipe, drains it and observes the termination edge.
    inproc_accepted_t *const accepted = new (std::nothrow) inproc_accepted_t{
      pending_.connect_pipe, completion[0], lane_count, inproc_peer_t (this, options)};
    alloc_assert (accepted);
    send_inproc_accepted (pending_.connector, accepted);

    if (completion[1]) {
        completion[1]->set_inproc_peer (pending_.connect_peer, options.type, lane_count);
        attach_pipe (completion[1]);
        emit_inproc_connection_ready (completion[1]);
    }
    attach_pipe (pipe);
    emit_inproc_connection_ready (pipe);
}

void zlink::socket_base_t::process_inproc_accepted (inproc_accepted_t *accepted_)
{
    const std::unique_ptr<inproc_accepted_t> accepted (accepted_);
    pipe_t *const application = accepted->application;
    pipe_t *const completion = accepted->completion;
    if (application->is_lifecycle_active ()) {
        application->set_inproc_peer (accepted->bind_peer, options.type, accepted->lane_count);
        admit_inproc_connection (application);
        if (completion) {
            completion->set_inproc_peer (accepted->bind_peer, options.type,
                                         accepted->lane_count);
            endpoint_runtime ().inprocs.emplace (
              application->get_endpoint_pair ().identifier ().c_str (), completion,
              endpoint_runtime ().inprocs.attempt_for_pipe (application));
            admit_inproc_connection (completion);
        }
    } else if (completion) {
        // A disconnect or close in an earlier turn ended this connection.
        // Attaching only gives the late lane an owner for its termination.
        completion->terminate (false);
        attach_pipe (completion);
    }
    application->release_lifetime_ref ();
}

int zlink::socket_base_t::create_connect_session (
  const std::string &protocol_, const std::string &address_,
  const endpoint_uri_pair_t &endpoint_pair_, io_thread_t *io_thread_,
  const options_t &lane_options_,
  const std::shared_ptr<transport_pair_state_t> &pair_state_,
  const std::shared_ptr<transport_pair_connect_intent_t> &intent_)
{
    address_t *paddr =
      new (std::nothrow) address_t (protocol_, address_, this->get_ctx ());
    alloc_assert (paddr);
    if (resolve_connect_address (protocol_, address_, paddr) != 0) {
        LIBZLINK_DELETE (paddr);
        return -1;
    }

    return create_resolved_connect_session (
      paddr, endpoint_pair_, io_thread_, lane_options_, pair_state_, intent_);
}

int zlink::socket_base_t::create_resolved_connect_session (
  address_t *paddr, const endpoint_uri_pair_t &endpoint_pair_,
  io_thread_t *io_thread_, const options_t &lane_options_,
  const std::shared_ptr<transport_pair_state_t> &pair_state_,
  const std::shared_ptr<transport_pair_connect_intent_t> &intent_)
{
    zlink_assert (paddr);
    const bool paired_transport = pair_state_.get () != NULL;
    const bool subscribe_to_all = false;
    const uint64_t pair_id = paired_transport ? intent_->pair_id : 0;
    const uint64_t pair_generation =
      paired_transport ? pair_state_->current_generation () : 0;

    session_base_t *session = session_base_t::create (
      io_thread_, true, this, lane_options_, paddr);
    errno_assert (session);
    pipe_t *newpipe = NULL;

    if (lane_options_.immediate != 1 || subscribe_to_all) {
        object_t *parents[2] = {this, session};
        pipe_t *new_pipes[2] = {NULL, NULL};
        const bool conflate = get_effective_conflate_option (lane_options_);
        uint64_t hwms[2] = {conflate ? 0 : lane_options_.sndhwm,
                            conflate ? 0 : lane_options_.rcvhwm};
        bool conflates[2] = {conflate, conflate};
        const physical_queue_endpoint_policy_t attach_policy =
          make_auto_hwm_queue_policy (
            std::shared_ptr<physical_queue_record_t> (), true);
        pipepair_options_t pipe_options;
        pipe_options.session_pipe = true;
        pipe_options.lane = lane_options_.transport_lane;
        pipe_options.role = attach_policy.role;
        pipe_options.planning_enabled = attach_policy.planning_enabled;
        pipe_options.session_owner_index = 1;
        const int rc =
          pipepair (parents, new_pipes, hwms, conflates, pipe_options);
        if (rc != 0) {
            const int pipepair_errno = errno;
            std::string failed_endpoint;
            paddr->to_string (failed_endpoint);
            event_connect_delayed (
              make_unconnected_connect_endpoint_pair (failed_endpoint),
              pipepair_errno);
            launch_child (session);
            term_child (session);
            errno = pipepair_errno;
            return -1;
        }
        new_pipes[0]->set_transport_pair (
          lane_options_.transport_lane, pair_id, pair_generation);
        new_pipes[1]->set_transport_pair (
          lane_options_.transport_lane, pair_id, pair_generation);
        if (lane_options_.transport_lane_count != 0) {
            new_pipes[0]->set_transport_lane_count (
              lane_options_.transport_lane_count);
            new_pipes[1]->set_transport_lane_count (
              lane_options_.transport_lane_count);
        }
        new_pipes[0]->set_locally_initiated (paired_transport);

        endpoint_uri_pair_t pipe_endpoint_pair = endpoint_pair_;
        pipe_endpoint_pair.connection_id = 0;
        new_pipes[0]->set_endpoint_pair (ZLINK_MOVE (pipe_endpoint_pair));

        if (!paired_transport)
            attach_pipe (new_pipes[0], subscribe_to_all, true);
        else if (lane_options_.transport_lane == transport_lane_application) {
            // Bind the connect-time alias to this pipe before admission so RID
            // adoption reads it from the pipe rather than a shared slot.
            apply_pending_connect_routing_id (pair_id, new_pipes[0]);
            new_pipes[0]->hold_writes_until_transport_pair_ready ();
            attach_pipe (new_pipes[0], subscribe_to_all, true, false);
        } else
            new_pipes[0]->set_event_sink (this);
        newpipe = new_pipes[0];
        session->attach_pipe (new_pipes[1]);
    }

    std::string last_endpoint;
    paddr->to_string (last_endpoint);
    if (!paired_transport
        || lane_options_.transport_lane == transport_lane_application)
        endpoint_runtime ().set_last_endpoint (last_endpoint);
    if (paired_transport)
        add_transport_pair_endpoint (
          endpoint_pair_, static_cast<own_t *> (session), newpipe, pair_state_,
          intent_, lane_options_.transport_lane);
    else
        add_endpoint (endpoint_pair_, static_cast<own_t *> (session), newpipe);
    return 0;
}

bool zlink::socket_base_t::socket_has_endpoint_history () const
{
    return !endpoint_runtime ().last_endpoint_uri ().empty ();
}

bool zlink::socket_base_t::socket_has_manual_connect_endpoints () const
{
    for (endpoints_t::const_iterator it = endpoint_runtime ().endpoints.begin (),
                                     end = endpoint_runtime ().endpoints.end ();
         it != end; ++it) {
        if (it->second.local_type == endpoint_type_connect)
            return true;
    }
    return false;
}

std::string zlink::socket_base_t::resolve_tcp_addr (std::string endpoint_uri_pair_,
                                                    const char *tcp_address_)
{
    if (endpoint_runtime ().endpoints.find (endpoint_uri_pair_)
        == endpoint_runtime ().endpoints.end ()) {
        tcp_address_t *tcp_addr = new (std::nothrow) tcp_address_t ();
        alloc_assert (tcp_addr);
        int rc = tcp_addr->resolve (tcp_address_, false, options.ipv6);

        if (rc == 0) {
            tcp_addr->to_string (endpoint_uri_pair_);
            if (endpoint_runtime ().endpoints.find (endpoint_uri_pair_)
                == endpoint_runtime ().endpoints.end ()) {
                rc = tcp_addr->resolve (tcp_address_, true, options.ipv6);
                if (rc == 0)
                    tcp_addr->to_string (endpoint_uri_pair_);
            }
        }
        LIBZLINK_DELETE (tcp_addr);
    }
    return endpoint_uri_pair_;
}

void zlink::socket_base_t::add_transport_pair_endpoint (
  const endpoint_uri_pair_t &endpoint_pair_,
  own_t *endpoint_,
  pipe_t *pipe_,
  const std::shared_ptr<transport_pair_state_t> &pair_state_,
  const std::shared_ptr<transport_pair_connect_intent_t> &intent_,
  transport_lane_t lane_)
{
    endpoint_pipe_t entry (endpoint_, pipe_, endpoint_pair_.local_type, pair_state_, intent_,
                           lane_);
    entry.connection_attempt =
      intent_ ? intent_->connect_options.connection_attempt : options.connection_attempt;
    endpoint_runtime ().endpoints.ZLINK_MAP_INSERT_OR_EMPLACE (endpoint_pair_.identifier (), entry);
    launch_child (endpoint_);
}

void zlink::socket_base_t::process_transport_pair_owner_request (
  session_base_t *session_, int peer_socket_type_, uint64_t connection_id_,
  uint64_t pair_id_, uint64_t generation_, unsigned char lane_)
{
    unsigned char lane_count = 0;
    int decision_error = 0;
    std::shared_ptr<transport_pair_connect_intent_t> intent;

    if (!session_
        || !session_->claim_transport_pair_owner_request (
          connection_id_, pair_id_, generation_)) {
        decision_error = ECANCELED;
    } else if (is_terminating () || _ctx_terminated) {
        decision_error = ETERM;
    } else if (connection_id_ == 0 || pair_id_ == 0
               || generation_ == 0
               || (lane_ != transport_lane_application
                   && lane_ != transport_lane_completion)) {
        decision_error = EPROTO;
    } else {
        const transport_lane_t lane =
          static_cast<transport_lane_t> (lane_);
        for (endpoints_t::iterator it = endpoint_runtime ().endpoints.begin (),
                                   end = endpoint_runtime ().endpoints.end ();
             it != end; ++it) {
            endpoint_pipe_t &entry = it->second;
            if (entry.endpoint != static_cast<own_t *> (session_)
                || entry.transport_lane != lane
                || !entry.transport_pair_state
                || !entry.transport_pair_connect_intent
                || entry.transport_pair_connect_intent->pair_id != pair_id_
                || entry.transport_pair_state
                     != entry.transport_pair_connect_intent->pair_state
                || entry.transport_pair_state->current_generation ()
                     != generation_)
                continue;
            intent = entry.transport_pair_connect_intent;
            break;
        }
        if (!intent) {
            decision_error = ECANCELED;
        } else {
            lane_count = zmp_control::expected_transport_lane_count (
              options.type, peer_socket_type_);
            if (lane_count == 0
                || (lane == transport_lane_completion && lane_count != 2u)
                || !intent->pair_state->set_expected_lane_count (lane_count))
                decision_error = EPROTO;
        }
    }

#ifdef ZLINK_BUILD_TESTS
    if (decision_error == 0) {
        const transport_pair_owner_after_claim_test_hook_fn hook =
          owner_after_claim_test_hook.load (std::memory_order_acquire);
        if (hook
            && hook (connection_id_, pair_id_, generation_,
                     owner_after_claim_test_hook_userdata.load (
                       std::memory_order_acquire))) {
            std::lock_guard<std::mutex> lock (deferred_owner_test_sync);
            zlink_assert (!deferred_owner_test_request.active);
            deferred_owner_test_request.owner = this;
            deferred_owner_test_request.session = session_;
            deferred_owner_test_request.peer_socket_type = peer_socket_type_;
            deferred_owner_test_request.connection_id = connection_id_;
            deferred_owner_test_request.pair_id = pair_id_;
            deferred_owner_test_request.generation = generation_;
            deferred_owner_test_request.lane = lane_;
            deferred_owner_test_request.active = true;
            return;
        }
    }
#endif

    address_t *prepared_completion_address = NULL;
    std::unique_ptr<options_t> completion_options;
    io_thread_t *completion_io_thread = NULL;
    endpoint_uri_pair_t completion_endpoint_pair;
    bool completion_child_exists = false;
    if (decision_error == 0 && lane_count == 2u
        && lane_ == transport_lane_application) {
        for (endpoints_t::const_iterator it =
               endpoint_runtime ().endpoints.begin (),
                                         end = endpoint_runtime ().endpoints.end ();
             it != end; ++it) {
            if (it->second.transport_pair_connect_intent == intent
                && it->second.transport_lane == transport_lane_completion) {
                completion_child_exists = true;
                break;
            }
        }
        if (!completion_child_exists) {
            completion_options.reset (
              new (std::nothrow) options_t (intent->connect_options));
            alloc_assert (completion_options.get ());
            completion_options->zmp_metadata = true;
            completion_options->transport_lane = transport_lane_completion;
            completion_options->transport_lane_count = 2;
            completion_options->transport_pair_id = intent->pair_id;
            completion_options->transport_pair_generation = generation_;
            completion_options->transport_pair_initiator = true;
            completion_options->transport_pair_state = intent->pair_state;
            completion_options->sndhwm = 0;
            completion_options->rcvhwm = 0;
            completion_options->sndbuf =
              transport_pair_policy::completion_socket_buffer (
                completion_options->sndbuf);
            completion_options->rcvbuf =
              transport_pair_policy::completion_socket_buffer (
                completion_options->rcvbuf);

            completion_io_thread =
              choose_io_thread_transport (completion_options->affinity);
            if (!completion_io_thread)
                decision_error = EMTHREAD;
        }
        if (decision_error == 0 && !completion_child_exists) {
            completion_endpoint_pair = make_unconnected_connect_endpoint_pair (
              intent->endpoint_uri.c_str ());
            prepared_completion_address = new (std::nothrow) address_t (
              intent->protocol, intent->address, this->get_ctx ());
            alloc_assert (prepared_completion_address);
            if (resolve_connect_address (
                  intent->protocol, intent->address,
                  prepared_completion_address)
                != 0) {
                LIBZLINK_DELETE (prepared_completion_address);
                decision_error = errno != 0 ? errno : EIO;
            }
        }
    }

    std::unique_lock<std::mutex> owner_commit_guard;
    std::unique_lock<std::mutex> pair_registration_guard;
    if (decision_error == 0
        && (!session_->commit_transport_pair_owner_request (
              connection_id_, pair_id_, generation_, &owner_commit_guard)
            || !intent->pair_state->acquire_owner_registration_lease (
              generation_, &pair_registration_guard))) {
        decision_error = ECANCELED;
    }

    if (decision_error == 0 && lane_count == 2u
        && lane_ == transport_lane_application) {
        if (!completion_child_exists) {
            if (create_resolved_connect_session (
                  prepared_completion_address, completion_endpoint_pair,
                  completion_io_thread, *completion_options,
                  intent->pair_state,
                  intent)
                != 0) {
                prepared_completion_address = NULL;
                decision_error = errno != 0 ? errno : EIO;
            } else {
                prepared_completion_address = NULL;
            }
        }
    }
    LIBZLINK_DELETE (prepared_completion_address);

    // Error decisions are committed too when the owner won the exact request.
    // This lets the reserved response seqnum retire normally. A timeout that
    // changed claimed to canceled first is deliberately left canceled.
    if (session_ && !owner_commit_guard.owns_lock ())
        (void) session_->commit_transport_pair_owner_request (
          connection_id_, pair_id_, generation_, &owner_commit_guard);
    if (pair_registration_guard.owns_lock ())
        pair_registration_guard.unlock ();
    if (owner_commit_guard.owns_lock ())
        owner_commit_guard.unlock ();

    send_transport_pair_owner_decision (
      session_, connection_id_, pair_id_, generation_, lane_count,
      decision_error);
}

void zlink::socket_base_t::add_endpoint (const endpoint_uri_pair_t &endpoint_pair_,
                                         own_t *endpoint_,
                                         pipe_t *pipe_)
{
    endpoint_pipe_t entry (endpoint_, pipe_, endpoint_pair_.local_type);
    if (endpoint_pair_.local_type == endpoint_type_connect)
        entry.connection_attempt = options.connection_attempt;
    endpoint_runtime ().endpoints.ZLINK_MAP_INSERT_OR_EMPLACE (endpoint_pair_.identifier (), entry);
    launch_child (endpoint_);
}

void zlink::socket_base_t::begin_inproc_pipe_termination (
  pipe_t *pipe_, std::vector<socket_base_t *> *progress_peers_)
{
    if (!pipe_)
        return;

    const int saved_errno = errno;
    const bool paired_transport =
      options.type == ZLINK_CORE_SOCKET_DEALER
      || options.type == ZLINK_CORE_SOCKET_ROUTER;
    if (paired_transport) {
        pipe_t *peer = NULL;
        socket_base_t *peer_socket = NULL;
        {
            //  The peer socket cannot be destroyed before this pipe sends its
            //  final acknowledgement. Before sending it the pipe changes its
            //  state or drops its peer link under this lock, so a peer found
            //  here is not yet acknowledged. Pin the socket now, because finish
            //  runs after this socket's turn is released and another executor
            //  can acknowledge.
            //  A peer already acknowledged is ending its side by itself.
            scoped_lock_t lock (pipe_->_out_sync);
            peer = pipe_->retain_unacknowledged_peer_unlocked ();
            if (peer && !peer->is_session_pipe ())
                peer_socket =
                  static_cast<socket_base_t *> (peer->published_event_sink ());
            if (peer_socket && !peer_socket->try_inc_mailbox_ref ())
                peer_socket = NULL;
        }
        if (peer_socket) {
            //  The peer's delay flag belongs to this socket's turn and must be
            //  published before the termination handshake starts; once
            //  terminate() below is visible the peer's own owner reads it.
            peer->set_nodelay ();
            progress_peers_->push_back (peer_socket);
        }
        if (peer)
            peer->release_lifetime_ref ();
    }

    pipe_->send_disconnect_msg ();
    // Explicit endpoint disconnect should not defer pipe teardown. The
    // non-inproc term_endpoint path also uses terminate(false).
    pipe_->terminate (false);
    errno = saved_errno;
}

void zlink::socket_base_t::progress_inproc_peers (
  std::vector<socket_base_t *> *progress_peers_)
{
    const int saved_errno = errno;
    for (size_t i = 0; i != progress_peers_->size (); ++i) {
        socket_base_t *const peer_socket = (*progress_peers_)[i];
        if (peer_socket->ensure_async_command_processing () == 0)
            peer_socket->request_unowned_async_command_processing_stop ();
        peer_socket->dec_mailbox_ref ();
    }
    progress_peers_->clear ();
    errno = saved_errno;
}

void zlink::socket_base_t::finish_inproc_endpoint_termination (
  std::vector<pipe_t *> *terminating_pipes_,
  std::vector<socket_base_t *> *progress_peers_)
{
    progress_inproc_peers (progress_peers_);

    const int disconnect_errno = errno;
    // The endpoint and local routes are already removed. Existing command
    // owners finish the peer handshake; pipe lifetime pins survive this scope.
    for (size_t i = 0; i != terminating_pipes_->size (); ++i)
        (*terminating_pipes_)[i]->release_lifetime_ref ();
    terminating_pipes_->clear ();
    errno = disconnect_errno;
}

int zlink::socket_base_t::term_endpoint_internal (
  const char *endpoint_uri_, std::vector<pipe_t *> *terminating_pipes_,
  std::vector<socket_base_t *> *progress_peers_,
  std::vector<own_t *> *bound_children_,
  endpoint_type_t endpoint_filter_)
{
    if (unlikely (_ctx_terminated)) {
        errno = ETERM;
        return -1;
    }

    if (unlikely (!endpoint_uri_)) {
        errno = EINVAL;
        return -1;
    }

    std::string uri_protocol;
    std::string uri_path;
    if (parse_uri (endpoint_uri_, uri_protocol, uri_path) || check_protocol (uri_protocol)) {
        return -1;
    }

    const std::string endpoint_uri_str = std::string (endpoint_uri_);
    const auto fail_public_pending_for_endpoint =
      [this] (const std::string &identifier_) {
          socket_reqrep_internal::fail_pending_requests_for_logical_endpoint (
            request_reply_state (), identifier_);
          fail_blocking_send_waits_for_logical_endpoint (identifier_, ENOENT);
          xforget_request_route_endpoint (identifier_);
          if (options.type == ZLINK_CORE_SOCKET_PAIR) {
              fail_blocking_send_waits_for_logical_target (
                NULL, ZLINK_SEND_NOT_FOUND);
              return;
          }
          std::vector<pipe_t *> attached;
          snapshot_attached_pipes (&attached);
          for (size_t i = 0; i != attached.size (); ++i) {
              pipe_t *const pipe = attached[i];
              if (!pipe
                  || pipe->get_endpoint_pair ().identifier () != identifier_)
                  continue;
              blob_t routing_id;
              pipe->snapshot_routing_id (&routing_id);
              if (routing_id.size () == 0)
                  continue;
              zlink_routing_id_t rid;
              memset (&rid, 0, sizeof (rid));
              copy_routing_id_from_bytes (routing_id.data (),
                                          routing_id.size (), &rid);
              fail_blocking_send_waits_for_logical_target (
                &rid, ZLINK_SEND_NOT_FOUND);
          }
    };
    if (uri_protocol == protocol_name::inproc) {
        if (endpoint_filter_ == endpoint_type_bind) {
            //  Only the listener registration and the pipes accepted through
            //  it end; a connect registration to the same name stays.
            bool retained_connect = false;
            {
                std::lock_guard<std::recursive_mutex> attempt_lock (
                  endpoint_runtime ().attempts_sync);
                retained_connect =
                  endpoint_runtime ().inprocs.has_endpoint (endpoint_uri_str);
            }
            if (!retained_connect)
                fail_public_pending_for_endpoint (endpoint_uri_str);
            if (unregister_endpoint (endpoint_uri_str, this) != 0)
                return -1;
            std::vector<pipe_t *> attached;
            snapshot_attached_pipes (&attached);
            for (size_t i = 0; i != attached.size (); ++i) {
                pipe_t *const pipe = attached[i];
                if (pipe
                    && pipe->get_endpoint_pair ().identifier ()
                         == endpoint_uri_str
                    && pipe->get_endpoint_pair ().local_type
                         == endpoint_type_bind) {
                    if (pipe->retain_lifetime_ref ())
                        terminating_pipes_->push_back (pipe);
                    begin_inproc_pipe_termination (pipe, progress_peers_);
                }
            }
            // The caller starts the peer executor after releasing this
            // socket's turn; reciprocal acknowledgement remains asynchronous.
            return 0;
        }
        const bool cancelled_retry =
          cancel_scheduled_inproc_reconnects (endpoint_uri_str);
        fail_public_pending_for_endpoint (endpoint_uri_str);
        std::lock_guard<std::recursive_mutex> attempt_lock (endpoint_runtime ().attempts_sync);
        const auto removed_attempt = endpoint_runtime ().inprocs.has_endpoint (endpoint_uri_str);
        const int rc = endpoint_runtime ().inprocs.erase_pipes (
          endpoint_uri_str, this, terminating_pipes_, progress_peers_);
        if (rc == 0 && removed_attempt) {
            endpoint_runtime ().attempt_revision.fetch_add (1, std::memory_order_release);
            static_cast<mailbox_t *> (get_mailbox ())->signal ();
        }
        if (rc != 0 && cancelled_retry)
            return 0;
        return rc;
    }

    const std::string resolved_endpoint_uri =
      (uri_protocol == protocol_name::tcp
#ifdef ZLINK_HAVE_TLS
       || uri_protocol == protocol_name::tls
#endif
       )
        ? resolve_tcp_addr (endpoint_uri_str, uri_path.c_str ())
        : endpoint_uri_str;

    const std::pair<endpoints_t::iterator, endpoints_t::iterator> range =
      endpoint_runtime ().endpoints.equal_range (resolved_endpoint_uri);
    if (range.first == range.second) {
        errno = ENOENT;
        return -1;
    }

    size_t matching_endpoints = 0;
    bool retained_endpoint = false;
    for (endpoints_t::iterator it = range.first; it != range.second; ++it)
        if (it->second.local_type == endpoint_filter_)
            ++matching_endpoints;
        else
            retained_endpoint = true;
    if (matching_endpoints == 0) {
        errno = ENOENT;
        return -1;
    }
    bound_children_->reserve (matching_endpoints);
    // URI-based waiters and route history may also belong to a retained bind.
    if (!retained_endpoint)
        fail_public_pending_for_endpoint (resolved_endpoint_uri);

    for (endpoints_t::iterator it = range.first; it != range.second;) {
        endpoints_t::iterator current = it++;
        if (current->second.local_type != endpoint_filter_)
            continue;
        //  A disconnect ends the whole pair. Without this the surviving lane's
        //  session would treat the peer pipe termination as a transport failure
        //  and redial an endpoint the caller has just removed.
        if (current->second.transport_pair_state)
            current->second.transport_pair_state->disable_reconnect ();
        if (current->second.transport_pair_connect_intent)
            forget_pending_connect_routing_id (
              current->second.transport_pair_connect_intent->pair_id);
        if (current->second.pipe != NULL)
            current->second.pipe->terminate (false);
        if (current->second.local_type == endpoint_type_bind)
            bound_children_->push_back (current->second.endpoint);
        else if (current->second.endpoint)
            term_child (current->second.endpoint);
        {
            std::lock_guard<std::recursive_mutex> lock (endpoint_runtime ().attempts_sync);
            if (current->second.connection_attempt
                && current->second.connection_attempt->registration
                     == connection_attempt_result_t::registered) {
                current->second.connection_attempt->registration =
                  connection_attempt_result_t::removed;
                endpoint_runtime ().attempt_revision.fetch_add (1, std::memory_order_release);
                static_cast<mailbox_t *> (get_mailbox ())->signal ();
            }
            endpoint_runtime ().endpoints.erase (current);
        }
    }

    for (size_t i = 0, size = endpoint_runtime ().attached_pipe_count (); i != size; ++i) {
        pipe_t *const pipe = endpoint_runtime ().attached_pipe (i);
        if (!pipe)
            continue;
        if (pipe->get_endpoint_pair ().identifier () == resolved_endpoint_uri
            && pipe->get_endpoint_pair ().local_type == endpoint_filter_)
            pipe->terminate (false);
    }
    return 0;
}

int zlink::socket_base_t::term_endpoint (const char *endpoint_uri_,
                                         endpoint_type_t endpoint_filter_)
{
    socket_public_api_scope_t admission (lifecycle_coordinator ());
    if (!admission.acquired ())
        return -1;

    std::vector<pipe_t *> terminating_pipes;
    std::vector<socket_base_t *> progress_peers;
    std::vector<own_t *> bound_children;
    int term_rc = 0;
    int term_errno = 0;
    {
        socket_public_api_lock_scope_t guard (lifecycle_coordinator ());
        const int rc = process_commands (0, false);
        if (unlikely (rc != 0))
            return -1;
        term_rc = term_endpoint_internal (endpoint_uri_, &terminating_pipes,
                                          &progress_peers,
                                          &bound_children,
                                          endpoint_filter_);
        term_errno = errno;
    }

    // The socket still owns these listeners. Release each one without the
    // turn, then take the turn to request its termination.
    for (size_t i = 0; i != bound_children.size (); ++i) {
        own_t *const child = bound_children[i];
        release_endpoint (child);
        socket_public_api_lock_scope_t guard (lifecycle_coordinator ());
        term_child (child);
    }

    finish_inproc_endpoint_termination (&terminating_pipes,
                                        &progress_peers);
    if (term_rc != 0) {
        errno = term_errno;
        return -1;
    }

    // Install progress after the synchronous listener release has completed:
    // its I/O thread must not wait on our API lock while we wait for it. The
    // normal idle boundary retains the executor until child/pipe teardown ends.
    // A zero-I/O-thread context keeps application-owned command progress.
    transport_pair_owner_progress_scope_t progress_owner (this);
    if (get_ctx ()->choose_io_thread (0)) {
        if (acquire_transport_pair_owner_progress () != 0)
            return -1;
        *progress_owner.held_state () = true;
    }

    return 0;
}

int zlink::socket_base_t::term_peer_rid (const zlink_routing_id_t *peer_rid_)
{
    if (!peer_rid_ || peer_rid_->size == 0) {
        errno = EINVAL;
        return -1;
    }

    socket_public_api_scope_t admission (lifecycle_coordinator ());
    if (!admission.acquired ())
        return -1;

    // A public BUSY result must be decided before RID termination commits.
    // Hold the command-progress owner first, then revalidate the RID under the
    // public API lock below. Once xterm_peer_rid succeeds, this call therefore
    // owns enough progress to finish the same lifecycle as term_endpoint.
    transport_pair_owner_progress_scope_t progress_owner (this);
    if (get_ctx ()->choose_io_thread (0)) {
        if (acquire_transport_pair_owner_progress () != 0)
            return -1;
        *progress_owner.held_state () = true;
    }

    std::vector<pipe_t *> terminating_pipes;
    std::vector<socket_base_t *> progress_peers;
    int term_rc = 0;
    int term_errno = 0;
    {
        socket_public_api_lock_scope_t guard (lifecycle_coordinator ());

        if (unlikely (_ctx_terminated)) {
            errno = ETERM;
            return -1;
        }

        const int rc = process_commands (0, false);
        if (unlikely (rc != 0))
            return -1;

        pipe_t *target = NULL;
        bool delay = false;
        term_rc = xterm_peer_rid (peer_rid_, &target, &delay);
        term_errno = errno;
        if (term_rc == 0) {
            zlink_assert (target);
            std::string protocol;
            std::string path;
            const std::string &endpoint =
              target->get_endpoint_pair ().identifier ();
            const bool inproc = !delay
                                && parse_uri (endpoint.c_str (), protocol,
                                              path)
                                     == 0
                                && protocol == protocol_name::inproc;
            if (inproc) {
                terminating_pipes.push_back (target);
                begin_inproc_pipe_termination (target,
                                               &progress_peers);
            } else {
                target->terminate (delay);
                target->release_lifetime_ref ();
            }
        }
    }

    finish_inproc_endpoint_termination (&terminating_pipes,
                                        &progress_peers);
    if (term_rc != 0) {
        errno = term_errno;
        return -1;
    }

    return 0;
}


bool zlink::socket_base_t::has_connection_attempt_change () const
{
    return endpoint_runtime ().attempt_revision.load (std::memory_order_acquire)
           != endpoint_runtime ().observed_attempt_revision.load (std::memory_order_acquire);
}

int zlink::socket_base_t::connection_attempts_snapshot (zlink_connection_attempt_t *rows_,
                                                        size_t capacity_,
                                                        size_t *count_,
                                                        char *bytes_,
                                                        size_t bytes_capacity_,
                                                        size_t *required_)
{
    socket_public_api_scope_t admission (lifecycle_coordinator ());
    if (!admission.acquired ())
        return -1;
    socket_public_api_lock_scope_t guard (lifecycle_coordinator ());
    if (options.type == ZLINK_CORE_SOCKET_STREAM) {
        errno = ENOTSUP;
        return -1;
    }
    if (_ctx_terminated) {
        errno = ETERM;
        return -1;
    }
    std::lock_guard<std::recursive_mutex> lock (endpoint_runtime ().attempts_sync);
    std::set<connection_attempt_result_t *> unique;
    endpoint_runtime ().inprocs.collect_attempts (&unique);
    for (const auto &entry : endpoint_runtime ().endpoints)
        if (entry.second.connection_attempt
            && entry.second.connection_attempt->registration
                 == connection_attempt_result_t::registered)
            unique.insert (entry.second.connection_attempt.get ());
    *count_ = unique.size ();
    *required_ = 0;
    for (const auto *result : unique)
        *required_ += result->endpoint.size () + 1;
    if (capacity_ < *count_ || bytes_capacity_ < *required_) {
        errno = ENOBUFS;
        return -1;
    }
    size_t index = 0, offset = 0;
    for (const auto *result : unique) {
        rows_[index] = result->row;
        rows_[index].endpoint_offset = offset;
        rows_[index++].endpoint_length = result->endpoint.size ();
        memcpy (bytes_ + offset, result->endpoint.c_str (), result->endpoint.size () + 1);
        offset += result->endpoint.size () + 1;
    }
    endpoint_runtime ().observed_attempt_revision.store (
      endpoint_runtime ().attempt_revision.load (std::memory_order_acquire),
      std::memory_order_release);
    errno = 0;
    return 0;
}

void zlink::socket_base_t::report_connection_attempt (const connection_attempt_context_t &context_,
                                                      bool ready_,
                                                      int error_,
                                                      uint32_t stage_,
                                                      uint32_t kind_,
                                                      uint32_t disconnect_reason_,
                                                      uint64_t connection_id_)
{
    const auto &result = context_.connection_attempt;
    if (!result)
        return;
    std::lock_guard<std::recursive_mutex> lock (endpoint_runtime ().attempts_sync);
    if (result->registration == connection_attempt_result_t::removed)
        return;
    const auto &pair = context_.transport_pair_state;
    const bool matches_ready =
      result->ready_pair_id == context_.transport_pair_id
      && result->ready_generation == context_.transport_pair_generation
      && (context_.transport_pair_id != 0 || !connection_id_ || !result->ready_connection_id
          || result->ready_connection_id == connection_id_);
    if (pair && context_.transport_pair_generation != pair->current_generation ()
        && !(!ready_ && stage_ == ZLINK_CONNECTION_STAGE_ESTABLISHED && matches_ready
             && result->row.state == ZLINK_CONNECTION_CONNECTED))
        return;
    if (pair && result->row.state != ZLINK_CONNECTION_CONNECTED) {
        if (result->outcome_generation != context_.transport_pair_generation) {
            result->outcome_generation = context_.transport_pair_generation;
            result->failed_lanes = 0;
            result->pending_failure = {};
        }
        const unsigned lane_bit = context_.transport_lane == transport_lane_completion ? 2u : 1u;
        if (ready_)
            result->failed_lanes &= ~lane_bit;
        else {
            result->failed_lanes |= lane_bit;
            result->pending_failure = {kind_, stage_, error_, disconnect_reason_};
        }
        const unsigned expected = pair->expected_ready_mask ();
        const unsigned ready = pair->ready_lanes.load (std::memory_order_acquire);
        if (expected && ((ready | result->failed_lanes) & expected) != expected)
            return;
        if (result->failed_lanes) {
            // A ready report cannot confirm an already published failure again.
            if (ready_ && result->pending_failure.stage == ZLINK_CONNECTION_STAGE_NONE)
                return;
            ready_ = false;
            kind_ = result->pending_failure.kind;
            stage_ = result->pending_failure.stage;
            error_ = result->pending_failure.normalized_errno;
            disconnect_reason_ = result->pending_failure.disconnect_reason;
        }
    }
    if (ready_) {
        if (context_.transport_pair_state) {
            const auto &pair = context_.transport_pair_state;
            const unsigned mask = pair->expected_ready_mask ();
            if (!mask || (pair->ready_lanes.load (std::memory_order_acquire) & mask) != mask)
                return;
        }
        result->ready_connection_id = connection_id_;
        result->ready_pair_id = context_.transport_pair_id;
        result->ready_generation = context_.transport_pair_generation;
        if (result->row.state == ZLINK_CONNECTION_CONNECTED)
            return;
        result->row.state = ZLINK_CONNECTION_CONNECTED;
    } else {
        if (stage_ == ZLINK_CONNECTION_STAGE_ESTABLISHED
            && result->row.state == ZLINK_CONNECTION_CONNECTED && !matches_ready)
            return;
        if (stage_ == ZLINK_CONNECTION_STAGE_ESTABLISHED
            && result->row.state != ZLINK_CONNECTION_CONNECTED
            && !(matches_ready
                 && result->row.last_failure.kind == ZLINK_CONNECTION_FAILURE_CONNECTION_LOST)) {
            stage_ = ZLINK_CONNECTION_STAGE_CORE_HANDSHAKE;
            kind_ = ZLINK_CONNECTION_FAILURE_PROTOCOL_FAILED;
        }
        if (result->row.state == ZLINK_CONNECTION_CONNECTED
            && stage_ != ZLINK_CONNECTION_STAGE_ESTABLISHED)
            return;
#ifdef ZLINK_HAVE_WINDOWS
        switch (error_) {
            case WSAECONNREFUSED:
                error_ = ECONNREFUSED;
                break;
            case WSAETIMEDOUT:
                error_ = ETIMEDOUT;
                break;
            case WSAENETUNREACH:
                error_ = ENETUNREACH;
                break;
            case WSAEHOSTUNREACH:
                error_ = EHOSTUNREACH;
                break;
            case WSAHOST_NOT_FOUND:
                error_ = EHOSTUNREACH;
                kind_ = ZLINK_CONNECTION_FAILURE_NAME_RESOLUTION;
                break;
        }
#endif
        if (!kind_) {
            if (stage_ == ZLINK_CONNECTION_STAGE_ESTABLISHED)
                kind_ = ZLINK_CONNECTION_FAILURE_CONNECTION_LOST;
            else if (stage_ == ZLINK_CONNECTION_STAGE_RESOLVE)
                kind_ = ZLINK_CONNECTION_FAILURE_NAME_RESOLUTION;
            else if (error_ == ECONNREFUSED)
                kind_ = ZLINK_CONNECTION_FAILURE_REFUSED;
            else if (error_ == ENOENT)
                kind_ = ZLINK_CONNECTION_FAILURE_ENDPOINT_MISSING;
            else if (error_ == ETIMEDOUT)
                kind_ = ZLINK_CONNECTION_FAILURE_TIMED_OUT;
            else if (error_ == ENETUNREACH || error_ == EHOSTUNREACH)
                kind_ = ZLINK_CONNECTION_FAILURE_UNREACHABLE;
            else
                kind_ = ZLINK_CONNECTION_FAILURE_OTHER;
        }
        result->row.state = ZLINK_CONNECTION_ATTEMPT_FAILED;
        result->row.last_failure = {kind_, stage_, error_, disconnect_reason_};
        result->row.last_failure_id = endpoint_runtime ().allocate_attempt_token ();
        result->pending_failure = {};
    }
    result->row.revision = endpoint_runtime ().allocate_attempt_token ();
    if (result->registration == connection_attempt_result_t::registered) {
        endpoint_runtime ().attempt_revision.fetch_add (1, std::memory_order_release);
        static_cast<mailbox_t *> (get_mailbox ())->signal ();
    }
}

void zlink::socket_base_t::update_inproc_connection_attempt (pipe_t *pipe_, bool ready_)
{
    if (!pipe_ || pipe_->is_session_pipe ())
        return;
    const connection_attempt_context_t context = {
      endpoint_runtime ().inprocs.attempt_for_pipe (pipe_), options.transport_pair_state,
      pipe_->get_transport_pair_id (), pipe_->get_transport_pair_generation (),
      options.transport_lane};
    if (!context.connection_attempt)
        return;
    if (ready_ && pipe_->get_transport_pair_id () != 0
        && !pipe_->transport_pair_application_ready_cached ())
        return;
    report_connection_attempt (
      context, ready_, 0, ready_ ? ZLINK_CONNECTION_STAGE_NONE : ZLINK_CONNECTION_STAGE_ESTABLISHED,
      ready_ ? 0 : ZLINK_CONNECTION_FAILURE_CONNECTION_LOST,
      ready_ ? 0 : ZLINK_DISCONNECT_REASON_UNKNOWN, pipe_->get_endpoint_pair ().connection_id);
}
