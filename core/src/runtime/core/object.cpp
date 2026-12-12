/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include "core/wake_trace.hpp"
#include <string.h>
#include <stdarg.h>

#include "core/object.hpp"
#include "core/ctx.hpp"
#include "utils/err.hpp"
#include "utils/condition_variable.hpp"
#include "core/pipe.hpp"
#include "core/io_thread.hpp"
#include "core/session_base.hpp"
#include "sockets/common/socket_base.hpp"

namespace zlink
{
struct release_endpoint_completion_t
{
    release_endpoint_completion_t () : released (false) {}

    void complete ()
    {
        scoped_lock_t lock (sync);
        released = true;
        cv.broadcast ();
    }

    void wait ()
    {
        scoped_lock_t lock (sync);
        while (!released)
            cv.wait (&sync, -1);
    }

    mutex_t sync;
    condition_variable_t cv;
    bool released;
};
}

namespace
{
zlink::pipe_t *pipe_command_destination (const zlink::command_t &cmd_)
{
    switch (cmd_.type) {
        case zlink::command_t::bind:
            return cmd_.args.bind.pipe;
        case zlink::command_t::activate_read:
        case zlink::command_t::activate_write:
        case zlink::command_t::flow_state:
        case zlink::command_t::peer_weight:
        case zlink::command_t::hiccup:
        case zlink::command_t::pipe_term:
        case zlink::command_t::pipe_term_ack:
        case zlink::command_t::pipe_hwm:
            return static_cast<zlink::pipe_t *> (cmd_.destination);
        default:
            return NULL;
    }
}
}

zlink::object_t::object_t (ctx_t *ctx_, uint32_t tid_) : _ctx (ctx_), _tid (tid_)
{
}

zlink::object_t::object_t (object_t *parent_) : _ctx (parent_->_ctx), _tid (parent_->_tid)
{
}

zlink::object_t::~object_t ()
{
}

uint32_t zlink::object_t::get_tid () const
{
    return _tid;
}

void zlink::object_t::set_tid (uint32_t id_)
{
    _tid = id_;
}

zlink::ctx_t *zlink::object_t::get_ctx () const
{
    return _ctx;
}

void zlink::object_t::process_command (const command_t &cmd_)
{
    switch (cmd_.type) {
        case command_t::activate_read:
            ZLINK_WAKE_RECORD ("activate_read_dispatch pipe", this);
            process_activate_read ();
            break;

        case command_t::activate_write: {
            ZLINK_WAKE_CREDIT_SCOPE (cmd_.destination,
                                     cmd_.args.activate_write.generation,
                                     cmd_.args.activate_write.bytes_read);
            ZLINK_WAKE_RECORD ("credit_dispatch pipe generation bytes post_id",
                               cmd_.destination, cmd_.args.activate_write.generation,
                               cmd_.args.activate_write.bytes_read, wake_trace::post_id ());
            process_activate_write (cmd_.args.activate_write.generation,
                                    cmd_.args.activate_write.msgs_read,
                                    cmd_.args.activate_write.bytes_read);
            ZLINK_WAKE_RECORD ("credit_dispatch_return pipe generation bytes",
                               cmd_.destination, cmd_.args.activate_write.generation,
                               cmd_.args.activate_write.bytes_read);
            break;
        }

        case command_t::flow_state:
            process_flow_state (cmd_.args.flow_state.state,
                                cmd_.args.flow_state.epoch);
            break;

        case command_t::peer_weight:
            process_peer_weight (cmd_.args.peer_weight.weight,
                                 cmd_.args.peer_weight.connection_id);
            break;

        case command_t::request_completion:
            break;

        case command_t::transport_pair_owner_request:
            process_transport_pair_owner_request (
              cmd_.args.transport_pair_owner_request.session,
              cmd_.args.transport_pair_owner_request.peer_socket_type,
              cmd_.args.transport_pair_owner_request.connection_id,
              cmd_.args.transport_pair_owner_request.pair_id,
              cmd_.args.transport_pair_owner_request.generation,
              cmd_.args.transport_pair_owner_request.lane);
            process_seqnum ();
            break;

        case command_t::transport_pair_owner_decision:
            process_transport_pair_owner_decision (
              cmd_.args.transport_pair_owner_decision.connection_id,
              cmd_.args.transport_pair_owner_decision.pair_id,
              cmd_.args.transport_pair_owner_decision.generation,
              cmd_.args.transport_pair_owner_decision.lane_count,
              cmd_.args.transport_pair_owner_decision.error_number);
            process_seqnum ();
            break;

        case command_t::stop:
            process_stop ();
            break;

        case command_t::plug:
            process_plug ();
            process_seqnum ();
            break;

        case command_t::own:
            process_own (cmd_.args.own.object);
            process_seqnum ();
            break;

        case command_t::attach:
            process_attach (cmd_.args.attach.engine);
            process_seqnum ();
            break;

        case command_t::bind:
            process_bind (cmd_.args.bind.pipe);
            process_seqnum ();
            break;

        case command_t::hiccup:
            process_hiccup (cmd_.args.hiccup.pipe,
                            cmd_.args.hiccup.generation);
            break;

        case command_t::pipe_term:
            process_pipe_term ();
            break;

        case command_t::pipe_term_ack:
            process_pipe_term_ack ();
            break;

        case command_t::pipe_hwm:
            process_pipe_hwm (cmd_.args.pipe_hwm.inhwm, cmd_.args.pipe_hwm.outhwm);
            break;

        case command_t::term_req:
            process_term_req (cmd_.args.term_req.object);
            process_seqnum ();
            break;

        case command_t::term:
            process_term (cmd_.args.term.linger);
            break;

        case command_t::term_ack:
            process_term_ack ();
            break;

        case command_t::release_endpoint:
            process_release_endpoint ();
            process_seqnum ();
            cmd_.args.release_endpoint.completion->complete ();
            break;

        case command_t::term_endpoint:
            process_term_endpoint (cmd_.args.term_endpoint.endpoint,
                                   cmd_.args.term_endpoint.intent_id);
            break;

        case command_t::reap:
            process_reap (cmd_.args.reap.socket);
            break;

        case command_t::reaped:
            process_reaped ();
            break;

        case command_t::inproc_connected:
            process_seqnum ();
            break;

        case command_t::conn_failed:
            process_conn_failed ();
            break;

        case command_t::done:
        default:
            fprintf (stderr, "[object-cmd] unexpected command type=%d this=%p tid=%u dest=%p\n",
                     static_cast<int> (cmd_.type), static_cast<void *> (this),
                     static_cast<unsigned int> (_tid), static_cast<void *> (cmd_.destination));
            fflush (stderr);
            zlink_assert (false);
    }

    pipe_t *pipe = pipe_command_destination (cmd_);
    if (pipe)
        pipe->release_lifetime_ref ();
}

int zlink::object_t::register_endpoint (const char *addr_, const endpoint_t &endpoint_)
{
    return _ctx->register_endpoint (addr_, endpoint_);
}

int zlink::object_t::unregister_endpoint (const std::string &addr_, socket_base_t *socket_)
{
    return _ctx->unregister_endpoint (addr_, socket_);
}

void zlink::object_t::unregister_endpoints (socket_base_t *socket_)
{
    return _ctx->unregister_endpoints (socket_);
}

zlink::endpoint_t zlink::object_t::find_endpoint (const char *addr_) const
{
    return _ctx->find_endpoint (addr_);
}

bool zlink::object_t::pend_connection (const std::string &addr_,
                                       const endpoint_t &endpoint_,
                                       pipe_t **pipes_)
{
    return _ctx->pend_connection (addr_, endpoint_, pipes_);
}

void zlink::object_t::connect_pending (const char *addr_, zlink::socket_base_t *bind_socket_)
{
    return _ctx->connect_pending (addr_, bind_socket_);
}

void zlink::object_t::destroy_socket (socket_base_t *socket_)
{
    _ctx->destroy_socket (socket_);
}

zlink::io_thread_t *zlink::object_t::choose_io_thread (uint64_t affinity_) const
{
    return _ctx->choose_io_thread (affinity_);
}

zlink::io_thread_t *
zlink::object_t::choose_io_thread_transport (uint64_t affinity_) const
{
    return _ctx->choose_io_thread_transport (affinity_);
}

zlink::io_thread_t *zlink::object_t::choose_io_thread_stream (uint64_t affinity_) const
{
    return _ctx->choose_io_thread_stream (affinity_);
}

void zlink::object_t::send_stop ()
{
    //  'stop' command goes always from administrative thread to
    //  the current object.
    command_t cmd;
    cmd.destination = this;
    cmd.type = command_t::stop;
    _ctx->send_command (_tid, cmd);
}

void zlink::object_t::send_plug (own_t *destination_, bool inc_seqnum_)
{
    if (inc_seqnum_)
        destination_->inc_seqnum ();

    command_t cmd;
    cmd.destination = destination_;
    cmd.type = command_t::plug;
    send_command (cmd);
}

void zlink::object_t::send_own (own_t *destination_, own_t *object_)
{
    destination_->inc_seqnum ();
    command_t cmd;
    cmd.destination = destination_;
    cmd.type = command_t::own;
    cmd.args.own.object = object_;
    send_command (cmd);
}

void zlink::object_t::send_attach (session_base_t *destination_,
                                   i_engine *engine_,
                                   bool inc_seqnum_)
{
    if (inc_seqnum_)
        destination_->inc_seqnum ();

    command_t cmd;
    cmd.destination = destination_;
    cmd.type = command_t::attach;
    cmd.args.attach.engine = engine_;
    send_command (cmd);
}

void zlink::object_t::send_conn_failed (session_base_t *destination_)
{
    command_t cmd;
    cmd.destination = destination_;
    cmd.type = command_t::conn_failed;
    send_command (cmd);
}

void zlink::object_t::send_transport_pair_owner_request (
  socket_base_t *destination_, session_base_t *session_, int peer_socket_type_,
  uint64_t connection_id_, uint64_t pair_id_, uint64_t generation_,
  unsigned char lane_)
{
    destination_->inc_seqnum ();
    command_t cmd;
    memset (&cmd, 0, sizeof (cmd));
    cmd.destination = destination_;
    cmd.type = command_t::transport_pair_owner_request;
    cmd.args.transport_pair_owner_request.session = session_;
    cmd.args.transport_pair_owner_request.peer_socket_type = peer_socket_type_;
    cmd.args.transport_pair_owner_request.connection_id = connection_id_;
    cmd.args.transport_pair_owner_request.pair_id = pair_id_;
    cmd.args.transport_pair_owner_request.generation = generation_;
    cmd.args.transport_pair_owner_request.lane = lane_;
    send_command (cmd);
}

void zlink::object_t::send_transport_pair_owner_decision (
  session_base_t *destination_, uint64_t connection_id_, uint64_t pair_id_,
  uint64_t generation_, unsigned char lane_count_, int error_number_)
{
    command_t cmd;
    memset (&cmd, 0, sizeof (cmd));
    cmd.destination = destination_;
    cmd.type = command_t::transport_pair_owner_decision;
    cmd.args.transport_pair_owner_decision.connection_id = connection_id_;
    cmd.args.transport_pair_owner_decision.pair_id = pair_id_;
    cmd.args.transport_pair_owner_decision.generation = generation_;
    cmd.args.transport_pair_owner_decision.lane_count = lane_count_;
    cmd.args.transport_pair_owner_decision.error_number = error_number_;
    send_command (cmd);
}

bool zlink::object_t::send_bind (own_t *destination_, pipe_t *pipe_, bool inc_seqnum_)
{
    if (!pipe_->retain_lifetime_ref ())
        return false;
    if (inc_seqnum_)
        destination_->inc_seqnum ();

    command_t cmd;
    cmd.destination = destination_;
    cmd.type = command_t::bind;
    cmd.args.bind.pipe = pipe_;
    send_command (cmd);
    return true;
}

void zlink::object_t::send_activate_read (pipe_t *destination_)
{
    command_t cmd;
    cmd.type = command_t::activate_read;
    if (prepare_pipe_command (destination_, cmd))
        send_prepared_command (cmd);
}

void zlink::object_t::send_activate_write (pipe_t *destination_,
                                           uint64_t generation_,
                                           uint64_t msgs_read_,
                                           uint64_t bytes_read_)
{
    command_t cmd;
    cmd.type = command_t::activate_write;
    cmd.args.activate_write.generation = generation_;
    cmd.args.activate_write.msgs_read = msgs_read_;
    cmd.args.activate_write.bytes_read = bytes_read_;
    ZLINK_WAKE_RECORD ("credit_send pipe generation bytes sender_tid",
                       destination_, generation_, bytes_read_, _tid);
    send_pipe_command (destination_, cmd, true);
}

void zlink::object_t::send_activate_write_deferred (
  pipe_t *destination_, uint64_t generation_, uint64_t msgs_read_,
  uint64_t bytes_read_)
{
    command_t cmd;
    cmd.type = command_t::activate_write;
    cmd.args.activate_write.generation = generation_;
    cmd.args.activate_write.msgs_read = msgs_read_;
    cmd.args.activate_write.bytes_read = bytes_read_;
    send_pipe_command (destination_, cmd, false);
}

void zlink::object_t::send_flow_state (pipe_t *destination_,
                                       unsigned char state_,
                                       uint64_t epoch_)
{
    command_t cmd;
    cmd.type = command_t::flow_state;
    cmd.args.flow_state.state = state_;
    cmd.args.flow_state.epoch = epoch_;
    //  Never dispatched inline: the frame that carries the state is decoded on
    //  a transport I/O thread, while the pipe's write state belongs to the
    //  socket thread. The mailbox also keeps consecutive states ordered.
    send_pipe_command (destination_, cmd, false);
}

bool zlink::object_t::send_peer_weight (pipe_t *destination_,
                                        uint32_t weight_,
                                        uint64_t connection_id_)
{
    command_t cmd;
    cmd.type = command_t::peer_weight;
    cmd.args.peer_weight.connection_id = connection_id_;
    cmd.args.peer_weight.weight = weight_;
    //  The destination pipe and its scheduler belong to the peer socket's
    //  owner. Even when both sockets share a thread id, keep this behind the
    //  mailbox boundary: the public option setter is not that owner.
    return send_pipe_command (destination_, cmd, false);
}

void zlink::object_t::send_hiccup (pipe_t *destination_, void *pipe_,
                                   uint64_t generation_)
{
    command_t cmd;
    cmd.type = command_t::hiccup;
    cmd.args.hiccup.pipe = pipe_;
    cmd.args.hiccup.generation = generation_;
    send_pipe_command (destination_, cmd, false);
}

void zlink::object_t::send_pipe_term (pipe_t *destination_)
{
    command_t cmd;
    cmd.type = command_t::pipe_term;
    send_pipe_command (destination_, cmd, false);
}

bool zlink::object_t::send_pipe_term_ack (pipe_t *destination_)
{
    command_t cmd;
    cmd.type = command_t::pipe_term_ack;
    return send_pipe_command (destination_, cmd, false);
}

void zlink::object_t::send_pipe_hwm (pipe_t *destination_,
                                     uint64_t inhwm_,
                                     uint64_t outhwm_)
{
    command_t cmd;
    cmd.type = command_t::pipe_hwm;
    cmd.args.pipe_hwm.inhwm = inhwm_;
    cmd.args.pipe_hwm.outhwm = outhwm_;
    send_pipe_command (destination_, cmd, false);
}

void zlink::object_t::send_term_req (own_t *destination_, own_t *object_)
{
    // A queued endpoint removal can outlive the child's final acknowledgement.
    // Retain the command destination through dispatch, just as OWN does.
    destination_->inc_seqnum ();
    command_t cmd;
    cmd.destination = destination_;
    cmd.type = command_t::term_req;
    cmd.args.term_req.object = object_;
    send_command (cmd);
}

void zlink::object_t::send_term (own_t *destination_, int linger_)
{
    command_t cmd;
    cmd.destination = destination_;
    cmd.type = command_t::term;
    cmd.args.term.linger = linger_;
    send_command (cmd);
}

void zlink::object_t::send_term_ack (own_t *destination_)
{
    command_t cmd;
    cmd.destination = destination_;
    cmd.type = command_t::term_ack;
    send_command (cmd);
}

void zlink::object_t::release_endpoint (own_t *destination_)
{
    // The listener keeps its I/O-thread ownership. Wait only for endpoint
    // release, independently of accepted sessions and their linger policy.
    release_endpoint_completion_t completion;
    destination_->inc_seqnum ();
    command_t cmd;
    cmd.destination = destination_;
    cmd.type = command_t::release_endpoint;
    cmd.args.release_endpoint.completion = &completion;
    send_command (cmd);
    completion.wait ();
}

void zlink::object_t::send_term_endpoint (own_t *destination_,
                                          std::string *endpoint_,
                                          uint64_t intent_id_)
{
    command_t cmd;
    cmd.destination = destination_;
    cmd.type = command_t::term_endpoint;
    cmd.args.term_endpoint.endpoint = endpoint_;
    cmd.args.term_endpoint.intent_id = intent_id_;
    send_command (cmd);
}

void zlink::object_t::send_reap (class socket_base_t *socket_)
{
    command_t cmd;
    cmd.destination = _ctx->get_reaper ();
    cmd.type = command_t::reap;
    cmd.args.reap.socket = socket_;
    send_command (cmd);
}

void zlink::object_t::send_reaped ()
{
    command_t cmd;
    cmd.destination = _ctx->get_reaper ();
    cmd.type = command_t::reaped;
    send_command (cmd);
}

void zlink::object_t::send_inproc_connected (zlink::socket_base_t *socket_)
{
    command_t cmd;
    cmd.destination = socket_;
    cmd.type = command_t::inproc_connected;
    send_command (cmd);
}

void zlink::object_t::send_done ()
{
    command_t cmd;
    cmd.destination = NULL;
    cmd.type = command_t::done;
    _ctx->send_command (ctx_t::term_tid, cmd);
}

void zlink::object_t::process_stop ()
{
    zlink_assert (false);
}

void zlink::object_t::process_plug ()
{
    zlink_assert (false);
}

void zlink::object_t::process_own (own_t *)
{
    zlink_assert (false);
}

void zlink::object_t::process_attach (i_engine *)
{
    zlink_assert (false);
}

void zlink::object_t::process_bind (pipe_t *)
{
    zlink_assert (false);
}

void zlink::object_t::process_activate_read ()
{
    zlink_assert (false);
}

void zlink::object_t::process_activate_write (uint64_t, uint64_t, uint64_t)
{
    zlink_assert (false);
}

void zlink::object_t::process_flow_state (unsigned char, uint64_t)
{
    zlink_assert (false);
}

void zlink::object_t::process_peer_weight (uint32_t, uint64_t)
{
    zlink_assert (false);
}

void zlink::object_t::process_hiccup (void *, uint64_t)
{
    zlink_assert (false);
}

void zlink::object_t::process_pipe_term ()
{
    zlink_assert (false);
}

void zlink::object_t::process_pipe_term_ack ()
{
    zlink_assert (false);
}

void zlink::object_t::process_pipe_hwm (uint64_t, uint64_t)
{
    zlink_assert (false);
}

void zlink::object_t::process_term_req (own_t *)
{
    zlink_assert (false);
}

void zlink::object_t::process_term (int)
{
    zlink_assert (false);
}

void zlink::object_t::process_term_ack ()
{
    zlink_assert (false);
}

void zlink::object_t::process_release_endpoint ()
{
    zlink_assert (false);
}

void zlink::object_t::process_term_endpoint (std::string *, uint64_t)
{
    zlink_assert (false);
}

void zlink::object_t::process_reap (class socket_base_t *)
{
    zlink_assert (false);
}

void zlink::object_t::process_reaped ()
{
    zlink_assert (false);
}

void zlink::object_t::process_seqnum ()
{
    zlink_assert (false);
}

void zlink::object_t::process_conn_failed ()
{
    zlink_assert (false);
}

void zlink::object_t::process_transport_pair_owner_request (
  session_base_t *, int, uint64_t, uint64_t, uint64_t, unsigned char)
{
    zlink_assert (false);
}

void zlink::object_t::process_transport_pair_owner_decision (
  uint64_t, uint64_t, uint64_t, unsigned char, int)
{
    zlink_assert (false);
}

bool zlink::object_t::send_pipe_command (pipe_t *destination_,
                                         command_t &cmd_,
                                         bool allow_self_dispatch_)
{
    zlink_assert (destination_);
    if (!destination_)
        return false;

    if (!prepare_pipe_command (destination_, cmd_)) {
        ZLINK_WAKE_ONLY (
            if (cmd_.type == command_t::activate_write)
                ZLINK_WAKE_RECORD ("credit_prepare_failed pipe generation bytes",
                                   destination_, cmd_.args.activate_write.generation,
                                   cmd_.args.activate_write.bytes_read);
        )
        return false;
    }
    ZLINK_WAKE_ONLY (
        if (cmd_.type == command_t::activate_write)
            ZLINK_WAKE_RECORD ("credit_prepared pipe generation bytes inline",
                               destination_, cmd_.args.activate_write.generation,
                               cmd_.args.activate_write.bytes_read,
                               allow_self_dispatch_ && destination_->get_tid () == _tid);
    )
    //  Self-dispatch runs the handler synchronously on the caller's stack, not
    //  through the mailbox. A caller that passes the inline flag must therefore
    //  hold no plain (non-recursive) mutex that the handler could take -- the
    //  pipe's own _out_sync above all.
    if (allow_self_dispatch_ && destination_->get_tid () == _tid)
        destination_->process_command (cmd_);
    else
        send_command (cmd_);
    return true;
}

bool zlink::object_t::prepare_pipe_command (pipe_t *destination_, command_t &cmd_)
{
    zlink_assert (destination_);
    if (!destination_)
        return false;

    cmd_.destination = destination_;
    return destination_->retain_lifetime_ref ();
}

#ifdef ZLINK_BUILD_TESTS
namespace
{
thread_local zlink::object_t::command_delivery_test_hook_fn delivery_hook = NULL;
thread_local void *delivery_hook_userdata = NULL;
}

void zlink::object_t::test_set_command_delivery_hook (command_delivery_test_hook_fn hook_,
                                                      void *userdata_)
{
    delivery_hook = hook_;
    delivery_hook_userdata = userdata_;
}
#endif

void zlink::object_t::send_command (const command_t &cmd_)
{
    _ctx->send_command (cmd_.destination->get_tid (), cmd_);
}

void zlink::object_t::send_prepared_command (const command_t &cmd_)
{
#ifdef ZLINK_BUILD_TESTS
    if (delivery_hook)
        delivery_hook (cmd_, delivery_hook_userdata);
#endif
    zlink_assert (cmd_.destination);
    cmd_.destination->get_ctx ()->send_command (cmd_.destination->get_tid (), cmd_);
}
