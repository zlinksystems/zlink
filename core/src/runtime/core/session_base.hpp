/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_SESSION_BASE_HPP_INCLUDED__
#define __ZLINK_SESSION_BASE_HPP_INCLUDED__

#include <stdarg.h>
#include <chrono>
#include <mutex>

#include "core/connection_close.hpp"
#include "core/own.hpp"
#include "core/io_object.hpp"
#include "core/pipe.hpp"
#include "sockets/common/socket_base.hpp"
#include "engine/i_engine.hpp"
#include "core/msg.hpp"

namespace zlink
{
class io_thread_t;
struct i_engine;
struct address_t;
class zmp_decoder_t;

#ifdef ZLINK_BUILD_TESTS
enum accepted_progress_test_stage_t
{
    accepted_progress_test_disabled,
    accepted_progress_test_hello_before_acquire,
    accepted_progress_test_hello_after_acquire,
    accepted_progress_test_ready_before_release,
    accepted_progress_test_ready_after_release,
    accepted_progress_test_disconnect_reported
};

// The hook runs on the accepted session's I/O thread.
typedef void (*accepted_progress_test_hook_fn) (accepted_progress_test_stage_t,
                                                socket_base_t *);
void test_set_accepted_progress_hook (accepted_progress_test_hook_fn hook_);
void invoke_accepted_progress_test_hook (accepted_progress_test_stage_t stage_,
                                         socket_base_t *socket_);
void test_reset_retired_connect_starts ();
size_t test_retired_connect_starts ();
#endif

class session_base_t : public own_t, public io_object_t, public i_pipe_events
{
#ifdef ZLINK_BUILD_TESTS
    friend class session_termination_test_access_t;
#endif
  public:
    //  Create a session of the particular type.
    static session_base_t *create (zlink::io_thread_t *io_thread_,
                                   bool active_,
                                   zlink::socket_base_t *socket_,
                                   const options_t &options_,
                                   address_t *addr_);

    //  To be used once only, when creating the session.
    void attach_pipe (zlink::pipe_t *pipe_);

    //  Following functions are the interface exposed towards the engine.
    void flush ();
    void rollback ();
    void clear_transport_connection_id ();
    void engine_error (bool handshaked_, zlink::i_engine::error_reason_t reason_);
    void engine_ready ();
    //  Engine calls this once the READY finish (including the ROUTER peer
    //  routing-id push and flush) is complete; returns the accepted lease.
    void engine_ready_finished ();
    void connection_attempt_failed (
      int error_, uint32_t stage_, uint32_t kind_, uint32_t reason_, uint64_t connection_id_)
    {
        if (_active)
            _socket->report_connection_attempt (options.connection_attempt_context (), false,
                                                error_, stage_, kind_, reason_, connection_id_);
    }

    //  i_pipe_events interface implementation.
    void read_activated (zlink::pipe_t *pipe_) ZLINK_FINAL;
    void write_activated (zlink::pipe_t *pipe_) ZLINK_FINAL;
    void hiccuped (zlink::pipe_t *pipe_) ZLINK_FINAL;
    void pipe_peer_draining (zlink::pipe_t *pipe_, bool wait_for_eof_) ZLINK_FINAL;
    void pipe_peer_terminated (zlink::pipe_t *pipe_, bool drain_complete_) ZLINK_FINAL;
    void pipe_terminated (zlink::pipe_t *pipe_) ZLINK_FINAL;

    //  Delivers a message. Returns 0 if successful; -1 otherwise.
    //  The function takes ownership of the message.
    virtual int push_msg (msg_t *msg_);
    int push_msg_with_decoder_reservation (msg_t *msg_,
                                           void **reservation_);
    void configure_zmp_decoder (zmp_decoder_t *decoder_);

    //  Fetches a message. Returns 0 if successful; -1 otherwise.
    //  The caller is responsible for freeing the message when no
    //  longer used.
    virtual int pull_msg (msg_t *msg_);

    // Termination is draining output after a term request or pipe detachment.
    bool is_termination_drain_pending () const
    {
        return _pending || (!_pipe && _socket_pipe);
    }
    void end_peer_drain ();
    void finish_termination (bool force_ = false, bool pipe_drained_ = false);

    //  How the connection that ends now is to be closed.
    connection_close_t take_connection_close ();

    socket_base_t *get_socket () const;
    const endpoint_uri_pair_t &get_endpoint () const;
    void set_peer_routing_id (const unsigned char *data_, size_t size_);
    void set_peer_socket_type (int socket_type_);
    void snapshot_peer_routing_id (blob_t *routing_id_) const;
    transport_lane_t transport_lane () const { return _transport_lane; }
    uint64_t transport_pair_id () const { return _transport_pair_id; }
    // The delay before the next dial. A connecter lives only until it has a
    // transport connection, so the backoff belongs to its session.
    int next_reconnect_ivl ();
    // The pipe end that belongs to the socket, or NULL while there is none.
    const pipe_t *socket_pipe () const { return _socket_pipe; }
    uint64_t transport_pair_generation () const { return _transport_pair_generation; }
    // Claims a physical engine connection through the socket endpoint's
    // existing atomic publication claim, including before READY.
    bool try_claim_transport_disconnected_event (uint64_t connection_id_);
    int set_peer_transport_pair (transport_lane_t lane_,
                                 uint64_t pair_id_,
                                 uint64_t generation_);
    int set_transport_lane_count (unsigned char lane_count_);
    int request_transport_pair_owner_decision (int peer_socket_type_);
    int acquire_transport_pair_owner_progress ();
    bool claim_transport_pair_owner_request (uint64_t connection_id_,
                                             uint64_t pair_id_,
                                             uint64_t generation_);
    bool commit_transport_pair_owner_request (
      uint64_t connection_id_, uint64_t pair_id_, uint64_t generation_,
      std::unique_lock<std::mutex> *commit_guard_out_);
    void set_peer_max_message_bytes (uint64_t max_message_bytes_);
    void set_peer_initial_weight (uint32_t weight_);
    void set_local_advertised_peer_weight (uint32_t weight_);

  protected:
    session_base_t (zlink::io_thread_t *io_thread_,
                    bool active_,
                    zlink::socket_base_t *socket_,
                    const options_t &options_,
                    address_t *addr_);
    ~session_base_t () ZLINK_OVERRIDE;

  private:
    static int reserve_decoder_frame (void *subject_,
                                      uint32_t payload_bytes_,
                                      unsigned char msg_flags_,
                                      void **reservation_out_);
    static void release_decoder_frame (void *subject_, void *reservation_);
    int push_msg_internal (msg_t *msg_, void **reservation_);
    void start_connecting (bool wait_);

    void reconnect ();
    void retain_socket_pipe (zlink::pipe_t *pipe_);
    void release_socket_pipe ();
    void release_transport_pair_owner_progress_if_held ();
    bool is_active_transport_pair () const;
    void start_transport_pair_reconnect (bool force_);
    void defer_completion_reconnect_until_application_ends ();
    void resume_deferred_reconnect ();
    void cancel_deferred_reconnect_wait ();

    //  Handlers for incoming commands.
    void process_plug () ZLINK_FINAL;
    void process_attach (zlink::i_engine *engine_) ZLINK_FINAL;
    void process_term (int linger_) ZLINK_FINAL;
    void process_conn_failed () ZLINK_OVERRIDE;
    void process_transport_pair_owner_decision (
      uint64_t connection_id_, uint64_t pair_id_, uint64_t generation_,
      unsigned char lane_count_, int error_number_) ZLINK_OVERRIDE;

    //  i_poll_events handlers.
    void timer_event (int id_) ZLINK_FINAL;

    //  Remove any half processed messages. Flush unflushed messages.
    //  Call this function when engine disconnect to get rid of leftovers.
    void clean_pipes ();

    //  If true, this session (re)connects to the peer. Otherwise, it's
    //  a transient session created by the listener.
    const bool _active;

    //  Pipe connecting the session to its socket.
    zlink::pipe_t *_pipe;
    decoder_frame_reservation_t _decoder_frame_reservation;

    //  Socket-side peer retained while the session engine can read or update
    //  handshake metadata. The reference prevents endpoint teardown from
    //  freeing the peer on another thread.
    zlink::pipe_t *_socket_pipe;

    //  This set is added to with pipes we are disconnecting, but haven't yet completed
    std::set<pipe_t *> _terminating_pipes;

    //  This flag is true if the remainder of the message being processed
    //  is still in the in pipe.
    bool _incomplete_in;
    //  A ROUTER multipart message stamped for a retired transport is dropped
    //  through its final frame before a reconnecting engine can send again.
    bool _dropping_stale_transport_message;

    //  True if termination have been suspended to push the pending
    //  messages to the network.
    bool _pending;

    //  The protocol I/O engine connected to the session.
    zlink::i_engine *_engine;

    //  The socket the session belongs to.
    zlink::socket_base_t *_socket;

    //  Peer routing id received during handshake before the pipe exists.
    blob_t _pending_peer_routing_id;
    bool _pending_peer_routing_id_valid;
    int _pending_peer_socket_type;
    uint64_t _peer_max_message_bytes;
    uint32_t _pending_peer_initial_weight;
    bool _pending_peer_initial_weight_valid;
    uint32_t _pending_local_advertised_peer_weight;
    bool _pending_local_advertised_peer_weight_valid;
    transport_lane_t _transport_lane;
    uint64_t _transport_pair_id;
    uint64_t _transport_pair_generation;
    bool _socket_pipe_bound;
    bool _transport_pair_reconnect_in_progress;
    // Backoff of the retries since the connection was last ready, or -1.
    int _current_reconnect_ivl;
    enum transport_pair_owner_request_state_t
    {
        transport_pair_owner_idle,
        transport_pair_owner_pending,
        transport_pair_owner_claimed,
        transport_pair_owner_committed
    };
    std::mutex _transport_pair_owner_sync;
    transport_pair_owner_request_state_t _transport_pair_owner_request_state;
    uint64_t _transport_pair_owner_connection_id;
    uint64_t _transport_pair_owner_pair_id;
    uint64_t _transport_pair_owner_generation;
    bool _transport_pair_owner_progress_held;

    //  I/O thread the session is living in. It will be used to plug in
    //  the engines into the same thread.
    zlink::io_thread_t *_io_thread;

    //  ID of the linger timer
    enum
    {
        linger_timer_id = 0x20,
        completion_eof_drain_timer_id = 0x21
    };

    //  True is linger timer is running.
    bool _has_linger_timer;
    bool _has_completion_eof_drain_timer;
    bool _completion_eof_drain_expired;

    //  The linger that this session was asked to terminate with and, when it
    //  is positive, its end. Valid while _pending.
    int _term_linger;
    std::chrono::steady_clock::time_point _linger_end;

    //  What is left of the linger period, as a ZLINK_OPT_LINGER value: -1 has
    //  no end. The period starts when this session is asked to terminate; until
    //  then it is the whole linger that the socket has now.
    int remaining_linger () const;

    //  Set while the session has a connection of a two-lane set. The second
    //  one only for the Completion connection.
    std::shared_ptr<lane_set_end_t> _lane_set_end;
    std::shared_ptr<void> _completion_connection;
    std::shared_ptr<void> _application_connection;
    std::shared_ptr<int> _deferred_reconnect_guard;
    bool _waiting_for_app_drain;
    void join_lane_set ();

    //  Protocol and address to use when connecting.
    address_t *_addr;

    ZLINK_NON_COPYABLE_NOR_MOVABLE (session_base_t)
};
}

#endif
