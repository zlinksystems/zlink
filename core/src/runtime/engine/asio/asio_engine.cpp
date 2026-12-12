/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include "core/wake_trace.hpp"
#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO

#include "engine/asio/asio_engine.hpp"
#include "engine/asio/asio_stream_fastpath_policy.hpp"
#include "engine/asio/asio_poller.hpp"
#include "engine/asio/i_asio_transport.hpp"
#include "transports/tcp/tcp_transport.hpp"
#include "transports/tls/ssl_context_helper.hpp"
#include "transports/ws/ws_batch_policy.hpp"
#include "core/io_thread.hpp"
#include "core/session_base.hpp"
#include "protocol/zmp_decoder.hpp"
#include "sockets/common/socket_base.hpp"
#include "zlink.h"
#include "utils/config.hpp"
#include "utils/err.hpp"
#include "utils/heap_owner.hpp"
#include "utils/ip.hpp"
#include "transports/tcp/tcp.hpp"
#include "utils/likely.hpp"

#ifndef ZLINK_HAVE_WINDOWS
#include <unistd.h>
#endif

#include <array>
#include <cstring>
#include <sstream>

// Debug logging for ASIO engine - enable with -DZLINK_ASIO_DEBUG=1
#if defined(ZLINK_ASIO_DEBUG)
#define ASIO_ENGINE_DEBUG 1
#else
#define ASIO_ENGINE_DEBUG 0
#endif

#if ASIO_ENGINE_DEBUG
#include <cstdio>
#define ENGINE_DBG(...)                                                                            \
    do {                                                                                           \
        fprintf (stderr, "[ASIO_ENGINE] ");                                                        \
        fprintf (stderr, __VA_ARGS__);                                                             \
        fputc ('\n', stderr);                                                                      \
    } while (0)
#else
#define ENGINE_DBG(...) ((void) 0)
#endif

//  Draft API message property names (kept for internal use)
#define ZLINK_MSG_PROPERTY_ROUTING_ID "Routing-Id"
#define ZLINK_MSG_PROPERTY_SOCKET_TYPE "Socket-Type"
#define ZLINK_MSG_PROPERTY_USER_ID "User-Id"
#define ZLINK_MSG_PROPERTY_PEER_ADDRESS "Peer-Address"

static std::string get_peer_address (zlink::fd_t s_)
{
    std::string peer_address;

    const int family = zlink::get_peer_ip_address (s_, peer_address);
    if (family == 0)
        peer_address.clear ();
#if defined ZLINK_HAVE_SO_PEERCRED
    else if (family == PF_UNIX) {
        struct ucred cred;
        socklen_t size = sizeof (cred);
        if (!getsockopt (s_, SOL_SOCKET, SO_PEERCRED, &cred, &size)) {
            std::ostringstream buf;
            buf << ":" << cred.uid << ":" << cred.gid << ":" << cred.pid;
            peer_address += buf.str ();
        }
    }
#elif defined ZLINK_HAVE_LOCAL_PEERCRED
    else if (family == PF_UNIX) {
        struct xucred cred;
        socklen_t size = sizeof (cred);
        if (!getsockopt (s_, 0, LOCAL_PEERCRED, &cred, &size)
            && cred.cr_version == XUCRED_VERSION) {
            std::ostringstream buf;
            buf << ":" << cred.cr_uid << ":";
            if (cred.cr_ngroups > 0)
                buf << cred.cr_groups[0];
            buf << ":";
            peer_address += buf.str ();
        }
    }
#endif

    return peer_address;
}

namespace
{
const bool asio_single_write_on = zlink::asio_stream_fastpath_policy::single_write_enabled ();

const size_t asio_gather_threshold = zlink::asio_stream_fastpath_policy::gather_threshold ();

const size_t bounded_gather_pending_body =
  static_cast<size_t> (1) << (sizeof (size_t) * 8 - 1);
const size_t bounded_gather_offset_mask = ~bounded_gather_pending_body;
const size_t bounded_gather_no_prefix = bounded_gather_offset_mask;

void close_gather_body (zlink::msg_t *message_)
{
    if (message_->check ()) {
        const int rc = message_->close ();
        errno_assert (rc == 0);
    }
    delete message_;
}

const bool asio_trace_on = zlink::asio_stream_fastpath_policy::trace_enabled ();

const bool asio_stream_enable_handler_alloc =
  zlink::asio_stream_fastpath_policy::enable_handler_alloc ();

const bool asio_stream_enable_read_drain = zlink::asio_stream_fastpath_policy::enable_read_drain ();

const size_t asio_stream_spec_write_budget_bytes =
  zlink::asio_stream_fastpath_policy::spec_write_budget_bytes ();

const size_t asio_stream_read_drain_max_loops =
  zlink::asio_stream_fastpath_policy::read_drain_max_loops ();

const size_t asio_stream_read_drain_max_bytes =
  zlink::asio_stream_fastpath_policy::read_drain_max_bytes ();

std::unique_ptr<zlink::i_asio_transport>
make_asio_transport (std::unique_ptr<zlink::i_asio_transport> transport_)
{
    if (!transport_) {
        transport_.reset (new (std::nothrow) zlink::tcp_transport_t ());
        alloc_assert (transport_.get ());
    }

    return transport_;
}
}

zlink::asio_engine_t::asio_engine_t (fd_t fd_,
                                     const options_t &options_,
                                     const endpoint_uri_pair_t &endpoint_uri_pair_,
                                     bool protocol_builds_gather_header_,
                                     std::unique_ptr<i_asio_transport> transport_) :
    _options (options_),
    _inpos (NULL),
    _insize (0),
    _decoder (NULL),
    _input_in_decoder_buffer (false),
    _outpos (NULL),
    _outsize (0),
    _encoder (NULL),
    _next_msg (NULL),
    _process_msg (NULL),
    _metadata (NULL),
    _input_stop_reason (input_running),
    _output_stopped (false),
    _endpoint_uri_pair (endpoint_uri_pair_),
    _has_handshake_timer (false),
    _peer_address (get_peer_address (fd_)),
    _has_handshake_stage (true),
    _transport_adapter (fd_, make_asio_transport (std::move (transport_))),
    _connection_fastpath_policy (
      zlink::asio_stream_fastpath_policy::connection_fastpath_policy_t::from_environment (
        _options.type, _transport_adapter.transport->name (),
        zlink::asio_stream_fastpath_policy::transport_fastpath_capabilities_t{
          _transport_adapter.transport->supports_speculative_write (),
          _transport_adapter.transport->supports_speculative_read (),
          _transport_adapter.transport->supports_gather_write ()},
        protocol_builds_gather_header_)),
    _pipeline (),
    _connection_facade ()
{
    ENGINE_DBG ("Constructor called, fd=%d", fd_);

    //  _pipeline.read_buffer is allocated lazily on the first handshake
    //  read (see start_async_read/speculative_read). Raw engines create
    //  their decoder at plug time and never use it.
    _connection_facade.callback_guard =
      std::make_shared<connection_facade_t::callback_guard_t> ();
    _pipeline.stream_decoder_read_target_size =
      zlink::asio_stream_fastpath_policy::decoder_initial_read_target (options_);
    _pipeline.stream_decoder_read_target_max =
      zlink::asio_stream_fastpath_policy::decoder_max_read_target (options_);
    _pipeline.stream_encoder_write_target_size =
      zlink::asio_stream_fastpath_policy::encoder_initial_write_target (options_);
    _pipeline.stream_encoder_write_target_max =
      zlink::asio_stream_fastpath_policy::encoder_max_write_target (options_);
    if (zmp_transport_has_message_boundaries ())
        _pipeline.stream_encoder_write_target_max =
          ws_batch_policy::zmp_send_batch_max_size ();

    const int rc = _pipeline.tx_msg.init ();
    errno_assert (rc == 0);

    //  Put the socket into non-blocking mode.
    unblock_socket (_transport_adapter.fd);
}

zlink::asio_engine_t::~asio_engine_t ()
{
    ZLINK_WAKE_RECORD ("engine_close engine fd", this, _transport_adapter.fd);
    ENGINE_DBG ("Destructor called");

    zlink_assert (!_connection_facade.plugged);

    if (_transport_adapter.transport) {
        _transport_adapter.transport->close ();
    } else if (_transport_adapter.fd != retired_fd) {
#ifdef ZLINK_HAVE_WINDOWS
        const int rc = closesocket (_transport_adapter.fd);
        wsa_assert (rc != SOCKET_ERROR);
#else
        int rc = close (_transport_adapter.fd);
#if defined(__FreeBSD_kernel__) || defined(__FreeBSD__)
        // FreeBSD may return ECONNRESET on close() under load but this is not
        // an error.
        if (rc == -1 && errno == ECONNRESET)
            rc = 0;
#endif
        errno_assert (rc == 0);
#endif
        _transport_adapter.fd = retired_fd;
    }

    const int rc = _pipeline.tx_msg.close ();
    errno_assert (rc == 0);

    //  Drop reference to metadata and destroy it if we are
    //  the only user.
    if (_metadata != NULL) {
        if (_metadata->drop_ref ()) {
            LIBZLINK_DELETE (_metadata);
        }
    }

    LIBZLINK_DELETE (_encoder);
    LIBZLINK_DELETE (_decoder);

    //  Smart pointers will automatically clean up ASIO objects
    //  (_transport_adapter.timer, _socket_handle/_stream_descriptor)
}

void zlink::asio_engine_t::plug (io_thread_t *io_thread_, session_base_t *session_)
{
    ENGINE_DBG ("plug called");

    zlink_assert (!_connection_facade.plugged);
    _connection_facade.plugged = true;

    //  Connect to session object.
    zlink_assert (!_connection_facade.session);
    zlink_assert (session_);
    _connection_facade.session = session_;
    _connection_facade.socket = _connection_facade.session->get_socket ();

    //  Get reference to io_context from the io_thread's poller
    asio_poller_t *poller = static_cast<asio_poller_t *> (io_thread_->get_poller ());
    _transport_adapter.io_context = &poller->get_io_context ();

    _pipeline.io_error = false;

    if (!_transport_adapter.transport
        || !_transport_adapter.transport->open (*_transport_adapter.io_context,
                                                _transport_adapter.fd)) {
        error (connection_error);
        return;
    }

    ZLINK_WAKE_RECORD ("engine_link engine session socket mailbox poller fd connecting local_port peer_port",
                       this, session_, _connection_facade.socket, io_thread_->get_mailbox (),
                       poller, _transport_adapter.fd,
                       _endpoint_uri_pair.local_type == endpoint_type_connect,
                       wake_trace::tcp_port (_transport_adapter.fd, false),
                       wake_trace::tcp_port (_transport_adapter.fd, true));
    if (_transport_adapter.transport->requires_handshake ()) {
        start_transport_handshake ();
        return;
    }

    plug_internal ();
}

void zlink::asio_engine_t::start_transport_handshake ()
{
    ENGINE_DBG ("start_transport_handshake");

    _pipeline.handshake_pending = true;
    if (_options.handshake_ivl > 0)
        set_handshake_timer ();

    const int handshake_type = _endpoint_uri_pair.local_type == endpoint_type_connect ? 0 : 1;
    const std::weak_ptr<connection_facade_t::callback_guard_t> callback_guard =
      _connection_facade.callback_guard;

    const bool use_stream_handler_alloc =
      _options.type == ZLINK_CORE_SOCKET_STREAM && asio_stream_enable_handler_alloc;
    if (use_stream_handler_alloc) {
        _transport_adapter.transport->async_handshake (
          handshake_type,
          make_custom_alloc_handler (
            _stream_handshake_handler_allocator,
            [this, callback_guard] (const boost::system::error_code &ec, std::size_t) {
                if (callback_guard.expired ())
                    return;
                on_transport_handshake (ec);
            }));
    } else {
        _transport_adapter.transport->async_handshake (
          handshake_type,
          [this, callback_guard] (const boost::system::error_code &ec, std::size_t) {
              if (callback_guard.expired ())
                  return;
              on_transport_handshake (ec);
          });
    }
}

void zlink::asio_engine_t::on_transport_handshake (const boost::system::error_code &ec)
{
    ENGINE_DBG ("on_transport_handshake: ec=%s, terminating=%d", ec.message ().c_str (),
                _connection_facade.terminating);

    _pipeline.handshake_pending = false;
    if (_connection_facade.terminating)
        return;

    if (!_connection_facade.plugged)
        return;

    if (_has_handshake_timer) {
        cancel_timer (handshake_timer_id);
        _has_handshake_timer = false;
    }

    if (ec) {
        error (connection_error, ec);
        return;
    }

    plug_internal ();
}

void zlink::asio_engine_t::complete_handshake ()
{
    if (!_connection_facade.handshaking)
        return;

    _connection_facade.handshaking = false;

    if (_has_handshake_stage) {
        _connection_facade.session->engine_ready ();
        _has_handshake_stage = false;
    }

    if (_has_handshake_timer) {
        cancel_timer (handshake_timer_id);
        _has_handshake_timer = false;
    }
}

void zlink::asio_engine_t::unplug ()
{
    ENGINE_DBG ("unplug called");

    zlink_assert (_connection_facade.plugged);
    _connection_facade.plugged = false;

    //  Cancel all timers.
    if (_has_handshake_timer) {
        cancel_timer (handshake_timer_id);
        _has_handshake_timer = false;
    }

    //  Cancel pending async operations by closing the transport
    if (_transport_adapter.transport)
        _transport_adapter.transport->close ();
    if (_transport_adapter.timer)
        _transport_adapter.timer->cancel ();

    //  The decoder may still hold a frame reservation for a partially
    //  received message. That reservation lives inside the session and is
    //  released through a session back-pointer. This engine is deleted later,
    //  on a posted io_context handler (destroy_after_callbacks), which can run
    //  after the session that owns us has been freed: a terminating session
    //  deletes itself right after calling terminate(). Sever the decoder's
    //  session references now, while the session is guaranteed alive.
    if (_decoder)
        _decoder->detach_frame_admission ();

    _connection_facade.session = NULL;
}

bool zlink::asio_engine_t::has_pending_output () const
{
    return _outsize != 0 || _pipeline.write_pending || _pipeline.async_gather;
}

void zlink::asio_engine_t::terminate ()
{
    ENGINE_DBG ("terminate called");

    if (_connection_facade.terminating)
        return;

    //  Mark as terminating to prevent callbacks from processing
    _connection_facade.terminating = true;
    _connection_facade.callback_guard.reset ();

    emit_disconnected (
      _connection_facade.socket && _connection_facade.socket->is_ctx_terminated ()
        ? ZLINK_DISCONNECT_CTX_TERM
        : ZLINK_DISCONNECT_UNKNOWN);
    unplug ();

    //  Avoid re-entrant poll() during teardown: SSL/WebSocket callbacks can still
    //  be completing while close() is in progress. Let io_context serialize final
    //  callbacks and delete on its queue.
    destroy_after_callbacks ();
}

bool zlink::asio_engine_t::build_gather_header (const msg_t &msg_,
                                                unsigned char *buffer_,
                                                size_t buffer_size_,
                                                size_t &header_size_)
{
    LIBZLINK_UNUSED (msg_);
    LIBZLINK_UNUSED (buffer_);
    LIBZLINK_UNUSED (buffer_size_);
    header_size_ = 0;
    return false;
}

bool zlink::asio_engine_t::transport_has_message_boundaries () const
{
    return _transport_adapter.transport
           && _transport_adapter.transport->has_message_boundaries ();
}

bool zlink::asio_engine_t::zmp_transport_has_message_boundaries () const
{
    return _options.type != ZLINK_CORE_SOCKET_STREAM
           && transport_has_message_boundaries ();
}

size_t zlink::asio_engine_t::select_handshake_read_buffer ()
{
    //  During handshake, use the internal buffer (allocated on first use).
    if (_pipeline.read_buffer.empty ())
        _pipeline.read_buffer.resize (handshake_read_buffer_size);
    _pipeline.read_buffer_ptr = _pipeline.read_buffer.data ();
    return _pipeline.read_buffer.size ();
}

void zlink::asio_engine_t::start_async_read ()
{
    //  Once input is stopped (the session pipe refused a write, i.e. RCVHWM is
    //  full), do not arm a new read until restart_input(). The kernel and
    //  transport buffers then fill and the peer's window closes, which is how
    //  the backpressure reaches the sender (core/doc/spec/core/socket/
    //  08-stream.ko.md:294).
    ZLINK_WAKE_RECORD ("read_attempt engine blocked_pending io_error terminal stop_reason credit_pipe generation bytes",
                       this, _pipeline.read_pending, _pipeline.io_error,
                       _deferred_terminal_error.has_value (), _input_stop_reason,
                       wake_trace::credit ().pipe,
                       wake_trace::credit ().generation, wake_trace::credit ().bytes);
    if (_pipeline.read_pending || _pipeline.io_error || _deferred_terminal_error
        || _input_stop_reason != input_running)
        return;

    ENGINE_DBG ("start_async_read: insize=%zu", _insize);

    _pipeline.read_pending = true;
    _pipeline.last_read_bytes = 0;
    _pipeline.last_read_request_size = 0;

    //  Get buffer from decoder if available
    size_t read_size;

    if (_decoder) {
        prime_stream_decoder_read_target ();
        _decoder->get_buffer (&_pipeline.read_buffer_ptr, &read_size);

        //  If we have partial data from previous read, move it to buffer start.
        //  The decoder expects data to start from the beginning of its buffer.
        if (_insize > 0 && _inpos != _pipeline.read_buffer_ptr) {
            ENGINE_DBG ("start_async_read: moving %zu partial bytes to buffer start", _insize);
            memmove (_pipeline.read_buffer_ptr, _inpos, _insize);
            _inpos = _pipeline.read_buffer_ptr;
        }

        //  Read into buffer after any existing partial data
        if (_insize > 0 && read_size > _insize) {
            _pipeline.read_buffer_ptr += _insize;
            read_size -= _insize;
        }
    } else {
        read_size = select_handshake_read_buffer ();
    }

    _pipeline.last_read_request_size = read_size;
    ZLINK_WAKE_RECORD ("engine_state engine read_pending write_pending insize outsize stop_reason io_error request_size last_read output_stopped",
                       this, _pipeline.read_pending, _pipeline.write_pending, _insize,
                       _outsize, _input_stop_reason, _pipeline.io_error,
                       _pipeline.last_read_request_size, _pipeline.last_read_bytes,
                       _output_stopped);

    ENGINE_DBG ("start_async_read: reading up to %zu bytes", read_size);
    if (_transport_adapter.transport) {
        ZLINK_WAKE_ONLY (const uint64_t wake_read = wake_trace::next_operation_id ();)
        ZLINK_WAKE_RECORD ("read_submit engine fd request_size credit_pipe generation bytes read_id",
                           this, _transport_adapter.fd, read_size, wake_trace::credit ().pipe,
                           wake_trace::credit ().generation, wake_trace::credit ().bytes,
                           wake_read);
        const std::weak_ptr<connection_facade_t::callback_guard_t> callback_guard =
          _connection_facade.callback_guard;
        const bool use_stream_handler_alloc =
          _options.type == ZLINK_CORE_SOCKET_STREAM && asio_stream_enable_handler_alloc;
        if (use_stream_handler_alloc) {
            _transport_adapter.transport->async_read_some (
              _pipeline.read_buffer_ptr, read_size,
              make_custom_alloc_handler (
                _stream_read_handler_allocator,
                [this, callback_guard ZLINK_WAKE_ONLY (, wake_read)] (const boost::system::error_code &ec, std::size_t bytes) {
                    if (callback_guard.expired ())
                        return;
                    ZLINK_WAKE_ONLY (wake_trace::operation_scope_t wake_scope (
                      &wake_trace::read_id, wake_read);)
                    ZLINK_WAKE_RECORD ("engine_read_handler_begin engine read_id bytes error",
                                       this, wake_read, bytes, ec.value ());
                    on_read_complete (ec, bytes);
                    ZLINK_WAKE_RECORD ("engine_read_handler_return engine read_id bytes error",
                                       this, wake_read, bytes, ec.value ());
                }));
        } else {
            _transport_adapter.transport->async_read_some (
              _pipeline.read_buffer_ptr, read_size,
              [this, callback_guard ZLINK_WAKE_ONLY (, wake_read)] (const boost::system::error_code &ec, std::size_t bytes) {
                  if (callback_guard.expired ())
                      return;
                  ZLINK_WAKE_ONLY (wake_trace::operation_scope_t wake_scope (
                    &wake_trace::read_id, wake_read);)
                  ZLINK_WAKE_RECORD ("engine_read_handler_begin engine read_id bytes error",
                                     this, wake_read, bytes, ec.value ());
                  on_read_complete (ec, bytes);
                  ZLINK_WAKE_RECORD ("engine_read_handler_return engine read_id bytes error",
                                     this, wake_read, bytes, ec.value ());
              });
        }
    }
}

bool zlink::asio_engine_t::speculative_read ()
{
    if (_pipeline.read_pending || _pipeline.io_error || !_transport_adapter.transport
        || !_connection_fastpath_policy.speculative_read_enabled ())
        return false;

    _pipeline.last_read_bytes = 0;
    _pipeline.last_read_request_size = 0;

    //  Prepare read buffer the same way as start_async_read().
    size_t read_size;

    if (_decoder) {
        prime_stream_decoder_read_target ();
        _decoder->get_buffer (&_pipeline.read_buffer_ptr, &read_size);

        //  If we have partial data from previous read, move it to buffer start.
        if (_insize > 0 && _inpos != _pipeline.read_buffer_ptr) {
            ENGINE_DBG ("speculative_read: moving %zu partial bytes to buffer start", _insize);
            memmove (_pipeline.read_buffer_ptr, _inpos, _insize);
            _inpos = _pipeline.read_buffer_ptr;
        }

        if (_insize > 0 && read_size > _insize) {
            _pipeline.read_buffer_ptr += _insize;
            read_size -= _insize;
        }
    } else {
        read_size = select_handshake_read_buffer ();
    }

    if (read_size == 0)
        return false;

    _pipeline.last_read_request_size = read_size;

    errno = 0;
    const std::size_t bytes = _transport_adapter.transport->read_some (
      reinterpret_cast<std::uint8_t *> (_pipeline.read_buffer_ptr), read_size);
    if (zmp_transport_has_message_boundaries ()
        && !_transport_adapter.transport->read_message_binary ()) {
        errno = EPROTO;
        error (protocol_error);
        return true;
    }

    if (bytes == 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            return false;
        // An empty WebSocket message carries no ZMP bytes. It is not EOF.
        if (transport_has_message_boundaries () && errno == 0)
            return false;
        if (_decoder && _decoder->stream_end () != 0) {
            error (protocol_error);
            return true;
        }
        //  Treat EOF or other errors as connection error.
        error (connection_error);
        return true;
    }

    _pipeline.last_read_bytes = bytes;

    maybe_grow_stream_decoder_read_target (bytes);

    if (_decoder && _insize > 0) {
        const size_t partial_size = _insize;
        _insize = partial_size + bytes;
    } else {
        _inpos = _pipeline.read_buffer_ptr;
        _insize = bytes;
    }
    _input_in_decoder_buffer = (_decoder != NULL);

    if (!process_input ()) {
        if (_connection_facade.handshaking && errno == EAGAIN) {
            if (_outsize > 0)
                start_async_write ();
        }
        return true;
    }

    return true;
}

bool zlink::asio_engine_t::write_turn_available () const
{
    return !_connection_facade.terminating && !_pipeline.write_pending && !_pipeline.io_error
           && !_deferred_terminal_error;
}

bool zlink::asio_engine_t::defer_terminal_error (error_reason_t reason_)
{
    if (!_pipeline.write_pending || _connection_facade.terminating || _pipeline.io_error)
        return false;
    _deferred_terminal_error = reason_;
    return true;
}

void zlink::asio_engine_t::start_async_write ()
{
    if (!write_turn_available ())
        return;

    ENGINE_DBG ("start_async_write: outsize=%zu", _outsize);

    if (_outsize == 0 || _outpos == NULL) {
        //  No data prepared, try gather path first, then fallback to encoder.
        if (_connection_fastpath_policy.gather_write_enabled () && prepare_gather_output ())
            return;
        process_output ();
    }

    if (!write_turn_available ())
        return;

    if (_outsize == 0 || _outpos == NULL) {
        _output_stopped = true;
        return;
    }

    if (_pipeline.async_gather) {
        start_async_gather_write ();
        return;
    }

    //  Try a synchronous write first when supported (libzlink-like path).
    //  Handshake output must complete through on_write_complete(): some
    //  protocols publish readiness only after their final response drains.
    //  Completing that response inline would strand the handshake with no
    //  later callback to resume process_input().
    if (!_connection_facade.handshaking
        && _connection_fastpath_policy.speculative_write_enabled ()) {
        const std::size_t bytes = _transport_adapter.transport->write_some (
          reinterpret_cast<const std::uint8_t *> (_outpos), _outsize);
        if (bytes == 0) {
            if (errno != EAGAIN && errno != EWOULDBLOCK) {
                error (connection_error);
                return;
            }
        } else {
            _outpos += bytes;
            _outsize -= bytes;
            if (_outsize == 0) {
                // Continue pumping queued pipe data after the synchronous tail
                // write completes. Returning here can strand additional STREAM
                // messages in the pipe until some unrelated event re-arms
                // output, which breaks wakeup after peer reads.
                speculative_write ();
                return;
            }
        }
    }

    ZLINK_WAKE_ONLY (const uint64_t wake_write = wake_trace::next_operation_id ();)
    _pipeline.write_pending = true;
    ZLINK_WAKE_RECORD ("write_pending engine pending outsize write_id fd", this,
                       true, _outsize, wake_write, _transport_adapter.fd);
    _pipeline.async_zero_copy = true;

    if (_transport_adapter.transport) {
        const std::weak_ptr<connection_facade_t::callback_guard_t> callback_guard =
          _connection_facade.callback_guard;
        const bool use_stream_handler_alloc =
          _options.type == ZLINK_CORE_SOCKET_STREAM && asio_stream_enable_handler_alloc;
        if (use_stream_handler_alloc) {
            ZLINK_WAKE_ONLY (wake_trace::operation_scope_t wake_submit (
              &wake_trace::write_id, wake_write);)
            _transport_adapter.transport->async_write_some (
              _outpos, _outsize,
              make_custom_alloc_handler (
                _stream_write_handler_allocator,
                [this, callback_guard ZLINK_WAKE_ONLY (, wake_write)] (const boost::system::error_code &ec, std::size_t bytes) {
                    if (callback_guard.expired ())
                        return;
                    ZLINK_WAKE_ONLY (wake_trace::operation_scope_t wake_completion (
                      &wake_trace::write_id, wake_write);)
                    ZLINK_WAKE_RECORD ("engine_write_handler_begin engine write_id bytes error",
                                       this, wake_write, bytes, ec.value ());
                    on_write_complete (ec, bytes);
                    ZLINK_WAKE_RECORD ("engine_write_handler_return engine write_id bytes error",
                                       this, wake_write, bytes, ec.value ());
                }));
        } else {
            ZLINK_WAKE_ONLY (wake_trace::operation_scope_t wake_submit (
              &wake_trace::write_id, wake_write);)
            _transport_adapter.transport->async_write_some (
              _outpos, _outsize,
              [this, callback_guard ZLINK_WAKE_ONLY (, wake_write)] (const boost::system::error_code &ec, std::size_t bytes) {
                  if (callback_guard.expired ())
                      return;
                  ZLINK_WAKE_ONLY (wake_trace::operation_scope_t wake_completion (
                    &wake_trace::write_id, wake_write);)
                  ZLINK_WAKE_RECORD ("engine_write_handler_begin engine write_id bytes error",
                                     this, wake_write, bytes, ec.value ());
                  on_write_complete (ec, bytes);
                  ZLINK_WAKE_RECORD ("engine_write_handler_return engine write_id bytes error",
                                     this, wake_write, bytes, ec.value ());
              });
        }
    }
}

//  Callers gate this on _connection_fastpath_policy.gather_write_enabled(),
//  which already settled transport support, protocol support and the
//  diagnostic env flags once for the connection. That gate needs a protocol
//  that builds a gather header, which only the ZMP engine does, so this turn
//  never runs on a STREAM socket - it has no STREAM-specific case.
bool zlink::asio_engine_t::prepare_gather_output ()
{
    if (_encoder == NULL || _connection_facade.handshaking)
        return false;

    //  Ensure encoder has no in-progress message before loading a new one.
    unsigned char *pending_buf = NULL;
    const size_t pending = _encoder->encode (&pending_buf, 0);
    if (pending > 0) {
        _outpos = pending_buf;
        _outsize = pending;
        return false;
    }

    if ((this->*_next_msg) (&_pipeline.tx_msg) == -1) {
        if (errno == EAGAIN) {
            _output_stopped = true;
            return true;
        }
        return false;
    }

    const size_t body_size = _pipeline.tx_msg.size ();
    if (body_size > 0 && body_size < asio_gather_threshold) {
        _encoder->load_msg (&_pipeline.tx_msg);
        return false;
    }

    size_t header_size = 0;
    if (!build_gather_header (_pipeline.tx_msg, _pipeline.gather_header,
                              sizeof (_pipeline.gather_header), header_size)) {
        _encoder->load_msg (&_pipeline.tx_msg);
        return false;
    }

    _outpos = _pipeline.gather_header;
    _outsize = header_size;
    _pipeline.gather_header_size = header_size;
    _pipeline.gather_body = static_cast<const unsigned char *> (_pipeline.tx_msg.data ());
    _pipeline.gather_body_size = body_size;
    _pipeline.async_gather = true;
    _output_stopped = false;

    start_async_gather_write ();
    return true;
}

void zlink::asio_engine_t::start_async_gather_write (
  const std::shared_ptr<msg_t> &body_owner_)
{
    zlink_assert (_pipeline.async_gather);
    zlink_assert (!_pipeline.write_pending);
    const size_t split_offset =
      _pipeline.gather_split_offset & bounded_gather_offset_mask;
    zlink_assert (_outpos != NULL || split_offset == bounded_gather_no_prefix);

    ZLINK_WAKE_ONLY (const uint64_t wake_write = wake_trace::next_operation_id ();)
    _pipeline.write_pending = true;
    ZLINK_WAKE_RECORD ("write_pending engine pending outsize write_id fd", this,
                       true, _outsize, wake_write, _transport_adapter.fd);
    _pipeline.async_zero_copy = false;

    const std::weak_ptr<connection_facade_t::callback_guard_t> callback_guard =
      _connection_facade.callback_guard;
    std::array<boost::asio::const_buffer, 3> buffers;
    size_t buffer_count = 0;
    if (split_offset == bounded_gather_no_prefix) {
        buffers[buffer_count++] = boost::asio::buffer (
          _pipeline.gather_header, _pipeline.gather_header_size);
        buffers[buffer_count++] = boost::asio::buffer (
          _pipeline.gather_body, _pipeline.gather_body_size);
        if (_outsize != 0)
            buffers[buffer_count++] = boost::asio::buffer (_outpos, _outsize);
    } else if (split_offset != 0) {
        buffers[buffer_count++] = boost::asio::buffer (
          _outpos, split_offset);
        buffers[buffer_count++] = boost::asio::buffer (
          _pipeline.gather_body, _pipeline.gather_body_size);
        if (_outsize != split_offset)
            buffers[buffer_count++] = boost::asio::buffer (
              _outpos + split_offset, _outsize - split_offset);
    } else {
        buffers[buffer_count++] = boost::asio::buffer (_outpos, _outsize);
        buffers[buffer_count++] = boost::asio::buffer (
          _pipeline.gather_body, _pipeline.gather_body_size);
    }
    ZLINK_WAKE_ONLY (wake_trace::operation_scope_t wake_submit (
      &wake_trace::write_id, wake_write);)
    _transport_adapter.transport->async_writev (
      buffers.data (), buffer_count,
      [this, callback_guard, body_owner_ ZLINK_WAKE_ONLY (, wake_write)] (const boost::system::error_code &ec,
                                           std::size_t bytes) {
          if (callback_guard.expired ())
              return;
          ZLINK_WAKE_ONLY (wake_trace::operation_scope_t wake_completion (
            &wake_trace::write_id, wake_write);)
          ZLINK_WAKE_RECORD ("engine_write_handler_begin engine write_id bytes error",
                             this, wake_write, bytes, ec.value ());
          on_write_complete (ec, bytes);
          ZLINK_WAKE_RECORD ("engine_write_handler_return engine write_id bytes error",
                             this, wake_write, bytes, ec.value ());
      });
}

void zlink::asio_engine_t::finish_gather_output ()
{
    if (!_pipeline.async_gather)
        return;

    const bool pending_body =
      (_pipeline.gather_split_offset & bounded_gather_pending_body) != 0;
    const bool bounded_batch =
      (_pipeline.gather_split_offset & bounded_gather_offset_mask) != 0;
    _pipeline.async_gather = false;
    _pipeline.gather_header_size = 0;
    _pipeline.gather_split_offset =
      pending_body ? bounded_gather_pending_body : 0;
    _pipeline.gather_body = NULL;
    _pipeline.gather_body_size = 0;
    _outpos = NULL;
    _outsize = 0;

    if (!bounded_batch) {
        const int rc = _pipeline.tx_msg.close ();
        errno_assert (rc == 0);
        const int rc_init = _pipeline.tx_msg.init ();
        errno_assert (rc_init == 0);
    }
}

void zlink::asio_engine_t::prime_stream_decoder_read_target ()
{
    if (_options.type != ZLINK_CORE_SOCKET_STREAM || !_decoder)
        return;

    _decoder->resize_buffer (_pipeline.stream_decoder_read_target_size);
}

void zlink::asio_engine_t::maybe_grow_stream_decoder_read_target (size_t bytes_transferred_)
{
    const size_t grown = zlink::asio_stream_fastpath_policy::next_decoder_read_target (
      _options.type, _decoder,
      _pipeline.stream_decoder_read_target_size, _pipeline.stream_decoder_read_target_max,
      _pipeline.last_read_request_size, bytes_transferred_);
    if (grown == 0)
        return;

    _pipeline.stream_decoder_read_target_size = grown;
    _decoder->resize_buffer (_pipeline.stream_decoder_read_target_size);
}

void zlink::asio_engine_t::apply_pending_stream_encoder_resize ()
{
    if ((_options.type != ZLINK_CORE_SOCKET_STREAM
         && !zmp_transport_has_message_boundaries ())
        || !_encoder)
        return;

    if (_pipeline.stream_encoder_pending_resize_size == 0
        || _pipeline.stream_encoder_pending_resize_size
             == _pipeline.stream_encoder_write_target_size)
        return;

    _pipeline.stream_encoder_write_target_size = _pipeline.stream_encoder_pending_resize_size;
    _pipeline.stream_encoder_pending_resize_size = 0;
    _encoder->resize_buffer (_pipeline.stream_encoder_write_target_size);
}

void zlink::asio_engine_t::maybe_schedule_stream_encoder_growth (size_t filled_out_batch_)
{
    const size_t grown = zlink::asio_stream_fastpath_policy::next_encoder_write_target (
      _options.type, _encoder,
      zmp_transport_has_message_boundaries (),
      static_cast<size_t> (_options.out_batch_size),
      _pipeline.stream_encoder_write_target_size, _pipeline.stream_encoder_write_target_max,
      filled_out_batch_);
    if (grown == 0)
        return;

    _pipeline.stream_encoder_pending_resize_size = grown;
}

void zlink::asio_engine_t::on_read_complete (const boost::system::error_code &ec,
                                             std::size_t bytes_transferred)
{
    _pipeline.read_pending = false;
    ZLINK_WAKE_RECORD ("read_complete engine fd bytes error request_size read_id",
                       this, _transport_adapter.fd, bytes_transferred, ec.value (),
                       _pipeline.last_read_request_size, wake_trace::read_id ());
    ZLINK_WAKE_RECORD ("engine_state engine read_pending write_pending insize outsize stop_reason io_error request_size last_read output_stopped",
                       this, _pipeline.read_pending, _pipeline.write_pending, _insize,
                       _outsize, _input_stop_reason, _pipeline.io_error,
                       _pipeline.last_read_request_size, _pipeline.last_read_bytes,
                       _output_stopped);
    ENGINE_DBG ("on_read_complete: ec=%s, bytes=%zu, terminating=%d, input_stopped=%d",
                ec.message ().c_str (), bytes_transferred, _connection_facade.terminating,
                _input_stop_reason != input_running);

    //  A terminal error waits for the current output before closing input.
    if (_connection_facade.terminating || _deferred_terminal_error)
        return;

    if (!_connection_facade.plugged)
        return;

    if (ec) {
        if (ec == boost::asio::error::operation_aborted)
            return;
        if (_decoder && _decoder->stream_end () != 0) {
            error (protocol_error);
            return;
        }
        error (connection_error);
        return;
    }

    // ZMP over WebSocket is binary-only. The transport snapshots got_binary()
    // before invoking this completion, so reject text before HELLO parsing or
    // decoder input can publish any otherwise-valid bytes.
    if (zmp_transport_has_message_boundaries ()
        && !_transport_adapter.transport->read_message_binary ()) {
        errno = EPROTO;
        error (protocol_error);
        return;
    }

    if (bytes_transferred == 0) {
        // An empty WebSocket message carries no ZMP bytes. It is not EOF.
        if (transport_has_message_boundaries ()) {
            start_async_read ();
            return;
        }
        if (_decoder && _decoder->stream_end () != 0) {
            error (protocol_error);
            return;
        }
        error (connection_error);
        return;
    }

    _pipeline.last_read_bytes = bytes_transferred;

    //  Input was stopped while this read was in flight. Keep the bytes in the
    //  decoder buffer (at most this one read) and wait for restart_input();
    //  no further read is armed meanwhile (see start_async_read).
    if (_input_stop_reason != input_running) {
        if (_decoder && _insize > 0) {
            const size_t partial_size = _insize;
            _insize = partial_size + bytes_transferred;
        } else {
            _inpos = _pipeline.read_buffer_ptr;
            _insize = bytes_transferred;
        }
        _input_in_decoder_buffer = (_decoder != NULL);
        return;
    }

    maybe_grow_stream_decoder_read_target (bytes_transferred);

    //  Handle buffer pointers based on whether we have partial data
    if (_decoder && _insize > 0) {
        //  We have partial data from previous read.
        //  start_async_read() moved partial data to buffer start and set _inpos there.
        //  New data was read right after the partial data.
        const size_t partial_size = _insize;
        _insize = partial_size + bytes_transferred;
        ENGINE_DBG ("on_read_complete: total %zu bytes (partial=%zu + new=%zu)", _insize,
                    partial_size, bytes_transferred);
        //  Note: Do NOT call resize_buffer() here - it interferes with decoder's
        //  internal state management. The decoder tracks its own buffer state.
    } else {
        //  Fresh read - set buffer pointers
        _inpos = _pipeline.read_buffer_ptr;
        _insize = bytes_transferred;
        //  Note: Do NOT call resize_buffer() here - let process_input() handle
        //  decoder buffer management when data is copied to decoder buffer.
    }
    _input_in_decoder_buffer = (_decoder != NULL);

    //  Process received data
    if (!process_input ()) {
        //  If handshaking and need more data (EAGAIN), continue I/O
        if (_connection_facade.handshaking && errno == EAGAIN) {
            //  Send any output that was built during greeting processing
            if (_outsize > 0)
                start_async_write ();
            start_async_read ();
        }
        return;
    }

    //  Drain a bounded amount of immediately available STREAM data before
    //  re-arming async read. This reduces callback churn on small frames.
    if (_pipeline.in_read_drain)
        return;

    maybe_drain_stream_reads ();
}

void zlink::asio_engine_t::maybe_drain_stream_reads ()
{
    if (_connection_facade.terminating || _pipeline.io_error)
        return;

    const bool supports_speculative_read =
      _transport_adapter.transport && _connection_fastpath_policy.speculative_read_enabled ();
    const bool should_drain = _options.type == ZLINK_CORE_SOCKET_STREAM
                              && asio_stream_enable_read_drain
                              && asio_stream_read_drain_max_loops > 0 && supports_speculative_read;
    if (!should_drain) {
        start_async_read ();
        return;
    }

    _pipeline.in_read_drain = true;
    size_t drained_loops = 0;
    size_t drained_bytes = 0;
    //  The read that got us here already tells us whether the socket still has
    //  data: only a read that filled its whole request can have left some
    //  behind. A shorter one emptied the receive queue, so draining again would
    //  buy nothing but an EAGAIN recv syscall per message.
    while (!_connection_facade.terminating && !_pipeline.io_error && !_pipeline.read_pending
           && _input_stop_reason == input_running
           && zlink::asio_stream_fastpath_policy::stream_read_filled_request (
             _pipeline.last_read_request_size, _pipeline.last_read_bytes)
           && drained_loops < asio_stream_read_drain_max_loops
           && drained_bytes < asio_stream_read_drain_max_bytes) {
        const bool progressed = speculative_read ();
        if (!progressed)
            break;

        ++drained_loops;
        if (_pipeline.last_read_bytes == 0)
            break;
        drained_bytes += _pipeline.last_read_bytes;
    }

    _pipeline.in_read_drain = false;

    if (!_connection_facade.terminating && !_pipeline.io_error && !_pipeline.read_pending)
        start_async_read ();
}

void zlink::asio_engine_t::on_write_complete (const boost::system::error_code &ec,
                                              std::size_t bytes_transferred)
{
    _pipeline.write_pending = false;
    ZLINK_WAKE_RECORD ("write_pending engine pending outsize write_id fd", this,
                       false, _outsize, wake_trace::write_id (), _transport_adapter.fd);
    ENGINE_DBG ("on_write_complete: ec=%s, bytes=%zu, terminating=%d", ec.message ().c_str (),
                bytes_transferred, _connection_facade.terminating);

    //  If terminating, just return - terminate() is draining handlers
    if (_connection_facade.terminating)
        return;

    if (!_connection_facade.plugged)
        return;

    if (ec) {
        if (ec == boost::asio::error::operation_aborted && !_deferred_terminal_error)
            return;
        //  A failed transport write is already a terminal connection result.
        //  Merely suppressing later reads can strand the engine without a
        //  session error or DISCONNECTED edge, especially while READY drains.
        _deferred_terminal_error.reset ();
        errno = ec.value ();
        finish_gather_output ();
        error (connection_error);
        return;
    }

    finish_gather_output ();

    if (_pipeline.async_zero_copy) {
        if (bytes_transferred == 0) {
            error (connection_error);
            return;
        }

        _outpos += bytes_transferred;
        _outsize -= bytes_transferred;

        if (_outsize > 0) {
            ZLINK_WAKE_ONLY (const uint64_t wake_write = wake_trace::next_operation_id ();)
            _pipeline.write_pending = true;
            ZLINK_WAKE_RECORD ("write_pending engine pending outsize write_id fd", this,
                               true, _outsize, wake_write, _transport_adapter.fd);
            if (_transport_adapter.transport) {
                const std::weak_ptr<connection_facade_t::callback_guard_t> callback_guard =
                  _connection_facade.callback_guard;
                const bool use_stream_handler_alloc =
                  _options.type == ZLINK_CORE_SOCKET_STREAM && asio_stream_enable_handler_alloc;
                if (use_stream_handler_alloc) {
                    ZLINK_WAKE_ONLY (wake_trace::operation_scope_t wake_submit (
                      &wake_trace::write_id, wake_write);)
                    _transport_adapter.transport->async_write_some (
                      _outpos, _outsize,
                      make_custom_alloc_handler (
                        _stream_write_handler_allocator,
                        [this, callback_guard ZLINK_WAKE_ONLY (, wake_write)] (const boost::system::error_code &wec,
                                                std::size_t bytes) {
                            if (callback_guard.expired ())
                                return;
                            ZLINK_WAKE_ONLY (wake_trace::operation_scope_t wake_completion (
                              &wake_trace::write_id, wake_write);)
                            ZLINK_WAKE_RECORD ("engine_write_handler_begin engine write_id bytes error",
                                               this, wake_write, bytes, wec.value ());
                            on_write_complete (wec, bytes);
                            ZLINK_WAKE_RECORD ("engine_write_handler_return engine write_id bytes error",
                                               this, wake_write, bytes, wec.value ());
                        }));
                } else {
                    ZLINK_WAKE_ONLY (wake_trace::operation_scope_t wake_submit (
                      &wake_trace::write_id, wake_write);)
                    _transport_adapter.transport->async_write_some (
                      _outpos, _outsize,
                      [this, callback_guard ZLINK_WAKE_ONLY (, wake_write)] (const boost::system::error_code &wec,
                                              std::size_t bytes) {
                          if (callback_guard.expired ())
                              return;
                          ZLINK_WAKE_ONLY (wake_trace::operation_scope_t wake_completion (
                            &wake_trace::write_id, wake_write);)
                          ZLINK_WAKE_RECORD ("engine_write_handler_begin engine write_id bytes error",
                                             this, wake_write, bytes, wec.value ());
                          on_write_complete (wec, bytes);
                          ZLINK_WAKE_RECORD ("engine_write_handler_return engine write_id bytes error",
                                             this, wake_write, bytes, wec.value ());
                      });
                }
            }
            return;
        }

        _pipeline.async_zero_copy = false;
    }

    if (_deferred_terminal_error) {
        const error_reason_t reason = *_deferred_terminal_error;
        _deferred_terminal_error.reset ();
        error (reason);
        return;
    }

    if (_outsize == 0)
        apply_pending_stream_encoder_resize ();

    //  Some protocols must wait for peer metadata before constructing their
    //  final handshake frame. Let them publish that frame after the current
    //  handshake output has drained.
    if (_outsize == 0 && prepare_deferred_handshake_output ()) {
        start_async_write ();
        return;
    }

    //  A protocol may require its final handshake output to drain before it
    //  can publish readiness. Resume the handshake from the write completion
    //  that satisfies that barrier.
    if (_connection_facade.handshaking && _outsize == 0) {
        if (!process_input () || _connection_facade.handshaking)
            return;
    }

    //  Continue writing if more data available.
    //  For STREAM/TCP, prefer speculative loop from completion callback
    //  to reduce async callback churn on small frames.
    if (!_output_stopped) {
        if (_options.type == ZLINK_CORE_SOCKET_STREAM
            && _connection_fastpath_policy.speculative_write_enabled ())
            speculative_write ();
        else
            start_async_write ();
    }
    if (!_connection_facade.terminating
        && _connection_facade.session->is_termination_drain_pending ()
        && !has_pending_output ())
        _connection_facade.session->finish_termination ();
}

bool zlink::asio_engine_t::process_input ()
{
    ENGINE_DBG ("process_input: handshaking=%d, insize=%zu", _connection_facade.handshaking,
                _insize);

    //  If still handshaking, receive and process the greeting message.
    if (unlikely (_connection_facade.handshaking)) {
        if (handshake ()) {
            //  Handshaking was successful.
            //  Switch into the normal message flow.
            _connection_facade.handshaking = false;

            if (_has_handshake_stage) {
                _connection_facade.session->engine_ready ();

                if (_has_handshake_timer) {
                    cancel_timer (handshake_timer_id);
                    _has_handshake_timer = false;
                }
            }
        } else
            return false;
    }

    zlink_assert (_decoder);

    //  If there has been an I/O error, stop.
    if (_input_stop_reason != input_running) {
        _pipeline.io_error = true;
        return true;
    }

    const bool input_in_decoder_buffer = _input_in_decoder_buffer;

    ENGINE_DBG ("process_input: after handshake, insize=%zu, input_in_decoder_buffer=%d", _insize,
                input_in_decoder_buffer);

    int rc = 0;
    size_t processed = 0;

    while (_insize > 0) {
        unsigned char *decode_buf;
        size_t decode_size;

        decode_buf = _inpos;
        decode_size = _insize;

        if (!input_in_decoder_buffer) {
            //  Data came from an external buffer (handshake/greeting); copy
            //  into decoder buffer to preserve decoder buffer invariants.
            _decoder->get_buffer (&decode_buf, &decode_size);
            decode_size = std::min (_insize, decode_size);
            memcpy (decode_buf, _inpos, decode_size);
            _decoder->resize_buffer (decode_size);
            ENGINE_DBG ("process_input: copied %zu bytes from external input "
                        "buffer to decoder buffer",
                        decode_size);
        }

        ENGINE_DBG ("process_input: decode loop decode_size=%zu", decode_size);
        rc = _decoder->decode (decode_buf, decode_size, processed);
        ENGINE_DBG ("process_input: decode returned rc=%d, processed=%zu", rc, processed);
        zlink_assert (processed <= decode_size);
        _inpos += processed;
        _insize -= processed;

        if (rc == 0 || rc == -1)
            break;
        rc = (this->*_process_msg) (_decoder->msg ());
        ENGINE_DBG ("process_input: process_msg returned rc=%d", rc);
        if (rc == -1)
            break;
    }

    if (rc == -1)
        return classify_input_result (rc) != drain_failed;

    _connection_facade.session->flush ();
    return true;
}

bool zlink::asio_engine_t::prepare_output_buffer ()
{
    ENGINE_DBG ("prepare_output_buffer: outsize=%zu", _outsize);

    //  If we already have data prepared, return true.
    if (_outsize > 0)
        return true;

    //  Even when we stop as soon as there is no data to send,
    //  there may be a pending async_write.
    if (unlikely (_encoder == NULL)) {
        zlink_assert (_connection_facade.handshaking);
        return false;
    }

    apply_pending_stream_encoder_resize ();

    _outpos = NULL;
    _outsize = _encoder->encode (&_outpos, 0);

    //  A message-framed transport writes this buffer as one wire message.
    //  STREAM has no protocol header: encode its complete payload alone,
    //  retaining the encoder's message ownership until write completion.
    if (_options.type == ZLINK_CORE_SOCKET_STREAM && transport_has_message_boundaries ()) {
        if (_outsize > 0)
            return true;
        if ((this->*_next_msg) (&_pipeline.tx_msg) == -1)
            return false;
        _encoder->load_msg (&_pipeline.tx_msg);
        _outpos = NULL;
        _outsize = _encoder->encode (&_outpos, 0);
        return _outsize > 0;
    }

    size_t target_out_batch =
      zlink::asio_stream_fastpath_policy::output_target_batch (*this, _options);

    std::shared_ptr<msg_t> gather_body_owner;
    size_t prepared_size = _outsize;
    bool have_pending_pointer_body =
      _pipeline.gather_split_offset == bounded_gather_pending_body;
    if (have_pending_pointer_body)
        _pipeline.gather_split_offset = 0;

    while (prepared_size < target_out_batch) {
        if (!have_pending_pointer_body
            && (this->*_next_msg) (&_pipeline.tx_msg) == -1) {
            if (errno == ECONNRESET)
                return false;
            else
                break;
        }
        have_pending_pointer_body = false;

        const size_t body_size = _pipeline.tx_msg.size ();
        if (_pipeline.async_gather && body_size >= asio_gather_threshold) {
            _pipeline.gather_split_offset |= bounded_gather_pending_body;
            break;
        }

        const bool bounded_pointer_gather =
          !_pipeline.async_gather && !_connection_facade.handshaking
          && zmp_transport_has_message_boundaries ()
          && _transport_adapter.transport->supports_gather_write ()
          && body_size >= asio_gather_threshold
          && ws_batch_policy::use_pointer_body_in_batch (
            _outsize, sizeof (_pipeline.gather_header), body_size,
            target_out_batch, ws_batch_policy::zmp_send_batch_max_size ());
        if (bounded_pointer_gather) {
            msg_t *const owned_message = new (std::nothrow) msg_t ();
            if (owned_message) {
                const int rc = owned_message->init ();
                errno_assert (rc == 0);
                try {
                    gather_body_owner = std::shared_ptr<msg_t> (
                      owned_message, &close_gather_body);
                }
                catch (const std::bad_alloc &) {
                    // shared_ptr invokes the supplied deleter if its control
                    // block allocation fails. Fall back to the encoder path.
                }
            }
        }

        if (gather_body_owner && !_pipeline.async_gather) {
            size_t header_size = 0;
            if (!build_gather_header (_pipeline.tx_msg, _pipeline.gather_header,
                                      sizeof (_pipeline.gather_header), header_size)) {
                _outpos = NULL;
                _outsize = 0;
                const int rc = _pipeline.tx_msg.close ();
                errno_assert (rc == 0);
                const int rc_init = _pipeline.tx_msg.init ();
                errno_assert (rc_init == 0);
                if (errno == 0)
                    errno = EPROTO;
                error (protocol_error);
                return false;
            }

            if (_outsize == 0) {
                _pipeline.gather_split_offset = bounded_gather_no_prefix;
            } else {
                std::memcpy (_outpos + _outsize, _pipeline.gather_header,
                             header_size);
                _outsize += header_size;
                _pipeline.gather_split_offset = _outsize;
            }
            _pipeline.gather_header_size = header_size;
            const int rc = gather_body_owner->move (_pipeline.tx_msg);
            errno_assert (rc == 0);
            _pipeline.gather_body = static_cast<const unsigned char *> (
              gather_body_owner->data ());
            _pipeline.gather_body_size = body_size;
            _pipeline.async_gather = true;
            _output_stopped = false;
            prepared_size = ws_batch_policy::pointer_batch_size (
              _outsize + ((_pipeline.gather_split_offset
                            & bounded_gather_offset_mask)
                              == bounded_gather_no_prefix
                            ? _pipeline.gather_header_size
                            : 0),
              _pipeline.gather_body_size);
            continue;
        }

        _encoder->load_msg (&_pipeline.tx_msg);
        unsigned char *bufptr = _outpos ? _outpos + _outsize : NULL;
        const size_t n = _encoder->encode (&bufptr,
                                           target_out_batch - prepared_size);
        if (unlikely (n == 0)) {
            // A loaded frame that produces no bytes was rejected by the
            // protocol encoder. Discard the whole batch so valid neighbours
            // cannot be spliced across that invalid frame.
            _outpos = NULL;
            _outsize = 0;
            if (errno == 0)
                errno = EPROTO;
            error (protocol_error);
            return false;
        }
        if (_outpos == NULL)
            _outpos = bufptr;
        _outsize += n;
        prepared_size = ws_batch_policy::pointer_batch_size (
          _outsize + ((_pipeline.gather_split_offset
                        & bounded_gather_offset_mask)
                         == bounded_gather_no_prefix
                        ? _pipeline.gather_header_size
                        : 0),
          _pipeline.async_gather ? _pipeline.gather_body_size : 0);
    }

    maybe_schedule_stream_encoder_growth (prepared_size);

    if (_pipeline.async_gather) {
        start_async_gather_write (gather_body_owner);
        return true;
    }

    ENGINE_DBG ("prepare_output_buffer: prepared %zu bytes", _outsize);
    return _outsize > 0;
}

void zlink::asio_engine_t::speculative_write ()
{
    ENGINE_DBG ("speculative_write: write_pending=%d, output_stopped=%d", _pipeline.write_pending,
                _output_stopped);

    //  A prepared output may already have started a gather write.
    if (!write_turn_available ())
        return;

    //  Handshake completion can depend on observing the final control write
    //  completion. Keep that state machine on the async path regardless of
    //  which caller attempted the speculative fast path.
    if (_connection_facade.handshaking) {
        start_async_write ();
        return;
    }

    //  Try gather path first for large messages.
    if (_connection_fastpath_policy.gather_write_enabled () && prepare_gather_output ())
        return;

    //  Prepare output buffer from encoder
    if (!prepare_output_buffer ()) {
        _output_stopped = true;
        ENGINE_DBG ("speculative_write: no data to send, output_stopped=true");
        return;
    }

    if (!write_turn_available ())
        return;

    if (_pipeline.async_gather) {
        start_async_gather_write ();
        return;
    }

    if (!_connection_fastpath_policy.speculative_write_enabled ()) {
        ENGINE_DBG ("speculative_write: transport prefers async");
        start_async_write ();
        return;
    }

    //  The byte budget bounds every admitted turn. It used to be gated on a
    //  socket-type test re-derived here, which is how it came to disagree with
    //  the admission above and leave the general-socket turn unbounded.
    const size_t stream_spec_budget = asio_stream_spec_write_budget_bytes;
    size_t stream_spec_bytes = 0;

    //  Attempt synchronous write using transport's write_some()
    zlink_assert (_transport_adapter.transport);
    const std::size_t bytes = _transport_adapter.transport->write_some (
      reinterpret_cast<const std::uint8_t *> (_outpos), _outsize);

    ENGINE_DBG ("speculative_write: write_some returned %zu, errno=%d", bytes, errno);

    if (bytes == 0) {
        //  Check if it's would_block (retry later) or actual error
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            //  would_block - fall back to async write.
            //  Copy data to write buffer for async operation (buffer lifetime).
            ENGINE_DBG ("speculative_write: would_block, falling back to async");
            start_async_write ();
            return;
        }
        //  Actual error
        ENGINE_DBG ("speculative_write: error, errno=%d", errno);
        error (connection_error);
        return;
    }

    //  Partial or complete write succeeded
    _outpos += bytes;
    _outsize -= bytes;
    stream_spec_bytes += bytes;

    ENGINE_DBG ("speculative_write: wrote %zu bytes, remaining=%zu", bytes, _outsize);

    if (_outsize > 0) {
        //  Partial write - remaining data needs async path.
        //  Copy remaining data to write buffer for async operation.
        ENGINE_DBG ("speculative_write: partial write, async for remaining %zu", _outsize);
        start_async_write ();
    } else {
        //  Complete write succeeded.
        //  Try to get more data and continue speculative writing.
        _output_stopped = false;

        //  During handshake, don't loop - let handshake control flow proceed.
        if (_connection_facade.handshaking)
            return;

        if (asio_single_write_on) {
            start_async_write ();
            return;
        }

        if (stream_spec_budget > 0 && stream_spec_bytes >= stream_spec_budget) {
            start_async_write ();
            return;
        }

        //  Try to prepare and write more data speculatively.
        //  This loop enables efficient burst writes without async overhead.
        while (prepare_output_buffer ()) {
            if (!write_turn_available ())
                return;
            const std::size_t more_bytes = _transport_adapter.transport->write_some (
              reinterpret_cast<const std::uint8_t *> (_outpos), _outsize);

            ENGINE_DBG ("speculative_write loop: wrote %zu, errno=%d", more_bytes, errno);

            if (more_bytes == 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    //  would_block - remaining data via async
                    start_async_write ();
                    return;
                }
                //  Actual error
                error (connection_error);
                return;
            }

            _outpos += more_bytes;
            _outsize -= more_bytes;
            stream_spec_bytes += more_bytes;

            if (_outsize > 0) {
                //  Partial write - async for remaining
                start_async_write ();
                return;
            }
            if (stream_spec_budget > 0 && stream_spec_bytes >= stream_spec_budget) {
                start_async_write ();
                return;
            }
        }

        //  No more data to send
        _output_stopped = true;
        ENGINE_DBG ("speculative_write: all data sent, output_stopped=true");
    }
}

void zlink::asio_engine_t::process_output ()
{
    ENGINE_DBG ("process_output: outsize=%zu", _outsize);

    if (_outsize == 0 && !prepare_output_buffer ())
        _output_stopped = true;
}

void zlink::asio_engine_t::restart_output ()
{
    ENGINE_DBG ("restart_output: io_error=%d, output_stopped=%d, write_pending=%d",
                _pipeline.io_error, _output_stopped, _pipeline.write_pending);

    if (unlikely (_pipeline.io_error))
        return;

    if (likely (_output_stopped)) {
        _output_stopped = false;
    }

    //  Use speculative write for immediate transmission.
    //  This tries synchronous write first, falling back to async if needed.
    speculative_write ();
}

bool zlink::asio_engine_t::restart_input ()
{
    //  write_activated() can be delivered even when input flow is already
    //  running. In that case restart is a no-op.
    ZLINK_WAKE_RECORD ("engine_restart_enter engine stop_reason insize credit_pipe generation bytes",
                       this, _input_stop_reason, _insize, wake_trace::credit ().pipe,
                       wake_trace::credit ().generation, wake_trace::credit ().bytes);
    if (unlikely (_input_stop_reason == input_running)) {
        ENGINE_DBG ("restart_input: ignored (input not stopped)");
        return true;
    }

    return restart_input_internal ();
}

//  Decoder validation and session/pipe rejection share this input stop rule.
zlink::asio_engine_t::drain_result_t zlink::asio_engine_t::classify_input_result (int rc_)
{
    if (rc_ == -1 && errno == EAGAIN) {
        stop_input_for_current_backpressure ();
        _connection_facade.session->flush ();
        ENGINE_DBG ("restart_input: still backpressure");
        return drain_stopped;
    }
    if (_pipeline.io_error) {
        error (connection_error);
        return drain_failed;
    }
    if (rc_ == -1) {
        if (errno == ETERM) {
            // The pipe has already entered termination. There is no malformed
            // wire frame to report. engine_error() releases the session's
            // engine ownership before the pending pipe-term command arrives.
            error (connection_error);
            return drain_failed;
        }
        error (protocol_error);
        return drain_failed;
    }
    return drain_done;
}

//  Retry exactly what the stop was for: a framing admission that never got a
//  message, or the decoded message the session pipe rejected.
zlink::asio_engine_t::drain_result_t zlink::asio_engine_t::retry_stopped_message ()
{
    int rc = 0;
    if (_input_stop_reason == input_decoder_allocation_backpressure) {
        const int admission_rc = retry_decoder_allocation ();
        if (admission_rc == -1)
            return errno == EAGAIN ? drain_stopped : drain_failed;
        _input_stop_reason = input_running;
        if (admission_rc == 1)
            rc = (this->*_process_msg) (_decoder->msg ());
    } else {
        rc = (this->*_process_msg) (_decoder->msg ());
    }

    return classify_input_result (rc);
}

//  Finish the read buffer the engine was in the middle of when it stopped.
zlink::asio_engine_t::drain_result_t zlink::asio_engine_t::drain_current_input ()
{
    int rc = 0;
    while (_insize > 0) {
        size_t processed = 0;
        unsigned char *decode_buf = _inpos;
        size_t decode_size = _insize;

        if (!_input_in_decoder_buffer) {
            _decoder->get_buffer (&decode_buf, &decode_size);
            decode_size = std::min (_insize, decode_size);
            memcpy (decode_buf, _inpos, decode_size);
            _decoder->resize_buffer (decode_size);
        }

        rc = _decoder->decode (decode_buf, decode_size, processed);
        zlink_assert (processed <= _insize);
        _inpos += processed;
        _insize -= processed;
        if (rc == 0 || rc == -1)
            break;
        rc = (this->*_process_msg) (_decoder->msg ());
        if (rc == -1)
            break;
    }

    return classify_input_result (rc);
}

bool zlink::asio_engine_t::restart_input_internal ()
{
    zlink_assert (_input_stop_reason != input_running);
    zlink_assert (_connection_facade.session != NULL);
    zlink_assert (_decoder != NULL);

    ENGINE_DBG ("restart_input: insize=%zu", _insize);

    drain_result_t result = retry_stopped_message ();
    if (result == drain_done)
        result = drain_current_input ();
    ZLINK_WAKE_RECORD ("engine_restart_result engine result stop_reason insize credit_pipe generation bytes",
                       this, result, _input_stop_reason, _insize, wake_trace::credit ().pipe,
                       wake_trace::credit ().generation, wake_trace::credit ().bytes);
    if (result != drain_done)
        return result == drain_stopped;

    //  All pending data processed successfully - NOW safe to clear flag
    _input_stop_reason = input_running;
    _connection_facade.session->flush ();

    ENGINE_DBG ("restart_input: completed, input resumed");

    //  Speculative read (libzlink pattern): drain immediately available data
    //  before re-arming async read. This avoids missed wakeups on IPC.
    //  No read is armed while input is stopped, so after a speculative read
    //  the same continuation as a completed read re-arms the next one.
    if (_options.type == ZLINK_CORE_SOCKET_STREAM && speculative_read ()) {
        maybe_drain_stream_reads ();
        return true;
    }

    start_async_read ();
    return true;
}

int zlink::asio_engine_t::retry_decoder_allocation ()
{
    zmp_decoder_t *decoder = dynamic_cast<zmp_decoder_t *> (_decoder);
    zlink_assert (decoder);
    const int rc = decoder->retry_frame_admission ();
    ZLINK_WAKE_RECORD ("engine_retry_admission engine rc errno credit_pipe generation bytes",
                       this, rc, rc < 0 ? errno : 0, wake_trace::credit ().pipe,
                       wake_trace::credit ().generation, wake_trace::credit ().bytes);
    if (rc == -1) {
        if (errno == EAGAIN)
            return -1;
        classify_input_result (rc);
        return -1;
    }
    return rc;
}

void zlink::asio_engine_t::stop_input_for_current_backpressure ()
{
    zmp_decoder_t *const decoder = dynamic_cast<zmp_decoder_t *> (_decoder);
    _input_stop_reason =
      decoder && decoder->allocation_backpressured ()
        ? input_decoder_allocation_backpressure
        : input_decoded_message_backpressure;
    ZLINK_WAKE_RECORD ("engine_state engine read_pending write_pending insize outsize stop_reason io_error request_size last_read output_stopped",
                       this, _pipeline.read_pending, _pipeline.write_pending, _insize,
                       _outsize, _input_stop_reason, _pipeline.io_error,
                       _pipeline.last_read_request_size, _pipeline.last_read_bytes,
                       _output_stopped);
}

const zlink::endpoint_uri_pair_t &zlink::asio_engine_t::get_endpoint () const
{
    return _endpoint_uri_pair;
}

int zlink::asio_engine_t::decode_and_push (msg_t *msg_)
{
    if (msg_->flags () & msg_t::command) {
        process_command_message (msg_);
    }

    if (_connection_facade.session->push_msg (msg_) == -1) {
        if (asio_trace_on) {
            fprintf (stderr, "[ASIO_TRACE] push_msg failed size=%zu flags=0x%x errno=%d\n",
                     msg_->size (), msg_->flags (), errno);
        }
        if (errno == EAGAIN)
            _process_msg = &asio_engine_t::push_one_then_decode_and_push;
        return -1;
    }
    if (asio_trace_on) {
        fprintf (stderr, "[ASIO_TRACE] push_msg ok size=%zu flags=0x%x\n", msg_->size (),
                 msg_->flags ());
    }
    return 0;
}

int zlink::asio_engine_t::push_one_then_decode_and_push (msg_t *msg_)
{
    const int rc = _connection_facade.session->push_msg (msg_);
    if (rc == 0)
        _process_msg = &asio_engine_t::decode_and_push;
    return rc;
}

int zlink::asio_engine_t::pull_msg_from_session (msg_t *msg_)
{
    return _connection_facade.session->pull_msg (msg_);
}

int zlink::asio_engine_t::push_msg_to_session (msg_t *msg_)
{
    return _connection_facade.session->push_msg (msg_);
}

void zlink::asio_engine_t::error (error_reason_t reason_,
                                    const boost::system::error_code &handshake_error_)
{
    ENGINE_DBG ("error: reason=%d", static_cast<int> (reason_));

    //  Mark as terminating to prevent callbacks from processing
    if (_connection_facade.terminating)
        return;
    _deferred_terminal_error.reset ();
    _connection_facade.terminating = true;
    _connection_facade.callback_guard.reset ();

    zlink_assert (_connection_facade.session);
    session_base_t *const session = _connection_facade.session;

    // protocol errors have been signaled already at the point where they occurred
    if (reason_ != protocol_error && _connection_facade.handshaking) {
        const int err = errno;
#if defined ZLINK_HAVE_ASIO_SSL
        if (ssl_context_helper_t::is_authentication_failure (handshake_error_))
            _connection_facade.socket->event_handshake_failed_auth (_endpoint_uri_pair, EACCES);
        else
#else
        LIBZLINK_UNUSED (handshake_error_);
#endif
            _connection_facade.socket->event_handshake_failed_no_detail (_endpoint_uri_pair, err);
    }

    uint64_t disconnect_reason = ZLINK_DISCONNECT_UNKNOWN;
    if (_connection_facade.socket && _connection_facade.socket->is_ctx_terminated ()) {
        disconnect_reason = ZLINK_DISCONNECT_CTX_TERM;
    } else if (_connection_facade.handshaking || reason_ == protocol_error) {
        disconnect_reason = ZLINK_DISCONNECT_HANDSHAKE_FAILED;
    } else if (reason_ == timeout_error || reason_ == connection_error) {
        disconnect_reason = ZLINK_DISCONNECT_TRANSPORT_ERROR;
    }

    uint32_t stage = _connection_facade.handshaking ? ZLINK_CONNECTION_STAGE_CORE_HANDSHAKE
                                                    : ZLINK_CONNECTION_STAGE_ESTABLISHED;
    uint32_t kind = !_connection_facade.handshaking ? ZLINK_CONNECTION_FAILURE_CONNECTION_LOST
                    : reason_ == timeout_error      ? ZLINK_CONNECTION_FAILURE_TIMED_OUT
                                                    : ZLINK_CONNECTION_FAILURE_PROTOCOL_FAILED;
    int normalized_error = reason_ == timeout_error ? ETIMEDOUT
                           : handshake_error_
                               && handshake_error_.category () != boost::system::generic_category ()
                               && handshake_error_.category () != boost::system::system_category ()
                             ? EPROTO
                             : handshake_error_.value ();
    if (_connection_facade.handshaking && transport () && transport ()->requires_handshake ()) {
        if (_pipeline.handshake_pending || handshake_error_) {
            stage = transport ()->connection_attempt_handshake_stage ();
#if defined ZLINK_HAVE_ASIO_SSL
            if (ssl_context_helper_t::is_authentication_failure (handshake_error_)) {
                kind = ZLINK_CONNECTION_FAILURE_AUTH_FAILED;
                normalized_error = EACCES;
            }
#endif
        }
    }
    session->connection_attempt_failed (normalized_error, stage, kind,
                                        static_cast<uint32_t> (disconnect_reason),
                                        _endpoint_uri_pair.connection_id);
    emit_disconnected (disconnect_reason);
    session->flush ();
    unplug ();
    session->engine_error (!_connection_facade.handshaking, reason_);

    destroy_after_callbacks ();
}

void zlink::asio_engine_t::emit_disconnected (uint64_t reason_)
{
    if (!_connection_facade.session || _endpoint_uri_pair.connection_id == 0)
        return;
    zlink::blob_t routing_id;
    _connection_facade.session->snapshot_peer_routing_id (&routing_id);
    if (_connection_facade.session->try_claim_transport_disconnected_event (
          _endpoint_uri_pair.connection_id)) {
        _connection_facade.socket->event_disconnected (
          _endpoint_uri_pair, reason_, routing_id.data (), routing_id.size (),
          _connection_facade.session->transport_lane (),
          _connection_facade.session->transport_pair_id (),
          _connection_facade.session->transport_pair_generation ());
    }
}

void zlink::asio_engine_t::destroy_after_callbacks ()
{
    if (_transport_adapter.io_context) {
        boost::asio::post (*_transport_adapter.io_context,
                           [this] () { zlink::release_heap_owned (this); });
        return;
    }

    zlink::release_heap_owned (this);
}

void zlink::asio_engine_t::set_handshake_timer ()
{
    zlink_assert (!_has_handshake_timer);

    if (_options.handshake_ivl > 0) {
        add_timer (_options.handshake_ivl, handshake_timer_id);
        _has_handshake_timer = true;
    }
}

void zlink::asio_engine_t::cancel_handshake_timer ()
{
    if (_has_handshake_timer) {
        cancel_timer (handshake_timer_id);
        _has_handshake_timer = false;
    }
}

void zlink::asio_engine_t::add_timer (int timeout_, int id_)
{
    ENGINE_DBG ("add_timer: timeout=%d, id=%d", timeout_, id_);

    //  Raw TCP/IPC STREAM connections never arm a timer. Keep the timer lazy
    //  so those connections do not pay for an unused ASIO object.
    zlink_assert (_transport_adapter.io_context);
    if (!_transport_adapter.timer) {
        _transport_adapter.timer.reset (
          new boost::asio::steady_timer (*_transport_adapter.io_context));
    }
    _transport_adapter.current_timer_id = id_;
    _transport_adapter.timer->expires_after (std::chrono::milliseconds (timeout_));
    _transport_adapter.timer->async_wait (
      [this, id_,
       callback_guard = std::weak_ptr<connection_facade_t::callback_guard_t> (
         _connection_facade.callback_guard)] (const boost::system::error_code &ec) {
          if (callback_guard.expired ())
              return;
          on_timer (id_, ec);
      });
}

void zlink::asio_engine_t::cancel_timer (int id_)
{
    ENGINE_DBG ("cancel_timer: id=%d", id_);

    if (_transport_adapter.current_timer_id == id_ && _transport_adapter.timer) {
        _transport_adapter.timer->cancel ();
        _transport_adapter.current_timer_id = -1;
    }
}

void zlink::asio_engine_t::on_timer (int id_, const boost::system::error_code &ec)
{
    ENGINE_DBG ("on_timer: id=%d, ec=%s, terminating=%d", id_, ec.message ().c_str (),
                _connection_facade.terminating);

    if (ec == boost::asio::error::operation_aborted)
        return;

    //  If terminating, just return - terminate() is draining handlers
    if (_connection_facade.terminating)
        return;

    if (!_connection_facade.plugged)
        return;

    if (id_ == handshake_timer_id) {
        _has_handshake_timer = false;
        //  Most engines use this only for protocol handshake. A paired ZMP
        //  lane rearms the same timer after its own READY and suppresses the
        //  expiry only when the socket has admitted both lanes of the exact
        //  pair generation.
        if (handshake_timer_should_fail ())
            error (timeout_error);
    }
}

bool zlink::asio_engine_t::init_properties (properties_t &properties_)
{
    if (_peer_address.empty ())
        return false;
    properties_.ZLINK_MAP_INSERT_OR_EMPLACE (std::string (ZLINK_MSG_PROPERTY_PEER_ADDRESS),
                                             _peer_address);
    return true;
}

#endif // ZLINK_IOTHREAD_POLLER_USE_ASIO
