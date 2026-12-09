/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"
#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO

#include "engine/asio/asio_raw_engine.hpp"
#include "protocol/raw_encoder.hpp"
#include "protocol/raw_decoder.hpp"
#include "utils/err.hpp"
#include "sockets/common/socket_base.hpp"
#include "core/session_base.hpp"
#include "sockets/stream/stream_unreliable_outbox.hpp"

zlink::asio_raw_engine_t::asio_raw_engine_t (fd_t fd_,
                                             const options_t &options_,
                                             const endpoint_uri_pair_t &endpoint_uri_pair_) :
    asio_engine_t (fd_, options_, endpoint_uri_pair_, false)
{
    init_raw_engine ();
}

zlink::asio_raw_engine_t::asio_raw_engine_t (fd_t fd_,
                                             const options_t &options_,
                                             const endpoint_uri_pair_t &endpoint_uri_pair_,
                                             std::unique_ptr<i_asio_transport> transport_) :
    asio_engine_t (fd_, options_, endpoint_uri_pair_, false, std::move (transport_))
{
    init_raw_engine ();
}

#if defined ZLINK_HAVE_ASIO_SSL
zlink::asio_raw_engine_t::asio_raw_engine_t (
  fd_t fd_,
  const options_t &options_,
  const endpoint_uri_pair_t &endpoint_uri_pair_,
  std::unique_ptr<i_asio_transport> transport_,
  std::unique_ptr<boost::asio::ssl::context> ssl_context_) :
    asio_engine_t (fd_, options_, endpoint_uri_pair_, false, std::move (transport_)),
    _ssl_context (std::move (ssl_context_))
{
    init_raw_engine ();
}
#endif

zlink::asio_raw_engine_t::~asio_raw_engine_t ()
{
    //  Every engine end (error, peer close, socket close) destroys the engine:
    //  queued slots are dropped here and later submits fail with ENOTCONN.
    if (_unreliable)
        _unreliable->close ();
}

void zlink::asio_raw_engine_t::init_raw_engine ()
{
    _next_msg =
      static_cast<int (asio_engine_t::*) (msg_t *)> (&asio_raw_engine_t::pull_msg_from_session);
    _process_msg =
      static_cast<int (asio_engine_t::*) (msg_t *)> (&asio_raw_engine_t::decode_and_push);

    //  Created here, not in plug_internal: a raw engine has no handshake, so
    //  session_base::engine_ready() publishes the outbox on the socket-side
    //  pipe before plug().
    if (_options.type == ZLINK_CORE_SOCKET_STREAM) {
        _unreliable = std::make_shared<stream_unreliable_outbox_t> ();
        _next_msg =
          static_cast<int (asio_engine_t::*) (msg_t *)> (&asio_raw_engine_t::pull_stream_msg);
    }
}

std::shared_ptr<zlink::stream_unreliable_outbox_t>
zlink::asio_raw_engine_t::unreliable_outbox () const
{
    return _unreliable;
}

int zlink::asio_raw_engine_t::pull_stream_msg (msg_t *msg_)
{
    //  One unreliable slot after each reliable message: while both are
    //  pending, reliable keeps at least every other turn and unreliable never
    //  waits behind the whole reliable backlog.
    if (_unreliable_turn) {
        _unreliable_turn = false;
        if (_unreliable->take (msg_, false))
            return 0;
    }
    if (pull_msg_from_session (msg_) == 0) {
        _unreliable_turn = true;
        return 0;
    }
    const int saved_errno = errno;
    //  The reliable read that just failed left the session-side pipe inactive,
    //  so a parked engine is woken by one activate_read (wake_peer_reader).
    if (saved_errno == EAGAIN && _unreliable->take (msg_, true))
        return 0;
    errno = saved_errno;
    return -1;
}

void zlink::asio_raw_engine_t::plug_internal ()
{
    if (_encoder == NULL) {
        _encoder = new (std::nothrow) raw_encoder_t (_options.out_batch_size);
        alloc_assert (_encoder);
    }

    if (_decoder == NULL) {
        size_t initial_read_buffer = _options.in_batch_size > 0
                                       ? static_cast<size_t> (_options.in_batch_size)
                                       : static_cast<size_t> (4096);
        if (initial_read_buffer > static_cast<size_t> (8192))
            initial_read_buffer = static_cast<size_t> (8192);
        if (_options.rcvbuf > 0 && static_cast<size_t> (_options.rcvbuf) < initial_read_buffer) {
            initial_read_buffer = static_cast<size_t> (_options.rcvbuf);
        }
        if (_options.maxmsgsize > 0
            && static_cast<size_t> (_options.maxmsgsize) < initial_read_buffer) {
            initial_read_buffer = static_cast<size_t> (_options.maxmsgsize);
        }
        if (initial_read_buffer == 0)
            initial_read_buffer = 1;

        size_t stream_max_read_buffer = initial_read_buffer;
        if (_options.rcvbuf > 0 && static_cast<size_t> (_options.rcvbuf) > stream_max_read_buffer)
            stream_max_read_buffer = static_cast<size_t> (_options.rcvbuf);
        if (_options.maxmsgsize > 0
            && static_cast<size_t> (_options.maxmsgsize) < stream_max_read_buffer)
            stream_max_read_buffer = static_cast<size_t> (_options.maxmsgsize);
        if (stream_max_read_buffer == 0)
            stream_max_read_buffer = initial_read_buffer;

        _decoder = new (std::nothrow)
          raw_decoder_t (initial_read_buffer, _options.maxmsgsize, stream_max_read_buffer);
        alloc_assert (_decoder);
        _input_in_decoder_buffer = false;
    }

    properties_t properties;
    if (init_properties (properties)) {
        zlink_assert (_metadata == NULL);
        _metadata = new (std::nothrow) metadata_t (properties);
        alloc_assert (_metadata);
    }

    complete_handshake ();
    //  STREAM assigns its four-byte session routing id when the socket-side
    //  pipe is attached. Clearing the peer id from the I/O thread races that
    //  assignment on the peer pipe and has no protocol meaning for STREAM.
    if (session () && _options.type != ZLINK_CORE_SOCKET_STREAM)
        session ()->set_peer_routing_id (NULL, 0);
    if (_options.type != ZLINK_CORE_SOCKET_STREAM)
        socket ()->event_connection_ready_changed (_endpoint_uri_pair, NULL, 0);

    start_async_read ();
    start_async_write ();
}

#endif // ZLINK_IOTHREAD_POLLER_USE_ASIO
