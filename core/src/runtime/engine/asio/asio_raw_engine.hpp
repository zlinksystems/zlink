/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_ASIO_RAW_ENGINE_HPP_INCLUDED__
#define __ZLINK_ASIO_RAW_ENGINE_HPP_INCLUDED__

#include "engine/asio/asio_engine.hpp"

#include <memory>
#if defined ZLINK_HAVE_ASIO_SSL
#include <boost/asio/ssl.hpp>
#endif

namespace zlink
{
class asio_raw_engine_t ZLINK_FINAL : public asio_engine_t
{
  public:
    asio_raw_engine_t (fd_t fd_,
                       const options_t &options_,
                       const endpoint_uri_pair_t &endpoint_uri_pair_);
    asio_raw_engine_t (fd_t fd_,
                       const options_t &options_,
                       const endpoint_uri_pair_t &endpoint_uri_pair_,
                       std::unique_ptr<i_asio_transport> transport_);
#if defined ZLINK_HAVE_ASIO_SSL
    asio_raw_engine_t (fd_t fd_,
                       const options_t &options_,
                       const endpoint_uri_pair_t &endpoint_uri_pair_,
                       std::unique_ptr<i_asio_transport> transport_,
                       std::unique_ptr<boost::asio::ssl::context> ssl_context_);
#endif
    ~asio_raw_engine_t () ZLINK_OVERRIDE;

    std::shared_ptr<stream_unreliable_outbox_t> unreliable_outbox () const ZLINK_OVERRIDE;

  protected:
    void plug_internal () ZLINK_OVERRIDE;

  private:
    void init_raw_engine ();
    //  _next_msg for STREAM: alternates one unreliable slot with one reliable
    //  message while both are pending; parks only when both are empty.
    int pull_stream_msg (msg_t *msg_);

    std::shared_ptr<stream_unreliable_outbox_t> _unreliable;
    bool _unreliable_turn = false;

#if defined ZLINK_HAVE_ASIO_SSL
    std::unique_ptr<boost::asio::ssl::context> _ssl_context;
#endif

    ZLINK_NON_COPYABLE_NOR_MOVABLE (asio_raw_engine_t)
};
}

#endif
