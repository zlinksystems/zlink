/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_CTX_INPROC_REGISTRY_HPP_INCLUDED__
#define __ZLINK_CTX_INPROC_REGISTRY_HPP_INCLUDED__

#include <map>
#include <string>
#include <vector>

#include "core/options.hpp"
#include "core/pipe.hpp"
#include "utils/mutex.hpp"

namespace zlink
{
class ctx_termination_test_access_t;
class socket_base_t;

//  Information associated with inproc endpoint. Note that endpoint options
//  are registered as well so that the peer can access them without a need
//  for synchronisation, handshaking or similar.
struct endpoint_t
{
    endpoint_t ();
    endpoint_t (socket_base_t *socket_, const options_t &options_);

    socket_base_t *socket;
    options_t options;
};

//  An inproc connect that waits for its bind. Until take_pending() hands it
//  over, both pipe halves belong to the connecting socket.
struct pending_inproc_t
{
    socket_base_t *connector;
    inproc_peer_t connect_peer;
    pipe_t *connect_pipe;
    pipe_t *bind_pipe;
};

//  What the bind side sends to the connecting socket after it took the
//  connection. `application` carries the lifetime reference take_pending()
//  retained; `completion` is NULL unless the peers use two lanes.
struct inproc_accepted_t
{
    pipe_t *application;
    pipe_t *completion;
    unsigned char lane_count;
    inproc_peer_t bind_peer;
};

class ctx_inproc_registry_t
{
  public:
    ctx_inproc_registry_t ();

    int register_endpoint (const char *addr_, const endpoint_t &endpoint_);
    int unregister_endpoint (const std::string &addr_, const socket_base_t *socket_);
    void unregister_endpoints (const socket_base_t *socket_);
    endpoint_t find_endpoint (const char *addr_);
    //  Parks a connect. If a bind registered the address after the connector's
    //  find_endpoint(), nothing is parked and that endpoint is returned the
    //  way find_endpoint() returns it.
    endpoint_t pend_connection (const char *addr_, const pending_inproc_t &pending_);
    //  Hands the pending connects of one address to owner_. One hold of _sync
    //  removes the entries, sends every later command for the bind-side halves
    //  to owner_ and pins the connecting halves, so a disconnect or close of
    //  the connector comes entirely before or entirely after it. A bind takes
    //  every connector's entries (NULL); a connector that gives up its wait
    //  takes its own and stays their owner.
    void take_pending (const std::string &addr_,
                       const socket_base_t *connector_,
                       const socket_base_t *owner_,
                       std::vector<pending_inproc_t> *out_);

  private:
    friend class ctx_termination_test_access_t;

    typedef std::map<std::string, endpoint_t> endpoints_t;
    typedef std::multimap<std::string, pending_inproc_t> pending_connections_t;

    mutable recursive_mutex_t _sync;
    endpoints_t _endpoints;
    pending_connections_t _pending_connections;
};
}

#endif
