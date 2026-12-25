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
class pipe_t;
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

//  Sent by the bind side to the connecting socket after taking a pending
//  inproc connection. `application` carries the lifetime reference retained
//  under the registry lock; `completion` is NULL unless the peers use two
//  lanes.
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
    bool pend_connection (const std::string &addr_, const endpoint_t &endpoint_, pipe_t **pipes_);
    void connect_pending (const char *addr_,
                          socket_base_t *bind_socket_,
                          std::vector<socket_base_t *> *progress_peers_ = NULL);
    //  Ends the connections of socket_ to addr_ that no binder has taken and
    //  hands their bind-side pipes to the reaper. The caller owns socket_'s
    //  turn.
    void release_pending (const std::string &addr_, socket_base_t *socket_);

  private:
    struct pending_connection_t
    {
        pending_connection_t ();
        pending_connection_t (const endpoint_t &endpoint_,
                              pipe_t *connect_pipe_,
                              pipe_t *bind_pipe_);

        endpoint_t endpoint;
        pipe_t *connect_pipe;
        pipe_t *bind_pipe;
    };

    enum side
    {
        connect_side,
        bind_side
    };

    static void connect_inproc_sockets (socket_base_t *bind_socket_,
                                        const options_t &bind_options_,
                                        const pending_connection_t &pending_connection_,
                                        side side_,
                                        std::vector<socket_base_t *> *progress_peers_ = NULL);

    typedef std::map<std::string, endpoint_t> endpoints_t;
    typedef std::multimap<std::string, pending_connection_t> pending_connections_t;

    //  Taking a pending connection out of the registry and naming the thread
    //  that ends its bind-side pipe are one step under _sync. The connector
    //  enters the registry before it terminates its own half, so the commands
    //  it then sends reach that thread.
    mutable recursive_mutex_t _sync;
    endpoints_t _endpoints;
    pending_connections_t _pending_connections;
};
}

#endif
