/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include "core/ctx_inproc_registry.hpp"

#include "core/pipe.hpp"
#include "sockets/common/socket_base.hpp"
#include "utils/err.hpp"

zlink::endpoint_t::endpoint_t () : socket (NULL)
{
}

zlink::endpoint_t::endpoint_t (socket_base_t *socket_, const options_t &options_) :
    socket (socket_), options (options_)
{
}

zlink::ctx_inproc_registry_t::ctx_inproc_registry_t ()
{
}

int zlink::ctx_inproc_registry_t::register_endpoint (const char *addr_, const endpoint_t &endpoint_)
{
    scoped_lock_t locker (_sync);

    const std::pair<endpoints_t::iterator, bool> inserted =
      _endpoints.insert (endpoints_t::value_type (std::string (addr_), endpoint_));
    if (!inserted.second) {
        errno = EADDRINUSE;
        return -1;
    }

    return 0;
}

int zlink::ctx_inproc_registry_t::unregister_endpoint (const std::string &addr_,
                                                       const socket_base_t *socket_)
{
    scoped_lock_t locker (_sync);

    const endpoints_t::iterator it = _endpoints.find (addr_);
    if (it == _endpoints.end () || it->second.socket != socket_) {
        errno = ENOENT;
        return -1;
    }

    _endpoints.erase (it);
    return 0;
}

void zlink::ctx_inproc_registry_t::unregister_endpoints (const socket_base_t *socket_)
{
    scoped_lock_t locker (_sync);

    for (endpoints_t::iterator it = _endpoints.begin (), end = _endpoints.end (); it != end;) {
        if (it->second.socket == socket_)
#if __cplusplus >= 201103L || (defined _MSC_VER && _MSC_VER >= 1700)
            it = _endpoints.erase (it);
#else
            _endpoints.erase (it++);
#endif
        else
            ++it;
    }
}

zlink::endpoint_t zlink::ctx_inproc_registry_t::find_endpoint (const char *addr_)
{
    scoped_lock_t locker (_sync);

    const endpoints_t::iterator it = _endpoints.find (addr_);
    if (it == _endpoints.end ()) {
        errno = ECONNREFUSED;
        return endpoint_t ();
    }

    endpoint_t endpoint = it->second;
    endpoint.socket->inc_seqnum ();
    return endpoint;
}

zlink::endpoint_t
zlink::ctx_inproc_registry_t::pend_connection (const char *addr_, const pending_inproc_t &pending_)
{
    scoped_lock_t locker (_sync);

    const endpoint_t bound = find_endpoint (addr_);
    if (!bound.socket) {
        _pending_connections.insert (pending_connections_t::value_type (addr_, pending_));
        // The command that ends the wait consumes this reservation.
        pending_.connector->inc_seqnum ();
    }
    return bound;
}

void zlink::ctx_inproc_registry_t::take_pending (const std::string &addr_,
                                                 const socket_base_t *connector_,
                                                 const socket_base_t *owner_,
                                                 std::vector<pending_inproc_t> *out_)
{
    scoped_lock_t locker (_sync);

    const std::pair<pending_connections_t::iterator, pending_connections_t::iterator>
      pending = _pending_connections.equal_range (addr_);
    // First finish every possibly-throwing copy. Only then change ownership,
    // so allocation failure leaves every entry pending.
    for (pending_connections_t::iterator it = pending.first; it != pending.second; ++it)
        if (!connector_ || it->second.connector == connector_)
            out_->push_back (it->second);

    for (pending_connections_t::iterator it = pending.first; it != pending.second;) {
        if (connector_ && it->second.connector != connector_) {
            ++it;
            continue;
        }
        it->second.bind_pipe->set_tid (owner_->get_tid ());
        const bool retained = it->second.connect_pipe->retain_lifetime_ref ();
        zlink_assert (retained);
        it = _pending_connections.erase (it);
    }
}
