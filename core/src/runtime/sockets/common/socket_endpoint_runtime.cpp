/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include "core/ctx.hpp"
#include "sockets/common/socket_base.hpp"
#include "sockets/common/socket_runtime.hpp"

void zlink::socket_endpoint_runtime_t::attach_pipe (pipe_t *pipe_)
{
    attached_pipes.push_back (pipe_);
}

void zlink::socket_endpoint_runtime_t::detach_pipe (pipe_t *pipe_)
{
    // A paired transport can terminate before both lanes finish their
    // handshake. Its socket-side pipe has an event sink but has not yet been
    // added to attached_pipes, so termination must tolerate that state.
    if (attached_pipes.contains (pipe_))
        attached_pipes.erase (pipe_);
}

size_t zlink::socket_endpoint_runtime_t::attached_pipe_count () const
{
    return attached_pipes.size ();
}

bool zlink::socket_endpoint_runtime_t::has_attached_pipes () const
{
    return !attached_pipes.empty ();
}

zlink::pipe_t *zlink::socket_endpoint_runtime_t::attached_pipe (size_t index_)
{
    return attached_pipes[index_];
}

const zlink::pipe_t *zlink::socket_endpoint_runtime_t::attached_pipe (size_t index_) const
{
    return attached_pipes[index_];
}

void zlink::socket_endpoint_runtime_t::retire_transport_pair_intents ()
{
    for (socket_endpoints_t::iterator it = endpoints.begin (),
                                      end = endpoints.end ();
         it != end; ++it) {
        if (it->second.transport_pair_state)
            it->second.transport_pair_state->retire_intent ();
    }
}

void zlink::socket_endpoint_runtime_t::store_last_recv_source_rid (
  const zlink_routing_id_t *source_rid_)
{
    if (!source_rid_) {
        clear_last_recv_source_rid ();
        return;
    }

    const uint8_t size = source_rid_->size;
    last_recv_source_rid.size = size;
    if (size > 0)
        memcpy (last_recv_source_rid.data, source_rid_->data, size);
    //  Invariant: bytes in [last_recv_source_rid_dirty_size, 255) are already
    //  zero from construction. Clear only the shrinking tail [size, dirty_size)
    //  so every published view keeps data[size..254] == 0 without rewriting
    //  the full 256-byte struct on every receive.
    if (last_recv_source_rid_dirty_size > size)
        memset (last_recv_source_rid.data + size, 0,
                last_recv_source_rid_dirty_size - size);
    last_recv_source_rid_dirty_size = size;
    last_recv_source_rid_valid = true;
}

void zlink::socket_endpoint_runtime_t::clear_last_recv_source_rid ()
{
    if (!last_recv_source_rid_valid)
        return;

    //  Keep last_recv_source_rid_dirty_size so the next store zeroes any
    //  shrinking tail; clearing only size and validity avoids a 256-byte
    //  memset on every recv entry while invalidating the borrowed view.
    last_recv_source_rid.size = 0;
    last_recv_source_rid_valid = false;
}

bool zlink::socket_endpoint_runtime_t::copy_last_recv_source_rid (zlink_routing_id_t *out_) const
{
    if (!out_)
        return false;

    if (!last_recv_source_rid_valid) {
        memset (out_, 0, sizeof (*out_));
        return false;
    }

    const size_t size = last_recv_source_rid.size;
    out_->size = static_cast<uint8_t> (size);
    if (size > 0)
        memcpy (out_->data, last_recv_source_rid.data, size);
    if (size < sizeof (out_->data))
        memset (out_->data + size, 0, sizeof (out_->data) - size);
    return true;
}

void zlink::socket_endpoint_runtime_t::set_last_endpoint (const std::string &endpoint_)
{
    last_endpoint = endpoint_;
}

const std::string &zlink::socket_endpoint_runtime_t::last_endpoint_uri () const
{
    return last_endpoint;
}

void zlink::socket_inprocs_t::emplace (const char *endpoint_uri_,
                                       pipe_t *pipe_,
                                       const std::shared_ptr<connection_attempt_result_t> &attempt_)
{
    socket_endpoint_pipe_t entry (NULL, pipe_, endpoint_type_connect);
    zlink_assert (pipe_);
    entry.connection_attempt = attempt_;
    entry.transport_lane = pipe_->get_transport_lane ();
    for (auto it = _inprocs.lower_bound (endpoint_uri_); it != _inprocs.upper_bound (endpoint_uri_);
         ++it) {
        if (!it->second.pipe && attempt_ && it->second.connection_attempt == attempt_
            && it->second.transport_lane == entry.transport_lane) {
            it->second = entry;
            return;
        }
    }
    _inprocs.ZLINK_MAP_INSERT_OR_EMPLACE (std::string (endpoint_uri_), entry);
}

bool zlink::socket_inprocs_t::has_endpoint (const std::string &endpoint_) const
{
    return _inprocs.find (endpoint_) != _inprocs.end ();
}

bool zlink::socket_inprocs_t::has_other_endpoint (
  const std::string &endpoint_) const
{
    for (map_t::const_iterator it = _inprocs.begin (), end = _inprocs.end ();
         it != end; ++it) {
        if (it->first != endpoint_)
            return true;
    }
    return false;
}

std::shared_ptr<zlink::connection_attempt_result_t>
zlink::socket_inprocs_t::attempt_for_pipe (const pipe_t *pipe_) const
{
    if (!pipe_)
        return {};
    for (const auto &entry : _inprocs)
        if (entry.second.pipe == pipe_)
            return entry.second.connection_attempt;
    return {};
}

void zlink::socket_inprocs_t::collect_attempts (std::set<connection_attempt_result_t *> *out_) const
{
    for (const auto &entry : _inprocs)
        if (entry.second.connection_attempt
            && entry.second.connection_attempt->registration
                 == connection_attempt_result_t::registered)
            out_->insert (entry.second.connection_attempt.get ());
}

int zlink::socket_inprocs_t::erase_pipes (const std::string &endpoint_uri_str_,
                                          socket_base_t *owner_,
                                          std::vector<pipe_t *> *terminating_pipes_,
                                          std::vector<socket_base_t *> *progress_peers_)
{
    const std::pair<map_t::iterator, map_t::iterator> range =
      _inprocs.equal_range (endpoint_uri_str_);
    if (range.first == range.second) {
        errno = ENOENT;
        return -1;
    }

    std::vector<pipe_t *> pipes;
    for (map_t::iterator it = range.first; it != range.second; ++it)
        if (it->second.pipe && it->second.pipe->retain_lifetime_ref ())
            pipes.push_back (it->second.pipe);
    // Remove connect intent before materialization can observe peer termination
    // and queue a reconnect. Retain the pipes across that command progress.
    for (auto it = range.first; it != range.second; ++it)
        if (it->second.connection_attempt)
            it->second.connection_attempt->registration = connection_attempt_result_t::removed;
    _inprocs.erase (range.first, range.second);

    // Pending peers have no binder to complete their termination handshake.
    // The context's existing helper gives them an owner before we terminate.
    (void) owner_->get_ctx ()->materialize_pending_inproc (endpoint_uri_str_, owner_);
    for (size_t i = 0; i != pipes.size (); ++i) {
        owner_->begin_inproc_pipe_termination (pipes[i], progress_peers_);
        terminating_pipes_->push_back (pipes[i]);
    }
    return 0;
}

void zlink::socket_inprocs_t::erase_pipe (const pipe_t *pipe_)
{
    if (!pipe_)
        return;
    for (map_t::iterator it = _inprocs.begin (), end = _inprocs.end (); it != end; ++it)
        if (it->second.pipe == pipe_) {
            if (it->second.connection_attempt
                && it->second.connection_attempt->registration
                     == connection_attempt_result_t::registered)
                it->second.pipe = NULL;
            else
                _inprocs.erase (it);
            break;
        }
}

bool zlink::socket_inprocs_t::endpoint_for_pipe (
  const pipe_t *pipe_, std::string *endpoint_out_) const
{
    if (!pipe_ || !endpoint_out_)
        return false;

    for (map_t::const_iterator it = _inprocs.begin (), end = _inprocs.end ();
         it != end; ++it) {
        if (it->second.pipe != pipe_)
            continue;
        *endpoint_out_ = it->first;
        return true;
    }
    return false;
}
