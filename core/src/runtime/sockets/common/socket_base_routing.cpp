/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include "sockets/common/socket_base.hpp"
#include "api/socket/socket_request_reply_internal.hpp"

#include "utils/err.hpp"
#include "utils/macros.hpp"

namespace
{
bool is_routing_submit_retry_errno (int err_)
{
    return err_ == ENOTCONN || err_ == EHOSTUNREACH;
}
}

zlink::routing_socket_base_t::routing_socket_base_t (class ctx_t *parent_,
                                                     uint32_t tid_,
                                                     int sid_) :
    socket_base_t (parent_, tid_, sid_), _writable_weighted_out_pipes (0)
{
}

zlink::routing_socket_base_t::~routing_socket_base_t ()
{
    // Shutdown can race with late peer teardown and leave stale routing table
    // entries after the underlying pipes are already being destroyed. Treat
    // those entries as best-effort cleanup instead of aborting the process.
    _out_pipes.clear ();
    _submit_retry_local_rids.clear ();
}

int zlink::routing_socket_base_t::xsetsockopt (int option_, const void *optval_, size_t optvallen_)
{
    std::unique_lock<std::mutex> route_lifecycle_lock;
    if (std::mutex *const sync = route_lifecycle_mutex ())
        route_lifecycle_lock = std::unique_lock<std::mutex> (*sync);
    switch (option_) {
        case ZLINK_INTERNAL_OPT_CONNECT_ROUTING_ID:
            if (!optval_ || optvallen_ == 0) {
                _connect_routing_id.clear ();
                return 0;
            } else {
                _connect_routing_id.assign (static_cast<const char *> (optval_), optvallen_);
                return 0;
            }
    }
    errno = EINVAL;
    return -1;
}

void zlink::routing_socket_base_t::xwrite_activated (pipe_t *pipe_)
{
    std::unique_lock<std::mutex> route_lifecycle_lock;
    if (std::mutex *const sync = route_lifecycle_mutex ())
        route_lifecycle_lock = std::unique_lock<std::mutex> (*sync);
    const out_pipe_index_t::iterator index_it = _out_pipe_index.find (pipe_);
    // ROUTER keeps a duplicate peer in the anonymous set when handover is
    // disabled. A paired transport can release that pipe's initial write hold
    // after validation even though it intentionally has no outbound route.
    if (index_it == _out_pipe_index.end ())
        return;
    mark_out_pipe_active (index_it->second.second);
}

void zlink::routing_socket_base_t::snapshot_pending_connect_routing_id (
  uint64_t transport_pair_id_)
{
    std::unique_lock<std::mutex> route_lifecycle_lock;
    if (std::mutex *const sync = route_lifecycle_mutex ())
        route_lifecycle_lock = std::unique_lock<std::mutex> (*sync);
    if (transport_pair_id_ == 0)
        return;
    // One-shot: the alias belongs to this connect only. Move it out of the
    // socket-global slot so a later connect without a fresh alias cannot
    // inherit it, and so the async pipe-identify no longer races a later
    // setter that would steal the alias for the wrong pipe.
    if (_connect_routing_id.empty ()) {
        _pending_connect_routing_id.erase (transport_pair_id_);
        return;
    }
    _pending_connect_routing_id[transport_pair_id_] =
      ZLINK_MOVE (_connect_routing_id);
    _connect_routing_id.clear ();
}

void zlink::routing_socket_base_t::apply_pending_connect_routing_id (
  uint64_t transport_pair_id_, pipe_t *pipe_)
{
    if (!pipe_ || transport_pair_id_ == 0)
        return;
    std::unique_lock<std::mutex> route_lifecycle_lock;
    if (std::mutex *const sync = route_lifecycle_mutex ())
        route_lifecycle_lock = std::unique_lock<std::mutex> (*sync);
    const std::map<uint64_t, std::string>::const_iterator it =
      _pending_connect_routing_id.find (transport_pair_id_);
    if (it == _pending_connect_routing_id.end () || it->second.empty ())
        return;
    // The alias is the local route identity for this connect and must win over
    // any peer identity already published on the pipe (inproc sets the peer
    // routing id before this point). RID adoption reads it back through
    // get_routing_id().
    blob_t alias (reinterpret_cast<const unsigned char *> (it->second.data ()),
                  it->second.size ());
    pipe_->set_router_socket_routing_id (alias);
}

void zlink::routing_socket_base_t::forget_pending_connect_routing_id (
  uint64_t transport_pair_id_)
{
    if (transport_pair_id_ == 0)
        return;
    std::unique_lock<std::mutex> route_lifecycle_lock;
    if (std::mutex *const sync = route_lifecycle_mutex ())
        route_lifecycle_lock = std::unique_lock<std::mutex> (*sync);
    _pending_connect_routing_id.erase (transport_pair_id_);
}

void zlink::routing_socket_base_t::add_out_pipe (blob_t routing_id_,
                                                 pipe_t *pipe_,
                                                 bool locally_initiated_,
                                                 uint32_t initial_weight_)
{
    const uint32_t weight = std::min (initial_weight_, max_peer_weight);
    const out_pipe_t outpipe = {pipe_, true, locally_initiated_, weight};
    if (locally_initiated_)
        _submit_retry_local_rids.insert (blob_t (routing_id_.data (), routing_id_.size ()));
    const std::pair<out_pipes_t::iterator, bool> insert_res =
      _out_pipes.ZLINK_MAP_INSERT_OR_EMPLACE (ZLINK_MOVE (routing_id_), outpipe);
    const bool ok = insert_res.second;
    zlink_assert (ok);
    _out_pipe_index[pipe_] = std::make_pair (&insert_res.first->first, &insert_res.first->second);
    if (weight != 0)
        ++_writable_weighted_out_pipes;
}

bool zlink::routing_socket_base_t::has_out_pipe (const blob_t &routing_id_) const
{
    return 0 != _out_pipes.count (routing_id_);
}

zlink::routing_socket_base_t::out_pipe_t *
zlink::routing_socket_base_t::lookup_out_pipe (const blob_t &routing_id_)
{
    const out_pipes_t::iterator it = _out_pipes.find (routing_id_);
    if (it != _out_pipes.end ()) {
#if !defined _MSC_VER
        __builtin_prefetch (&it->second, 0, 3);
#endif
        return &it->second;
    }
    return NULL;
}

const zlink::routing_socket_base_t::out_pipe_t *
zlink::routing_socket_base_t::lookup_out_pipe (const blob_t &routing_id_) const
{
    const out_pipes_t::const_iterator it = _out_pipes.find (routing_id_);
    if (it != _out_pipes.end ()) {
#if !defined _MSC_VER
        __builtin_prefetch (&it->second, 0, 3);
#endif
        return &it->second;
    }
    return NULL;
}

void zlink::routing_socket_base_t::erase_out_pipe (const pipe_t *pipe_)
{
    if (!pipe_)
        return;

    const out_pipe_index_t::iterator index_it = _out_pipe_index.find (const_cast<pipe_t *> (pipe_));
    if (index_it != _out_pipe_index.end ()) {
        out_pipe_t *const out_pipe = index_it->second.second;
        if (out_pipe->pipe != NULL && out_pipe->active && out_pipe->weight > 0)
            --_writable_weighted_out_pipes;
        const out_pipes_t::iterator out_it = _out_pipes.find (*index_it->second.first);
        if (out_it != _out_pipes.end ())
            _out_pipes.erase (out_it);
        _out_pipe_index.erase (index_it);
        return;
    }

    // Routing id may have been refreshed after attach. Fall back to
    // pointer-based lookup to keep teardown idempotent and avoid stale pipes.
    for (out_pipes_t::iterator it = _out_pipes.begin (); it != _out_pipes.end ();) {
        if (it->second.pipe == pipe_) {
            if (it->second.active && it->second.weight > 0)
                --_writable_weighted_out_pipes;
            _out_pipe_index.erase (it->second.pipe);
            it = _out_pipes.erase (it);
            return;
        }
        ++it;
    }
}

int zlink::routing_socket_base_t::prepare_out_pipe_termination_by_routing_id (
  const zlink_routing_id_t *peer_rid_, pipe_t **target_out_)
{
    if (!peer_rid_ || peer_rid_->size == 0 || !target_out_) {
        errno = EINVAL;
        return -1;
    }
    *target_out_ = NULL;

    pipe_t *target = NULL;
    {
        std::unique_lock<std::mutex> route_lifecycle_lock;
        if (std::mutex *const sync = route_lifecycle_mutex ())
            route_lifecycle_lock = std::unique_lock<std::mutex> (*sync);
        blob_t routing_id (peer_rid_->data, peer_rid_->size);
        _submit_retry_local_rids.erase (routing_id);
        out_pipe_t *outpipe = lookup_out_pipe (routing_id);
        if (!outpipe || !outpipe->pipe
            || !outpipe->pipe->retain_lifetime_ref ()) {
            errno = ENOENT;
            return -1;
        }
        target = outpipe->pipe;
    }

    socket_reqrep_internal::fail_pending_requests_for_pipe (
      request_reply_state (), target);
    *target_out_ = target;
    return 0;
}

void zlink::routing_socket_base_t::mark_out_pipe_active (out_pipe_t *out_pipe_)
{
    if (!out_pipe_ || out_pipe_->active)
        return;

    if (out_pipe_->weight > 0)
        ++_writable_weighted_out_pipes;
    out_pipe_->active = true;
}

void zlink::routing_socket_base_t::mark_out_pipe_inactive (out_pipe_t *out_pipe_)
{
    if (!out_pipe_ || !out_pipe_->active)
        return;

    if (out_pipe_->weight > 0 && _writable_weighted_out_pipes > 0)
        --_writable_weighted_out_pipes;
    out_pipe_->active = false;
}

void zlink::routing_socket_base_t::update_out_pipe_weight (out_pipe_t *out_pipe_, uint32_t weight_)
{
    if (!out_pipe_ || out_pipe_->weight == weight_)
        return;

    if (out_pipe_->active && out_pipe_->weight > 0 && weight_ == 0)
        --_writable_weighted_out_pipes;
    else if (out_pipe_->active && out_pipe_->weight == 0 && weight_ > 0)
        ++_writable_weighted_out_pipes;

    out_pipe_->weight = weight_;
}

bool zlink::routing_socket_base_t::has_writable_weighted_out_pipes () const
{
    return _writable_weighted_out_pipes != 0;
}

bool zlink::routing_socket_base_t::xsubmit_retry_allowed (const zlink_routing_id_t *target_rid_,
                                                           int err_) const
{
    if (!target_rid_ || !is_routing_submit_retry_errno (err_))
        return true;

    blob_t routing_id (target_rid_->data, target_rid_->size);
    const out_pipe_t *const outpipe = lookup_out_pipe (routing_id);
    if (outpipe)
        return outpipe->locally_initiated;

    // A locally initiated route whose Application pipe has not been admitted
    // yet (still connecting or reconnecting) is retry-eligible. Match either a
    // per-connect snapshot taken at zlink_connect(), or the socket-global slot
    // in the window before the connect that snapshots it.
    for (std::map<uint64_t, std::string>::const_iterator it =
           _pending_connect_routing_id.begin (),
           end = _pending_connect_routing_id.end ();
         it != end; ++it) {
        if (!it->second.empty () && it->second.size () == routing_id.size ()
            && memcmp (it->second.data (), routing_id.data (),
                       routing_id.size ())
                 == 0)
            return true;
    }

    if (!_connect_routing_id.empty ()
        && _connect_routing_id.size () == routing_id.size ()
        && memcmp (_connect_routing_id.data (), routing_id.data (),
                   routing_id.size ())
             == 0)
        return true;

    return _submit_retry_local_rids.count (routing_id) != 0;
}
