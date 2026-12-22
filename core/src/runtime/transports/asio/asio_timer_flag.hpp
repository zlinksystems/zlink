/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_ASIO_TIMER_FLAG_HPP_INCLUDED
#define ZLINK_ASIO_TIMER_FLAG_HPP_INCLUDED

#include "utils/err.hpp"

namespace zlink
{
template <typename cancel_fn_t>
inline void cancel_asio_timer_if_started (bool *started_, cancel_fn_t cancel_fn_)
{
    if (!started_ || !*started_)
        return;
    cancel_fn_ ();
    *started_ = false;
}

template <typename start_fn_t>
inline bool start_asio_timer_if_positive (int interval_, bool *started_, start_fn_t start_fn_)
{
    if (interval_ <= 0 || !started_)
        return false;
    start_fn_ (interval_);
    *started_ = true;
    return true;
}

template <typename reconnect_fn_t, typename timeout_fn_t>
inline bool handle_asio_connecter_timer_event (int id_,
                                               int reconnect_timer_id_,
                                               int connect_timer_id_,
                                               bool *reconnect_started_,
                                               bool *connect_started_,
                                               reconnect_fn_t reconnect_fn_,
                                               timeout_fn_t timeout_fn_)
{
    if (id_ == reconnect_timer_id_) {
        if (reconnect_started_)
            *reconnect_started_ = false;
        reconnect_fn_ ();
        return true;
    }

    if (id_ == connect_timer_id_) {
        if (connect_started_)
            *connect_started_ = false;
        timeout_fn_ ();
        return true;
    }

    return false;
}

//  A connecter has at most one async_connect in flight. Its connecting flag is
//  set from the submission until the completion callback runs, and the callback
//  uses the connecter. Closing the socket only cancels the operation, so the
//  connecter registers a term ack that the callback releases.
template <typename cancel_reconnect_fn_t,
          typename cancel_connect_fn_t,
          typename close_fn_t,
          typename register_term_ack_fn_t>
inline void prepare_asio_connecter_termination (bool *reconnect_started_,
                                                bool *connect_started_,
                                                bool connecting_,
                                                cancel_reconnect_fn_t cancel_reconnect_fn_,
                                                cancel_connect_fn_t cancel_connect_fn_,
                                                close_fn_t close_fn_,
                                                register_term_ack_fn_t register_term_ack_fn_)
{
    cancel_asio_timer_if_started (reconnect_started_, cancel_reconnect_fn_);
    cancel_asio_timer_if_started (connect_started_, cancel_connect_fn_);

    close_fn_ ();

    if (connecting_)
        register_term_ack_fn_ ();
}

//  Every connect completion passes here first. Returns true when the caller
//  must handle the result. Otherwise the caller must return without touching the
//  connecter, because releasing the term ack may delete it.
//
//  A connect timeout closes the socket and leaves the rest to the completion,
//  whatever its result: the retry is scheduled here, so a new attempt never
//  starts while an old completion is outstanding.
template <typename cancel_connect_fn_t,
          typename reconnect_fn_t,
          typename unregister_term_ack_fn_t>
inline bool complete_asio_connect (bool terminating_,
                                   bool socket_open_,
                                   bool *connecting_,
                                   bool *connect_started_,
                                   cancel_connect_fn_t cancel_connect_fn_,
                                   reconnect_fn_t reconnect_fn_,
                                   unregister_term_ack_fn_t unregister_term_ack_fn_)
{
    zlink_assert (*connecting_);
    *connecting_ = false;
    if (terminating_) {
        unregister_term_ack_fn_ ();
        return false;
    }
    cancel_asio_timer_if_started (connect_started_, cancel_connect_fn_);
    if (!socket_open_) {
        reconnect_fn_ ();
        return false;
    }
    return true;
}
}

#endif
