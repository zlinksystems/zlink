/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"
#include "core/poller_base.hpp"
#include "core/i_poll_events.hpp"
#include "utils/err.hpp"

zlink::poller_base_t::~poller_base_t ()
{
    //  Make sure there is no more load on the shutdown.
    zlink_assert (get_load () == 0);
}

int zlink::poller_base_t::get_load () const
{
    return _load.get ();
}

void zlink::poller_base_t::adjust_load (int amount_)
{
    if (amount_ > 0)
        _load.add (amount_);
    else if (amount_ < 0)
        _load.sub (-amount_);
}

void zlink::poller_base_t::add_timer (int timeout_, i_poll_events *sink_, int id_)
{
    uint64_t expiration = _clock.now_ms () + timeout_;
    timer_info_t info = {sink_, id_};
    _timers.insert (timers_t::value_type (expiration, info));
}

void zlink::poller_base_t::cancel_timer (i_poll_events *sink_, int id_)
{
    //  Complexity of this operation is O(n). We assume it is rarely used.
    for (timers_t::iterator it = _timers.begin (), end = _timers.end (); it != end; ++it)
        if (it->second.sink == sink_ && it->second.id == id_) {
            _timers.erase (it);
            return;
        }

    //  A timer callback can cancel an entry that was already removed (#3645).
}

void zlink::poller_base_t::execute_one_timer ()
{
    if (next_timer_delay_ms () != 0)
        return;

    const timers_t::iterator it = _timers.begin ();
    const timer_info_t timer = it->second;
    //  The callback can cancel or register timers, including this timer.
    _timers.erase (it);
    timer.sink->timer_event (timer.id);
}

uint64_t zlink::poller_base_t::next_timer_delay_ms ()
{
    if (_timers.empty ())
        return UINT64_MAX;

    const uint64_t expiration = _timers.begin ()->first;
    const uint64_t now = _clock.now_ms ();
    return expiration > now ? expiration - now : 0;
}

zlink::worker_poller_base_t::worker_poller_base_t (const thread_ctx_t &ctx_) : _ctx (ctx_)
{
}

void zlink::worker_poller_base_t::stop_worker ()
{
    _worker.stop ();
}

void zlink::worker_poller_base_t::start (const char *name_)
{
    _ctx.start_thread (_worker, worker_routine, this, name_);
}

void zlink::worker_poller_base_t::check_thread () const
{
#ifndef NDEBUG
    zlink_assert (!_worker.get_started () || _worker.is_current_thread ());
#endif
}

void zlink::worker_poller_base_t::worker_routine (void *arg_)
{
    (static_cast<worker_poller_base_t *> (arg_))->loop ();
}
