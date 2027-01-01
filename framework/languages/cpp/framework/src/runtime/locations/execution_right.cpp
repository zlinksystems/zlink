/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/execution_right.hpp"

#include <algorithm>
#include <utility>

#if defined(__linux__)
#include <cerrno>
#include <cstdlib>
#include <ctime>
#endif

namespace zlink::framework::runtime
{

execution_clock_t::time_point execution_clock_t::now () noexcept
{
#if defined(__linux__)
    timespec value{};
    // Every supported kernel has this clock. Without it no elapsed time could be trusted.
    if (::clock_gettime (CLOCK_BOOTTIME, &value) != 0)
        std::abort ();
    return time_point (std::chrono::seconds (value.tv_sec)
                       + std::chrono::nanoseconds (value.tv_nsec));
#else
    // On Windows and macOS steady_clock counts the time the host sleeps.
    return time_point (
      std::chrono::duration_cast<duration> (std::chrono::steady_clock::now ().time_since_epoch ()));
#endif
}

namespace
{

bool same_token (const location_owner_token_t &left, const location_owner_token_t &right) noexcept
{
    return left.lease_generation == right.lease_generation && left.owner_id == right.owner_id;
}

} // namespace

execution_right_t::execution_right_t (
  options_t options,
  std::function<void ()> changed,
  std::function<clock_t::time_point ()> now,
  std::function<std::chrono::steady_clock::time_point ()> request_now) :
    _options (options),
    _changed (std::move (changed)),
    _now (std::move (now)),
    _request_now (std::move (request_now))
{
}

execution_right_t::admission_t
execution_right_t::check (std::uint64_t created_in,
                          std::chrono::steady_clock::time_point *last_opened_at)
{
    auto current = published ();
    if (!current || (current->term == created_in && _now () >= current->valid_until))
        current = decision ();
    if (last_opened_at)
        *last_opened_at = current->last_opened_at;
    if (current->term != created_in)
        return admission_t::discarded;
    return current->state == state_t::open ? admission_t::allowed : admission_t::paused;
}

execution_right_t::decision_t execution_right_t::decision ()
{
    if (const auto current = published (); current && _now () < current->valid_until)
        return *current;
    return apply ([] (clock_t::time_point) {});
}

void execution_right_t::creates_objects (bool value)
{
    apply ([&] (clock_t::time_point) { _options.creates_objects = value; });
}

std::optional<execution_right_t::confirmation_t> execution_right_t::confirmation ()
{
    (void) decision ();
    std::lock_guard lock (_mutex);
    if (!_stall)
        return std::nullopt;
    return confirmation_t{
      _stall->number, !_stall->renewal, {_stall->unanswered.begin (), _stall->unanswered.end ()}};
}

std::optional<store_time_t> execution_right_t::direct_store_time () const
{
    std::lock_guard lock (_mutex);
    if (!_store_id || !_direct_store_time)
        return std::nullopt;
    return store_time_t{*_store_id, *_direct_store_time};
}

std::optional<std::chrono::system_clock::time_point>
execution_right_t::confirmed_store_time () const noexcept
{
    const auto value = _confirmed_store_time.load (std::memory_order_acquire);
    if (value == unknown_store_time)
        return std::nullopt;
    return std::chrono::system_clock::time_point (std::chrono::system_clock::duration (value));
}

void execution_right_t::store_identified (const store_id_t &store_id)
{
    apply ([&] (clock_t::time_point) {
        if (_store_id && *_store_id != store_id)
            forget_store ();
        _store_id = store_id;
        for (const auto &[_, news] : _peers)
            if (news)
                confirm_store_time (*news);
    });
}

void execution_right_t::store_replaced ()
{
    apply ([&] (clock_t::time_point) { forget_store (); });
}

void execution_right_t::store_answered (const store_time_t &answer)
{
    apply ([&] (clock_t::time_point) { receive_direct (answer); });
}

execution_right_t::lease_attempt_t execution_right_t::start_lease_attempt ()
{
    lease_attempt_t attempt{};
    apply ([&] (clock_t::time_point now) {
        attempt = {++_attempts, now};
        _last_attempt_at = now;
        if (_stall && !_stall->renewal)
            _stall->renewal = attempt.number;
        postpone_expiry (now);
    });
    return attempt;
}

bool execution_right_t::lease_claimed (const lease_attempt_t &attempt,
                                       const location_owner_token_t &token,
                                       std::chrono::system_clock::time_point expires_at,
                                       std::chrono::system_clock::time_point store_now)
{
    bool accepted = false;
    apply ([&] (clock_t::time_point) {
        end_attempt (attempt);
        if (attempt.number <= _settled_attempt)
            return;
        if (!holds (token)) {
            lose_lease ();
            _lease.emplace ().token = token;
        }
        renew (attempt, expires_at, store_now);
        accepted = true;
    });
    return accepted;
}

bool execution_right_t::lease_renewed (const lease_attempt_t &attempt,
                                       const location_owner_token_t &token,
                                       std::chrono::system_clock::time_point expires_at,
                                       std::chrono::system_clock::time_point store_now)
{
    bool accepted = false;
    apply ([&] (clock_t::time_point) {
        end_attempt (attempt);
        if (attempt.number > _settled_attempt && holds (token)) {
            renew (attempt, expires_at, store_now);
            accepted = true;
        }
    });
    return accepted;
}

void execution_right_t::lease_attempt_unresolved (const lease_attempt_t &attempt)
{
    apply ([&] (clock_t::time_point) { end_attempt (attempt); });
}

void execution_right_t::lease_attempt_found_other_owner (const lease_attempt_t &attempt,
                                                         const location_owner_token_t &token)
{
    apply ([&] (clock_t::time_point) {
        end_attempt (attempt);
        _settled_attempt = std::max (_settled_attempt, attempt.number);
        if (holds (token))
            lose_lease ();
    });
}

void execution_right_t::lease_lost (const location_owner_token_t &token)
{
    apply ([&] (clock_t::time_point) {
        if (holds (token))
            lose_lease ();
    });
}

void execution_right_t::descriptor_published (const location_owner_token_t &token)
{
    apply ([&] (clock_t::time_point) {
        if (holds (token))
            _lease->published = true;
    });
}

void execution_right_t::other_object_hosts_listed (bool present)
{
    apply ([&] (clock_t::time_point) { _other_object_hosts = present; });
}

void execution_right_t::peer_ready (const peer_connection_t &connection)
{
    apply ([&] (clock_t::time_point) { _peers.try_emplace (connection); });
}

void execution_right_t::peer_closed (const peer_connection_t &connection)
{
    apply ([&] (clock_t::time_point) {
        _peers.erase (connection);
        if (_stall)
            _stall->unanswered.erase (connection);
    });
}

void execution_right_t::probe_acknowledged (const peer_connection_t &connection,
                                            std::uint64_t confirmation,
                                            const std::optional<store_time_t> &news)
{
    apply ([&] (clock_t::time_point) {
        if (news) {
            // A time that has passed stays passed, even if the connection has closed.
            confirm_store_time (*news);
            if (const auto peer = _peers.find (connection); peer != _peers.end ()) {
                auto &latest = peer->second;
                if (!latest || latest->store_id != news->store_id
                    || latest->store_now < news->store_now)
                    latest = news;
            }
        }
        if (_stall && _stall->number == confirmation)
            _stall->unanswered.erase (connection);
    });
}

// Judges the time that has already passed, applies the event and judges again. A late event
// therefore cannot hide a deadline that passed before it. The clock is read inside the mutex so
// that no judgment uses an earlier time than the one before it.
template <typename Event> execution_right_t::decision_t execution_right_t::apply (Event event)
{
    decision_t after;
    bool notify = false;
    {
        std::lock_guard lock (_mutex);
        const auto confirmation_number = [this] {
            return _stall ? _stall->number : no_confirmation;
        };
        const auto confirmation_before = confirmation_number ();
        const auto now = _now ();
        judge (now);
        event (now);
        judge (now);
        after = judged ();
        after.last_opened_at = after.state == state_t::open && _decision.state == state_t::closed
                                 ? _request_now ()
                                 : _decision.last_opened_at;
        notify = after.state != _decision.state || after.term != _decision.term
                 || after.valid_until < _decision.valid_until
                 || confirmation_number () != confirmation_before;
        if (after != _decision) {
            _decision = after;
            publish (after);
        }
    }
    if (notify && _changed)
        _changed ();
    return after;
}

// Rule 1 acts on its events. The rules here depend on the Store time and on the clock.
void execution_right_t::judge (clock_t::time_point now)
{
    judge_expiry ();
    judge_isolation (now);
    judge_stall (now);
}

void execution_right_t::judge_expiry ()
{
    if (!holds_live_lease ())
        return;
    auto expiry = _lease->expires_at;
    if (_lease->unresolved_from)
        expiry += std::chrono::ceil<std::chrono::system_clock::duration> (
          *_lease->unresolved_from - _lease->renewed_from + _options.renew_timeout);
    const auto confirmed = confirmed_store_time ();
    if (!confirmed || *confirmed < expiry)
        return;
    _lease->expired = true;
    ++_term;
}

void execution_right_t::judge_isolation (clock_t::time_point now)
{
    if (!alone ()) {
        _isolation.reset ();
    } else if (!_isolation) {
        if (now - _lease->renewed_from >= _options.isolation_timeout)
            _isolation = isolation_t{now};
    } else if (!_isolation->discarded && now - _isolation->closed_at >= isolated_discard_delay) {
        _isolation->discarded = true;
        ++_term;
    }
}

void execution_right_t::judge_stall (clock_t::time_point now)
{
    if (_stall
        && ((_stall->renewal_ended && _stall->unanswered.empty ())
            || now - _stall->first_closed_at >= stall_confirmation_limit))
        _stall.reset ();
    if (!_last_attempt_at
        || now - stall_reference () <= _options.renew_interval + _options.renew_timeout)
        return;
    // A second stall during the confirmation needs new answers but keeps the first close time.
    stall_t stall{++_confirmations, _stall ? _stall->first_closed_at : now, now, {}, {}};
    for (const auto &[connection, news] : _peers)
        if (is_companion (news))
            stall.unanswered.insert (connection);
    _stall = std::move (stall);
}

bool execution_right_t::holds_live_lease () const noexcept
{
    return _lease && !_lease->expired;
}

bool execution_right_t::holds (const location_owner_token_t &token) const noexcept
{
    return _lease && same_token (_lease->token, token);
}

bool execution_right_t::is_companion (const std::optional<store_time_t> &news) const noexcept
{
    return news && _store_id && news->store_id == *_store_id;
}

bool execution_right_t::alone () const noexcept
{
    return _options.creates_objects && _other_object_hosts && holds_live_lease ()
           && std::none_of (_peers.begin (), _peers.end (),
                            [this] (const auto &peer) { return is_companion (peer.second); });
}

// Until the renewal that a stall asks for has started, the time since the last attempt still shows
// that same stall. A further stall then counts from the time the first one was noticed.
execution_right_t::clock_t::time_point execution_right_t::stall_reference () const noexcept
{
    return _stall && !_stall->renewal ? _stall->noticed_at : *_last_attempt_at;
}

execution_right_t::decision_t execution_right_t::judged () const noexcept
{
    auto valid_until = clock_t::time_point::max ();
    const auto at = [&valid_until] (clock_t::time_point deadline) {
        valid_until = std::min (valid_until, deadline);
    };
    if (_stall)
        at (_stall->first_closed_at + stall_confirmation_limit);
    if (_last_attempt_at)
        at (stall_reference () + _options.renew_interval + _options.renew_timeout
            + clock_t::duration (1));
    if (alone ()) {
        if (!_isolation)
            at (_lease->renewed_from + _options.isolation_timeout);
        else if (!_isolation->discarded)
            at (_isolation->closed_at + isolated_discard_delay);
    }
    const bool open = holds_live_lease () && _lease->published && !_isolation && !_stall;
    return {open ? state_t::open : state_t::closed, _term, valid_until};
}

void execution_right_t::renew (const lease_attempt_t &attempt,
                               std::chrono::system_clock::time_point expires_at,
                               std::chrono::system_clock::time_point store_now)
{
    _settled_attempt = attempt.number;
    _lease->renewed_from = attempt.started_at;
    _lease->expires_at = expires_at;
    // The Store refuses to renew an expired lease, so this one never lapsed.
    _lease->expired = false;
    _lease->unresolved_from.reset ();
    if (attempt.number < _attempts)
        postpone_expiry (*_last_attempt_at);
    _isolation.reset ();
    if (_store_id)
        receive_direct ({*_store_id, store_now});
}

void execution_right_t::postpone_expiry (clock_t::time_point attempt_started_at) noexcept
{
    if (_lease && attempt_started_at - _lease->renewed_from <= unresolved_renewal_window)
        _lease->unresolved_from = attempt_started_at;
}

void execution_right_t::end_attempt (const lease_attempt_t &attempt) noexcept
{
    if (_stall && _stall->renewal && attempt.number >= *_stall->renewal)
        _stall->renewal_ended = true;
}

// An expired lease has already discarded its objects.
void execution_right_t::lose_lease () noexcept
{
    if (holds_live_lease ())
        ++_term;
    _lease.reset ();
}

void execution_right_t::forget_store () noexcept
{
    const bool had_store_state =
      _store_id || _lease || _direct_store_time
      || _confirmed_store_time.load (std::memory_order_acquire) != unknown_store_time
      || _settled_attempt != _attempts;
    if (had_store_state)
        ++_term;
    _lease.reset ();
    _store_id.reset ();
    _direct_store_time.reset ();
    _confirmed_store_time.store (unknown_store_time, std::memory_order_release);
    _other_object_hosts = true;
    _settled_attempt = _attempts;
    for (auto &[_, news] : _peers)
        news.reset ();
}

void execution_right_t::receive_direct (const store_time_t &answer) noexcept
{
    if (!_store_id || answer.store_id != *_store_id)
        return;
    if (!_direct_store_time || *_direct_store_time < answer.store_now)
        _direct_store_time = answer.store_now;
    confirm_store_time (answer);
}

void execution_right_t::confirm_store_time (const store_time_t &news) noexcept
{
    if (!_store_id || news.store_id != *_store_id)
        return;
    const auto confirmed = confirmed_store_time ();
    if (!confirmed || *confirmed < news.store_now)
        _confirmed_store_time.store (news.store_now.time_since_epoch ().count (),
                                     std::memory_order_release);
}

// The mutex is held. A reader that loads one of the three values also sees the odd version stored
// before it, so its second look at the version differs from its first one.
void execution_right_t::publish (const decision_t &decision) noexcept
{
    const auto version = _version.load (std::memory_order_relaxed);
    _version.store (version + 1, std::memory_order_relaxed);
    _published_last_opened_at.store (decision.last_opened_at.time_since_epoch ().count (),
                                     std::memory_order_release);
    _published_state.store (decision.state, std::memory_order_release);
    _published_term.store (decision.term, std::memory_order_release);
    _published_valid_until.store (decision.valid_until.time_since_epoch ().count (),
                                  std::memory_order_release);
    _version.store (version + 2, std::memory_order_release);
}

// Empty while another thread publishes. The caller then takes the mutex instead of trying again.
std::optional<execution_right_t::decision_t> execution_right_t::published () const noexcept
{
    const auto version = _version.load (std::memory_order_acquire);
    const decision_t decision{
      _published_state.load (std::memory_order_acquire),
      _published_term.load (std::memory_order_acquire),
      clock_t::time_point (
        clock_t::duration (_published_valid_until.load (std::memory_order_acquire))),
      std::chrono::steady_clock::time_point (std::chrono::steady_clock::duration (
        _published_last_opened_at.load (std::memory_order_acquire)))};
    if (version % 2 != 0 || _version.load (std::memory_order_relaxed) != version)
        return std::nullopt;
    return decision;
}

} // namespace zlink::framework::runtime
