/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/client_server/client_server_reply_queue.hpp"

#include "runtime/channels/channel_reply_writer.hpp"

#include <algorithm>
#include <utility>

namespace zlink::framework::runtime::client_server
{
namespace
{

// RFC 3339 date-time. Digits after the milliseconds are ignored.
std::optional<std::chrono::sys_time<std::chrono::milliseconds>>
parse_rfc3339 (std::string_view text) noexcept
{
    using namespace std::chrono;
    const auto digits = [&] (std::size_t offset, std::size_t count) -> std::optional<int> {
        if (text.size () < offset + count)
            return std::nullopt;
        int value = 0;
        for (const char digit : text.substr (offset, count)) {
            if (digit < '0' || digit > '9')
                return std::nullopt;
            value = value * 10 + (digit - '0');
        }
        return value;
    };
    const auto is = [&] (std::size_t offset, std::string_view allowed) {
        return offset < text.size () && allowed.find (text[offset]) != std::string_view::npos;
    };

    const auto year_value = digits (0, 4);
    const auto month_value = digits (5, 2);
    const auto day_value = digits (8, 2);
    const auto hour_value = digits (11, 2);
    const auto minute_value = digits (14, 2);
    const auto second_value = digits (17, 2);
    if (!year_value || !month_value || !day_value || !hour_value || !minute_value || !second_value
        || !is (4, "-") || !is (7, "-") || !is (10, "Tt") || !is (13, ":") || !is (16, ":"))
        return std::nullopt;
    const year_month_day date{year (*year_value), month (static_cast<unsigned> (*month_value)),
                              day (static_cast<unsigned> (*day_value))};
    // RFC 3339 allows second 60 for a leap second.
    if (!date.ok () || *hour_value > 23 || *minute_value > 59 || *second_value > 60)
        return std::nullopt;

    std::size_t offset = 19;
    milliseconds fraction{0};
    if (is (offset, ".")) {
        const auto first = ++offset;
        for (int scale = 100; is (offset, "0123456789"); ++offset, scale /= 10)
            fraction += milliseconds ((text[offset] - '0') * scale);
        if (offset == first)
            return std::nullopt;
    }

    minutes zone{0};
    if (is (offset, "Zz")) {
        ++offset;
    } else if (is (offset, "+-")) {
        const auto zone_hours = digits (offset + 1, 2);
        const auto zone_minutes = digits (offset + 4, 2);
        if (!zone_hours || !zone_minutes || !is (offset + 3, ":") || *zone_hours > 23
            || *zone_minutes > 59)
            return std::nullopt;
        zone = hours (*zone_hours) + minutes (*zone_minutes);
        if (text[offset] == '-')
            zone = -zone;
        offset += 6;
    } else {
        return std::nullopt;
    }
    if (offset != text.size ())
        return std::nullopt;
    const auto time = hours (*hour_value) + minutes (*minute_value) + seconds (*second_value);
    return sys_days (date) + time + fraction - zone;
}

zlink::message_t error_reply (const messaging::envelope_header_t &request, reply_event_t event)
{
    const auto error = [event] {
        switch (event) {
            case reply_event_t::expired:
                return framework_exception_t (
                  framework_error_kind_t::deadline_exceeded,
                  "ClientServer reply had no room before the request deadline");
            case reply_event_t::too_large:
                return framework_exception_t (framework_error_kind_t::rejected,
                                              "ClientServer reply exceeds client max_message_size");
            default:
                return framework_exception_t (framework_error_kind_t::internal_failure,
                                              "ClientServer reply could not be sent");
        }
    }();
    auto parts = zlink::framework::detail::channel_reply_writer_t{}.reply_error_record (
      request.channel_name, request, error);
    return std::move (std::move (parts).take_items ().front ());
}

// The submit results that end a reply.
std::optional<reply_event_t> drop_event (reply_submit_t submitted) noexcept
{
    switch (submitted) {
        case reply_submit_t::target_gone:
            return reply_event_t::target_gone;
        case reply_submit_t::terminated:
            return reply_event_t::shutdown;
        default:
            return std::nullopt;
    }
}

// The submit results that put an error reply in the place of the reply.
std::optional<reply_event_t> replace_event (reply_submit_t submitted) noexcept
{
    switch (submitted) {
        case reply_submit_t::too_large:
            return reply_event_t::too_large;
        case reply_submit_t::failed:
            return reply_event_t::failed;
        default:
            return std::nullopt;
    }
}

} // namespace

std::optional<std::chrono::steady_clock::time_point>
request_deadline (std::optional<std::string_view> text, const request_receipt_t &receipt) noexcept
{
    if (!text)
        return std::nullopt;
    const auto deadline = parse_rfc3339 (*text);
    if (!deadline)
        return std::nullopt;
    const auto remaining = *deadline - std::chrono::floor<std::chrono::milliseconds> (receipt.utc);
    if (remaining <= std::chrono::milliseconds::zero ())
        return std::nullopt;
    // The text allows the year 9999, which does not fit in the monotonic clock.
    constexpr std::chrono::milliseconds longest = std::chrono::hours (24 * 365);
    return receipt.at + std::min (remaining, longest);
}

client_server_reply_queue_t::client_server_reply_queue_t (hooks_t hooks) :
    _hooks (std::move (hooks))
{
}

reply_issue_t client_server_reply_queue_t::issue (const reply_connection_t &connection,
                                                  const zlink::reply_token_t &token,
                                                  zlink::message_t message,
                                                  const request_header_t &request,
                                                  const request_receipt_t &receipt)
{
    messaging::envelope_header_t header;
    std::optional<reply_event_t> replaced;
    std::optional<reply_event_t> dropped;
    std::exception_ptr error;
    std::exception_ptr last_error;
    auto state = reply_issue_t::waiting;
    bool first = false;
    const auto replace = [&] (reply_event_t event) {
        try {
            if (_hooks.before_error_reply)
                _hooks.before_error_reply ();
            message = error_reply (header, event);
        }
        catch (...) {
            return; // The original waits; a later round replaces it.
        }
        replaced = event;
    };
    {
        std::lock_guard lock (_mutex);
        const bool submit = !_finished && !_connections.contains (connection);
        auto submitted = reply_submit_t::no_room;
        if (submit) {
            submitted = submit_locked (connection, token, message, error);
            if (submitted == reply_submit_t::sent)
                return reply_issue_t::sent;
        }
        header = request ();
        header.metadata = {}; // An error reply does not use it.
        if (const auto event = replace_event (submitted)) {
            replace (*event);
            if (replaced)
                submitted = submit_locked (connection, token, message, last_error);
        }
        dropped = _finished ? reply_event_t::shutdown : drop_event (submitted);
        if (submitted == reply_submit_t::sent) {
            state = reply_issue_t::sent;
        } else if (dropped) {
            state = reply_issue_t::dropped;
        } else {
            const auto now = _hooks.now ();
            std::optional<clock_t::time_point> expires_at;
            if (!replaced && header.deadline) {
                if (const auto deadline =
                      request_deadline (std::string_view (*header.deadline), receipt))
                    expires_at = *deadline + deadline_allowance;
                if (expires_at && now >= *expires_at) {
                    replace (reply_event_t::expired);
                    if (replaced)
                        expires_at.reset ();
                }
            }
            const auto bytes = static_cast<std::uint64_t> (message.size ());
            enqueue_locked (connection,
                            waiting_reply_t{.token = token,
                                            .message = std::move (message),
                                            .request = header,
                                            .bytes = bytes,
                                            .replaced = replaced.has_value ()},
                            expires_at, now);
            first = _waiting.load (std::memory_order_relaxed) == 1;
        }
    }
    if (first)
        _hooks.wake ();
    if (replaced)
        _hooks.report (header, *replaced, error);
    if (dropped)
        _hooks.report (header, *dropped, replaced ? last_error : error);
    return state;
}

void client_server_reply_queue_t::flush (clock_t::time_point now)
{
    if (waiting () == 0)
        return;
    replies_t ended;
    bool stalled = false;
    {
        std::lock_guard lock (_mutex);
        expire_locked (now, ended);
        // Replies that expire do not cut the rest after a round that moved nothing.
        if (_watch_pollout || (_retry_at && now >= *_retry_at))
            run_round_locked (now, ended);
        stalled = _stalled != 0;
    }
    if (stalled)
        disconnect_stalled (ended);
    settle (ended);
    std::lock_guard lock (_mutex);
    if (_connections.empty ()) {
        _retry_at.reset ();
        _empty.notify_all ();
    }
}

client_server_reply_queue_t::retry_t client_server_reply_queue_t::retry (clock_t::time_point now)
{
    if (waiting () == 0)
        return {};
    std::lock_guard lock (_mutex);
    if (_connections.empty ())
        return {};
    if (!_retry_at)
        _retry_at = now + retry_interval;
    // One flush replaces a limited number of expired replies; the rest goes on at once. Without
    // memory for an error reply it goes on in the next round.
    const bool expired =
      !_replace_failed && !_expiries.empty () && now >= _expiries.begin ()->first;
    return {expired ? now : *_retry_at, _watch_pollout};
}

std::size_t client_server_reply_queue_t::waiting_with_deadline ()
{
    std::lock_guard lock (_mutex);
    return _expiries.size ();
}

bool client_server_reply_queue_t::wait_empty_until (clock_t::time_point deadline)
{
    {
        std::unique_lock lock (_mutex);
        if (_empty.wait_until (lock, deadline, [this] { return _connections.empty (); }))
            return true;
    }
    finish ();
    return false;
}

void client_server_reply_queue_t::finish ()
{
    replies_t ended;
    {
        std::lock_guard lock (_mutex);
        _finished = true;
        for (auto &[_, connection] : _connections)
            end_all_locked (connection.replies, reply_event_t::shutdown, ended);
        _connections.clear ();
        _stalled = 0;
        _retry_at.reset ();
        _empty.notify_all ();
    }
    settle (ended);
}

reply_submit_t client_server_reply_queue_t::submit_locked (const reply_connection_t &connection,
                                                           const zlink::reply_token_t &token,
                                                           zlink::message_t &message,
                                                           std::exception_ptr &error) noexcept
{
    // An earlier attempt of the same reply may have left its error.
    error = nullptr;
    try {
        return _hooks.submit (connection, token, message, error);
    }
    catch (...) {
        error = std::current_exception ();
        return reply_submit_t::failed;
    }
}

void client_server_reply_queue_t::enqueue_locked (const reply_connection_t &connection,
                                                  waiting_reply_t &&reply,
                                                  std::optional<clock_t::time_point> expires_at,
                                                  clock_t::time_point now)
{
    replies_t node;
    node.push_back (std::move (reply));
    if (_connections.empty ()) {
        _retry_at.reset ();
        _watch_pollout = true;
        _round_open = false;
        _replace_failed = false;
    }
    const auto [place, added] = _connections.try_emplace (connection);
    if (expires_at) {
        try {
            node.front ().expiry =
              _expiries.emplace (*expires_at, expiry_t{&*place, node.begin ()});
        }
        catch (...) {
            // A connection without replies must not stay: it would hold up the next reply.
            if (added)
                _connections.erase (place);
            throw;
        }
    }
    if (added)
        place->second.stalled_since = now;
    node.front ().order = _next_order++;
    auto &replies = place->second.replies;
    replies.splice (replies.end (), node);
    _waiting.fetch_add (1, std::memory_order_release);
    _hooks.charge_memory (replies.back ().bytes);
}

void client_server_reply_queue_t::forget_expiry_locked (waiting_reply_t &reply) noexcept
{
    if (reply.expiry)
        _expiries.erase (*reply.expiry);
    reply.expiry.reset ();
}

void client_server_reply_queue_t::end_locked (replies_t &replies,
                                              replies_t::iterator reply,
                                              std::optional<reply_event_t> event,
                                              replies_t &ended) noexcept
{
    forget_expiry_locked (*reply);
    reply->event = event;
    ended.splice (ended.end (), replies, reply);
    _waiting.fetch_sub (1, std::memory_order_release);
}

void client_server_reply_queue_t::end_all_locked (replies_t &replies,
                                                  reply_event_t event,
                                                  replies_t &ended) noexcept
{
    while (!replies.empty ())
        end_locked (replies, replies.begin (), event, ended);
}

bool client_server_reply_queue_t::replace_locked (replies_t &replies,
                                                  replies_t::iterator reply,
                                                  reply_event_t event,
                                                  replies_t &ended) noexcept
{
    try {
        if (_hooks.before_error_reply)
            _hooks.before_error_reply ();
        auto message = error_reply (reply->request, event);
        const auto bytes = static_cast<std::uint64_t> (message.size ());
        replies_t node;
        node.push_back (waiting_reply_t{.token = reply->token,
                                        .message = std::move (message),
                                        .request = reply->request,
                                        .bytes = bytes,
                                        .order = reply->order,
                                        .replaced = true});
        replies.splice (reply, node);
    }
    catch (...) {
        return false;
    }
    _hooks.charge_memory (std::prev (reply)->bytes);
    forget_expiry_locked (*reply);
    reply->event = event;
    ended.splice (ended.end (), replies, reply);
    return true;
}

// Looks at expired replies only, and at no more than one receive batch of them.
void client_server_reply_queue_t::expire_locked (clock_t::time_point now, replies_t &ended) noexcept
{
    _replace_failed = false;
    for (std::size_t count = 0; count < dispatch_limits::receive_batch_messages; ++count) {
        if (_expiries.empty () || now < _expiries.begin ()->first)
            return;
        const auto [connection, reply] = _expiries.begin ()->second;
        if (!replace_locked (connection->second.replies, reply, reply_event_t::expired, ended)) {
            _replace_failed = true;
            return;
        }
    }
}

// A round visits every connection once and sends only replies that waited when it began. One call
// makes at most one receive batch of submits, so that waiting replies do not hold up receiving; the
// next call goes on with the connections not yet visited.
void client_server_reply_queue_t::run_round_locked (clock_t::time_point now,
                                                    replies_t &ended) noexcept
{
    if (!_round_open) {
        ++_round;
        _round_open = true;
        _round_end = _next_order;
        _round_progressed = false;
        _round_cut = false;
    }
    std::size_t submits = 0;
    std::size_t bytes = 0;
    const auto batch_full = [&] {
        return submits >= dispatch_limits::receive_batch_messages
               || bytes >= dispatch_limits::receive_batch_bytes;
    };
    for (auto place = _connections.begin (); place != _connections.end ();) {
        auto &[target, connection] = *place;
        auto &replies = connection.replies;
        if (connection.visited_round == _round) {
            ++place;
            continue;
        }
        if (batch_full ()) {
            _retry_at = now;
            _watch_pollout = true;
            return;
        }
        connection.visited_round = _round;
        while (!replies.empty () && replies.front ().order < _round_end) {
            if (batch_full ()) {
                _round_cut = true;
                break;
            }
            // expire_locked() may not have reached this one yet.
            if (replies.front ().expiry && now >= (*replies.front ().expiry)->first
                && !replace_locked (replies, replies.begin (), reply_event_t::expired, ended)) {
                _replace_failed = true;
                break;
            }
            const auto reply = replies.begin ();
            const auto submitted =
              submit_locked (target, reply->token, reply->message, reply->error);
            ++submits;
            if (submitted == reply_submit_t::sent) {
                bytes += static_cast<std::size_t> (reply->bytes);
                _round_progressed = true;
                connection.stalled_since = now;
                end_locked (replies, reply, std::nullopt, ended);
                continue;
            }
            if (const auto event = drop_event (submitted)) {
                end_locked (replies, reply, event, ended);
                continue;
            }
            const auto event = replace_event (submitted);
            if (event && !reply->replaced && replace_locked (replies, reply, *event, ended))
                continue;
            // The reply stays for the next round.
            if (!connection.stalled && now - connection.stalled_since >= stall_limit) {
                connection.stalled = true;
                ++_stalled;
            }
            break;
        }
        place = replies.empty () ? _connections.erase (place) : std::next (place);
    }
    _round_open = false;
    _retry_at = _round_cut ? now : now + retry_interval;
    _watch_pollout = _round_progressed;
}

// The connection keeps its replies until it has ended, so that a new reply cannot overtake them.
void client_server_reply_queue_t::disconnect_stalled (replies_t &ended)
{
    for (;;) {
        std::optional<reply_connection_t> target;
        {
            std::lock_guard lock (_mutex);
            const auto place =
              std::find_if (_connections.begin (), _connections.end (),
                            [] (const auto &entry) { return entry.second.stalled; });
            if (place == _connections.end ())
                return;
            place->second.stalled = false;
            --_stalled;
            target = place->first;
        }
        const bool gone = _hooks.disconnect (*target);
        std::lock_guard lock (_mutex);
        const auto place = _connections.find (*target);
        if (place == _connections.end ())
            continue;
        if (!gone) {
            // A failed disconnect may have taken 10 s and has been recorded. Trying again in every
            // round would stop receiving and fill the log.
            place->second.stalled_since = _hooks.now ();
            continue;
        }
        end_all_locked (place->second.replies, reply_event_t::target_gone, ended);
        _connections.erase (place);
    }
}

void client_server_reply_queue_t::settle (replies_t &ended)
{
    for (const auto &reply : ended)
        _hooks.release_memory (reply.bytes);
    for (const auto &reply : ended)
        if (reply.event)
            _hooks.report (reply.request, *reply.event, reply.error);
}

} // namespace zlink::framework::runtime::client_server
