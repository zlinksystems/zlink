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

zlink::message_t error_reply (const messaging::envelope_header_t &request,
                              waiting_reply_event_t event)
{
    const auto error =
      event == waiting_reply_event_t::expired
        ? framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                 "ClientServer reply had no room before the request deadline")
        : framework_exception_t (framework_error_kind_t::rejected,
                                 "ClientServer reply exceeds client max_message_size");
    auto parts = zlink::framework::detail::channel_reply_writer_t{}.reply_error_record (
      request.channel_name, request, error);
    return std::move (std::move (parts).take_items ().front ());
}

waiting_reply_event_t end_event (reply_submit_t submitted) noexcept
{
    switch (submitted) {
        case reply_submit_t::sent:
            return waiting_reply_event_t::sent;
        case reply_submit_t::target_gone:
            return waiting_reply_event_t::target_gone;
        default:
            return waiting_reply_event_t::failed;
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

client_server_reply_queue_t::issue_result_t
client_server_reply_queue_t::issue (const reply_connection_t &connection,
                                    const zlink::reply_token_t &token,
                                    zlink::message_t message,
                                    const messaging::envelope_header_t &request,
                                    const request_receipt_t &receipt)
{
    bool first = false;
    bool dropped = false;
    {
        std::lock_guard lock (_mutex);
        bool replaced = false;
        if (_connections.empty () || !_connections.contains (connection)) {
            issue_result_t result;
            auto submitted = submit_locked (connection, token, message, result.error);
            if (submitted == reply_submit_t::too_large) {
                message = error_reply (request, waiting_reply_event_t::too_large);
                replaced = true;
                submitted = submit_locked (connection, token, message, result.error);
            }
            if (submitted == reply_submit_t::sent)
                return result;
            if (submitted != reply_submit_t::no_room) {
                result.state = reply_issue_t::failed;
                return result;
            }
        }
        if (_finished) {
            dropped = true;
        } else {
            std::optional<clock_t::time_point> expires_at;
            if (!replaced && request.deadline) {
                if (const auto deadline =
                      request_deadline (std::string_view (*request.deadline), receipt))
                    expires_at = *deadline + deadline_allowance;
            }
            const auto bytes = static_cast<std::uint64_t> (message.size ());
            enqueue_locked (connection,
                            waiting_reply_t{.token = token,
                                            .message = std::move (message),
                                            .request = request,
                                            .bytes = bytes,
                                            .replaced = replaced},
                            expires_at);
            first = _waiting.load (std::memory_order_relaxed) == 1;
        }
    }
    if (dropped) {
        _hooks.report (request, waiting_reply_event_t::shutdown, {});
        return {reply_issue_t::dropped, {}};
    }
    if (first)
        _hooks.wake ();
    return {reply_issue_t::waiting, {}};
}

void client_server_reply_queue_t::flush (clock_t::time_point now, bool pollout_ready)
{
    if (waiting () == 0)
        return;
    replies_t ended;
    {
        std::lock_guard lock (_mutex);
        expire_locked (now, ended);
        // Replies that expire do not cut the rest after a round that moved nothing.
        if ((_retry_at && now >= *_retry_at) || (pollout_ready && _watch_pollout))
            run_round_locked (now, ended);
        if (_connections.empty ()) {
            _retry_at.reset ();
            _empty.notify_all ();
        }
    }
    settle (ended);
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
    // One flush replaces a limited number of expired replies; the rest goes on at once.
    const bool expired = !_expiries.empty () && now >= _expiries.begin ()->first;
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
            while (!connection.replies.empty ())
                end_locked (connection.replies, connection.replies.begin (),
                            waiting_reply_event_t::shutdown, ended);
        _connections.clear ();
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
                                                  std::optional<clock_t::time_point> expires_at)
{
    replies_t node;
    node.push_back (std::move (reply));
    if (_connections.empty ()) {
        _retry_at.reset ();
        _watch_pollout = true;
        _round_progressed = false;
        _round_cut = false;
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
                                              waiting_reply_event_t event,
                                              replies_t &ended) noexcept
{
    forget_expiry_locked (*reply);
    reply->event = event;
    ended.splice (ended.end (), replies, reply);
    _waiting.fetch_sub (1, std::memory_order_release);
}

void client_server_reply_queue_t::replace_locked (replies_t &replies,
                                                  replies_t::iterator reply,
                                                  waiting_reply_event_t event,
                                                  replies_t &ended) noexcept
{
    try {
        auto message = error_reply (reply->request, event);
        const auto bytes = static_cast<std::uint64_t> (message.size ());
        replies_t node;
        node.push_back (waiting_reply_t{.token = reply->token,
                                        .message = std::move (message),
                                        .request = reply->request,
                                        .bytes = bytes,
                                        .replaced = true});
        replies.splice (reply, node);
        _hooks.charge_memory (bytes);
        forget_expiry_locked (*reply);
        reply->event = event;
        ended.splice (ended.end (), replies, reply);
    }
    catch (...) {
        reply->error = std::current_exception ();
        end_locked (replies, reply, waiting_reply_event_t::failed, ended);
    }
}

// Looks at expired replies only, and at no more than one receive batch of them.
void client_server_reply_queue_t::expire_locked (clock_t::time_point now, replies_t &ended) noexcept
{
    for (std::size_t count = 0; count < dispatch_limits::receive_batch_messages; ++count) {
        if (_expiries.empty () || now < _expiries.begin ()->first)
            return;
        const auto [connection, reply] = _expiries.begin ()->second;
        auto &replies = connection->second.replies;
        replace_locked (replies, reply, waiting_reply_event_t::expired, ended);
        // Only a reply that could not be replaced leaves its connection empty.
        if (replies.empty ())
            _connections.erase (_connections.find (connection->first));
    }
}

// A round visits every connection once. One call sends at most one receive batch, so that a long
// queue does not hold up receiving; the next call goes on with the connections not yet visited.
void client_server_reply_queue_t::run_round_locked (clock_t::time_point now,
                                                    replies_t &ended) noexcept
{
    std::size_t messages = 0;
    std::size_t bytes = 0;
    const auto batch_full = [&] {
        return messages >= dispatch_limits::receive_batch_messages
               || bytes >= dispatch_limits::receive_batch_bytes;
    };
    for (auto connection = _connections.begin (); connection != _connections.end ();) {
        if (connection->second.visited_round == _round) {
            ++connection;
            continue;
        }
        if (batch_full ()) {
            _retry_at = now;
            _watch_pollout = true;
            return;
        }
        connection->second.visited_round = _round;
        auto &replies = connection->second.replies;
        while (!replies.empty ()) {
            if (batch_full ()) {
                _round_cut = true;
                break;
            }
            const auto reply = replies.begin ();
            const auto submitted =
              submit_locked (connection->first, reply->token, reply->message, reply->error);
            if (submitted == reply_submit_t::no_room)
                break;
            if (submitted == reply_submit_t::too_large && !reply->replaced) {
                replace_locked (replies, reply, waiting_reply_event_t::too_large, ended);
                continue;
            }
            ++messages;
            bytes += static_cast<std::size_t> (reply->bytes);
            _round_progressed = true;
            end_locked (replies, reply, end_event (submitted), ended);
        }
        connection = replies.empty () ? _connections.erase (connection) : std::next (connection);
    }
    ++_round;
    _retry_at = _round_cut ? now : now + retry_interval;
    _watch_pollout = _round_progressed;
    _round_progressed = false;
    _round_cut = false;
}

void client_server_reply_queue_t::settle (replies_t &ended)
{
    for (const auto &reply : ended)
        _hooks.release_memory (reply.bytes);
    for (const auto &reply : ended)
        _hooks.report (reply.request, reply.event, reply.error);
}

} // namespace zlink::framework::runtime::client_server
