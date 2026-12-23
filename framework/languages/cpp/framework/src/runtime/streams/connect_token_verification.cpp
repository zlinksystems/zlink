/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/streams/connect_token_verification.hpp"

#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"

#include <boost/asio/ip/address.hpp>
#include <openssl/crypto.h>
#include <openssl/sha.h>
#ifdef ZLINK_FRAMEWORK_CPP_WITH_UDP_ISSUER
#include <zlink_udp_issuer.h>
#endif

#include <algorithm>
#include <charconv>
#include <utility>

namespace zlink::framework::detail
{
namespace
{
using namespace std::chrono_literals;

// Spent identity covers only the authenticated bytes: nonce (24) + sealed private data (1024).
// Public bytes outside [37, 1085) are not authenticated and must not change the identity.
constexpr std::size_t sealed_identity_offset = 37;
constexpr std::size_t sealed_identity_size = 24 + 1024;

// Fixed maximum token lifetime (Core 1.30.0, docs 02-udp-transport.md:101,112). Kept here so
// builds without the UDP issuer still bound the lifetime.
constexpr std::uint64_t token_lifetime_max_seconds = 60;
#ifdef ZLINK_FRAMEWORK_CPP_WITH_UDP_ISSUER
static_assert (token_lifetime_max_seconds == ZLINK_UDP_TOKEN_LIFETIME_MAX_SECONDS,
               "token lifetime cap must match the Core UDP issuer");
#endif

bool canonical_spot_address (std::string_view text)
{
    const auto separator = text.rfind (':');
    if (separator == std::string_view::npos || separator == 0)
        return false;
    const auto host = text.substr (0, separator);
    const auto port_text = text.substr (separator + 1);
    unsigned short port = 0;
    const auto parsed =
      std::from_chars (port_text.data (), port_text.data () + port_text.size (), port);
    if (parsed.ec != std::errc{} || parsed.ptr != port_text.data () + port_text.size () || port == 0
        || port_text.front () == '0')
        return false;
    const bool ipv6 = host.starts_with ('[') && host.ends_with (']');
    const auto ip = ipv6 ? host.substr (1, host.size () - 2) : host;
    boost::system::error_code error;
    const auto address = boost::asio::ip::make_address (ip, error);
    return !error && ip.find ('%') == ip.npos && address.is_v6 () == ipv6
           && address.to_string () == ip;
}

} // namespace

std::shared_ptr<connect_token_verification_t> connect_token_verification_t::start (
  const stream_snapshot_t &stream,
  const dispatch_options_t &dispatch,
  const std::shared_ptr<monitoring_runtime_state_t> &monitoring,
  std::span<const std::shared_ptr<connect_token_verification_t>> started)
{
    const auto &options = stream.authentication.connect_token_verification;
    if (!options.enabled)
        return {};
    if (options.key.size () != 32 || (options.previous_key && options.previous_key->size () != 32)
        || !options.protocol_id || !canonical_spot_address (options.spot_address)) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "Invalid STREAM connect token verification settings");
    }
    if (!stream.authentication.packet_name) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          "STREAM connect token verification requires an authentication packet name");
    }
#ifndef ZLINK_FRAMEWORK_CPP_WITH_UDP_ISSUER
    (void) dispatch;
    (void) monitoring;
    (void) started;
    throw framework_exception_t (
      framework_error_kind_t::not_configured,
      "STREAM connect token verification requires " ZLINK_FRAMEWORK_CPP_UDP_ISSUER_FILE
      " (" ZLINK_FRAMEWORK_CPP_UDP_ISSUER_PLATFORM "), which this Framework build did not link; "
      "rebuild it with the zlink_udp_issuer package (ZLINK_FRAMEWORK_CPP_UDP_ISSUER_PREFIX)");
#else
    return std::shared_ptr<connect_token_verification_t> (
      new connect_token_verification_t (stream, dispatch, monitoring, started));
#endif
}

connect_token_verification_t::connect_token_verification_t (
  const stream_snapshot_t &stream,
  const dispatch_options_t &dispatch,
  const std::shared_ptr<monitoring_runtime_state_t> &monitoring,
  std::span<const std::shared_ptr<connect_token_verification_t>> started) :
    _protocol_id (*stream.authentication.connect_token_verification.protocol_id),
    _spot_address (stream.authentication.connect_token_verification.spot_address),
    _stream_name (stream.name),
    _logger (dispatch_options_access_t::logger (dispatch))
{
    if (monitoring && monitoring->metric_meter)
        _validations = monitoring->metric_meter->CreateDoubleCounter (
          "zlink.stream.connect_token.validations", "", "{validation}");
    const auto &options = stream.authentication.connect_token_verification;
    std::ranges::copy (options.key, _key.begin ());
    if (options.previous_key)
        std::ranges::copy (*options.previous_key, _previous_key.emplace ().begin ());
    const auto shared = std::ranges::find_if (started, [this] (const auto &other) {
        return other && other->_protocol_id == _protocol_id && other->_spot_address == _spot_address
               && CRYPTO_memcmp (other->_key.data (), _key.data (), _key.size ()) == 0;
    });
    _record = shared != started.end () ? (*shared)->_record : std::make_shared<record_t> ();
}

connect_token_verification_t::~connect_token_verification_t ()
{
    OPENSSL_cleanse (_key.data (), _key.size ());
    if (_previous_key)
        OPENSSL_cleanse (_previous_key->data (), _previous_key->size ());
}

std::optional<connect_token_verification_t::opened_token_t>
connect_token_verification_t::open (std::span<const std::uint8_t> token) const
{
#ifdef ZLINK_FRAMEWORK_CPP_WITH_UDP_ISSUER
    if (token.size () != ZLINK_UDP_CONNECT_TOKEN_BYTES)
        return std::nullopt;
    struct native_claims_t
    {
        zlink_udp_token_claims value{};
        ~native_claims_t () { OPENSSL_cleanse (&value, sizeof (value)); }
    } opened;
    const auto try_key = [&] (const auto &key) {
        auto local_key = key;
        const auto result =
          zlink_udp_open_connect_token (_protocol_id, token.data (), token.size (),
                                        local_key.data (), local_key.size (), &opened.value);
        OPENSSL_cleanse (local_key.data (), local_key.size ());
        return result == ZLINK_UDP_OPEN_OK;
    };
    if (!try_key (_key) && (!_previous_key || !try_key (*_previous_key)))
        return std::nullopt;

    const auto &data = opened.value.user_data;
    constexpr std::size_t length_offset = sizeof (std::uint64_t);
    constexpr std::size_t application_start = length_offset + sizeof (std::uint16_t);
    const std::size_t length =
      data[length_offset] | (static_cast<std::size_t> (data[length_offset + 1]) << 8);
    if (length > sizeof (data) - application_start
        || !std::all_of (data + application_start + length, std::end (data),
                         [] (std::uint8_t byte) { return byte == 0; }))
        return std::nullopt;
    std::uint64_t issued_at = 0;
    for (std::size_t i = 0; i < sizeof (issued_at); ++i)
        issued_at |= static_cast<std::uint64_t> (data[i]) << (i * 8);

    return opened_token_t{opened.value.client_id,
                          opened.value.spot_address,
                          issued_at,
                          opened.value.expire_timestamp,
                          {data + application_start, data + application_start + length}};
#else
    (void) token;
    return std::nullopt;
#endif
}

void connect_token_verification_t::report (std::string_view result) const
{
    if (_validations)
        _validations->Add (
          1, {{"result", opentelemetry::nostd::string_view (result.data (), result.size ())}});
    const auto level = result == "accepted" ? log_level_t::info : log_level_t::warn;
    if (_logger && _logger->is_enabled (level))
        diagnostic_event_sink_t::log_if_configured (
          _logger, level, "STREAM connect token validation",
          {{"result", std::string (result)}, {"node", _stream_name}});
}

session_connect_tokens_t::session_connect_tokens_t (
  std::shared_ptr<connect_token_verification_t> verification, std::stop_token closed) :
    _verification (std::move (verification)),
    _closed (std::move (closed)),
    _on_close (_closed, release_on_close_t{this})
{
}

void session_connect_tokens_t::release_on_close_t::operator() () const
{
    const std::lock_guard lock (session->_verification->_record->mutex);
    // The connection's cleanup undoes a finished bind and releases its token.
    if (session->_phase == phase_t::reserved && session->finish_locked (false))
        session->release_locked ();
    else if (session->_phase == phase_t::bound)
        session->finish_locked (false);
}

std::optional<session_connect_tokens_t::reservation_t>
session_connect_tokens_t::authorize_bind () const
{
    const std::lock_guard lock (_verification->_record->mutex);
    if (_closed.stop_requested () || _phase == phase_t::unverified)
        return std::nullopt;
    return _reservation;
}

bool session_connect_tokens_t::bound (const reservation_t &reservation)
{
    const std::lock_guard lock (_verification->_record->mutex);
    if (_reservation != reservation || _phase == phase_t::unverified)
        return false;
    if (_phase == phase_t::reserved)
        _phase = phase_t::bound;
    return true;
}

bool session_connect_tokens_t::finish_locked (bool succeeded)
{
    if (!_reservation || _phase == phase_t::authenticated)
        return false;

    const bool commit = succeeded && !_closed.stop_requested () && _phase == phase_t::bound;
    _phase = commit ? phase_t::authenticated : phase_t::unverified;
    return !commit;
}

void session_connect_tokens_t::release ()
{
    const std::lock_guard lock (_verification->_record->mutex);
    release_locked ();
}

void session_connect_tokens_t::release_locked ()
{
    if (!_reservation || _phase != phase_t::unverified)
        return;

    auto &record = *_verification->_record;
    const auto found = record.tokens.find (_reservation->digest);
    if (found != record.tokens.end () && found->second == _reservation) {
        record.by_expiry.erase (_reservation->expiry);
        record.tokens.erase (found);
    }
    _reservation.reset ();
}

std::optional<connect_token_claims_t>
connect_token_authentication_t::try_verify (std::span<const std::uint8_t> token,
                                            std::uint64_t client_id)
{
    using namespace std::chrono;
    using phase_t = session_connect_tokens_t::phase_t;
    auto &registry = *_session->_verification;
    auto &record = *registry._record;

    // The native open and digest run outside the consumption record lock.
    bool spent;
    {
        const std::lock_guard lock (record.mutex);
        if (_finished || _session->_closed.stop_requested ())
            return std::nullopt;
        spent = _session->_phase != phase_t::unverified;
    }
    auto opened = spent ? std::nullopt : registry.open (token);
    connect_token_verification_t::digest_t digest{};
    if (opened
        && (token.size () < sealed_identity_offset + sealed_identity_size
            || !SHA256 (token.data () + sealed_identity_offset, sealed_identity_size,
                        digest.data ())))
        opened.reset ();

    std::optional<connect_token_claims_t> claims;
    const auto result = [&] () -> std::string_view {
        const std::lock_guard lock (record.mutex);
        if (_finished || _session->_closed.stop_requested ())
            return {};
        if (_session->_phase != phase_t::unverified)
            return "spent";
        if (!opened)
            return "invalid_or_expired";

        const auto now = system_clock::now ();
        auto &by_expiry = record.by_expiry;
        auto &tokens = record.tokens;
        while (!by_expiry.empty () && by_expiry.begin ()->first <= now) {
            tokens.erase (by_expiry.begin ()->second);
            by_expiry.erase (by_expiry.begin ());
        }

        // One more second than the issuer cap covers the issued-at and expires-at seconds being
        // counted inclusively.
        constexpr std::uint64_t max_lifetime_seconds = token_lifetime_max_seconds + 1;
        if (opened->expires_at < opened->issued_at
            || opened->expires_at - opened->issued_at > max_lifetime_seconds
            || opened->expires_at > static_cast<std::uint64_t> (
                 duration_cast<seconds> (system_clock::duration::max ()).count ()))
            return "invalid_or_expired";
        const system_clock::time_point issued{seconds (opened->issued_at)};
        const system_clock::time_point expires{seconds (opened->expires_at)};
        const auto allowance =
          std::clamp (seconds (opened->expires_at - opened->issued_at), 1s, 5s);
        if (expires <= now || issued < record.started_at - allowance || issued > now + allowance)
            return "invalid_or_expired";
        if (opened->client_id != client_id)
            return "wrong_client";
        if (opened->spot_address != registry._spot_address)
            return "wrong_server";

        auto [entry, inserted] = tokens.try_emplace (digest);
        if (!inserted)
            return "spent";
        try {
            auto reservation = std::make_shared<connect_token_verification_t::reservation_t> ();
            reservation->digest = digest;
            reservation->expiry = by_expiry.emplace (expires, digest);
            entry->second = reservation;
            _session->_reservation = std::move (reservation);
            _session->_phase = phase_t::reserved;
        }
        catch (...) {
            tokens.erase (entry);
            throw;
        }
        claims.emplace (connect_token_claims_t{client_id, std::move (opened->spot_address), issued,
                                               std::move (opened->application_data)});
        return "accepted";
    }();
    if (!result.empty ())
        registry.report (result);
    return claims;
}

bool connect_token_authentication_t::finish (bool succeeded)
{
    const std::lock_guard lock (_session->_verification->_record->mutex);
    if (std::exchange (_finished, true))
        return false;
    return _session->finish_locked (succeeded);
}

} // namespace zlink::framework::detail
