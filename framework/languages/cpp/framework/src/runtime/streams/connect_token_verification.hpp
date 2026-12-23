/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/configuration/logging.hpp>
#include <zlink/framework/contracts/streams/stream.hpp>

#include <opentelemetry/metrics/sync_instruments.h>

#include <array>
#include <atomic>
#include <map>
#include <mutex>
#include <span>
#include <stop_token>

namespace zlink::framework::detail
{

class monitoring_runtime_state_t;

class connect_token_verification_t
{
  public:
    // `started` holds the verifications this server instance already started. One that checks
    // the same Spot address, current key and protocol ID lends its consumption record, so a
    // token is accepted once across STREAM transports (02-udp-transport.md:87,115).
    static std::shared_ptr<connect_token_verification_t>
    start (const stream_snapshot_t &stream,
           const dispatch_options_t &dispatch,
           const std::shared_ptr<monitoring_runtime_state_t> &monitoring,
           std::span<const std::shared_ptr<connect_token_verification_t>> started = {});

    ~connect_token_verification_t ();

  private:
    friend class session_connect_tokens_t;
    friend class connect_token_authentication_t;
    using digest_t = std::array<std::uint8_t, 32>;
    using clock = std::chrono::system_clock;
    using expiry_index_t = std::multimap<clock::time_point, digest_t>;

    struct reservation_t
    {
        digest_t digest;
        expiry_index_t::iterator expiry;
    };

    struct opened_token_t
    {
        std::uint64_t client_id;
        std::string spot_address;
        std::uint64_t issued_at;
        std::uint64_t expires_at;
        std::vector<std::uint8_t> application_data;
    };

    // One server instance's reserved and spent tokens. The mutex also protects the state of
    // every session that verifies against the record.
    struct record_t
    {
        const clock::time_point started_at = clock::now ();
        std::mutex mutex;
        expiry_index_t by_expiry;
        std::map<digest_t, std::shared_ptr<const reservation_t>> tokens;
    };

    connect_token_verification_t (
      const stream_snapshot_t &stream,
      const dispatch_options_t &dispatch,
      const std::shared_ptr<monitoring_runtime_state_t> &monitoring,
      std::span<const std::shared_ptr<connect_token_verification_t>> started);
    std::optional<opened_token_t> open (std::span<const std::uint8_t> token) const;
    void report (std::string_view result) const;

    std::array<std::uint8_t, 32> _key;
    std::optional<std::array<std::uint8_t, 32>> _previous_key;
    std::uint64_t _protocol_id;
    std::string _spot_address;
    std::string _stream_name;
    std::optional<logger_t<>> _logger;
    opentelemetry::nostd::unique_ptr<opentelemetry::metrics::Counter<double>> _validations;
    std::shared_ptr<record_t> _record;
};

class session_connect_tokens_t
{
  public:
    using reservation_t = std::shared_ptr<const connect_token_verification_t::reservation_t>;

    session_connect_tokens_t (std::shared_ptr<connect_token_verification_t> verification,
                              std::stop_token closed);

    // An engaged optional authorizes bind and names the authentication it runs under.
    std::optional<reservation_t> authorize_bind () const;
    // False when the authentication that started the bind has failed: the caller must undo it.
    bool bound (const reservation_t &reservation);

    // Lets the token of a failed authentication be used again, after its binds are undone.
    void release ();

    // True until the verified token binds an Actor. Unreliable messages are dropped in both
    // directions until then. A later unbind does not undo it: the token belongs to the
    // connection, and only a failed authentication takes it back.
    bool awaiting_bind () const noexcept
    {
        const auto phase = _phase.load (std::memory_order_acquire);
        return phase == phase_t::unverified || phase == phase_t::reserved;
    }

  private:
    friend class connect_token_authentication_t;
    struct release_on_close_t
    {
        session_connect_tokens_t *session;
        void operator() () const;
    };

    bool finish_locked (bool succeeded);
    void release_locked ();

    std::shared_ptr<connect_token_verification_t> _verification;
    std::stop_token _closed;
    // Set from a successful verification on. The unverified phase keeps it only until the binds
    // of the failed authentication are undone.
    reservation_t _reservation;
    enum class phase_t
    {
        unverified,
        reserved,
        bound,
        authenticated
    };
    // Written under the consumption record mutex; awaiting_bind reads it without that lock.
    std::atomic<phase_t> _phase{phase_t::unverified};
    std::stop_callback<release_on_close_t> _on_close;
};

class connect_token_authentication_t
{
  public:
    explicit connect_token_authentication_t (std::shared_ptr<session_connect_tokens_t> session) :
        _session (std::move (session))
    {
    }

    std::optional<connect_token_claims_t> try_verify (std::span<const std::uint8_t> token,
                                                      std::uint64_t client_id);
    // True after a failed authentication: the caller undoes its binds and then calls release, so
    // the token cannot bind on another connection while this one still holds the Actor.
    bool finish (bool succeeded);
    void release () { _session->release (); }

  private:
    std::shared_ptr<session_connect_tokens_t> _session;
    bool _finished = false; // Protected by the consumption record mutex.
};

} // namespace zlink::framework::detail
