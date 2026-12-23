/* SPDX-License-Identifier: Elastic-2.0 */
#include "stream_connect_token_fixture.hpp"
#include "actor_maintenance_join_observations.hpp"
#include "metric_test_reader.hpp"
#include "telemetry_observation.hpp"
#include <zlink_udp_issuer.h>

#include <cstring>
#include <iostream>
#include <thread>

using namespace zlink::framework;

namespace zlink::framework::test::stream_connect_tokens
{

void validation ()
{
    // Core issuer accepts 1–60 seconds (core/connect-token/include/zlink_udp_issuer.h:30,45–48;
    // core/doc/spec/core/socket/08-stream.ko.md:142–145 identifies the owning UDP spec).
    constexpr auto max_lifetime = ZLINK_UDP_TOKEN_LIFETIME_MAX_SECONDS;
    const std::uint8_t issuer_key[ZLINK_UDP_TOKEN_KEY_BYTES]{1};
    const char *issuer_address = spot_address;
    std::uint8_t issued_token[ZLINK_UDP_CONNECT_TOKEN_BYTES];
    std::size_t issued_size = 0;
    const auto issue_with_lifetime = [&] (std::uint32_t lifetime) {
        return zlink_udp_issue_connect_token (protocol_id, client_id, &issuer_address, 1, nullptr,
                                              0, lifetime, issuer_key, sizeof issuer_key,
                                              issued_token, sizeof issued_token, &issued_size);
    };
    require (issue_with_lifetime (max_lifetime) == ZLINK_UDP_ISSUE_OK
               && issued_size == sizeof issued_token,
             "issuer accepts the maximum lifetime");
    require (issue_with_lifetime (max_lifetime + 1) == ZLINK_UDP_ISSUE_INVALID_ARGUMENT
               && issued_size == 0,
             "issuer rejects a lifetime above the maximum");

    const auto foreign_key = issue (3);
    const auto foreign_spot = issue (1, other_spot);
    const auto expired = issue (1, spot_address, -2s, 1);
    const auto expiry =
      std::chrono::floor<std::chrono::seconds> (std::chrono::system_clock::now ()) + 2s;
    std::this_thread::sleep_until (expiry);

    {
        fixture_t disabled (false);
        auto stream = disabled.open ();
        const auto current = issue ();
        session_t session;
        session.handle = [&] (stream_t &active, const session_message_context_t &,
                              const message_t &) -> task_t<void> {
            require (!active.connect_tokens ().try_verify (current, client_id),
                     "unconfigured verification returned empty");
            co_return;
        };
        disabled.dispatch (stream, session).result ().value ();
    }

    metric_test::provider_t metrics;
    logging_builder_t logs;
    logs.set_min_level (log_level_t::info);
    fixture_t fixture (true, logs.create_logger ("token-validation"));
    auto stream = fixture.open ();
    const auto current = issue ();
    const auto previous = issue (2);
    const auto too_old = issue (1, spot_address, -6s);
    // The issuer caps lifetime at 60 s; issuing 2 s in the past gives an observed lifetime of 62 s.
    const auto too_long = issue (1, spot_address, -2s, ZLINK_UDP_TOKEN_LIFETIME_MAX_SECONDS);
    const auto future = issue (1, spot_address, 10s);
    require (!stream.connect_tokens ().try_verify (current, client_id),
             "verification outside dispatch returned empty");

    session_t session;
    session.handle = [&] (stream_t &active, const session_message_context_t &,
                          const message_t &) -> task_t<void> {
        require (!active.connect_tokens ().try_verify (current, client_id),
                 "verification in a non-authentication dispatch returned empty");
        co_return;
    };
    fixture.dispatch (stream, session, false).result ().value ();

    std::optional<connect_tokens_t> retained;
    session.handle = [&] (stream_t &active, const session_message_context_t &,
                          const message_t &) -> task_t<void> {
        auto tokens = active.connect_tokens ();
        require (!tokens.try_verify (foreign_key, client_id), "wrong key rejected");
        require (!tokens.try_verify (current, client_id + 1), "wrong client rejected");
        require (!tokens.try_verify (foreign_spot, client_id), "wrong Spot rejected");
        require (!tokens.try_verify (expired, client_id), "expired token rejected");
        require (!tokens.try_verify (too_old, client_id),
                 "token issued before startup allowance rejected");
        require (!tokens.try_verify (too_long, client_id), "token lifetime above limit rejected");
        require (!tokens.try_verify (future, client_id),
                 "token issued beyond future allowance rejected");
        const auto claims = tokens.try_verify (current, client_id);
        require (claims && claims->client_id == client_id && claims->spot_address == spot_address
                   && claims->issued_at <= std::chrono::system_clock::now ()
                   && claims->application_data == std::vector<std::uint8_t>{0x12, 0x34, 0x56},
                 "current key accepted with authenticated claims");
        require (!tokens.try_verify (previous, client_id), "second verification rejected");
        retained.emplace (tokens);
        co_return;
    };
    fixture.dispatch (stream, session).result ().value ();
    require (!retained->try_verify (current, client_id), "retained dispatch verifier expired");

    session.handle = [&] (stream_t &active, const session_message_context_t &,
                          const message_t &) -> task_t<void> {
        require (active.connect_tokens ().try_verify (previous, client_id).has_value (),
                 "previous key accepted");
        co_return;
    };
    fixture.dispatch (stream, session).result ().value ();

    std::map<std::string, int> counts;
    for (const auto &point : metrics.collect_fields ()) {
        if (point.at ("name") != "zlink.stream.connect_token.validations")
            continue;
        require (point.at ("unit") == "{validation}" && point.at ("instrument_kind") == "counter",
                 "validation metric has the expected kind and unit");
        counts[point.at ("result")] += std::stoi (point.at ("value"));
    }
    const std::map<std::string, int> expected{{"accepted", 2},
                                              {"invalid_or_expired", 5},
                                              {"wrong_client", 1},
                                              {"wrong_server", 1},
                                              {"spent", 1}};
    require (counts == expected, "metric recorded the five validation results");
    constexpr auto log_failure = "operational log recorded the five validation results";
    try {
        acknowledge_delivery (std::chrono::steady_clock::now ()
                              + actor_maintenance_join::wait_budget);
    }
    catch (const std::runtime_error &) {
        require (false, log_failure);
    }
    counts.clear ();
    for (const auto &record : logs.captured_records ()) {
        if (record.message != "STREAM connect token validation")
            continue;
        const auto result = std::ranges::find (record.fields, "result", &log_field_t::key);
        const auto node = std::ranges::find (record.fields, "node", &log_field_t::key);
        if (record.fields.size () != 2 || result == record.fields.end ()
            || node == record.fields.end () || node->value != node_name)
            throw std::runtime_error ("Invalid validation log fields");
        ++counts[result->value];
    }
    require (counts == expected, log_failure);
    for (const auto &[result, count] : counts)
        std::cout << "validation result=" << result << " count=" << count << '\n';
}

void sealed_identity_case (std::size_t offset, std::string_view rejection)
{
    fixture_t fixture;
    const auto actor = fixture.actor ();
    auto first = fixture.open ();
    auto second = fixture.open ();
    const auto token = issue ();
    auto altered = token;
    altered[offset] ^= 0x01;
    session_t session;
    session.handle = [&] (stream_t &active, const session_message_context_t &,
                          const message_t &) -> task_t<void> {
        require (active.connect_tokens ().try_verify (token, client_id).has_value (),
                 "original token accepted");
        co_await active.actors ().bind_or_get (actor).async ();
    };
    fixture.dispatch (first, session).result ().value ();
    session.handle = [&] (stream_t &active, const session_message_context_t &,
                          const message_t &) -> task_t<void> {
        require (!active.connect_tokens ().try_verify (altered, client_id), rejection);
        co_return;
    };
    fixture.dispatch (second, session).result ().value ();
}

void sealed_identity ()
{
    // Only token[37..1085) is authenticated; edits to public bytes must not escape the spent check.
    metric_test::provider_t metrics;
    for (const std::size_t offset : {21, 1085, 1164, 2047})
        sealed_identity_case (offset, "public byte change rejected");
    sealed_identity_case (61, "sealed byte change rejected");
    std::map<std::string, int> counts;
    for (const auto &point : metrics.collect_fields ()) {
        if (point.at ("name") == "zlink.stream.connect_token.validations")
            counts[point.at ("result")] += std::stoi (point.at ("value"));
    }
    const std::map<std::string, int> expected{
      {"accepted", 5}, {"spent", 4}, {"invalid_or_expired", 1}};
    require (counts == expected, "public byte edits are spent and sealed byte edit is invalid");
    for (const auto &[result, count] : counts)
        std::cout << "sealed_identity result=" << result << " count=" << count << '\n';
}

} // namespace zlink::framework::test::stream_connect_tokens

int main (int argc, char **argv)
{
    using namespace zlink::framework::test::stream_connect_tokens;
    completion_owner_t completion_owner;
    try {
        if (argc == 2 && std::strcmp (argv[1], "validation") == 0)
            validation ();
        else if (argc == 2 && std::strcmp (argv[1], "sealed_identity") == 0)
            sealed_identity ();
        else if (argc == 2 && std::strcmp (argv[1], "completion") == 0)
            completion ();
        else if (argc == 2 && std::strcmp (argv[1], "configuration") == 0)
            configuration ();
        else if (argc == 2 && std::strcmp (argv[1], "tls") == 0)
            wire (true);
        else if (argc == 2 && std::strcmp (argv[1], "websocket") == 0)
            wire (false);
        else if (argc == 2 && std::strcmp (argv[1], "unreliable_before_bind") == 0)
            unreliable_before_bind (true);
        else if (argc == 2 && std::strcmp (argv[1], "unreliable_without_verification") == 0)
            unreliable_before_bind (false);
        else if (argc == 2 && std::strcmp (argv[1], "shared_record") == 0)
            shared_record ();
        else if (argc == 2 && std::strcmp (argv[1], "shared_record_committed") == 0)
            shared_record_committed ();
        else if (argc == 2 && std::strcmp (argv[1], "quic_shared_record") == 0)
            shared_record_committed (true);
#ifdef ZLINK_FRAMEWORK_STREAM_QUIC_TESTS
        else if (argc == 3 && std::strcmp (argv[1], "reliable_replay") == 0)
            reliable_replay (argv[2], false);
        else if (argc == 3 && std::strcmp (argv[1], "primary_replay") == 0)
            reliable_replay (argv[2], true);
        else if (argc == 3 && std::strcmp (argv[1], "reliable_after_close") == 0)
            after_close (argv[2], false);
        else if (argc == 3 && std::strcmp (argv[1], "primary_after_close") == 0)
            after_close (argv[2], true);
        else if (argc == 2 && std::strcmp (argv[1], "tls_contract") == 0)
            tls_contract ();
        else if (argc == 2 && std::strcmp (argv[1], "token_size") == 0)
            token_size ();
        else if (argc == 2 && std::strcmp (argv[1], "kind6_reliable") == 0)
            quic_kind6 (false);
        else if (argc == 2 && std::strcmp (argv[1], "kind6_datagram") == 0)
            quic_kind6 (true);
        else if (argc == 2 && std::strcmp (argv[1], "datagram_contract") == 0)
            quic_datagram_contract ();
#endif
        else if (argc == 6 && std::strcmp (argv[1], "quic_login") == 0)
            quic_login (argv[2], argv[3], argv[4], argv[5]);
        else
            return 2;
    }
    catch (const std::exception &error) {
        std::cerr << "failed: " << error.what () << '\n';
        return 1;
    }
}
