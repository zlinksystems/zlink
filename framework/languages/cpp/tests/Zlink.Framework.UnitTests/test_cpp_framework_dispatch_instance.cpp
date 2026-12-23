/* SPDX-License-Identifier: Elastic-2.0 */
#include <gtest/gtest.h>
#include <zlink/framework.hpp>
#include <zlink/json.hpp>
#include "runtime/channels/channel_packet_dispatcher.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/protocol/record_envelope.hpp"
#include <atomic>
#include <memory>
#include <optional>
#include <string>
#include <thread>

namespace
{
using namespace zlink::framework;
using runtime::messaging::message_kind_t;

struct observed_t
{
    serializer_registry_t *serializers = nullptr;
    int decoded_in_constructor = 0;
    int handled = 0;
    bool shared = false;
};

struct decoding_handler_t
{
    explicit decoding_handler_t (observed_t &observed) : observed (observed)
    {
        observed.decoded_in_constructor = detail::deserialize_typed_payload<int> (
          *observed.serializers, zlink::message_t::from (std::string ("1234567")), "");
    }
    int handle (const int &value) { return observed.handled = value; }

    observed_t &observed;
};

struct shared_handler_t : std::enable_shared_from_this<shared_handler_t>
{
    explicit shared_handler_t (observed_t &observed) : observed (observed) {}
    int handle (const int &value)
    {
        observed.shared = shared_from_this ().get () == this;
        return observed.handled = value;
    }

    observed_t &observed;
};

static_assert (detail::shared_from_this_instance<shared_handler_t>);
static_assert (!detail::shared_from_this_instance<decoding_handler_t>);

// Dispatches one request whose payload is `payload` of `wire`, and returns the kind of its reply.
template <typename Handler>
std::optional<message_kind_t> dispatch (observed_t &observed,
                                        const std::string &wire,
                                        detail::payload_slice_t payload,
                                        bool filtered)
{
    zlink_builder_t builder;
    builder.channel ("instance").enable_server ().bind ("inproc://dispatch-instance-unused");
    auto runtime = detail::channel_runtime_t::from (builder.message_bus ());
    detail::channel_packet_dispatcher_t dispatcher (runtime);
    serializer_registry_t serializers;
    runtime.bind_serializers (serializers);
    observed.serializers = &serializers;
    service_collection_t services;
    services.add_factory<observed_t> (
      [&observed] (service_provider_t &) {
          return std::shared_ptr<observed_t> (&observed, [] (observed_t *) {});
      },
      service_lifetime_t::singleton);
    auto provider = services.build_provider ();
    handler_registry_t handlers;
    handlers.on_request<Handler, int, int> ("instance", "", &Handler::handle,
                                            {.packet_name = "packet"});
    if (filtered)
        handlers.add_filter ([] (service_provider_t &, serializer_registry_t &,
                                 const handler_filter_context_t &,
                                 handler_next_t next) -> task_t<void> { co_await next (); });

    runtime::messaging::envelope_header_t header;
    header.kind = message_kind_t::request;
    header.channel_name = "instance";
    header.message_name = "packet";
    header.content_type = "application/json";
    header.correlation_id = "instance-1";
    std::optional<message_kind_t> reply;
    dispatcher.dispatch_client_server_message_in_handler (
      "instance", std::move (header), zlink::message_t::from (wire), provider, serializers,
      handlers, {}, {}, std::nullopt, std::nullopt, detail::service_scope_t::create (provider),
      nullptr,
      {&reply,
       [] (void *context, std::optional<zlink::routing_id_t> &&,
           std::optional<zlink::reply_token_t> &&,
           const result_t<runtime::messaging::message_parts_t> &result,
           const runtime::messaging::envelope_header_t &) {
           if (!result || result.value ().size () == 0)
               return;
           const auto record = runtime::protocol::decode_record (
             result.value ().items (), runtime::protocol::record_kind_t::channel);
           const auto decoded = runtime::messaging::envelope_codec_t{}.decode_header (
             runtime::messaging::message_parts_t (zlink::message_t::from (record.head),
                                                  zlink::message_t::from (record.payload)));
           if (decoded)
               *static_cast<std::optional<message_kind_t> *> (context) = decoded.value ().kind;
       }},
      std::chrono::system_clock::now (), payload);
    return reply;
}

// The payload position belongs to one message, not to the next decoding on the thread.
TEST (DispatchInstance, ConstructorMayDecodeAnotherMessage)
{
    for (const bool filtered : {false, true}) {
        SCOPED_TRACE (filtered ? "with a filter" : "without a filter");
        observed_t observed;
        EXPECT_EQ (message_kind_t::response,
                   dispatch<decoding_handler_t> (observed, "head:17!", {5, 2}, filtered));
        EXPECT_EQ (1234567, observed.decoded_in_constructor);
        EXPECT_EQ (17, observed.handled);
    }
}

TEST (DispatchInstance, PayloadOutsideItsMessageFailsTheRequest)
{
    for (const bool filtered : {false, true}) {
        for (const auto payload : {detail::payload_slice_t{5, 4}, detail::payload_slice_t{9, 0}}) {
            SCOPED_TRACE (std::to_string (payload.offset) + (filtered ? " with a filter" : ""));
            observed_t observed;
            EXPECT_EQ (message_kind_t::error,
                       dispatch<decoding_handler_t> (observed, "head:17!", payload, filtered));
            EXPECT_EQ (0, observed.handled);
        }
    }
}

TEST (DispatchInstance, SharedFromThisWorksInsideAHandler)
{
    observed_t observed;
    EXPECT_EQ (message_kind_t::response,
               dispatch<shared_handler_t> (observed, "17", {0, 2}, false));
    EXPECT_TRUE (observed.shared);
    EXPECT_EQ (17, observed.handled);
}

struct scoped_probe_t
{
    explicit scoped_probe_t (std::atomic<int> &destroyed) : destroyed (destroyed) {}
    ~scoped_probe_t () { ++destroyed; }
    std::atomic<int> &destroyed;
};

// Thread-local objects end in reverse order of construction, so an object older than the scope
// pool of its thread closes its scope after that pool is gone.
TEST (DispatchInstance, ScopeMayCloseAfterThePoolOfItsThread)
{
    std::atomic<int> destroyed{0};
    service_collection_t services;
    services.add_factory<scoped_probe_t> (
      [&destroyed] (service_provider_t &) { return std::make_shared<scoped_probe_t> (destroyed); },
      service_lifetime_t::scoped);
    auto provider = services.build_provider ();
    std::thread ([&provider] {
        thread_local std::optional<detail::service_scope_t> late;
        late.reset ();
        // The first scope creates the pool. The second one is still open when the pool ends.
        detail::service_scope_t::create (provider).close ();
        late.emplace (detail::service_scope_t::create (provider));
        (void) late->get_required<scoped_probe_t> ();
    }).join ();
    EXPECT_EQ (1, destroyed.load ());
}
}
