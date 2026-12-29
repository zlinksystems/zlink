/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/utils/available_processor_count.hpp"

#include <zlink/framework.hpp>
#include "runtime/handlers/handler_registry_runtime.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/dispatch/offload_executor.hpp"

#include <chrono>
#include <future>
#include <coroutine>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>

namespace
{

struct registry_request_t
{
    int value{};
};

struct registry_reply_t
{
    int value{};
};

struct command_t
{
    static constexpr const char *packet_name = "Command";
    int value{};
};

struct registry_event_t
{
    int value{};
};

struct async_request_t
{
    int value{};
};

struct delayed_request_t
{
    int value{};
};

struct handler_state_t
{
    int last_request = 0;
    int last_command = 0;
    int last_event = 0;
    std::string last_context_mesh;
    std::string last_context_channel;
    std::string last_context_packet;
    std::string last_context_content_type;
    std::string last_context_correlation;
    std::string last_context_trace;
    std::size_t last_context_metadata_size = 0;
    std::string last_context_topic;
    std::string last_context_source;
    std::thread::id last_thread;
};

class handler_t
{
  public:
    explicit handler_t (handler_state_t &state) : state (state) {}

    registry_reply_t get_reply (const registry_request_t &request)
    {
        state.last_thread = std::this_thread::get_id ();
        state.last_request = request.value;
        return {request.value + 1};
    }

    registry_reply_t get_context_reply (const registry_request_t &request,
                                        const zlink::framework::message_context_t &context)
    {
        state.last_thread = std::this_thread::get_id ();
        state.last_request = request.value;
        capture_context (context);
        return {request.value + 2};
    }

    void on_command (const command_t &command)
    {
        state.last_thread = std::this_thread::get_id ();
        state.last_command = command.value;
    }

    void on_context_command (const command_t &command,
                             const zlink::framework::message_context_t &context)
    {
        state.last_thread = std::this_thread::get_id ();
        state.last_command = command.value;
        capture_context (context);
    }

    zlink::framework::task_t<void> on_event (const registry_event_t &event)
    {
        state.last_thread = std::this_thread::get_id ();
        state.last_event = event.value;
        co_return;
    }

    zlink::framework::task_t<void>
    on_context_event (const registry_event_t &event,
                      const zlink::framework::publish_message_context_t &context)
    {
        state.last_thread = std::this_thread::get_id ();
        state.last_event = event.value;
        capture_context (context);
        state.last_context_topic = context.topic;
        state.last_context_source = context.source.value_or ("<none>");
        co_return;
    }

    zlink::framework::task_t<registry_reply_t> get_async_reply (const async_request_t &request)
    {
        state.last_thread = std::this_thread::get_id ();
        state.last_request = request.value;
        co_return registry_reply_t{request.value + 10};
    }

    zlink::framework::task_t<registry_reply_t> get_delayed_reply (const delayed_request_t &request)
    {
        state.last_thread = std::this_thread::get_id ();
        state.last_request = request.value;
        struct delay_awaiter_t
        {
            int value;
            bool await_ready () const noexcept { return false; }
            void await_suspend (std::coroutine_handle<> continuation) const
            {
                std::thread ([continuation] {
                    std::this_thread::sleep_for (std::chrono::milliseconds (5));
                    continuation.resume ();
                }).detach ();
            }
            registry_reply_t await_resume () const noexcept { return {value + 20}; }
        };
        co_return co_await delay_awaiter_t{request.value};
    }

    registry_reply_t throw_reply (const registry_request_t &)
    {
        state.last_thread = std::this_thread::get_id ();
        throw std::runtime_error ("boom");
    }

    void capture_context (const zlink::framework::message_context_t &context)
    {
        state.last_context_mesh = context.mesh_name.value_or ("<none>");
        state.last_context_channel = context.channel_name.value_or ("<none>");
        state.last_context_packet = context.packet_name;
        state.last_context_content_type = context.content_type.value_or ("<none>");
        state.last_context_correlation = context.correlation_id.value_or ("<none>");
        state.last_context_trace =
          std::string (context.metadata.find ("trace-id").value_or ("<none>"));
        state.last_context_metadata_size = context.metadata.values ().size ();
    }

    handler_state_t &state;
};

struct spot_actor_t
{
    int id = 0;
};

/// Exercises the Spot dispatch side of the unified MessageContext: the Spot packet member and the
/// Spot Actor member both take the universal context, and the Spot subscription member takes the
/// publish context.
struct dispatch_spot_t : public zlink::framework::spot_t<spot_actor_t>
{
    zlink::framework::spot_context_t &context () noexcept override { std::terminate (); }

    const zlink::framework::spot_context_t &context () const noexcept override
    {
        std::terminate ();
    }

    void configure () override {}

    zlink::framework::task_t<zlink::framework::spot_actor_join_result_t>
    on_actor_join (std::string_view, const zlink::framework::message_t &) override
    {
        co_return zlink::framework::spot_actor_join_result_t::accept ();
    }

    zlink::framework::task_t<void> on_actor_joined (spot_actor_t &) override { co_return; }

    zlink::framework::task_t<void> on_leave_actor (spot_actor_t &) override { co_return; }

    void on_packet (const zlink::framework::message_context_t &context,
                    const registry_request_t &request)
    {
        last_payload = request.value;
        capture (context);
    }

    void on_actor_packet (spot_actor_t &actor,
                          const zlink::framework::message_context_t &context,
                          const registry_request_t &request)
    {
        last_actor = actor.id;
        last_payload = request.value;
        capture (context);
    }

    void on_topic_event (const zlink::framework::publish_message_context_t &context,
                         const registry_event_t &event)
    {
        last_payload = event.value;
        capture (context);
        last_topic = context.topic;
        last_source = context.source.value_or ("<none>");
    }

    void capture (const zlink::framework::message_context_t &context)
    {
        last_mesh = context.mesh_name.value_or ("<none>");
        last_channel = context.channel_name.value_or ("<none>");
        last_packet = context.packet_name;
        last_content_type = context.content_type.value_or ("<none>");
        last_correlation = context.correlation_id.value_or ("<none>");
        last_trace = std::string (context.metadata.find ("trace-id").value_or ("<none>"));
    }

    int last_actor = 0;
    int last_payload = 0;
    std::string last_mesh;
    std::string last_channel;
    std::string last_packet;
    std::string last_content_type;
    std::string last_correlation;
    std::string last_trace;
    std::string last_topic;
    std::string last_source;
};

struct auditing_filter_state_t
{
    int before_count = 0;
    int after_count = 0;
    std::string last_packet_name;
    std::string last_context_channel;
    std::string last_context_packet;
    zlink::framework::handler_dispatch_kind_t last_dispatch_kind =
      zlink::framework::handler_dispatch_kind_t::channel_send;
};

class auditing_filter_t
{
  public:
    explicit auditing_filter_t (auditing_filter_state_t &state) : state (state) {}

    zlink::framework::task_t<void>
    invoke (const zlink::framework::handler_filter_context_t &context,
            zlink::framework::handler_next_t next)
    {
        ++state.before_count;
        state.last_packet_name = context.packet_name;
        state.last_context_channel = context.channel_name.value_or ("<none>");
        state.last_context_packet = context.packet_name;
        state.last_dispatch_kind = context.dispatch_kind;
        co_await next ();
        ++state.after_count;
        co_return;
    }

    auditing_filter_state_t &state;
};

struct short_circuit_filter_state_t
{
    int short_circuit_count = 0;
};

class short_circuit_filter_t
{
  public:
    explicit short_circuit_filter_t (short_circuit_filter_state_t &state) : state (state) {}

    zlink::framework::task_t<void>
    invoke (const zlink::framework::handler_filter_context_t &context,
            zlink::framework::handler_next_t next)
    {
        if (context.packet_name == "blocked" || context.packet_name == "blocked-send"
            || context.packet_name == "blocked-event") {
            ++state.short_circuit_count;
            co_return;
        }
        co_await next ();
        co_return;
    }

    short_circuit_filter_state_t &state;
};

struct duplicate_next_filter_state_t
{
    int duplicate_rejections = 0;
};

class duplicate_next_filter_t
{
  public:
    explicit duplicate_next_filter_t (duplicate_next_filter_state_t &state) : state (state) {}

    zlink::framework::task_t<void>
    invoke (const zlink::framework::handler_filter_context_t &context,
            zlink::framework::handler_next_t next)
    {
        if (context.packet_name != "duplicate") {
            co_await next ();
            co_return;
        }
        co_await next ();
        try {
            co_await next ();
        }
        catch (const zlink::framework::framework_exception_t &) {
            ++state.duplicate_rejections;
        }
        co_return;
    }

    duplicate_next_filter_state_t &state;
};

}

template <> struct zlink::json::dto_traits<registry_request_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &registry_request_t::value)};
};

template <> struct zlink::json::dto_traits<registry_reply_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &registry_reply_t::value)};
};

template <> struct zlink::json::dto_traits<command_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &command_t::value)};
};

template <> struct zlink::json::dto_traits<registry_event_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &registry_event_t::value)};
};

template <> struct zlink::json::dto_traits<async_request_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &async_request_t::value)};
};

template <> struct zlink::json::dto_traits<delayed_request_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &delayed_request_t::value)};
};

namespace
{

zlink::framework::task_t<registry_reply_t> delayed_reply_task (int value)
{
    struct delay_awaiter_t
    {
        int value;
        bool await_ready () const noexcept { return false; }
        void await_suspend (std::coroutine_handle<> continuation) const
        {
            std::thread ([continuation] {
                std::this_thread::sleep_for (std::chrono::milliseconds (5));
                continuation.resume ();
            }).detach ();
        }
        registry_reply_t await_resume () const noexcept { return {value}; }
    };
    co_return co_await delay_awaiter_t{value};
}

zlink::framework::task_t<int> await_shared_reply (zlink::framework::task_t<registry_reply_t> &task,
                                                  int offset)
{
    auto reply = co_await task;
    co_return reply.value + offset;
}

zlink::framework::task_t<int> timeout_task ()
{
    co_return zlink::framework::detail::boundary_failure<int> (
      zlink::framework::detail::boundary_error_t::timed_out, "timeout preserved");
}

zlink::framework::task_t<int> await_timeout_task ()
{
    auto task = timeout_task ();
    co_return co_await task;
}

struct filter_copy_probe_t
{
    explicit filter_copy_probe_t (int &copies) : copies (&copies) {}
    filter_copy_probe_t (const filter_copy_probe_t &other) : copies (other.copies) { ++*copies; }
    filter_copy_probe_t (filter_copy_probe_t &&) noexcept = default;

    zlink::framework::task_t<void> operator() (zlink::framework::service_provider_t &,
                                               zlink::framework::serializer_registry_t &,
                                               const zlink::framework::handler_filter_context_t &,
                                               zlink::framework::handler_next_t next) const
    {
        co_await next ();
    }
    int *copies;
};

bool verify_filter_snapshot_reuse (zlink::framework::service_provider_t &provider,
                                   zlink::framework::serializer_registry_t &serializers)
{
    using namespace zlink::framework;
    handler_registry_t registry;
    registry.on_request<handler_t, registry_request_t, registry_reply_t> (
      "game", "snapshot", &handler_t::get_reply, {.packet_name = "request"});
    int copies = 0;
    registry.add_filter (filter_copy_probe_t (copies));
    const auto registered_copies = copies;
    for (int i = 0; i < 2; ++i) {
        auto result = registry.invoke ("game", "snapshot", "request", provider, serializers,
                                       zlink::message_t::from (std::string (R"({"value":7})")));
        if (!result || result.value ().to_string () != R"({"value":8})")
            return false;
    }
    if (copies != registered_copies)
        return false;
    handler_registry_t no_filters;
    no_filters.on_request<handler_t, registry_request_t, registry_reply_t> (
      "game", "snapshot", &handler_t::get_reply, {.packet_name = "request"});
    detail::inbound_message_context_t inbound;
    inbound.before_application_handler = [] { throw std::runtime_error ("terminal failure"); };
    const auto failure =
      no_filters.invoke ("game", "snapshot", "request", provider, serializers,
                         zlink::message_t::from (std::string (R"({"value":7})")), inbound);
    if (failure || !failure.error ()
        || failure.error ()->kind () != framework_error_kind_t::internal_failure
        || std::string_view (failure.error ()->what ()) != "The request failed.")
        return false;
    const auto cause = detail::cause (*failure.error ());
    if (!cause)
        return false;
    try {
        std::rethrow_exception (cause);
    }
    catch (const std::runtime_error &error) {
        return std::string_view (error.what ()) == "terminal failure";
    }
    catch (...) {
        return false;
    }
}

} // namespace

// Spec 06 §10: every dispatch gets its own handler and filter instances and scoped
// dependencies, whatever lifetime the application registered for those types (#4145).
// Instances are identified by creation order, not address: a freed instance's memory
// can be reused by the next dispatch.
struct lifetime_probe_t
{
    int dependencies_created = 0;
    std::vector<int> handlers;
    std::vector<int> handler_dependencies;
    std::vector<int> filter_dependencies;
    int handlers_destroyed = 0;
    int filters_destroyed = 0;
    int dependencies_destroyed = 0;
};

class lifetime_dependency_t
{
  public:
    explicit lifetime_dependency_t (lifetime_probe_t &probe) :
        _probe (probe), _id (++probe.dependencies_created)
    {
    }
    ~lifetime_dependency_t () { ++_probe.dependencies_destroyed; }

    int id () const noexcept { return _id; }

  private:
    lifetime_probe_t &_probe;
    int _id;
};

class lifetime_handler_t
{
  public:
    lifetime_handler_t (lifetime_probe_t &probe, lifetime_dependency_t &dependency) : _probe (probe)
    {
        _probe.handlers.push_back (static_cast<int> (_probe.handlers.size ()) + 1);
        _probe.handler_dependencies.push_back (dependency.id ());
    }
    ~lifetime_handler_t () { ++_probe.handlers_destroyed; }

    registry_reply_t get_reply (const registry_request_t &request)
    {
        if (request.value == -1)
            throw std::runtime_error ("handler failure");
        if (request.value == -2)
            throw zlink::framework::detail::make_boundary_exception (
              zlink::framework::detail::boundary_error_t::shutdown, "dispatch cancelled");
        return registry_reply_t{request.value + 1};
    }

  private:
    lifetime_probe_t &_probe;
};

class lifetime_filter_t
{
  public:
    lifetime_filter_t (lifetime_probe_t &probe, lifetime_dependency_t &dependency) : _probe (probe)
    {
        _probe.filter_dependencies.push_back (dependency.id ());
    }
    ~lifetime_filter_t () { ++_probe.filters_destroyed; }

    zlink::framework::task_t<void>
    invoke (const zlink::framework::handler_filter_context_t &context,
            zlink::framework::handler_next_t next)
    {
        if (context.packet_name == "stopped")
            co_return;
        co_await next ();
    }

  private:
    lifetime_probe_t &_probe;
};

int verify_dispatch_instance_lifetime ()
{
    zlink::framework::service_collection_t services;
    services.add_singleton<lifetime_probe_t> (std::make_unique<lifetime_probe_t> ());
    services.add_scoped<lifetime_dependency_t, lifetime_probe_t> ();
    services.add_singleton<lifetime_handler_t, lifetime_probe_t, lifetime_dependency_t> ();
    services.add_singleton<lifetime_filter_t, lifetime_probe_t, lifetime_dependency_t> ();
    auto provider = services.build_provider ();
    auto &observed = provider.get_required<lifetime_probe_t> ();
    zlink::framework::serializer_registry_t serializers;
    zlink::framework::handler_registry_t handlers;
    for (const char *packet : {"ok", "failed", "cancelled", "stopped"}) {
        handlers.on_request<lifetime_handler_t, registry_request_t, registry_reply_t> (
          "lifetime", packet, &lifetime_handler_t::get_reply, {.packet_name = packet});
    }
    handlers.use_filter<lifetime_filter_t> ();

    const auto dispatch = [&] (const char *packet, int value) {
        auto scope = zlink::framework::detail::service_scope_t::create (provider);
        auto result = handlers.invoke (
          "lifetime", packet, packet, scope.provider (), serializers,
          zlink::message_t::from (std::string (R"({"value":)") + std::to_string (value) + "}"));
        scope.close ();
        return result;
    };
    const auto ok_first = dispatch ("ok", 1);
    const auto ok_second = dispatch ("ok", 2);
    if (!ok_first || !ok_second || observed.handlers.size () != 2
        || observed.handlers[0] == observed.handlers[1]) {
        return 1;
    }
    for (std::size_t i = 0; i < observed.handlers.size (); ++i) {
        if (observed.handler_dependencies[i] != observed.filter_dependencies[i])
            return 2;
    }
    if (observed.handler_dependencies[0] == observed.handler_dependencies[1])
        return 3;
    if (observed.handlers_destroyed != 2 || observed.filters_destroyed != 2
        || observed.dependencies_destroyed != 2) {
        return 4;
    }

    const auto failed = dispatch ("failed", -1);
    const auto cancelled = dispatch ("cancelled", -2);
    const auto stopped = dispatch ("stopped", 3);
    if (failed || cancelled || stopped
        || stopped.error_kind () != zlink::framework::framework_error_kind_t::rejected) {
        return 5;
    }
    // The stopped dispatch never reached the handler, so only four handlers were created.
    if (observed.handlers.size () != 4 || observed.handlers_destroyed != 4
        || observed.filters_destroyed != 5 || observed.dependencies_destroyed != 5) {
        return 6;
    }
    return 0;
}

int main (int, char **)
{
    zlink::framework::completion_owner_t completion_owner;
    if (const int lifetime = verify_dispatch_instance_lifetime (); lifetime != 0) {
        std::cerr << "dispatch instance lifetime check " << lifetime << " failed\n";
        return 200 + lifetime;
    }
#ifdef __linux__
    // Execution gate §10: call and filter counts must not allocate OS workers.
    const auto executor = zlink::framework::detail::handler_invocation_executor ();
    const auto worker_count = [] {
        return std::distance (std::filesystem::directory_iterator ("/proc/self/task"),
                              std::filesystem::directory_iterator{});
    };
    const auto workers_unchanged = [&] (auto before) { return worker_count () == before; };
    const auto workers_before = worker_count ();
    bool allocated_workers = false;
    {
        zlink::framework::actor_manager_t manager;
        auto create =
          manager.create (zlink::framework::actor_id_t ("worker-create"), "WorkerActor");
        auto get =
          manager.get_or_create (zlink::framework::actor_id_t ("worker-get"), "WorkerActor");
        if (!workers_unchanged (workers_before)) {
            std::cerr << "Actor create calls allocated OS workers\n";
            allocated_workers = true;
        }
    }
    zlink::framework::service_collection_t filter_services;
    filter_services.add_singleton<handler_state_t> ();
    auto filter_provider = filter_services.build_provider ();
    zlink::framework::serializer_registry_t filter_serializers;
    zlink::framework::handler_registry_t filter_registry;
    filter_registry.on_send<handler_t, command_t> ("game", "worker", &handler_t::on_command,
                                                   {.packet_name = "worker"});
    // Keep an earlier application job active so invocation submission cannot reuse it.
    auto worker_started = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    auto release_worker = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    const bool hold_worker = zlink::framework::runtime::available_processor_count () > 1;
    if (hold_worker) {
        executor->submit ([worker_started, release_worker] {
            worker_started->complete (zlink::framework::result_t<void>::success ());
            release_worker->task ().result ().value ();
        });
        worker_started->task ().result ().value ();
    }
    // Invocation submission may grow the shared pool. Measure only the filter chain,
    // while the earlier job and this invocation keep their workers active.
    const auto worker_filter =
      [&] (auto &, auto &, const auto &,
           zlink::framework::handler_next_t next) -> zlink::framework::task_t<void> {
        const auto filter_workers_before = worker_count ();
        co_await next ();
        if (!workers_unchanged (filter_workers_before))
            throw std::runtime_error ("Filter level allocated an OS worker");
    };
    filter_registry.add_filter (worker_filter).add_filter (worker_filter);
    auto filtered =
      filter_registry.invoke ("game", "worker", "worker", filter_provider, filter_serializers,
                              zlink::message_t::from (std::string (R"({"value":7})")));
    if (hold_worker) {
        release_worker->complete (zlink::framework::result_t<void>::success ());
    }
    if (!filtered) {
        std::cerr << filtered.error ()->what () << '\n';
        allocated_workers = true;
    }
    if (allocated_workers)
        return 150;
#endif
    zlink::framework::service_collection_t services;
    services.add_singleton<handler_state_t> ();
    services.add_singleton<auditing_filter_state_t> ();
    services.add_singleton<short_circuit_filter_state_t> ();
    services.add_singleton<duplicate_next_filter_state_t> ();
    auto provider = services.build_provider ();

    zlink::framework::serializer_registry_t serializers;

    zlink::framework::handler_registry_t handlers;
    int failure_events = 0;
    zlink::framework::framework_error_kind_t last_failure_kind =
      zlink::framework::framework_error_kind_t::internal_failure;
    handlers.observe_failures ([&failure_events, &last_failure_kind] (
                                 const zlink::framework::handler_failure_event_t &event) {
        ++failure_events;
        last_failure_kind = event.error_kind;
    });
    handlers.on_request<handler_t, registry_request_t, registry_reply_t> (
      "game", "move", &handler_t::get_reply, {.packet_name = "request"});
    handlers.on_request<handler_t, registry_request_t, registry_reply_t> (
      "game", "context-move", &handler_t::get_context_reply, {.packet_name = "context-request"});
    handlers.on_send<handler_t, command_t> ("game", "command", &handler_t::on_command,
                                            {.packet_name = "command"});
    handlers.on_send<handler_t, command_t> ("game", "context-command",
                                            &handler_t::on_context_command,
                                            {.packet_name = "context-command"});
    handlers.on_event<handler_t, registry_event_t> (
      "game", &handler_t::on_event,
      {.packet_name = "event", .execution = zlink::framework::handler_execution_t::offload});
    handlers.on_event<handler_t, registry_event_t> ("game", &handler_t::on_context_event,
                                                    {.packet_name = "context-event"});
    handlers.on_request<handler_t, async_request_t, registry_reply_t> (
      "game", "async", &handler_t::get_async_reply, {.packet_name = "async"});
    handlers.on_request<handler_t, delayed_request_t, registry_reply_t> (
      "game", "delayed", &handler_t::get_delayed_reply, {.packet_name = "delayed"});
    handlers.on_request<handler_t, registry_request_t, registry_reply_t> (
      "game", "throw", &handler_t::throw_reply, {.packet_name = "throw"});
    handlers.on_request<handler_t, registry_request_t, registry_reply_t> (
      "game", "blocked", &handler_t::get_reply, {.packet_name = "blocked"});
    handlers.on_request<handler_t, registry_request_t, registry_reply_t> (
      "game", "duplicate", &handler_t::get_reply, {.packet_name = "duplicate"});
    handlers.on_send<handler_t, command_t> ("game", "blocked-send", &handler_t::on_command,
                                            {.packet_name = "blocked-send"});
    handlers.on_event<handler_t, registry_event_t> ("game", &handler_t::on_event,
                                                    {.packet_name = "blocked-event"});
    handlers.use_filter<auditing_filter_t> ()
      .use_filter<short_circuit_filter_t> ()
      .use_filter<duplicate_next_filter_t> ();

    const auto *descriptor = handlers.find ("game", "move", "request");
    if (descriptor == nullptr || descriptor->topic != "move") {
        return 1;
    }
    if (handlers.find ("game", "other-topic", "request") != nullptr) {
        return 2;
    }

    auto request_result = handlers.invoke ("game", "move", "request", provider, serializers,
                                           zlink::message_t::from (std::string (R"({"value":7})")));
    if (!request_result
        || serializers.get<registry_reply_t> ()
               .deserialize (
                 zlink::framework::detail::encoded_payload_from_raw (request_result.value ()))
               .value
             != 8) {
        return 3;
    }
    if (provider.get_required<handler_state_t> ().last_thread == std::this_thread::get_id ()) {
        return 30;
    }
    auto &audit_filter = provider.get_required<auditing_filter_state_t> ();
    if (audit_filter.before_count != 1 || audit_filter.after_count != 1
        || audit_filter.last_packet_name != "request" || audit_filter.last_context_channel != "game"
        || audit_filter.last_context_packet != "request"
        || audit_filter.last_dispatch_kind
             != zlink::framework::handler_dispatch_kind_t::channel_request) {
        return 35;
    }

    auto blocked_result =
      handlers.invoke ("game", "blocked", "blocked", provider, serializers,
                       zlink::message_t::from (std::string (R"({"value":123})")));
    if (blocked_result
        || blocked_result.error_kind () != zlink::framework::framework_error_kind_t::rejected) {
        return 36;
    }
    if (provider.get_required<handler_state_t> ().last_request == 123
        || provider.get_required<short_circuit_filter_state_t> ().short_circuit_count != 1) {
        return 37;
    }
    if (audit_filter.before_count != 2 || audit_filter.after_count != 1
        || audit_filter.last_packet_name != "blocked") {
        return 38;
    }

    auto duplicate_result =
      handlers.invoke ("game", "duplicate", "duplicate", provider, serializers,
                       zlink::message_t::from (std::string (R"({"value":321})")));
    if (duplicate_result
        || duplicate_result.error_kind ()
             != zlink::framework::framework_error_kind_t::invalid_operation
        || provider.get_required<duplicate_next_filter_state_t> ().duplicate_rejections != 1
        || provider.get_required<handler_state_t> ().last_request != 321) {
        return 39;
    }

    provider.get_required<handler_state_t> ().last_command = 0;
    auto blocked_send =
      handlers.invoke ("game", "blocked-send", "blocked-send", provider, serializers,
                       zlink::message_t::from (std::string (R"({"value":41})")));
    if (!blocked_send || provider.get_required<handler_state_t> ().last_command != 0) {
        return 40;
    }

    provider.get_required<handler_state_t> ().last_event = 0;
    auto blocked_event =
      handlers.invoke ("game", "blocked-event", "blocked-event", provider, serializers,
                       zlink::message_t::from (std::string (R"({"value":51})")));
    if (!blocked_event || provider.get_required<handler_state_t> ().last_event != 0) {
        return 41;
    }
    auto isolated_event =
      handlers.invoke ("game", "event", "event", provider, serializers,
                       zlink::message_t::from (std::string (R"({"value":52})")));
    if (!isolated_event || provider.get_required<handler_state_t> ().last_event != 52
        || audit_filter.last_dispatch_kind
             != zlink::framework::handler_dispatch_kind_t::classic_fanout) {
        return 42;
    }

    zlink::framework::detail::inbound_message_context_t inbound;
    inbound.message.mesh_name = "rooms";
    inbound.message.content_type = "application/json";
    inbound.message.correlation_id = "corr-77";
    inbound.message.metadata = zlink::framework::message_metadata_t ({{"trace-id", "trace-abc"}});
    auto context_request_result =
      handlers.invoke ("game", "context-move", "context-request", provider, serializers,
                       zlink::message_t::from (std::string (R"({"value":8})")), inbound);
    auto &handler = provider.get_required<handler_state_t> ();
    if (!context_request_result
        || serializers.get<registry_reply_t> ()
               .deserialize (zlink::framework::detail::encoded_payload_from_raw (
                 context_request_result.value ()))
               .value
             != 10
        || handler.last_context_mesh != "rooms" || handler.last_context_channel != "game"
        || handler.last_context_packet != "context-request"
        || handler.last_context_content_type != "application/json"
        || handler.last_context_correlation != "corr-77"
        || handler.last_context_trace != "trace-abc" || handler.last_context_metadata_size != 1) {
        return 39;
    }

    auto send_result = handlers.invoke ("game", "command", "command", provider, serializers,
                                        zlink::message_t::from (std::string (R"({"value":9})")));
    if (!send_result || provider.get_required<handler_state_t> ().last_command != 9) {
        return 4;
    }

    auto context_send_result =
      handlers.invoke ("game", "context-command", "context-command", provider, serializers,
                       zlink::message_t::from (std::string (R"({"value":10})")), inbound);
    if (!context_send_result || handler.last_command != 10 || handler.last_context_mesh != "rooms"
        || handler.last_context_channel != "game"
        || handler.last_context_packet != "context-command"
        || handler.last_context_correlation != "corr-77"
        || handler.last_context_trace != "trace-abc") {
        return 40;
    }

    auto event_result = handlers.invoke ("game", "event", "event", provider, serializers,
                                         zlink::message_t::from (std::string (R"({"value":11})")));
    if (!event_result || provider.get_required<handler_state_t> ().last_event != 11) {
        return 5;
    }
    descriptor = handlers.find ("game", "event", "event");
    if (descriptor == nullptr
        || descriptor->execution != zlink::framework::handler_execution_t::offload) {
        return 6;
    }

    auto publish_inbound = inbound;
    publish_inbound.source = "node-a";
    publish_inbound.topic = "context-event";
    auto context_event_result =
      handlers.invoke ("game", "context-event", "context-event", provider, serializers,
                       zlink::message_t::from (std::string (R"({"value":12})")), publish_inbound);
    if (!context_event_result || handler.last_event != 12 || handler.last_context_mesh != "rooms"
        || handler.last_context_channel != "game" || handler.last_context_packet != "context-event"
        || handler.last_context_correlation != "corr-77"
        || handler.last_context_trace != "trace-abc"
        || handler.last_context_topic != "context-event"
        || handler.last_context_source != "node-a") {
        return 41;
    }

    constexpr const char *packet_event_name = "packet-event";
    zlink::framework::handler_registry_t packet_event_handlers;
    packet_event_handlers.on_event<handler_t, registry_event_t> (
      "game", &handler_t::on_event, {.packet_name = packet_event_name});
    auto packet_event_inbound = inbound;
    packet_event_inbound.topic = "received-topic";
    auto packet_event_result = packet_event_handlers.invoke (
      "game", "received-topic", packet_event_name, provider, serializers,
      zlink::message_t::from (std::string (R"({"value":21})")), packet_event_inbound);
    if (!packet_event_result || handler.last_event != 21) {
        return 43;
    }

    bool duplicate_event_failed = false;
    try {
        packet_event_handlers.on_event<handler_t, registry_event_t> (
          "game", &handler_t::on_event, {.packet_name = packet_event_name});
    }
    catch (const zlink::framework::framework_exception_t &error) {
        duplicate_event_failed =
          error.kind () == zlink::framework::framework_error_kind_t::protocol_error;
    }
    if (!duplicate_event_failed
        || packet_event_handlers.find ("game", "received-topic", packet_event_name) == nullptr
        || packet_event_handlers.find ("game", packet_event_name) == nullptr) {
        return 42;
    }

    packet_event_handlers.on_send<handler_t, command_t> (
      "game", "send-topic", &handler_t::on_command, {.packet_name = packet_event_name});
    auto same_packet_send_result =
      packet_event_handlers.invoke ("game", "send-topic", packet_event_name, provider, serializers,
                                    zlink::message_t::from (std::string (R"({"value":22})")));
    const auto *same_packet_send =
      packet_event_handlers.find ("game", "send-topic", packet_event_name);
    if (!same_packet_send_result || handler.last_command != 22 || handler.last_event != 21
        || same_packet_send == nullptr
        || same_packet_send->kind != zlink::framework::handler_kind_t::send) {
        return 44;
    }

    auto async_result = handlers.invoke ("game", "async", "async", provider, serializers,
                                         zlink::message_t::from (std::string (R"({"value":5})")));
    if (!async_result
        || serializers.get<registry_reply_t> ()
               .deserialize (
                 zlink::framework::detail::encoded_payload_from_raw (async_result.value ()))
               .value
             != 15) {
        return 7;
    }

    auto delayed_result = handlers.invoke ("game", "delayed", "delayed", provider, serializers,
                                           zlink::message_t::from (std::string (R"({"value":6})")));
    if (!delayed_result
        || serializers.get<registry_reply_t> ()
               .deserialize (
                 zlink::framework::detail::encoded_payload_from_raw (delayed_result.value ()))
               .value
             != 26) {
        return 31;
    }

    auto shared = delayed_reply_task (40);
    auto first_waiter = await_shared_reply (shared, 1);
    auto second_waiter = await_shared_reply (shared, 2);
    // Settle both waiters first: the second reads `shared` after the first resumes.
    const auto first_reply = first_waiter.result ();
    const auto second_reply = second_waiter.result ();
    if (first_reply.value () != 41 || second_reply.value () != 42) {
        return 32;
    }

    zlink::framework::task_completion_source_t<int> completion;
    auto first_complete_wins = completion.task ();
    int callback_count = 0;
    int callback_value = 0;
    std::promise<void> callback_delivered;
    auto delivered = callback_delivered.get_future ();
    zlink::framework::detail::observe_task_completion (
      first_complete_wins, [&callback_count, &callback_value,
                            &callback_delivered] (const zlink::framework::result_t<int> &result) {
          ++callback_count;
          callback_value = result.value ();
          callback_delivered.set_value ();
      });
    completion.complete (zlink::framework::result_t<int>::success (100));
    completion.complete (zlink::framework::result_t<int>::success (200));
    delivered.get ();
    if (first_complete_wins.result ().value () != 100 || callback_count != 1
        || callback_value != 100) {
        return 33;
    }

    auto preserved_failure = await_timeout_task ().result ();
    if (preserved_failure
        || (preserved_failure.error () != nullptr
            && zlink::framework::detail::boundary_state (*preserved_failure.error ())
                 != zlink::framework::detail::boundary_error_t::timed_out)) {
        return 34;
    }

    auto missing_result = handlers.invoke ("game", "missing", "request", provider, serializers,
                                           zlink::message_t::from (std::string (R"({"value":1})")));
    if (missing_result
        || missing_result.error_kind () != zlink::framework::framework_error_kind_t::not_found) {
        return 8;
    }

    auto decode_result = handlers.invoke ("game", "move", "request", provider, serializers,
                                          zlink::message_t::from (std::string ("bad")));
    if (decode_result
        || decode_result.error_kind ()
             != zlink::framework::framework_error_kind_t::protocol_error) {
        return 9;
    }
    if (failure_events != 3
        || last_failure_kind != zlink::framework::framework_error_kind_t::protocol_error) {
        return 10;
    }

    auto thrown_result = handlers.invoke ("game", "throw", "throw", provider, serializers,
                                          zlink::message_t::from (std::string (R"({"value":1})")));
    if (thrown_result
        || thrown_result.error_kind ()
             != zlink::framework::framework_error_kind_t::internal_failure) {
        return 11;
    }
    if (failure_events != 4
        || last_failure_kind != zlink::framework::framework_error_kind_t::internal_failure) {
        return 12;
    }

    zlink::framework::service_collection_t empty_services;
    auto empty_provider = empty_services.build_provider ();
    auto owner_result = handlers.invoke ("game", "move", "request", empty_provider, serializers,
                                         zlink::message_t::from (std::string (R"({"value":1})")));
    if (owner_result
        || owner_result.error_kind () != zlink::framework::framework_error_kind_t::not_found) {
        return 13;
    }
    if (failure_events != 5
        || last_failure_kind != zlink::framework::framework_error_kind_t::not_found) {
        return 14;
    }

    zlink::framework::detail::inbound_message_context_t mismatched_codec;
    mismatched_codec.message.content_type = "application/avro";
    provider.get_required<handler_state_t> ().last_command = 0;
    const auto mismatched_result =
      handlers.invoke ("game", "command", "command", provider, serializers,
                       zlink::message_t::from (std::string (R"({"value":91})")), mismatched_codec);
    if (mismatched_result
        || mismatched_result.error_kind ()
             != zlink::framework::framework_error_kind_t::protocol_error
        || provider.get_required<handler_state_t> ().last_command != 0 || failure_events != 6) {
        return 15;
    }

    zlink::framework::handler_registry_t default_handlers;
    default_handlers.on_send<handler_t, command_t> ("game", "default", &handler_t::on_command);
    if (default_handlers.find ("game", "default", command_t::packet_name) == nullptr) {
        return 16;
    }

    bool duplicate_failed = false;
    try {
        handlers.on_send<handler_t, command_t> ("game", "command", &handler_t::on_command,
                                                {.packet_name = "command"});
    }
    catch (const zlink::framework::framework_exception_t &error) {
        duplicate_failed =
          error.kind () == zlink::framework::framework_error_kind_t::protocol_error;
    }
    if (!duplicate_failed) {
        return 17;
    }

    zlink::framework::spot_handler_registry_t spot_handlers;
    spot_handlers.add_handler<&dispatch_spot_t::on_packet> ("spot-packet");
    bool missing_topic_failed = false;
    try {
        spot_handlers.add_subscribe<&dispatch_spot_t::on_topic_event> ("rooms", "");
    }
    catch (const zlink::framework::framework_exception_t &error) {
        missing_topic_failed =
          error.kind () == zlink::framework::framework_error_kind_t::invalid_operation
          && std::string (error.what ()).find ("SPOT subscription handler topic is required")
               != std::string::npos
          && std::string (error.what ()).find (typeid (dispatch_spot_t).name ())
               != std::string::npos;
    }
    if (!missing_topic_failed || spot_handlers.descriptors ().size () != 1) {
        return 47;
    }
    spot_handlers.add_subscribe<&dispatch_spot_t::on_topic_event> ("rooms", "spot-topic");
    try {
        spot_handlers.add_subscribe<&dispatch_spot_t::on_topic_event> ("rooms", "spot-topic");
        return 48;
    }
    catch (const zlink::framework::framework_exception_t &error) {
        if (error.kind () != zlink::framework::framework_error_kind_t::invalid_operation)
            return 49;
    }
    const auto registered_handlers = spot_handlers.descriptors ();
    if (registered_handlers.size () != 2
        || registered_handlers.back ().kind != zlink::framework::spot_handler_kind_t::subscription
        || registered_handlers.back ().topic != "spot-topic") {
        return 48;
    }
    spot_handlers.add_actor_send<&dispatch_spot_t::on_actor_packet> ("spot-actor-packet");

    zlink::framework::spot_inbound_message_t spot_inbound;
    spot_inbound.content_type = "application/json";
    spot_inbound.values = {{"$zlink.probe", "client"},
                           {"__zlink.actorHandoffSourceNode", "client"},
                           {"trace-id", "trace-spot"}};
    spot_inbound.mesh_name = "rooms";
    spot_inbound.correlation_id = "corr-spot";
    spot_inbound.source = "node-b";

    dispatch_spot_t spot;
    spot_actor_t spot_actor{42};
    auto spot_actor_result = spot_handlers.invoke_actor_packet (
      "spot-actor-packet", spot, spot_actor, provider, serializers,
      zlink::message_t::from (std::string (R"({"value":21})")), spot_inbound);
    if (!spot_actor_result || spot.last_actor != 42 || spot.last_payload != 21
        || spot.last_mesh != "rooms" || spot.last_channel != "<none>"
        || spot.last_packet != "spot-actor-packet" || spot.last_content_type != "application/json"
        || spot.last_correlation != "corr-spot" || spot.last_trace != "trace-spot") {
        return 43;
    }

    const auto projected_packet_context = spot_inbound.to_message_context ("spot-packet");
    if (projected_packet_context.mesh_name.value_or ("") != "rooms"
        || projected_packet_context.channel_name.has_value ()
        || projected_packet_context.packet_name != "spot-packet"
        || projected_packet_context.content_type.value_or ("") != "application/json"
        || projected_packet_context.correlation_id.value_or ("") != "corr-spot"
        || projected_packet_context.metadata.find ("trace-id").value_or ("") != "trace-spot") {
        return 44;
    }
    // Spec 05-message-model §6: Framework-reserved keys never reach the handler snapshot.
    if (projected_packet_context.metadata.find ("$zlink.probe").has_value ()
        || projected_packet_context.metadata.find ("__zlink.actorHandoffSourceNode").has_value ()) {
        return 151;
    }

    const auto projected_publish_context =
      spot_inbound.to_publish_context ("spot-event", "spot-topic");
    if (projected_publish_context.mesh_name.value_or ("") != "rooms"
        || projected_publish_context.packet_name != "spot-event"
        || projected_publish_context.correlation_id.value_or ("") != "corr-spot"
        || projected_publish_context.metadata.find ("trace-id").value_or ("") != "trace-spot"
        || projected_publish_context.topic != "spot-topic"
        || projected_publish_context.source.value_or ("") != "node-b") {
        return 45;
    }

    if (!verify_filter_snapshot_reuse (provider, serializers)) {
        return 46;
    }

    return 0;
}
