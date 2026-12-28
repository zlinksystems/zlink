/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/host/app_internal.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/listener_status_registry.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/dispatch/host_capacity_runtime.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/diagnostics/diagnostic_stderr.hpp"
#include "runtime/host/app_test_access.hpp"
#include "runtime/host/hosted_service_lifecycle.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/streams/stream_host_ingress.hpp"
#include "runtime/streams/stream_host_service.hpp"
#include "runtime/http/http_startup_test_probe.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/utils/poll_interval_wait.hpp"
#include <algorithm>
#include <atomic>
#include <csignal>
#include <cstdlib>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <typeinfo>

namespace zlink::framework::detail
{

void acquire_handler_invocation_executor_host ();
void shutdown_handler_invocation_executor (std::chrono::steady_clock::time_point deadline) noexcept;
void acquire_blocking_call_executor_host ();
void release_blocking_call_executor_host (std::chrono::steady_clock::time_point deadline) noexcept;

} // namespace zlink::framework::detail

namespace zlink::framework::observation_detail
{
void acquire_runtime_observation_executor_host ();
void release_runtime_observation_executor_host (
  std::chrono::steady_clock::time_point deadline) noexcept;
}

namespace zlink::framework::detail
{

runtime::hosted_service_lifecycle_t *lifecycle_of (hosted_service_t *service) noexcept
{
    return dynamic_cast<runtime::hosted_service_lifecycle_t *> (service);
}

app_state_t::app_state_t () :
    status_access (std::make_shared<app_state_access_t> ()),
    monitoring (std::make_shared<monitoring_runtime_state_t> ()),
    monitoring_builder (monitoring),
    listener_statuses (std::make_shared<runtime::listener_status_registry_t> ())
{
    status_access->state = this;
    monitoring->runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ();
    bind_zlink_monitoring (zlink, monitoring);
    monitoring->runtime_failures->bind_runtime_reporter (
      [state = std::weak_ptr (monitoring)] (std::exception_ptr failure) {
          if (auto monitoring = state.lock ())
              monitoring->diagnostics_logger.error (
                diagnostic_event_sink_t::exception_summary (failure).message);
      });
}
app_state_t::~app_state_t ()
{
    delays.stop_and_join ();
    wait_relocation_cleanup ();
    if (application_job_queue)
        application_job_queue->stop ();
    if (relocation_operation.worker.joinable ())
        relocation_operation.worker.join ();
    if (termination_operation.worker.joinable ())
        termination_operation.worker.join ();
    const char *trace_value = std::getenv ("ZLINK_CPP_HOST_STOP_TRACE");
    const bool trace_enabled = trace_value != nullptr && std::string_view (trace_value) != "0"
                               && std::string_view (trace_value) != "";
    if (trace_enabled) {
        submit_diagnostic_stderr ("zlink-cpp-host-stop stage=before-app-state-destroy-services");
    }
    release_executor_hosts ();
    hosted_services.clear ();
    {
        std::unique_lock lock (status_access->mutex);
        status_access->state = nullptr;
    }
    host_capacity.reset ();
    monitoring->runtime_failures->capture ([&] {
        // App owns the Core context. Retained service references must not
        // keep its transport running after the App scope has ended.
        if (auto context = zlink_builder_access_t::shared_core_context (zlink))
            context->term ();
    });
    if (trace_enabled) {
        submit_diagnostic_stderr ("zlink-cpp-host-stop stage=after-app-state-destroy-services");
    }
}

void app_state_t::start_hosted_services (service_provider_t &provider,
                                         std::vector<hosted_service_t *> &started)
{
    for (const auto &service : hosted_services) {
        service->start (provider).result ().value ();
        started.push_back (service.get ());
    }
}

// Location runtime §5 allows startup to finish before owner-bound publication.
task_t<void>
app_state_t::enter_serving_after_publication (std::shared_ptr<app_state_access_t> access,
                                              task_t<bool> published)
{
    const auto result = co_await runtime::await_result (std::move (published));
    if (!result) {
        std::shared_lock lock (access->mutex);
        if (auto *state = access->state)
            state->runtime_state.store (framework_runtime_state_t::error,
                                        std::memory_order_release);
        (void) result.value ();
    }
    if (result.value ()) {
        std::shared_lock lock (access->mutex);
        if (auto *state = access->state) {
            auto expected = framework_runtime_state_t::preparing;
            (void) state->runtime_state.compare_exchange_strong (
              expected, framework_runtime_state_t::serving, std::memory_order_acq_rel);
        }
    }
}

void app_state_t::close_framework_resources (service_provider_t &provider,
                                             bool shutdown_coroutine_executor) noexcept
{
    const auto &failures = monitoring->runtime_failures;
    failures->capture ([&] { channel_runtime_t::from (zlink.message_bus ()).shutdown (); });
    failures->capture ([&] { drain_zlink_builder_runtime (zlink); });
    if (shutdown_coroutine_executor) {
        failures->capture ([&] { runtime::shutdown_handler_coroutine_executor (); });
    }
    release_executor_hosts ();
    failures->capture ([&] { provider.close (); });
}

void app_state_t::acquire_shared_dispatch_executor_hosts ()
{
    try {
        acquire_handler_invocation_executor_host ();
        handler_invocation_executor_configured = true;
        acquire_blocking_call_executor_host ();
        blocking_call_executor_configured = true;
        observation_detail::acquire_runtime_observation_executor_host ();
        runtime_observation_executor_configured = true;
    }
    catch (...) {
        release_executor_hosts ();
        throw;
    }
}

void app_state_t::release_executor_hosts () noexcept
{
    const auto grace_deadline = std::chrono::steady_clock::now () + std::chrono::seconds (1);
    const auto deadline =
      std::min (delays.stop_deadline ().value_or (grace_deadline), grace_deadline);
    if (std::exchange (handler_invocation_executor_configured, false))
        shutdown_handler_invocation_executor (deadline);
    if (std::exchange (stream_dispatch_executor_configured, false))
        release_stream_dispatch_executor ();
    if (std::exchange (blocking_call_executor_configured, false))
        release_blocking_call_executor_host (deadline);
    if (std::exchange (runtime_observation_executor_configured, false))
        observation_detail::release_runtime_observation_executor_host (deadline);
}

void app_state_t::stop_hosted_services (const std::vector<hosted_service_t *> &started) noexcept
{
    monitoring->runtime_failures->bind_runtime_reporter ({});
    monitoring->runtime_failures->close_retained ();
    const char *trace_value = std::getenv ("ZLINK_CPP_HOST_STOP_TRACE");
    const bool trace_enabled = trace_value != nullptr && std::string_view (trace_value) != "0"
                               && std::string_view (trace_value) != "";
    const auto registration = trace_enabled && framework_options
                                ? dispatch_options_access_t::telemetry_registration (
                                    framework_options->configure_dispatch ())
                                : 0;
    auto stop_service = [trace_enabled, registration] (hosted_service_t *service) {
        if (trace_enabled) {
            format_diagnostic_stderr (
              [&] (std::ostream &line) {
                  line << "zlink-cpp-host-stop stage=before service=" << typeid (*service).name ();
              },
              registration);
        }
        service->stop ();
        if (trace_enabled) {
            format_diagnostic_stderr (
              [&] (std::ostream &line) {
                  line << "zlink-cpp-host-stop stage=after service=" << typeid (*service).name ();
              },
              registration);
        }
    };
    std::vector<hosted_service_t *> request_order (started.rbegin (), started.rend ());
    std::stable_sort (request_order.begin (), request_order.end (), [] (auto *left, auto *right) {
        const auto *left_lifecycle = lifecycle_of (left);
        const auto *right_lifecycle = lifecycle_of (right);
        const auto left_priority =
          left_lifecycle ? left_lifecycle->shutdown_request_priority () : 0;
        const auto right_priority =
          right_lifecycle ? right_lifecycle->shutdown_request_priority () : 0;
        return left_priority > right_priority;
    });
    for (auto *service : request_order)
        service->request_stop ();

    std::vector<hosted_service_t *> stop_order (started.rbegin (), started.rend ());
    std::stable_sort (stop_order.begin (), stop_order.end (), [] (auto *left, auto *right) {
        const auto *left_lifecycle = lifecycle_of (left);
        const auto *right_lifecycle = lifecycle_of (right);
        const auto left_priority = left_lifecycle ? left_lifecycle->shutdown_stop_priority () : 0;
        const auto right_priority =
          right_lifecycle ? right_lifecycle->shutdown_stop_priority () : 0;
        return left_priority > right_priority;
    });
    for (auto *service : stop_order)
        stop_service (service);
}

} // namespace zlink::framework::detail

namespace
{

static_assert (std::atomic<std::sig_atomic_t>::is_always_lock_free);
std::atomic<std::sig_atomic_t> g_stop_signal_requested{0};

void handle_process_signal (int) noexcept
{
    g_stop_signal_requested.store (1, std::memory_order_relaxed);
}

} // namespace

namespace zlink::framework
{

app_t::app_t () : _state (std::make_unique<detail::app_state_t> ())
{
    _state->services.add_factory<detail::delay_owner_t> (
      [owner = &_state->delays] (service_provider_t &) {
          return std::shared_ptr<detail::delay_owner_t> (owner, [] (auto *) noexcept {});
      },
      service_lifetime_t::singleton);
}

runtime::mesh_node_host_service_t *detail::app_test_access_t::mesh_host (app_t &app)
{
    for (const auto &service : app._state->hosted_services) {
        if (auto *mesh = dynamic_cast<runtime::mesh_node_host_service_t *> (service.get ()))
            return mesh;
    }
    return nullptr;
}

std::shared_ptr<runtime::application_job_queue_t>
detail::app_test_access_t::application_jobs (app_t &app)
{
    return app._state->application_job_queue;
}

task_t<bool> detail::app_test_access_t::startup_publication (app_t &app)
{
    return app._state->startup_publication ();
}

bool detail::app_test_access_t::telemetry_registered (const app_t &app) noexcept
{
    if (!app._state->framework_options)
        return false;
    const auto registration = dispatch_options_access_t::telemetry_registration (
      app._state->framework_options->configure_dispatch ());
    return registration && process_telemetry_registered_for_tests (registration);
}

const std::atomic_bool &detail::app_test_access_t::stop_requested (app_t &app)
{
    return app._state->stop_requested;
}

std::uint64_t detail::app_test_access_t::admission_queue_epoch (const app_t &app)
{
    for (const auto &service : app._state->hosted_services) {
        if (const auto *streams =
              dynamic_cast<const runtime::stream_host_service_t *> (service.get ())) {
            if (const auto queue = streams->_ingress->queue ()) {
                const std::lock_guard lock (queue->_mutex);
                return queue->_epoch;
            }
        }
    }
    return 0;
}

std::optional<std::string> detail::app_test_access_t::stream_endpoint (app_t &app,
                                                                       const std::string &name)
{
    const auto status = app._state->listener_statuses->find (listener_kind_t::stream, name);
    if (status && !status->endpoint.empty ())
        return status->endpoint;
    return {};
}

app_t::~app_t ()
{
    if (_state) {
        _state->delays.stop_and_join ();
        _state->wait_relocation_cleanup ();
    }
}

app_t::app_t (app_t &&) noexcept = default;

app_t &app_t::operator= (app_t &&) noexcept = default;

app_t app_t::create ()
{
    return {};
}

app_advanced_t::app_advanced_t (app_t &app) noexcept : _app (&app)
{
}

service_collection_t &app_advanced_t::services () noexcept
{
    return _app->_services ();
}

handler_registry_t &app_advanced_t::handlers () noexcept
{
    return _app->_handlers ();
}

zlink_builder_t &app_advanced_t::zlink () noexcept
{
    return _app->_zlink_builder ();
}

config_builder_t &app_t::config () noexcept
{
    return _state->config;
}

logging_builder_t &app_t::logging () noexcept
{
    return _state->logging;
}

monitoring_builder_t &app_t::monitoring () noexcept
{
    return _state->monitoring_builder;
}

app_t &app_t::set_message_flow_mode (message_flow_log_mode_t mode) noexcept
{
    auto operation = set_message_flow_mode_async (mode);
    (void) detail::task_result_access_t::read (operation);
    return *this;
}

task_t<void> app_t::set_message_flow_mode_async (message_flow_log_mode_t mode) noexcept
{
    // Note: before apply() this is overwritten by the configured mode (config seeds
    // at apply); the intended use is runtime toggling after the app is running.
    _state->message_flow_mode->store (mode, std::memory_order_relaxed);
    return task_t<void> (result_t<void>::success ());
}

message_flow_log_mode_t app_t::message_flow_mode () const noexcept
{
    return _state->message_flow_mode->load (std::memory_order_relaxed);
}

health_builder_t &app_t::health () noexcept
{
    return _state->health;
}

app_advanced_t app_t::advanced () noexcept
{
    return app_advanced_t (*this);
}

service_collection_t &app_t::_services () noexcept
{
    return _state->services;
}

handler_registry_t &app_t::_handlers () noexcept
{
    return _state->handlers;
}

zlink_builder_t &app_t::_zlink_builder () noexcept
{
    return _state->zlink;
}

serializer_registry_t &app_t::_serializers () noexcept
{
    return _state->serializers;
}

app_t &app_t::add_module (module_t &module)
{
    module.configure_services (_state->services);
    module.configure_zlink (_state->zlink);
    module.configure_handlers (_state->handlers);
    return *this;
}

app_t &app_t::add_hosted_service (std::unique_ptr<hosted_service_t> service)
{
    if (!service) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "hosted service must not be null");
    }
    if (auto *lifecycle = detail::lifecycle_of (service.get ()))
        lifecycle->bind_runtime_failures (_state->monitoring->runtime_failures);
    _state->hosted_services.push_back (std::move (service));
    return *this;
}

app_t &app_t::use_metric_provider (runtime::metric_provider_t provider)
{
    std::lock_guard lock (_state->termination_teardown_mutex);
    if (_state->run_started->load (std::memory_order_acquire))
        throw std::logic_error ("Metric provider must be configured before run");
    _state->monitoring->use_metric_provider (std::move (provider));
    _state->runtime_state.connect (_state->monitoring->metric_provider);
    return *this;
}

static int report_run_failure (detail::app_state_t &state, const std::string &message)
{
    state.runtime_state.store (framework_runtime_state_t::error, std::memory_order_release);
    // run() reports its final error on the caller after teardown.
    std::cerr << message << '\n';
    try {
        state.logging.create_logger ("zlink.framework.host").critical (message);
    }
    catch (const std::exception &logging_error) {
        std::cerr << "zlink application failure logging failed: " << logging_error.what () << '\n';
    }
    return 1;
}

int app_t::run (int argc, char **argv)
try {
    {
        std::lock_guard lock (_state->termination_teardown_mutex);
        _state->run_started->store (true, std::memory_order_release);
    }
    const completion_owner_t completion_owner;
    const auto completion_dispatcher = detail::borrow_completion_dispatcher ();
    std::optional<service_provider_t> provider;
    std::vector<hosted_service_t *> started;
    bool coroutine_executor_configured = false;
    task_t<void> startup_publication (result_t<void>::success ());
    std::exception_ptr startup_failure;
    try {
        _apply_zlink_framework ();
        _state->config.load_cli (argc, argv);
        detail::serializer_registry_access_t::freeze (_state->serializers);
        _state->handlers.bind_codecs (_state->serializers);
        _state->config.model ().set ("host.signal_handlers", "installed");
        g_stop_signal_requested.store (0, std::memory_order_relaxed);
        std::signal (SIGINT, handle_process_signal);
        std::signal (SIGTERM, handle_process_signal);
#ifdef _WIN32
        std::signal (SIGBREAK, handle_process_signal);
#endif

        if (_state->runtime_state.load (std::memory_order_acquire)
            == framework_runtime_state_t::stopped)
            return 0;

        provider.emplace (_state->services.build_provider ());
        bool stop_before_start = false;
        {
            std::lock_guard lock (_state->termination_teardown_mutex);
            if (_state->runtime_state.load (std::memory_order_acquire)
                == framework_runtime_state_t::stopped)
                return 0;
            if (_state->stop_requested.load (std::memory_order_acquire)) {
                stop_before_start = true;
            } else {
                _state->teardown.expect_locked ();
            }
        }
        if (!stop_before_start) {
            runtime::install_host_context_hooks ();
            runtime::configure_handler_coroutine_executor (
              _state->framework_options ? _state->framework_options->handler_coroutine_workers ()
                                        : 0,
              completion_dispatcher);
            coroutine_executor_configured = true;
            _state->start_hosted_services (*provider, started);
            startup_publication = detail::app_state_t::enter_serving_after_publication (
              _state->status_access, _state->startup_publication ());
            while (!_state->stop_requested.load (std::memory_order_acquire)) {
                if (startup_publication.await_ready () && !startup_publication.result ()) {
                    std::unique_lock lock (_state->termination_operation.mutex);
                    if (!_state->termination_operation.started) {
                        lock.unlock ();
                        (void) shutdown ();
                    }
                }
                _state->delays.reap_completed ();
                if (g_stop_signal_requested.load (std::memory_order_relaxed) != 0) {
                    g_stop_signal_requested.store (0, std::memory_order_relaxed);
                    (void) shutdown ();
                }
                zlink::framework::runtime::wait_poll_interval (std::chrono::milliseconds (1));
            }
        }
    }
    catch (...) {
        startup_failure = std::current_exception ();
        _state->runtime_state.store (framework_runtime_state_t::error, std::memory_order_release);
    }

    // Reserve the shared termination operation before releasing any resources.
    // A concurrent shutdown either joins this teardown or already owns its worker.
    auto &termination = _state->termination_operation;
    bool shutdown_owns_teardown;
    {
        std::lock_guard lock (termination.mutex);
        shutdown_owns_teardown = termination.started;
        termination.started = true;
    }
    // The shutdown owner can still be inside begin_drain, before worker creation.
    if (shutdown_owns_teardown) {
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
        runtime::probe_http_startup (runtime::http_startup_event_t::waiting_for_shutdown);
#endif
        std::unique_lock lock (_state->termination_teardown_mutex);
        _state->termination_teardown_changed.wait (
          lock, [&] { return _state->stop_requested.load (std::memory_order_acquire); });
    }
    if (provider) {
        _state->monitoring->runtime_failures->capture ([&] {
            if (auto gateway = provider->get<detail::actor_gateway_runtime_t> ())
                gateway->get ().stop_bound_session_sends ();
        });
    }
    _state->delays.stop_and_join ();
    _state->wait_relocation_cleanup ();
    if (startup_failure) {
        // A failed start gives peers no linger time, even if a concurrent
        // shutdown already recorded a drain deadline (01-stream-session.ko.md#close-linger).
        for (auto *service : started) {
            if (auto *lifecycle = detail::lifecycle_of (service))
                lifecycle->force_close_sessions ();
        }
    }
    _state->stop_hosted_services (started);
    if (provider)
        _state->close_framework_resources (*provider, coroutine_executor_configured);
    _state->teardown.end ();
    std::exception_ptr store_release_failure;
    std::thread worker;
    if (shutdown_owns_teardown) {
        std::lock_guard lock (termination.mutex);
        worker = std::move (termination.worker);
    }
    if (worker.joinable ()) {
        worker.join ();
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
        runtime::probe_http_startup (runtime::http_startup_event_t::shutdown_worker_joined);
#endif
    } else {
        store_release_failure = _state->finish_host_termination (shutdown_owns_teardown);
    }
    _state->monitoring->runtime_failures->release_runtime_diagnostic_reporter ();
    if (store_release_failure)
        std::rethrow_exception (store_release_failure);
    if (startup_failure)
        std::rethrow_exception (startup_failure);
    if (startup_publication.await_ready ())
        startup_publication.result ().value ();
    _state->runtime_state.store (framework_runtime_state_t::stopped, std::memory_order_release);
    _state->monitoring->runtime_failures->rethrow_if_failed ();
    return 0;
}
catch (const std::exception &error) {
    return report_run_failure (*_state, std::string ("zlink application failed: ") + error.what ());
}
catch (...) {
    return report_run_failure (*_state, "zlink application failed with an unknown exception");
}

bool app_t::is_ready () const noexcept
{
    return runtime_state () == framework_runtime_state_t::serving;
}

framework_runtime_state_t app_t::runtime_state () const noexcept
{
    return _state->runtime_state.load (std::memory_order_acquire);
}

bool detail::app_state_t::signal_host_stop () noexcept
{
    bool running;
    {
        std::lock_guard lock (termination_teardown_mutex);
        stop_requested.store (true, std::memory_order_release);
        running = run_started->load (std::memory_order_acquire);
    }
    termination_teardown_changed.notify_all ();
    return running;
}

std::exception_ptr detail::app_state_t::finish_host_termination (bool shutdown_failed)
{
    if (shutdown_failed)
        delays.finish_shutdown_deadline ();
    const auto failure = release_termination_stores ();
    complete_termination (
      shutdown_failed || failure
        ? termination_result_t{termination_outcome_t::force_stopped,
                               termination_reason_t::teardown_failed}
        : termination_result_t{termination_outcome_t::stopped, termination_reason_t::none});
    return failure;
}

void app_t::stop () noexcept
{
    try {
        (void) shutdown ();
    }
    catch (...) {
        _state->delays.request_stop ();
        _state->signal_host_stop ();
    }
}

void app_t::request_stop () noexcept
{
    stop ();
}

} // namespace zlink::framework
