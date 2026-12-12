/* SPDX-License-Identifier: Elastic-2.0 */

#include <zlink/framework/contracts/configuration/logging.hpp>

#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/diagnostic_stderr.hpp"
#include "runtime/diagnostics/process_telemetry_delivery.hpp"
#include "runtime/execution/state_lane.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <ctime>
#include <deque>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <utility>

namespace zlink::framework::detail
{

namespace
{

constexpr std::array log_level_names{"trace", "debug", "info", "warn", "error", "critical", "off"};

struct queued_app_log_t
{
    log_record_t record;
    void (*failure) () noexcept;
};

struct log_sink_snapshot_t
{
    std::vector<logging_builder_t::sink_t> callbacks;
    std::vector<std::string> files;
    std::vector<rotating_file_options_t> rotations;
    bool console = false;
};

struct log_dispatch_options_t
{
    bool async = false;
    logging_async_options_t async_options{};
    log_sink_snapshot_t sinks;
};

thread_local bool on_async_log_worker = false;

} // namespace

const char *log_level_name (log_level_t level) noexcept
{
    const auto index = static_cast<std::size_t> (level);
    return log_level_names[index < log_level_names.size ()
                             ? index
                             : static_cast<std::size_t> (log_level_t::info)];
}

log_level_t parse_log_level (std::string level)
{
    std::transform (level.begin (), level.end (), level.begin (), [] (char ch) {
        return static_cast<char> (std::tolower (static_cast<unsigned char> (ch)));
    });
    if (level == "warning")
        return log_level_t::warn;
    for (std::size_t index = 0; index < log_level_names.size (); ++index) {
        if (level == log_level_names[index])
            return static_cast<log_level_t> (index);
    }
    return log_level_t::info;
}

struct logging_configuration_t
{
    ~logging_configuration_t ();

    void start_async_worker ();
    void enqueue_async (log_record_t record,
                        const logging_async_options_t &options,
                        void (*failure) () noexcept);
    void change_async_debug_count (const log_record_t &record, bool inserted);
    void insert_async_record (queued_app_log_t record);
    void remove_async_record (std::deque<queued_app_log_t>::iterator record);
    void async_worker_loop ();

    bool console_enabled = false;
    bool async_enabled = false;
    logging_backend_t backend = logging_backend_t::builtin;
    std::atomic<log_level_t> min_level{log_level_t::info};
    std::string level_name = log_level_name (log_level_t::info);
    logging_async_options_t async_options{};
    std::vector<std::string> file_paths;
    std::vector<rotating_file_options_t> rotating_options;
    std::vector<logging_builder_t::sink_t> callback_sinks;
    std::vector<std::string> provider_names;
    std::vector<log_record_t> captured_records;
    // The in-memory record buffer is a test/inspection aid; bounded by default so it
    // never grows without limit in production. capture_records=false disables it.
    bool capture_records = true;
    static constexpr std::size_t default_captured_record_limit = 4096;
    std::size_t max_captured_records = default_captured_record_limit;

    std::mutex async_mutex;
    std::condition_variable async_not_empty;
    std::condition_variable async_not_full;
    std::deque<queued_app_log_t> async_records;
    std::size_t async_debug_records = 0;
    std::thread async_worker;
    bool async_stopping = false;

    mutable runtime::state_lane_t lane;
};

class logging_state_t
{
  public:
    const std::shared_ptr<logging_configuration_t> configuration =
      std::make_shared<logging_configuration_t> ();
    const std::uint64_t registration = 0;
};

std::string format_record (const log_record_t &record)
{
    // A whole second cannot separate two hops of one request, so the timestamp
    // carries milliseconds. std::chrono::system_clock::to_time_t may round, which
    // would disagree with the millisecond remainder; floor the seconds instead.
    const auto since_epoch = record.timestamp.time_since_epoch ();
    const auto seconds = std::chrono::duration_cast<std::chrono::seconds> (since_epoch);
    const auto milliseconds =
      std::chrono::duration_cast<std::chrono::milliseconds> (since_epoch - seconds);
    const std::time_t time = static_cast<std::time_t> (seconds.count ());
    std::tm tm{};
#if defined(_WIN32)
    localtime_s (&tm, &time);
#else
    localtime_r (&time, &tm);
#endif
    std::ostringstream output;
    output << std::put_time (&tm, "%Y-%m-%dT%H:%M:%S") << '.' << std::setw (3) << std::setfill ('0')
           << milliseconds.count () << std::setfill (' ') << ' ' << log_level_name (record.level)
           << ' ' << record.category << " - " << record.message;
    for (const auto &field : record.fields) {
        output << ' ' << field.key << '=' << field.value;
    }
    return output.str ();
}

void ensure_parent_directory (const std::string &path) noexcept
{
    std::error_code ignored;
    const auto parent = std::filesystem::path (path).parent_path ();
    if (!parent.empty ()) {
        std::filesystem::create_directories (parent, ignored);
    }
}

void rotate_if_needed (const std::string &path, const rotating_file_options_t &options)
{
    if (options.max_file_size == 0 || options.max_files == 0 || !std::filesystem::exists (path)
        || std::filesystem::file_size (path) < options.max_file_size) {
        return;
    }

    for (std::size_t index = options.max_files; index > 0; --index) {
        const auto from = index == 1
                            ? std::filesystem::path (path)
                            : std::filesystem::path (path + "." + std::to_string (index - 1));
        const auto to = std::filesystem::path (path + "." + std::to_string (index));
        if (std::filesystem::exists (from)) {
            std::error_code ignored;
            std::filesystem::rename (from, to, ignored);
        }
    }
}

bool is_log_enabled (const std::shared_ptr<logging_state_t> &state, int level) noexcept
{
    if (!state)
        return false;
    const auto minimum = state->configuration->min_level.load (std::memory_order_relaxed);
    return minimum != log_level_t::off && level >= static_cast<int> (minimum);
}

void capture_log_record (logging_configuration_t &configuration, const log_record_t &record)
{
    if (!configuration.capture_records)
        return;
    // Keep the in-memory inspection buffer bounded without trimming it for
    // every record once it reaches capacity.
    if (configuration.max_captured_records > 0
        && configuration.captured_records.size () >= configuration.max_captured_records) {
        const auto keep = configuration.max_captured_records / 2;
        configuration.captured_records.erase (configuration.captured_records.begin (),
                                              configuration.captured_records.end ()
                                                - static_cast<std::ptrdiff_t> (keep));
    }
    configuration.captured_records.push_back (record);
}

void snapshot_log_sinks (logging_configuration_t &configuration, log_sink_snapshot_t &snapshot)
{
    snapshot.callbacks = configuration.callback_sinks;
    snapshot.files = configuration.file_paths;
    snapshot.rotations = configuration.rotating_options;
    snapshot.console = configuration.console_enabled;
}

void deliver_log_record (const log_record_t &record,
                         const log_sink_snapshot_t &snapshot,
                         void (*failure) () noexcept)
{
    const auto line =
      snapshot.console || !snapshot.files.empty () ? format_record (record) : std::string{};
    if (snapshot.console)
        std::clog << line << '\n';
    for (std::size_t i = 0; i < snapshot.files.size (); ++i) {
        if (i < snapshot.rotations.size ())
            rotate_if_needed (snapshot.files[i], snapshot.rotations[i]);
        std::ofstream output (snapshot.files[i], std::ios::app);
        output.exceptions (std::ios::failbit | std::ios::badbit);
        output << line << '\n';
        output.close ();
    }
    for (const auto &callback : snapshot.callbacks) {
        try {
            callback (record);
        }
        catch (...) {
            // A logging provider is an observation boundary. Its failure must
            // not escape into the dispatch or lifecycle owner.
            failure ();
        }
    }
}

void diagnostic_event_sink_t::write_log_record (logging_configuration_t &configuration,
                                                const log_record_t &record,
                                                void (*failure) () noexcept)
{
    log_sink_snapshot_t snapshot;
    configuration.lane
      .run ([&] {
          capture_log_record (configuration, record);
          snapshot_log_sinks (configuration, snapshot);
      })
      .get ();
    deliver_log_record (record, snapshot, failure);
}

logging_configuration_t::~logging_configuration_t ()
{
    {
        const std::lock_guard lock (async_mutex);
        async_stopping = true;
    }
    async_not_empty.notify_one ();
    if (async_worker.joinable ())
        async_worker.join ();
}

void logging_configuration_t::start_async_worker ()
{
    const std::lock_guard lock (async_mutex);
    if (!async_worker.joinable ())
        async_worker = std::thread ([this] { async_worker_loop (); });
}

void logging_configuration_t::enqueue_async (log_record_t record,
                                             const logging_async_options_t &options,
                                             void (*failure) () noexcept)
{
    std::unique_lock lock (async_mutex);
    const auto capacity = options.queue_capacity;
    if (options.overflow_policy == logging_overflow_policy_t::block && !on_async_log_worker) {
        async_not_full.wait (lock, [&] { return async_records.size () < capacity; });
    } else if (async_records.size () >= capacity) {
        if (options.overflow_policy == logging_overflow_policy_t::drop_debug) {
            if (async_debug_records > 0) {
                remove_async_record (std::find_if (async_records.begin (), async_records.end (),
                                                   [] (const queued_app_log_t &queued) {
                                                       return queued.record.level
                                                              <= log_level_t::debug;
                                                   }));
            } else if (record.level <= log_level_t::debug) {
                return;
            } else {
                remove_async_record (async_records.begin ());
            }
        } else {
            remove_async_record (async_records.begin ());
        }
    }
    insert_async_record ({std::move (record), failure});
    lock.unlock ();
    async_not_empty.notify_one ();
}

void logging_configuration_t::change_async_debug_count (const log_record_t &record, bool inserted)
{
    if (record.level <= log_level_t::debug)
        async_debug_records = inserted ? async_debug_records + 1 : async_debug_records - 1;
}

void logging_configuration_t::insert_async_record (queued_app_log_t record)
{
    change_async_debug_count (record.record, true);
    async_records.push_back (std::move (record));
}

void logging_configuration_t::remove_async_record (std::deque<queued_app_log_t>::iterator record)
{
    change_async_debug_count (record->record, false);
    async_records.erase (record);
}

void logging_configuration_t::async_worker_loop ()
{
    on_async_log_worker = true;
    for (;;) {
        queued_app_log_t queued;
        {
            std::unique_lock lock (async_mutex);
            async_not_empty.wait (lock, [&] { return async_stopping || !async_records.empty (); });
            if (async_records.empty ()) {
                if (async_stopping)
                    return;
                continue;
            }
            queued = std::move (async_records.front ());
            remove_async_record (async_records.begin ());
        }
        async_not_full.notify_one ();
        try {
            log_sink_snapshot_t snapshot;
            lane.run ([&] { snapshot_log_sinks (*this, snapshot); }).get ();
            deliver_log_record (queued.record, snapshot, queued.failure);
        }
        catch (...) {
            if (queued.failure)
                queued.failure ();
        }
    }
}

static log_record_t make_log_record (log_level_t level,
                                     const std::string &category,
                                     std::string message,
                                     std::vector<log_field_t> fields)
{
    return {level,
            category,
            std::move (message),
            std::move (fields),
            std::chrono::system_clock::now (),
            std::this_thread::get_id ()};
}

static void record_log_failure () noexcept
{
    telemetry_failure_count ().fetch_add (1, std::memory_order_relaxed);
}

void diagnostic_event_sink_t::bind_log_registration (logger_t<> &logger, std::uint64_t registration)
{
    if (logger._state)
        logger._state = std::make_shared<logging_state_t> (
          logging_state_t{logger._state->configuration, registration});
}

std::uint64_t diagnostic_event_sink_t::log_registration (const logger_t<> &logger) noexcept
{
    return logger._state ? logger._state->registration : 0;
}

void diagnostic_event_sink_t::log_application_failure (const logging_builder_t &logging,
                                                       std::string_view message) noexcept
{
    // run() catches after teardown on its caller; outside README.ko.md:33 processing resources.
    std::cerr << message << '\n';
    try {
        const auto logger = logging.create_logger ("zlink.framework.host");
        constexpr auto level = log_level_t::critical;
        if (logger.is_enabled (level))
            submit_application_failure_log (
              logger._state->configuration,
              make_log_record (level, logger.category (), std::string (message), {}));
    }
    catch (const std::exception &error) {
        format_diagnostic_stderr ([&] (std::ostream &line) {
            line << "zlink application failure logging failed: " << error.what ();
        });
    }
}

void diagnostic_event_sink_t::log_host_termination (const logger_t<> &logger,
                                                    std::string message,
                                                    std::vector<log_field_t> fields)
{
    constexpr auto level = log_level_t::info;
    if (logger.is_enabled (level))
        submit_process_telemetry_log (
          logger._state->configuration, logger._state->registration,
          make_log_record (level, logger.category (), std::move (message), std::move (fields)));
}

void emit_log (const std::shared_ptr<logging_state_t> &state,
               int level,
               const std::string &category,
               const std::string &message,
               std::vector<log_field_t> fields,
               void (*failure) () noexcept)
{
    if (!is_log_enabled (state, level))
        return;
    auto record =
      make_log_record (static_cast<log_level_t> (level), category, message, std::move (fields));
    if (state->registration)
        submit_process_telemetry_log (state->configuration, state->registration,
                                      std::move (record));
    else {
        auto dispatch = state->configuration->lane
                          .run ([&] {
                              log_dispatch_options_t options;
                              options.async = state->configuration->async_enabled;
                              options.async_options = state->configuration->async_options;
                              capture_log_record (*state->configuration, record);
                              if (!options.async)
                                  snapshot_log_sinks (*state->configuration, options.sinks);
                              return options;
                          })
                          .get ();
        if (dispatch.async) {
            state->configuration->enqueue_async (std::move (record), dispatch.async_options,
                                                 failure ? failure : record_log_failure);
            return;
        }
        deliver_log_record (record, dispatch.sinks, failure ? failure : record_log_failure);
    }
}

void diagnostic_event_sink_t::write_event_log (const logger_t<> &logger,
                                               log_level_t level,
                                               std::string message,
                                               std::vector<log_field_t> fields,
                                               void (*failure) () noexcept)
{
    if (logger.is_enabled (level))
        write_log_record (
          *logger._state->configuration,
          make_log_record (level, logger.category (), std::move (message), std::move (fields)),
          failure);
}

void diagnostic_event_sink_t::log_if_configured (const std::optional<logger_t<>> &logger,
                                                 log_level_t level,
                                                 std::string_view message,
                                                 std::vector<log_field_t> fields) noexcept
{
    if (!logger)
        return;
    try {
        logger->log_with_fields (level, std::string (message), std::move (fields));
    }
    catch (...) {
        telemetry_failure_count ().fetch_add (1, std::memory_order_relaxed);
    }
}

} // namespace zlink::framework::detail

namespace zlink::framework
{

logger_factory_t::logger_factory_t () : _state (std::make_shared<detail::logging_state_t> ())
{
}

logger_factory_t::logger_factory_t (std::shared_ptr<detail::logging_state_t> state) :
    _state (std::move (state))
{
}

logger_t<> logger_factory_t::create (std::string category) const
{
    return logger_t<> (_state, std::move (category));
}

logging_builder_t::logging_builder_t () : _state (std::make_shared<detail::logging_state_t> ())
{
}

logging_builder_t::~logging_builder_t () = default;
logging_builder_t::logging_builder_t (logging_builder_t &&) noexcept = default;
logging_builder_t &logging_builder_t::operator= (logging_builder_t &&) noexcept = default;

logging_builder_t &logging_builder_t::use_console ()
{
    _state->configuration->lane.run ([&] { _state->configuration->console_enabled = true; }).get ();
    return *this;
}

logging_builder_t &logging_builder_t::use_file (std::string path)
{
    _state->configuration->lane
      .run ([&] {
          detail::ensure_parent_directory (path);
          _state->configuration->file_paths.push_back (std::move (path));
          _state->configuration->rotating_options.push_back ({});
      })
      .get ();
    return *this;
}

logging_builder_t &logging_builder_t::use_rotating_file (std::string path,
                                                         rotating_file_options_t options)
{
    _state->configuration->lane
      .run ([&] {
          detail::ensure_parent_directory (path);
          _state->configuration->file_paths.push_back (std::move (path));
          _state->configuration->rotating_options.push_back (options);
      })
      .get ();
    return *this;
}

logging_builder_t &logging_builder_t::use_callback_sink (sink_t sink)
{
    _state->configuration->lane
      .run ([&] { _state->configuration->callback_sinks.push_back (std::move (sink)); })
      .get ();
    return *this;
}

logging_builder_t &logging_builder_t::use_provider (std::string name, sink_t sink)
{
    _state->configuration->lane
      .run ([&] {
          _state->configuration->provider_names.push_back (std::move (name));
          _state->configuration->callback_sinks.push_back (std::move (sink));
      })
      .get ();
    return *this;
}

logging_builder_t &logging_builder_t::disable_record_capture ()
{
    _state->configuration->lane
      .run ([&] {
          _state->configuration->capture_records = false;
          _state->configuration->captured_records.clear ();
          _state->configuration->captured_records.shrink_to_fit ();
      })
      .get ();
    return *this;
}

logging_builder_t &logging_builder_t::set_max_captured_records (std::size_t max)
{
    _state->configuration->lane.run ([&] { _state->configuration->max_captured_records = max; })
      .get ();
    return *this;
}

logging_builder_t &logging_builder_t::use_async (logging_async_options_t options)
{
    if (options.queue_capacity == 0)
        throw std::invalid_argument ("logging async queue capacity must be greater than zero");
    _state->configuration->lane
      .run ([&] {
          _state->configuration->async_enabled = true;
          _state->configuration->async_options = options;
      })
      .get ();
    _state->configuration->start_async_worker ();
    return *this;
}

logging_builder_t &logging_builder_t::use_backend (logging_backend_t backend)
{
    _state->configuration->lane.run ([&] { _state->configuration->backend = backend; }).get ();
    return *this;
}

logging_builder_t &logging_builder_t::set_min_level (log_level_t level)
{
    _state->configuration->lane
      .run ([&] {
          _state->configuration->min_level.store (level, std::memory_order_relaxed);
          _state->configuration->level_name = detail::log_level_name (level);
      })
      .get ();
    return *this;
}

logging_builder_t &logging_builder_t::set_level (std::string level)
{
    return set_min_level (detail::parse_log_level (std::move (level)));
}

bool logging_builder_t::console_enabled () const noexcept
{
    return _state->configuration->lane.run ([&] { return _state->configuration->console_enabled; })
      .get ();
}

bool logging_builder_t::has_output_sink () const noexcept
{
    return _state->configuration->lane
      .run ([&] {
          return _state->configuration->console_enabled
                 || !_state->configuration->file_paths.empty ()
                 || !_state->configuration->callback_sinks.empty ();
      })
      .get ();
}

bool logging_builder_t::async_enabled () const noexcept
{
    return _state->configuration->lane.run ([&] { return _state->configuration->async_enabled; })
      .get ();
}

logging_backend_t logging_builder_t::backend () const noexcept
{
    return _state->configuration->lane.run ([&] { return _state->configuration->backend; }).get ();
}

log_level_t logging_builder_t::min_level () const noexcept
{
    return _state->configuration->min_level.load (std::memory_order_relaxed);
}

const std::string &logging_builder_t::level () const noexcept
{
    return _state->configuration->lane
      .run ([&] () -> const std::string & { return _state->configuration->level_name; })
      .get ();
}

const std::vector<std::string> &logging_builder_t::file_paths () const noexcept
{
    return _state->configuration->lane
      .run (
        [&] () -> const std::vector<std::string> & { return _state->configuration->file_paths; })
      .get ();
}

const std::vector<std::string> &logging_builder_t::provider_names () const noexcept
{
    return _state->configuration->lane
      .run ([&] () -> const std::vector<std::string> & {
          return _state->configuration->provider_names;
      })
      .get ();
}

std::vector<log_record_t> logging_builder_t::captured_records () const
{
    return _state->configuration->lane.run ([&] { return _state->configuration->captured_records; })
      .get ();
}

logger_factory_t logging_builder_t::factory () const
{
    return logger_factory_t (_state);
}

logger_t<> logging_builder_t::create_logger (std::string category) const
{
    return factory ().create (std::move (category));
}

} // namespace zlink::framework
