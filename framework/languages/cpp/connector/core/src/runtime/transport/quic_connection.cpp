/* SPDX-License-Identifier: Apache-2.0 */

#include "runtime/transport/quic_connection.hpp"

#include <boost/asio/strand.hpp>
#ifdef ZLINK_STREAM_CONNECTOR_QUIC_DLL_IMPORT
// The C ABI header also serves static consumers. Mark this import here so
// its address resolves to the DLL implementation instead of the PE thunk.
struct zlink_quic_client;
struct zlink_quic_client_config;
extern "C" __declspec (dllimport) zlink_quic_client *
zlink_quic_client_create (const zlink_quic_client_config *config);
#endif
#include <zlink_quic_client.h>

#include <array>
#include <cassert>
#include <cerrno>
#include <charconv>
#include <condition_variable>
#include <cstdio>
#include <mutex>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#ifdef _WIN32
#include <windows.h>
#elif defined(__APPLE__)
#include <TargetConditionals.h>
#else
#include <dlfcn.h>
#include <sys/auxv.h>
#endif

namespace zlink::stream_connector::detail
{
namespace
{
using connect_completion_t =
  std::function<void (boost::system::error_code, std::unique_ptr<stream_connection_t>)>;

struct quic_reason_t
{
    int value;
    const char *name;
    std::optional<error_code_t> connect_error;
    close_reason_t connect_close;
    std::optional<close_reason_t> connected_close;
};

using code = error_code_t;
using close = close_reason_t;
constexpr std::array reasons{
  quic_reason_t{ZLINK_QUIC_CERT_VERIFY_FAILED, "CERT_VERIFY_FAILED", code::tls_validation_failed,
                close::transport_error, close::transport_error},
  quic_reason_t{ZLINK_QUIC_ALPN_MISMATCH, "ALPN_MISMATCH", code::disconnected,
                close::transport_error, close::transport_error},
  quic_reason_t{ZLINK_QUIC_NO_DATAGRAM, "NO_DATAGRAM", code::disconnected, close::transport_error,
                close::transport_error},
  quic_reason_t{ZLINK_QUIC_REFUSED, "REFUSED", code::disconnected, close::transport_error,
                close::transport_error},
  quic_reason_t{ZLINK_QUIC_TIMEOUT, "TIMEOUT", code::connect_timeout, close::transport_error,
                close::transport_error},
  quic_reason_t{ZLINK_QUIC_NETWORK_ERROR, "NETWORK_ERROR", code::disconnected,
                close::transport_error, close::transport_error},
  quic_reason_t{ZLINK_QUIC_CLOSED_BY_PEER, "CLOSED_BY_PEER", code::disconnected,
                close::transport_error, std::nullopt},
  quic_reason_t{ZLINK_QUIC_CLOSED_BY_APP, "CLOSED_BY_APP", std::nullopt, close::client_close,
                close::client_close},
  quic_reason_t{ZLINK_QUIC_IDLE_TIMEOUT, "IDLE_TIMEOUT", code::connect_timeout,
                close::transport_error, close::heartbeat_timeout},
  quic_reason_t{ZLINK_QUIC_PROTOCOL_ERROR, "PROTOCOL_ERROR", code::frame_decode_failed,
                close::protocol_error, close::protocol_error},
};

const quic_reason_t &reason_for (int value) noexcept
{
    for (const auto &reason : reasons) {
        if (reason.value == value)
            return reason;
    }
    static constexpr quic_reason_t unknown{0, "UNKNOWN", code::disconnected, close::transport_error,
                                           close::transport_error};
    return unknown;
}

class quic_category_t final : public boost::system::error_category
{
  public:
    const char *name () const noexcept override { return "zlink QUIC"; }

    std::string message (int value) const override
    {
        return "QUIC " + std::string (reason_for (value).name) + " (" + std::to_string (value)
               + ")";
    }
};

const quic_category_t quic_category;

boost::system::error_code disconnect_error (int reason)
{
    // error_code reserves zero for success.
    return {reason == 0 ? -1 : reason, quic_category};
}

boost::system::error_code native_error ()
{
    return {errno, boost::system::generic_category ()};
}

} // namespace

std::optional<error_t> quic_module_residency_error (bool resident)
{
    if (resident)
        return std::nullopt;
    return error_t{error_code_t::configuration_error, "QUIC client module cannot be kept resident"};
}

std::optional<error_t> keep_native_module_loaded ()
{
#if defined(__APPLE__) && TARGET_OS_IPHONE
    // The iOS package links the native static archive into the executable image.
    constexpr bool pinned = true;
#else
    // A cancelled native resolver can still return after its client is destroyed.
    static const bool pinned = [] {
#ifdef _WIN32
        const auto address = reinterpret_cast<LPCWSTR> (&zlink_quic_client_create);
        constexpr DWORD from_address = GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS;
        HMODULE module = nullptr;
        if (GetModuleHandleExW (from_address | GET_MODULE_HANDLE_EX_FLAG_UNCHANGED_REFCOUNT,
                                address, &module)
            && (module == GetModuleHandleW (nullptr)
                || GetModuleHandleExW (from_address | GET_MODULE_HANDLE_EX_FLAG_PIN, address,
                                       &module))) {
            return true;
        }
        std::fprintf (stderr, "ZLink QUIC client module pin failed (Windows error %lu).\n",
                      GetLastError ());
#else
        Dl_info native{};
        Dl_info executable{};
        if (!dladdr (reinterpret_cast<const void *> (&zlink_quic_client_create), &native)
            || !dladdr (reinterpret_cast<const void *> (getauxval (AT_ENTRY)), &executable)) {
            std::fputs ("ZLink QUIC client module pin failed (dladdr could not identify the "
                        "native module or executable).\n",
                        stderr);
            return false;
        }
        if (native.dli_fbase == executable.dli_fbase)
            return true;
        if (dlopen (native.dli_fname, RTLD_NOW | RTLD_NOLOAD | RTLD_NODELETE))
            return true;
        const auto *error = dlerror ();
        std::fprintf (stderr, "ZLink QUIC client module pin failed for %s: %s\n", native.dli_fname,
                      error ? error : "unknown loader error");
#endif
        return false;
    }();
#endif
    return quic_module_residency_error (pinned);
}

namespace
{
struct quic_polled_event_t
{
    zlink_quic_packet_event packet{};
    ~quic_polled_event_t () { zlink_quic_event_release (&packet.event); }
};

class quic_waiter_t final
{
  public:
    using ready_handler_t = std::function<void (boost::system::error_code, bool event_ready)>;

    quic_waiter_t (boost::asio::io_context &io_context, const zlink_quic_client_config &config) :
        _strand (boost::asio::make_strand (io_context)),
        _handle (zlink_quic_client_create (&config))
    {
    }

    ~quic_waiter_t () { close (); }

    zlink_quic_client *handle () const noexcept { return _handle.load (); }
    const auto &strand () const noexcept { return _strand; }

    void start ()
    {
        _worker = std::thread ([this] { wait_for_events (); });
    }

    // The connect attempt and then the receive pump each request one event at a time.
    void async_wait (ready_handler_t ready)
    {
        {
            std::lock_guard lock (_mutex);
            if (handle ()) {
                assert (!_ready);
                _ready = std::move (ready);
                _changed.notify_one ();
                return;
            }
        }
        post_ready (ready, boost::asio::error::operation_aborted, false);
    }

    boost::system::error_code close ()
    {
        // Releasing a retained handler can reenter close through its captures.
        ready_handler_t ready;
        std::call_once (_close, [this, &ready] {
            zlink_quic_client *client;
            {
                std::lock_guard lock (_mutex);
                client = _handle.exchange (nullptr);
                ready = std::exchange (_ready, {});
                _changed.notify_one ();
            }
            if (client) {
                if (zlink_quic_client_close (client) != 0)
                    _close_error = native_error ();
                // Retirement wakes an in-flight wait and rejects new ABI calls.
                zlink_quic_client_destroy (&client);
            }
            if (_worker.joinable ())
                _worker.join ();
            if (ready)
                post_ready (ready, boost::asio::error::operation_aborted, false);
        });
        return _close_error;
    }

  private:
    bool post_ready (ready_handler_t &ready, boost::system::error_code error, bool event_ready)
    {
        // The runtime callbacks retain the connector state (and its context).
        if (_strand.get_inner_executor ().context ().stopped ())
            return false;
        boost::asio::post (_strand, [ready = std::exchange (ready, {}), error, event_ready] {
            ready (error, event_ready);
        });
        return true;
    }

    void wait_for_events ()
    {
        std::unique_lock lock (_mutex);
        for (;;) {
            _changed.wait (lock, [this] { return !handle () || _ready; });
            auto *client = handle ();
            if (!client)
                return;
            lock.unlock ();
            // UINT32_MAX is the longest ABI timeout. Destroy wakes it immediately.
            const int result = zlink_quic_client_wait (client, UINT32_MAX);
            const auto error = result < 0 ? native_error () : boost::system::error_code{};
            lock.lock ();
            if (!handle ())
                return;
            // An ACK can wake wait with zero and no packet to poll.
            // If the context stopped, leave ownership in _ready for close.
            if (!post_ready (_ready, error, result == 1))
                return;
        }
    }

    boost::asio::strand<boost::asio::io_context::executor_type> _strand;
    std::atomic<zlink_quic_client *> _handle;
    std::mutex _mutex;
    std::condition_variable _changed;
    ready_handler_t _ready;
    std::once_flag _close;
    boost::system::error_code _close_error;
    std::thread _worker;
};

class quic_connection_t final : public stream_connection_t
{
  public:
    explicit quic_connection_t (std::shared_ptr<quic_waiter_t> waiter) :
        _waiter (std::move (waiter))
    {
    }

    ~quic_connection_t () override { _waiter->close (); }

    void async_read_some (std::size_t max_size,
                          std::function<void (boost::system::error_code, std::vector<std::uint8_t>)>
                            completion) override
    {
        async_read_packet (max_size,
                           [completion = std::move (completion)] (auto error, auto bytes, auto) {
                               completion (error, std::move (bytes));
                           });
    }

    void async_read_packet (std::size_t, packet_read_completion_t completion) override
    {
        // Native MESSAGE already contains a framed PACKET. Keep it whole so
        // the receive pump can apply DATAGRAM metadata to exactly one frame.
        _waiter->async_wait ([self = self (), completion = std::move (completion)] (
                               auto error, bool event_ready) mutable {
            if (error) {
                completion (error, {}, std::nullopt);
                self->cancel_pending_write ();
                return;
            }
            if (auto write = std::exchange (self->_pending_write, std::nullopt))
                self->submit_write (std::move (*write));
            if (event_ready)
                self->poll_read (std::move (completion));
            else
                self->async_read_packet (0, std::move (completion));
        });
    }

    void async_write (std::vector<std::uint8_t> bytes,
                      std::function<void (boost::system::error_code)> completion) override
    {
        boost::asio::post (_waiter->strand (), [self = self (), bytes = std::move (bytes),
                                                completion = std::move (completion)] () mutable {
            self->submit_write ({std::move (bytes), std::move (completion)});
        });
    }

    boost::system::error_code send_unreliable (std::uint8_t channel,
                                               std::uint16_t generation,
                                               std::uint16_t header_size,
                                               std::span<const std::uint8_t> body) override
    {
        if (auto *client = _waiter->handle ()) {
            // Native submission checks both 890 bytes and the current path limit.
            if (zlink_quic_client_send_unreliable (client, channel, generation, header_size,
                                                   body.data (), body.size ())
                == ZLINK_QUIC_SUBMIT_OK)
                return {};
            return native_error ();
        }
        return boost::asio::error::not_connected;
    }

    boost::system::error_code shutdown_and_close () override
    {
        auto error = _waiter->close ();
        // Close may precede the first read request after connection handoff.
        if (auto owner = std::static_pointer_cast<quic_connection_t> (weak_from_this ().lock ()))
            boost::asio::post (_waiter->strand (),
                               [owner = std::move (owner)] { owner->cancel_pending_write (); });
        return error;
    }

  private:
    struct pending_write_t
    {
        std::vector<std::uint8_t> bytes;
        std::function<void (boost::system::error_code)> completion;
    };

    std::shared_ptr<quic_connection_t> self ()
    {
        return std::static_pointer_cast<quic_connection_t> (shared_from_this ());
    }

    void poll_read (packet_read_completion_t completion)
    {
        auto *client = _waiter->handle ();
        if (!client) {
            completion (boost::asio::error::operation_aborted, {}, std::nullopt);
            return;
        }
        boost::system::error_code error;
        std::vector<std::uint8_t> bytes;
        std::optional<std::uint16_t> generation;
        {
            quic_polled_event_t item;
            const auto count = zlink_quic_client_poll_packet (client, &item.packet, 1);
            if (count == static_cast<std::size_t> (-1)) {
                error = native_error ();
            } else if (count != 0) {
                const auto &event = item.packet.event;
                if (event.type == ZLINK_QUIC_DISCONNECTED) {
                    error = disconnect_error (event.reason);
                } else if (event.type == ZLINK_QUIC_MESSAGE && event.len != 0) {
                    bytes.assign (event.data, event.data + event.len);
                    if (item.packet.info.unreliable)
                        generation = item.packet.info.binding_generation;
                }
            }
        }
        if (error || !bytes.empty ()) {
            completion (error, std::move (bytes), generation);
            return;
        }
        async_read_packet (0, std::move (completion));
    }

    void submit_write (pending_write_t write)
    {
        assert (!_pending_write);
        auto *client = _waiter->handle ();
        if (!client) {
            write.completion (boost::asio::error::operation_aborted);
            return;
        }
        const auto result =
          zlink_quic_client_send (client, write.bytes.data (), write.bytes.size ());
        if (result == ZLINK_QUIC_SEND_BUSY)
            _pending_write = std::move (write);
        else
            write.completion (result == 0 ? boost::system::error_code{} : native_error ());
    }

    void cancel_pending_write ()
    {
        if (auto write = std::exchange (_pending_write, std::nullopt))
            write->completion (boost::asio::error::operation_aborted);
    }

    std::shared_ptr<quic_waiter_t> _waiter;
    // The runtime keeps one FIFO write active and one read waiting for native progress.
    std::optional<pending_write_t> _pending_write;
};

void await_connect (const std::shared_ptr<quic_waiter_t> &waiter,
                    const std::shared_ptr<transport_connect_control_t> &control,
                    connect_completion_t completion)
{
    waiter->async_wait ([waiter, control, completion = std::move (completion)] (
                          boost::system::error_code error, bool event_ready) mutable {
        if (!error && !event_ready) {
            await_connect (waiter, control, std::move (completion));
            return;
        }
        if (!error) {
            if (auto *client = waiter->handle ()) {
                quic_polled_event_t item;
                const auto count = zlink_quic_client_poll_packet (client, &item.packet, 1);
                if (count == static_cast<std::size_t> (-1)) {
                    error = native_error ();
                } else if (count != 0 && item.packet.event.type == ZLINK_QUIC_CONNECTED) {
                    if (control->release_cancel_handler ()) {
                        completion ({}, std::make_unique<quic_connection_t> (waiter));
                        return;
                    }
                    error = boost::asio::error::operation_aborted;
                } else if (count != 0 && item.packet.event.type == ZLINK_QUIC_DISCONNECTED) {
                    error = disconnect_error (item.packet.event.reason);
                } else {
                    await_connect (waiter, control, std::move (completion));
                    return;
                }
            } else {
                error = boost::asio::error::operation_aborted;
            }
        }
        waiter->close ();
        completion (control->cancelled () ? boost::asio::error::operation_aborted : error, nullptr);
    });
}

} // namespace

quic_failure_t classify_quic_failure (int reason) noexcept
{
    const auto &mapping = reason_for (reason);
    // UDP draft §7(2). The connect attempt retains this classification for S4.
    const bool eligible = reason != ZLINK_QUIC_CERT_VERIFY_FAILED
                          && reason != ZLINK_QUIC_ALPN_MISMATCH && reason != ZLINK_QUIC_NO_DATAGRAM
                          && reason != ZLINK_QUIC_REFUSED;
    return {mapping.connect_error, mapping.connect_close, mapping.connected_close, eligible};
}

std::optional<quic_failure_t> quic_failure (const boost::system::error_code &error) noexcept
{
    if (error.category () != quic_category)
        return std::nullopt;
    return classify_quic_failure (error.value ());
}

std::optional<quic_endpoint_t> parse_quic_endpoint (const std::string &endpoint)
{
    std::string_view authority (endpoint);
    if (!authority.starts_with ("udp://"))
        return std::nullopt;
    authority.remove_prefix (std::string_view ("udp://").size ());
    const auto separator = authority.rfind (':');
    if (separator == std::string_view::npos || separator == 0)
        return std::nullopt;
    auto host = authority.substr (0, separator);
    if (host.starts_with ('[') && host.ends_with (']')) {
        host.remove_prefix (1);
        host.remove_suffix (1);
    } else if (host.find_first_of (":[]") != std::string_view::npos) {
        return std::nullopt;
    }
    if (host.empty () || host.find_first_of ("/?#@ \t\r\n") != std::string_view::npos
        || host.find ('\0') != std::string_view::npos)
        return std::nullopt;
    const auto service = authority.substr (separator + 1);
    std::uint16_t port = 0;
    const auto parsed = std::from_chars (service.data (), service.data () + service.size (), port);
    if (parsed.ec != std::errc{} || parsed.ptr != service.data () + service.size () || port == 0)
        return std::nullopt;
    return quic_endpoint_t{std::string (host), port};
}

bool quic_requires_ca () noexcept
{
#if defined(_WIN32) || defined(__ANDROID__) || (defined(__APPLE__) && TARGET_OS_IPHONE)
    return true;
#else
    return false;
#endif
}

void connect_quic_async (boost::asio::io_context &io_context,
                         const quic_endpoint_t &endpoint,
                         const connector_options_t &options,
                         std::shared_ptr<transport_connect_control_t> control,
                         connect_completion_t completion)
{
    if (control->cancelled ()) {
        completion (boost::asio::error::operation_aborted, nullptr);
        return;
    }
    const zlink_quic_client_config config{
      sizeof (zlink_quic_client_config), endpoint.host.c_str (), endpoint.port,
      options.server_name.empty () ? nullptr : options.server_name.c_str (),
      options.ca_certificate_path.empty () ? nullptr : options.ca_certificate_path.c_str ()};
    auto waiter = std::make_shared<quic_waiter_t> (io_context, config);
    auto *client = waiter->handle ();
    if (!client || zlink_quic_client_connect (client) != 0) {
        completion (native_error (), nullptr);
        return;
    }

    try {
        waiter->start ();
    }
    catch (const std::system_error &error) {
        const auto &category = error.code ().category () == std::generic_category ()
                                 ? boost::system::generic_category ()
                                 : boost::system::system_category ();
        waiter->close ();
        completion ({error.code ().value (), category}, nullptr);
        return;
    }
    control->set_cancel_handler ([weak = std::weak_ptr (waiter), completion] {
        if (auto pending = weak.lock ())
            pending->close ();
        // Connector close may be running on the only operation worker.
        // Release its bounded connect without waiting for the posted handler.
        completion (boost::asio::error::operation_aborted, nullptr);
    });
    await_connect (waiter, control, std::move (completion));
}

} // namespace zlink::stream_connector::detail
