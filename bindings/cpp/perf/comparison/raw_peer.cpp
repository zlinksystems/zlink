// One raw TCP peer for every binding comparison client.
#include "../multi/common/perf_stream_frame.hpp"
#include "comparison_wire.hpp"
#include <nlohmann/json.hpp>
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <unistd.h>
#include <array>
#include <cerrno>
#include <chrono>
#include <charconv>
#include <string_view>
#include <cstring>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>

namespace
{
using json = nlohmann::json;
using perf::comparison::consume;
using perf::comparison::payload_pattern;
using clock_t = std::chrono::steady_clock;
double cpu_seconds ()
{
    rusage usage{};
    if (getrusage (RUSAGE_SELF, &usage))
        throw std::runtime_error ("getrusage failed");
    return usage.ru_utime.tv_sec + usage.ru_stime.tv_sec
           + (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) / 1000000.0;
}

struct fd_t
{
    explicit fd_t (int value_) : value (value_) {}
    ~fd_t ()
    {
        if (value >= 0)
            ::close (value);
    }
    const int value;
};

void send_all (int fd, const std::string &data)
{
    size_t sent = 0;
    while (sent < data.size ()) {
        const ssize_t size = ::send (fd, data.data () + sent, data.size () - sent, MSG_NOSIGNAL);
        if (size <= 0)
            throw std::runtime_error ("peer send failed");
        sent += static_cast<size_t> (size);
    }
}
std::string frame (const std::string &body)
{
    std::string result (6 + body.size (), '\0');
    perf::multi::write_stream_frame_header (reinterpret_cast<unsigned char *> (result.data ()), 0,
                                            body.size ());
    std::memcpy (result.data () + 6, body.data (), body.size ());
    return result;
}
struct verified_t
{
    bool measured;
    std::string_view client, sequence, correlation;
};

std::optional<verified_t> validate (std::string_view raw,
                                    std::string_view expected_cell,
                                    std::string_view payload,
                                    std::string_view escaped_payload)
{
    std::string_view run, cell, reset, phase, sequence, correlation, ticks, domain;
    int client = -1;
    bool payload_matches = false;
    bool return_spot_null = false, return_channel_null = false;
    size_t position = 0;
    const auto spaces = [&] {
        while (position < raw.size () && (raw[position] == ' ' || raw[position] == '\n'))
            ++position;
    };
    const auto quoted = [&] () -> std::optional<std::string_view> {
        spaces ();
        if (position >= raw.size () || raw[position++] != '"')
            return std::nullopt;
        const size_t start = position;
        while (position < raw.size () && raw[position] != '"') {
            if (raw[position] == '\\' || static_cast<unsigned char> (raw[position]) < 0x20)
                return std::nullopt;
            ++position;
        }
        if (position == raw.size ())
            return std::nullopt;
        return raw.substr (start, position++ - start);
    };
    spaces ();
    if (position >= raw.size () || raw[position++] != '{')
        return std::nullopt;
    bool first = true;
    for (;;) {
        spaces ();
        if (position < raw.size () && raw[position] == '}') {
            ++position;
            break;
        }
        if (!first) {
            if (position >= raw.size () || raw[position++] != ',')
                return std::nullopt;
        }
        first = false;
        const auto key = quoted ();
        if (!key)
            return std::nullopt;
        spaces ();
        if (position >= raw.size () || raw[position++] != ':')
            return std::nullopt;
        if (key == "returnSpotId" || key == "returnChannel") {
            spaces ();
            if (raw.substr (position, 4) != "null")
                return std::nullopt;
            position += 4;
            (key == "returnSpotId" ? return_spot_null : return_channel_null) = true;
        } else if (key == "clientId") {
            spaces ();
            const char *start = raw.data () + position;
            const auto parsed = std::from_chars (start, raw.data () + raw.size (), client);
            if (parsed.ec != std::errc{} || parsed.ptr == start)
                return std::nullopt;
            position = static_cast<size_t> (parsed.ptr - raw.data ());
        } else if (key == "payload") {
            spaces ();
            auto remaining = raw.substr (position);
            if (!consume (remaining, "\"")
                || (!consume (remaining, payload) && !consume (remaining, escaped_payload))
                || !consume (remaining, "\""))
                return std::nullopt;
            position = raw.size () - remaining.size ();
            payload_matches = true;
        } else {
            const auto value = quoted ();
            if (!value)
                return std::nullopt;
            if (key == "runId")
                run = *value;
            else if (key == "cellId")
                cell = *value;
            else if (key == "resetSeq")
                reset = *value;
            else if (key == "phase")
                phase = *value;
            else if (key == "sequence")
                sequence = *value;
            else if (key == "correlationId")
                correlation = *value;
            else if (key == "sentTicks")
                ticks = *value;
            else if (key == "clockDomainId")
                domain = *value;
            else
                return std::nullopt;
        }
    }
    spaces ();
    const bool measured = phase == "measured";
    if (position != raw.size () || run != "binding-comparison" || client < 0 || sequence.empty ()
        || ticks.empty () || domain.empty () || !return_spot_null || !return_channel_null
        || !payload_matches || cell != expected_cell || (!measured && phase != "warmup")
        || reset != (measured ? "1" : "0"))
        return std::nullopt;
    char digits[16];
    const auto end = std::to_chars (digits, digits + sizeof digits, client).ptr;
    const std::string_view client_id (digits, end);
    auto remaining = correlation;
    if (!consume (remaining, cell) || !consume (remaining, "/") || !consume (remaining, phase)
        || !consume (remaining, "/") || !consume (remaining, client_id) || !consume (remaining, "/")
        || remaining != sequence)
        return std::nullopt;
    const auto client_offset = cell.size () + phase.size () + 2;
    for (char digit : sequence)
        if (digit < '0' || digit > '9')
            return std::nullopt;
    for (char digit : ticks)
        if (digit < '0' || digit > '9')
            return std::nullopt;
    return verified_t{measured, correlation.substr (client_offset, client_id.size ()), sequence,
                      correlation};
}
// Keep the existing ASCII Unicode escape support for other JSON spellings.
void normalize_ascii_escapes (std::string_view raw, std::string &normalized)
{
    normalized.clear ();
    normalized.reserve (raw.size ());
    for (size_t i = 0; i < raw.size (); ++i) {
        if (raw[i] != '\\') {
            normalized += raw[i];
            continue;
        }
        if (i + 5 >= raw.size () || raw[i + 1] != 'u' || raw[i + 2] != '0' || raw[i + 3] != '0')
            throw std::runtime_error ("invalid JSON escape in peer request");
        const auto hex = [] (char c) -> int {
            if (c >= '0' && c <= '9')
                return c - '0';
            if (c >= 'A' && c <= 'F')
                return c - 'A' + 10;
            if (c >= 'a' && c <= 'f')
                return c - 'a' + 10;
            return -1;
        };
        const int high = hex (raw[i + 4]), low = hex (raw[i + 5]);
        if (high < 0 || low < 0 || (high * 16 + low) < 0x20 || (high * 16 + low) >= 0x7f)
            throw std::runtime_error ("invalid JSON escape in peer request");
        normalized += static_cast<char> (high * 16 + low);
        i += 5;
    }
}

// System.Text.Json's default encoder emits '+' as \u002B. Precompute that
// common payload spelling so .NET frames also use a bulk byte comparison.
std::string escape_payload_plus (std::string_view payload)
{
    std::string escaped;
    escaped.reserve (payload.size ());
    for (char byte : payload) {
        if (byte == '+')
            escaped += "\\u002B";
        else
            escaped += byte;
    }
    return escaped;
}

struct request_codec_t
{
    request_codec_t (const std::string &mode, int size) :
        cell (mode + "-" + std::to_string (size)),
        payload (payload_pattern (size)),
        escaped_payload (escape_payload_plus (payload)),
        warmup_prefix (reply_prefix ("0", "warmup")),
        measured_prefix (reply_prefix ("1", "measured")),
        reply_suffix ("\",\"clockDomainId\":\"binding-cpp-steady\",\"payload\":\"" + payload
                      + "\"}")
    {
    }

    verified_t verify (std::string_view body)
    {
        if (const auto request = validate (body, cell, payload, escaped_payload))
            return *request;
        if (body.find ('\\') != std::string_view::npos) {
            normalize_ascii_escapes (body, normalized);
            if (const auto request = validate (normalized, cell, payload, payload))
                return *request;
        }
        throw std::runtime_error ("invalid peer request identity or payload");
    }

    void append_reply (std::string &out, const verified_t &request, clock_t::time_point now) const
    {
        const auto offset = out.size ();
        out.append (6, '\0');
        out += request.measured ? measured_prefix : warmup_prefix;
        out += request.client;
        out += ",\"sequence\":\"";
        out += request.sequence;
        out += "\",\"correlationId\":\"";
        out += request.correlation;
        out += "\",\"receivedTicks\":\"";
        char stamp[32];
        const auto nanos =
          std::chrono::duration_cast<std::chrono::nanoseconds> (now.time_since_epoch ()).count ();
        const auto end = std::to_chars (stamp, stamp + sizeof stamp, nanos).ptr;
        out.append (stamp, end);
        out += reply_suffix;
        perf::multi::write_stream_frame_header (
          reinterpret_cast<unsigned char *> (out.data () + offset), 0, out.size () - offset - 6);
    }

  private:
    std::string reply_prefix (std::string_view reset, std::string_view phase) const
    {
        std::string prefix = "{\"runId\":\"binding-comparison\",\"cellId\":\"" + cell;
        prefix += "\",\"resetSeq\":\"";
        prefix += reset;
        prefix += "\",\"phase\":\"";
        prefix += phase;
        prefix += "\",\"clientId\":";
        return prefix;
    }

    const std::string cell, payload, escaped_payload, warmup_prefix, measured_prefix, reply_suffix;
    // A verified request borrows from the input or this buffer until the next verify.
    std::string normalized;
};

int run (int port, const std::string &mode, int size, int lifetime, int duration)
{
    const auto deadline = clock_t::now () + std::chrono::seconds (lifetime);
    const fd_t socket (::socket (AF_INET, SOCK_STREAM, 0));
    const int fd = socket.value;
    if (fd < 0)
        throw std::runtime_error ("peer socket failed");
    const int one = 1;
    ::setsockopt (fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
    address.sin_port = htons (static_cast<uint16_t> (port));
    while (::connect (fd, reinterpret_cast<sockaddr *> (&address), sizeof address) != 0) {
        if (errno != ECONNREFUSED || clock_t::now () >= deadline)
            throw std::runtime_error ("peer connect failed");
        ::poll (nullptr, 0, 1);
    }
    send_all (fd, frame ("READY"));
    request_codec_t codec (mode, size);
    const bool echo = mode == "request";
    // Leave room for a maximum-sized partial frame and the next socket read.
    std::array<char, 6 + perf::multi::stream_max_frame_body_size + 65536> incoming;
    size_t buffered = 0;
    std::string outgoing;
    size_t out_offset = 0;
    uint64_t received = 0, measured = 0, measured_bytes = 0;
    clock_t::time_point measure_start{};
    clock_t::time_point measure_end{};
    double cpu_start = 0;
    double cpu_end = 0;
    bool stopped = false;
    while (clock_t::now () < deadline && (!stopped || !outgoing.empty ())) {
        if (measure_start != clock_t::time_point{} && measure_end == clock_t::time_point{}
            && clock_t::now () - measure_start >= std::chrono::seconds (duration)) {
            measure_end = clock_t::now ();
            cpu_end = cpu_seconds ();
        }
        const auto events =
          static_cast<short> ((stopped ? 0 : POLLIN) | (outgoing.empty () ? 0 : POLLOUT));
        pollfd item{fd, events, 0};
        const int ready = ::poll (&item, 1, perf::multi::stream_poll_interval.count ());
        if (ready < 0 || (item.revents & (POLLERR | POLLNVAL)))
            throw std::runtime_error ("peer poll failed");
        // Flush writable replies before decoding the next input batch.
        if ((item.revents & POLLOUT) && !outgoing.empty ()) {
            const ssize_t count =
              ::send (fd, outgoing.data () + out_offset, outgoing.size () - out_offset,
                      MSG_NOSIGNAL | MSG_DONTWAIT);
            if (count > 0) {
                out_offset += static_cast<size_t> (count);
                if (out_offset == outgoing.size ()) {
                    outgoing.clear ();
                    out_offset = 0;
                }
            } else if (count < 0 && errno != EAGAIN && errno != EWOULDBLOCK)
                throw std::runtime_error ("peer reply send failed");
        }
        if (!stopped && (item.revents & (POLLIN | POLLHUP))) {
            const ssize_t count =
              ::recv (fd, incoming.data () + buffered, incoming.size () - buffered, 0);
            if (count < 0)
                throw std::runtime_error ("peer receive failed");
            if (count == 0)
                stopped = true;
            buffered += static_cast<size_t> (count);
            size_t in_offset = 0;
            while (buffered - in_offset >= 6) {
                if (incoming[in_offset] || incoming[in_offset + 1])
                    throw std::runtime_error ("invalid STREAM header");
                uint32_t network_length;
                std::memcpy (&network_length, incoming.data () + in_offset + 2, 4);
                const uint32_t length = ntohl (network_length);
                if (length == 0 || length > perf::multi::stream_max_frame_body_size)
                    throw std::runtime_error ("invalid STREAM frame length");
                if (buffered - in_offset < 6 + length)
                    break;
                const std::string_view body_text (incoming.data () + in_offset + 6, length);
                in_offset += 6 + length;
                if (body_text == "{\"stop\":true}") {
                    stopped = true;
                    break;
                }
                const auto verified = codec.verify (body_text);
                const auto now = clock_t::now ();
                ++received;
                if (verified.measured) {
                    if (measure_start == clock_t::time_point{}) {
                        measure_start = now;
                        cpu_start = cpu_seconds ();
                    }
                    if (measure_end == clock_t::time_point{}
                        && now - measure_start < std::chrono::seconds (duration)) {
                        ++measured;
                        measured_bytes += 6 + length;
                    }
                }
                if (echo)
                    codec.append_reply (outgoing, verified, now);
            }
            buffered -= in_offset;
            if (buffered != 0 && in_offset != 0)
                std::memmove (incoming.data (), incoming.data () + in_offset, buffered);
        }
    }
    if (!stopped || buffered != 0 || !outgoing.empty () || received == 0
        || measure_start == clock_t::time_point{})
        throw std::runtime_error ("peer stopped before verified drain");
    if (measure_end == clock_t::time_point{}) {
        measure_end = clock_t::now ();
        cpu_end = cpu_seconds ();
    }
    const double wall = std::chrono::duration<double> (measure_end - measure_start).count ();
    const double cores = (cpu_end - cpu_start) / wall;
    std::cout << json{{"peerMeasurementSeconds", wall},
                      {"peerCpuCores", cores},
                      {"peerFramesReceived", measured},
                      {"peerFramesTotal", received},
                      {"peerBytesReceived", measured_bytes},
                      {"peerFramesPerSecond", measured / wall},
                      {"peerBytesPerSecond", measured_bytes / wall}}
                   .dump ()
              << std::endl;
    return 0;
}
}
int main (int argc, char **argv)
{
    try {
        if (argc != 6)
            throw std::runtime_error (
              "usage: PORT MODE PAYLOAD_SIZE LIFETIME_SECONDS DURATION_SECONDS");
        return run (std::stoi (argv[1]), argv[2], std::stoi (argv[3]), std::stoi (argv[4]),
                    std::stoi (argv[5]));
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << std::endl;
        return 2;
    }
}
