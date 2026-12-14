// One raw TCP peer for every binding comparison client.
#include "../multi/common/perf_stream_frame.hpp"
#include <nlohmann/json.hpp>
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <unistd.h>
#include <cerrno>
#include <chrono>
#include <charconv>
#include <string_view>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <string>

namespace
{
using json = nlohmann::json;
using clock_t = std::chrono::steady_clock;
std::string payload_pattern (int size)
{
    static constexpr char alphabet[] =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    for (int i = 0; i < size; i += 3) {
        const auto byte = [] (int n) {
            return static_cast<unsigned> ((31 * n + 17 * (n / 251) + 29) % 256);
        };
        const unsigned value = (byte (i) << 16) | (i + 1 < size ? byte (i + 1) << 8 : 0)
                               | (i + 2 < size ? byte (i + 2) : 0);
        out += alphabet[(value >> 18) & 63];
        out += alphabet[(value >> 12) & 63];
        out += i + 1 < size ? alphabet[(value >> 6) & 63] : '=';
        out += i + 2 < size ? alphabet[value & 63] : '=';
    }
    return out;
}
double cpu_seconds ()
{
    rusage usage{};
    if (getrusage (RUSAGE_SELF, &usage))
        throw std::runtime_error ("getrusage failed");
    return usage.ru_utime.tv_sec + usage.ru_stime.tv_sec
           + (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) / 1000000.0;
}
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
    int client;
    std::string sequence;
};
verified_t
validate (std::string_view raw, const std::string &mode, int size, const std::string &payload)
{
    if (raw.find ('\\') != std::string_view::npos) {
        std::string normalized;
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
        return validate (normalized, mode, size, payload);
    }
    std::string_view run, cell, reset, phase, sequence, correlation, ticks, domain, body_payload;
    int client = -1;
    bool return_spot_null = false, return_channel_null = false;
    size_t position = 0;
    const auto fail = [] { throw std::runtime_error ("invalid peer request identity or payload"); };
    const auto spaces = [&] {
        while (position < raw.size () && (raw[position] == ' ' || raw[position] == '\n'))
            ++position;
    };
    const auto quoted = [&] () -> std::string_view {
        spaces ();
        if (position >= raw.size () || raw[position++] != '"')
            fail ();
        const size_t start = position;
        while (position < raw.size () && raw[position] != '"') {
            if (raw[position] == '\\' || static_cast<unsigned char> (raw[position]) < 0x20)
                fail ();
            ++position;
        }
        if (position == raw.size ())
            fail ();
        return raw.substr (start, position++ - start);
    };
    spaces ();
    if (position >= raw.size () || raw[position++] != '{')
        fail ();
    bool first = true;
    for (;;) {
        spaces ();
        if (position < raw.size () && raw[position] == '}') {
            ++position;
            break;
        }
        if (!first) {
            if (position >= raw.size () || raw[position++] != ',')
                fail ();
        }
        first = false;
        const std::string_view key = quoted ();
        spaces ();
        if (position >= raw.size () || raw[position++] != ':')
            fail ();
        if (key == "returnSpotId" || key == "returnChannel") {
            spaces ();
            if (raw.substr (position, 4) != "null")
                fail ();
            position += 4;
            (key == "returnSpotId" ? return_spot_null : return_channel_null) = true;
        } else if (key == "clientId") {
            spaces ();
            const char *start = raw.data () + position;
            const auto parsed = std::from_chars (start, raw.data () + raw.size (), client);
            if (parsed.ec != std::errc{} || parsed.ptr == start)
                fail ();
            position = static_cast<size_t> (parsed.ptr - raw.data ());
        } else {
            const std::string_view value = quoted ();
            if (key == "runId")
                run = value;
            else if (key == "cellId")
                cell = value;
            else if (key == "resetSeq")
                reset = value;
            else if (key == "phase")
                phase = value;
            else if (key == "sequence")
                sequence = value;
            else if (key == "correlationId")
                correlation = value;
            else if (key == "sentTicks")
                ticks = value;
            else if (key == "clockDomainId")
                domain = value;
            else if (key == "payload")
                body_payload = value;
            else
                fail ();
        }
    }
    spaces ();
    if (position != raw.size () || run != "binding-comparison" || client < 0 || sequence.empty ()
        || ticks.empty () || domain.empty () || !return_spot_null || !return_channel_null
        || body_payload != payload || cell != mode + "-" + std::to_string (size)
        || (phase != "warmup" && phase != "measured") || reset != (phase == "warmup" ? "0" : "1")
        || correlation
             != std::string (cell) + "/" + std::string (phase) + "/" + std::to_string (client) + "/"
                  + std::string (sequence))
        fail ();
    for (char digit : sequence)
        if (digit < '0' || digit > '9')
            fail ();
    for (char digit : ticks)
        if (digit < '0' || digit > '9')
            fail ();
    return {phase == "measured", client, std::string (sequence)};
}
int run (int port, const std::string &mode, int size, int lifetime, int duration)
{
    const auto deadline = clock_t::now () + std::chrono::seconds (lifetime);
    const int fd = ::socket (AF_INET, SOCK_STREAM, 0);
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
    const std::string payload = payload_pattern (size);
    std::string incoming;
    size_t in_offset = 0;
    std::string outgoing;
    size_t out_offset = 0;
    uint64_t received = 0, measured = 0, measured_bytes = 0;
    clock_t::time_point measure_start{};
    clock_t::time_point measure_end{};
    double cpu_start = 0;
    double cpu_end = 0;
    bool stopped = false;
    while (clock_t::now () < deadline && !stopped) {
        if (measure_start != clock_t::time_point{} && measure_end == clock_t::time_point{}
            && clock_t::now () - measure_start >= std::chrono::seconds (duration)) {
            measure_end = clock_t::now ();
            cpu_end = cpu_seconds ();
        }
        pollfd item{fd, static_cast<short> (POLLIN | (outgoing.empty () ? 0 : POLLOUT)), 0};
        const int ready = ::poll (&item, 1, perf::multi::stream_poll_interval.count ());
        if (ready < 0 || (item.revents & (POLLERR | POLLNVAL)))
            throw std::runtime_error ("peer poll failed");
        if (item.revents & POLLIN) {
            char buffer[65536];
            const ssize_t count = ::recv (fd, buffer, sizeof buffer, 0);
            if (count < 0)
                throw std::runtime_error ("peer receive failed");
            if (count == 0) {
                stopped = true;
                break;
            }
            if (in_offset == incoming.size ()) {
                incoming.clear ();
                in_offset = 0;
            } else if (in_offset != 0) {
                incoming.erase (0, in_offset);
                in_offset = 0;
            }
            incoming.append (buffer, static_cast<size_t> (count));
            while (incoming.size () - in_offset >= 6) {
                if (incoming[in_offset] || incoming[in_offset + 1])
                    throw std::runtime_error ("invalid STREAM header");
                uint32_t network_length;
                std::memcpy (&network_length, incoming.data () + in_offset + 2, 4);
                const uint32_t length = ntohl (network_length);
                if (length == 0 || length > perf::multi::stream_max_frame_body_size)
                    throw std::runtime_error ("invalid STREAM frame length");
                if (incoming.size () - in_offset < 6 + length)
                    break;
                const std::string_view body_text (incoming.data () + in_offset + 6, length);
                in_offset += 6 + length;
                if (body_text == "{\"stop\":true}") {
                    stopped = true;
                    break;
                }
                const auto verified = validate (body_text, mode, size, payload);
                ++received;
                if (verified.measured) {
                    if (measure_start == clock_t::time_point{}) {
                        measure_start = clock_t::now ();
                        cpu_start = cpu_seconds ();
                    }
                    if (measure_end == clock_t::time_point{}
                        && clock_t::now () - measure_start < std::chrono::seconds (duration)) {
                        ++measured;
                        measured_bytes += 6 + length;
                    }
                }
                if (mode == "request") {
                    const std::string cell = mode + "-" + std::to_string (size);
                    const std::string phase = verified.measured ? "measured" : "warmup";
                    const std::string client = std::to_string (verified.client);
                    const std::string stamp =
                      std::to_string (std::chrono::duration_cast<std::chrono::nanoseconds> (
                                        clock_t::now ().time_since_epoch ())
                                        .count ());
                    std::string reply;
                    reply.reserve (payload.size () + 250);
                    reply += "{\"runId\":\"binding-comparison\",\"cellId\":\"" + cell;
                    reply += "\",\"resetSeq\":\"" + std::string (verified.measured ? "1" : "0");
                    reply += "\",\"phase\":\"" + phase + "\",\"clientId\":" + client;
                    reply += ",\"sequence\":\"" + verified.sequence;
                    reply += "\",\"correlationId\":\"" + cell + "/" + phase + "/" + client + "/"
                             + verified.sequence;
                    reply += "\",\"receivedTicks\":\"" + stamp;
                    reply += "\",\"clockDomainId\":\"binding-cpp-steady\",\"payload\":\"" + payload
                             + "\"}";
                    outgoing += frame (reply);
                }
            }
        }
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
    }
    ::close (fd);
    if (!stopped || incoming.size () != in_offset || !outgoing.empty () || received == 0
        || measure_start == clock_t::time_point{})
        throw std::runtime_error ("peer stopped before verified drain");
    if (measure_end == clock_t::time_point{}) {
        measure_end = clock_t::now ();
        cpu_end = cpu_seconds ();
    }
    const double wall = std::chrono::duration<double> (measure_end - measure_start).count ();
    std::cout << json{{"peerMeasurementSeconds", wall},
                      {"peerCpuCores", (cpu_end - cpu_start) / wall},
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
