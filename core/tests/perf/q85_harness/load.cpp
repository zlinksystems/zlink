// SPDX-License-Identifier: MPL-2.0

#include "endpoint.hpp"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <thread>
#include <vector>

namespace q85
{
namespace
{
using clock_t = std::chrono::steady_clock;
using us_t = std::chrono::microseconds;
using namespace std::chrono_literals;

constexpr auto poll_period = 1ms;
constexpr uint64_t second_us = 1000000;

uint64_t now_us ()
{
    return std::chrono::duration_cast<us_t> (clock_t::now ().time_since_epoch ()).count ();
}

void write_u64 (uint8_t *bytes_, uint64_t value_)
{
    for (int i = 7; i >= 0; --i) {
        bytes_[i] = static_cast<uint8_t> (value_);
        value_ >>= 8;
    }
}

uint64_t read_u64 (const uint8_t *bytes_)
{
    uint64_t value = 0;
    for (int i = 0; i < 8; ++i)
        value = (value << 8) | bytes_[i];
    return value;
}

payload_t payload (uint64_t seq_, uint64_t sent_us_)
{
    payload_t bytes{};
    write_u64 (bytes.data (), seq_);
    write_u64 (bytes.data () + 8, sent_us_);
    return bytes;
}

struct arrival_t
{
    frame_t frame;
    uint64_t recv_us;
};

struct schedule_t
{
    bool reliable;
    unsigned hz;
    uint64_t phase_us;
    uint64_t attempts = 0;
    uint64_t rejected = 0;

    uint64_t next_due (uint64_t start_) const
    {
        return start_ + phase_us + attempts * second_us / hz;
    }

    void send_due (endpoint_t &endpoint_, uint64_t start_, uint64_t now_)
    {
        if (now_ < next_due (start_))
            return;
        ++attempts;
        if (!endpoint_.send (reliable, payload (attempts, now_)))
            ++rejected;
    }
};

void bootstrap (endpoint_t &endpoint_, bool server_)
{
    const auto deadline = clock_t::now () + 12s;
    bool probe_sent = false;
    while (clock_t::now () < deadline) {
        frame_t frame{};
        if (endpoint_.poll (frame)) {
            require (endpoint_.ready () && frame.reliable && frame.seq == 0, "invalid probe");
            if (server_)
                require (endpoint_.send (true, payload (0, now_us ())), "send probe reply");
            return;
        }
        if (!server_ && !probe_sent && endpoint_.ready ()) {
            require (endpoint_.send (true, payload (0, now_us ())), "send probe");
            probe_sent = true;
        }
        std::this_thread::sleep_for (poll_period);
    }
    throw std::runtime_error ("connection/probe deadline");
}

void run (endpoint_t &endpoint_, bool server_, unsigned hz_, unsigned seconds_,
          const std::string &output_)
{
    const std::string side = server_ ? "server" : "client";
    bootstrap (endpoint_, server_);
    const auto attempt_path = output_ + "/" + side + "-attempts.csv";
    std::ofstream ready (output_ + "/" + side + ".ready");
    ready.close ();
    require (ready.good (), "write readiness");

    uint64_t start = 0;
    const auto gate_deadline = clock_t::now () + 5s;
    while (!start && clock_t::now () < gate_deadline) {
        frame_t frame{};
        require (!endpoint_.poll (frame), "unexpected frame before start");
        std::ifstream gate (output_ + "/start-us");
        gate >> start;
        if (!start)
            std::this_thread::sleep_for (poll_period);
    }
    require (start > now_us (), "missed start gate");
    const uint64_t end = start + seconds_ * second_us;

    std::vector<arrival_t> arrivals;
    arrivals.reserve ((hz_ + 1) * seconds_);
    schedule_t unreliable{false, hz_, 0};
    schedule_t reliable{true, 1, 250000};
    for (uint64_t now = now_us (); now < end + 3 * second_us; now = now_us ()) {
        frame_t frame{};
        while (endpoint_.poll (frame)) {
            const auto recv_us = now_us ();
            if (recv_us >= end + 3 * second_us)
                break;
            require (frame.seq > 0 && frame.sent_us >= start && frame.sent_us < end
                       && frame.sent_us <= recv_us, "frame outside the send window");
            arrivals.push_back ({frame, recv_us});
        }
        now = now_us ();
        if (now < end) {
            unreliable.send_due (endpoint_, start, now);
            reliable.send_due (endpoint_, start, now);
            // Wake for the next send deadline even between receive polls.
            // A full poll-period slip can collapse two 60 Hz sends into one
            // 16 ms latest-only server transport tick.
            const auto next_send = std::min ({unreliable.next_due (start),
                                              reliable.next_due (start), end});
            const auto wake = std::min (next_send, now + poll_period.count () * 1000);
            std::this_thread::sleep_until (clock_t::time_point (us_t (wake)));
        } else {
            std::this_thread::sleep_for (poll_period);
        }
    }
    require (unreliable.attempts == hz_ * seconds_ && reliable.attempts == seconds_,
             "scheduler missed send slots");
    std::ofstream csv (output_ + "/" + side + "-frames.csv");
    csv << "side,seq,channel,sent_us,recv_us\n";
    for (const auto &arrival : arrivals) {
        csv << side << ',' << arrival.frame.seq << ','
            << (arrival.frame.reliable ? "reliable" : "unreliable") << ','
            << arrival.frame.sent_us << ',' << arrival.recv_us << '\n';
    }
    csv.close ();
    require (csv.good (), "write receive CSV");
    std::ofstream attempts (attempt_path);
    attempts << "side,channel,attempts,rejected\n"
             << side << ",unreliable," << unreliable.attempts << ',' << unreliable.rejected << '\n'
             << side << ",reliable," << reliable.attempts << ',' << reliable.rejected << '\n';
    attempts.close ();
    require (attempts.good (), "write attempts CSV");
    std::ofstream done (output_ + "/" + side + ".done");
    done.close ();
    require (done.good (), "write completion marker");

    // Keep the connection alive until both peers have finished their receive drain.
    const auto close_deadline = clock_t::now () + 5s;
    while (!std::ifstream (output_ + "/close")) {
        require (clock_t::now () < close_deadline, "close gate deadline");
        std::this_thread::sleep_for (poll_period);
    }
}
}

frame_t decode_payload_header (bool reliable_, const uint8_t *header_)
{
    return {reliable_, read_u64 (header_), read_u64 (header_ + 8)};
}
}

int main (int argc, char **argv)
{
    try {
        q85::require (argc == 7, "usage: endpoint PORT HZ SECONDS OUTPUT_DIR CERT KEY");
        const auto number = [](const char *text_, unsigned max_) {
            size_t end = 0;
            const std::string text (text_);
            const auto value = std::stoul (text, &end);
            q85::require (end == text.size () && value > 0 && value <= max_, "invalid number");
            return static_cast<unsigned> (value);
        };
        auto endpoint = q85::open_endpoint (number (argv[1], 65535), argv[5], argv[6]);
        if (Q85_SERVER) {
            std::ofstream bound (std::string (argv[4]) + "/server.bound");
            bound.close ();
            q85::require (bound.good (), "write bind marker");
        }
        q85::run (*endpoint, Q85_SERVER, number (argv[2], 1000), number (argv[3], 3600), argv[4]);
    } catch (const std::exception &error) {
        std::fprintf (stderr, "%s\n", error.what ());
        return 1;
    }
}
