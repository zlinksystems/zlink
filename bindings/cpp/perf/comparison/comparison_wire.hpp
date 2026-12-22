/* SPDX-License-Identifier: MPL-2.0 */
#pragma once

#include <zlink.hpp>
#include <yyjson.h>

#include <charconv>
#include <chrono>
#include <cstdlib>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>

namespace perf::comparison
{
using clock_t = std::chrono::steady_clock;
inline constexpr std::string_view clock_domain = "binding-cpp-monotonic";

inline int64_t ticks ()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds> (
             clock_t::now ().time_since_epoch ())
      .count ();
}

// User and system time of every thread of this process.
inline double cpu_seconds ()
{
    timespec cpu{};
    if (clock_gettime (CLOCK_PROCESS_CPUTIME_ID, &cpu) != 0)
        throw std::runtime_error ("cannot read the process CPU clock");
    return cpu.tv_sec + cpu.tv_nsec / 1e9;
}

inline std::string_view body (const zlink::message_t &message)
{
    return {reinterpret_cast<const char *> (message.data ()), message.size ()};
}

template <typename T> T decimal (std::string_view text)
{
    T value{};
    const auto [end, error] = std::from_chars (text.data (), text.data () + text.size (), value);
    if (error != std::errc{} || end != text.data () + text.size ()
        || std::to_string (value) != text)
        throw std::runtime_error ("invalid decimal field");
    return value;
}

struct json_t
{
    std::unique_ptr<yyjson_mut_doc, decltype (&yyjson_mut_doc_free)> doc{
      yyjson_mut_doc_new (nullptr), yyjson_mut_doc_free};
    yyjson_mut_val *root = yyjson_mut_obj (doc.get ());

    json_t ()
    {
        if (!root)
            throw std::bad_alloc ();
        yyjson_mut_doc_set_root (doc.get (), root);
    }

    void text (const char *key, std::string_view value)
    {
        yyjson_mut_obj_add_strncpy (doc.get (), root, key, value.data (), value.size ());
    }

    void payload (std::string_view value)
    {
        yyjson_mut_obj_add_strn (doc.get (), root, "payload", value.data (), value.size ());
    }

    void replace_text (const char *key, std::string_view value)
    {
        auto *field = yyjson_mut_obj_get (root, key);
        if (!field || !yyjson_mut_set_strn (field, value.data (), value.size ()))
            throw std::runtime_error ("could not update comparison JSON field");
    }

    void number (const char *key, uint64_t value)
    {
        yyjson_mut_obj_add_uint (doc.get (), root, key, value);
    }

    void real (const char *key, double value)
    {
        yyjson_mut_obj_add_real (doc.get (), root, key, value);
    }

    void null (const char *key) { yyjson_mut_obj_add_null (doc.get (), root, key); }

    std::string serialize () const
    {
        size_t size = 0;
        std::unique_ptr<char, decltype (&std::free)> bytes{yyjson_mut_write (doc.get (), 0, &size),
                                                           std::free};
        if (!bytes)
            throw std::runtime_error ("could not serialize comparison JSON");
        return {bytes.get (), size};
    }
};

struct parsed_t
{
    std::unique_ptr<yyjson_doc, decltype (&yyjson_doc_free)> doc;
    yyjson_val *root;

    explicit parsed_t (std::string_view bytes) :
        doc (yyjson_read (bytes.data (), bytes.size (), 0), yyjson_doc_free),
        root (yyjson_doc_get_root (doc.get ()))
    {
        if (!yyjson_is_obj (root))
            throw std::runtime_error ("expected comparison JSON object");
    }

    std::string_view text (const char *key) const
    {
        auto *value = yyjson_obj_get (root, key);
        if (!yyjson_is_str (value))
            throw std::runtime_error (std::string ("invalid field ") + key);
        return {yyjson_get_str (value), yyjson_get_len (value)};
    }
};

struct identity_t
{
    std::string_view run, cell, phase;
    int stream;
    uint64_t sequence;

    std::string correlation () const
    {
        return std::string (cell) + "/" + std::string (phase) + "/" + std::to_string (stream) + "/"
               + std::to_string (sequence);
    }

    std::string_view reset () const { return phase == "warmup" ? "0" : "1"; }

    void encode (json_t &json) const
    {
        json.text ("runId", run);
        json.text ("cellId", cell);
        json.text ("phase", phase);
        json.text ("resetSeq", reset ());
        json.number ("clientId", stream);
        json.text ("sequence", std::to_string (sequence));
        json.text ("correlationId", correlation ());
    }

    void validate (const parsed_t &json, std::string_view payload) const
    {
        auto *client = yyjson_obj_get (json.root, "clientId");
        if (json.text ("runId") != run || json.text ("cellId") != cell
            || json.text ("phase") != phase || json.text ("resetSeq") != reset ()
            || !yyjson_is_int (client) || yyjson_get_sint (client) != stream
            || decimal<uint64_t> (json.text ("sequence")) != sequence
            || json.text ("correlationId") != correlation () || json.text ("payload") != payload
            || json.text ("clockDomainId").empty ())
            throw std::runtime_error ("invalid echo identity or payload");
    }
};

class stream_request_t
{
  public:
    stream_request_t (const identity_t &id, std::string_view payload)
    {
        id.encode (_dto);
        _dto.text ("sentTicks", "0");
        _dto.text ("clockDomainId", clock_domain);
        _dto.null ("returnSpotId");
        _dto.null ("returnChannel");
        _dto.payload (payload);
    }

    void set_phase (std::string_view phase, std::string_view reset)
    {
        _dto.replace_text ("phase", phase);
        _dto.replace_text ("resetSeq", reset);
    }

    std::string serialize (const identity_t &id, int64_t sent)
    {
        _sequence = std::to_string (id.sequence);
        _correlation = id.correlation ();
        _sent_ticks = std::to_string (sent);
        _dto.replace_text ("sequence", _sequence);
        _dto.replace_text ("correlationId", _correlation);
        _dto.replace_text ("sentTicks", _sent_ticks);
        return _dto.serialize ();
    }

  private:
    json_t _dto;
    std::string _sequence, _correlation, _sent_ticks;
};

inline std::string payload_pattern (int size)
{
    static constexpr char alphabet[] =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    out.reserve (static_cast<size_t> ((size + 2) / 3 * 4));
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

inline void print (const json_t &json)
{
    std::cout << json.serialize () << std::endl;
}

inline void ready (std::string_view endpoint = {})
{
    std::ifstream maps ("/proc/self/maps");
    std::string line, loaded;
    while (std::getline (maps, line)) {
        const auto offset = line.find ('/');
        if (offset == std::string::npos || line.find ("libzlink.so", offset) == std::string::npos)
            continue;
        const auto path = line.substr (offset);
        if (!loaded.empty () && loaded != path)
            throw std::runtime_error ("multiple loaded Core libraries");
        loaded = path;
    }
    if (loaded.empty ())
        throw std::runtime_error ("loaded Core library not found");
    json_t json;
    json.text ("loadedCoreFile", loaded);
    json.text ("loadedBindingFile", std::filesystem::read_symlink ("/proc/self/exe").string ());
    if (!endpoint.empty ())
        json.text ("endpoint", endpoint);
    print (json);
}

inline void configure_hwm (zlink::context_t &context)
{
    auto options = context.options ();
    options.auto_hwm_enabled (true);
    options.core_hwm_profile (zlink::auto_hwm_profile::balanced);
}

void run_peer (const std::string &mode,
               int size,
               const std::string &run,
               const std::string &cell,
               const std::string &handling);
} // namespace perf::comparison
