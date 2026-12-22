/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/transport/endpoint_notation.hpp"

#include <cstddef>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

namespace zlink::framework::runtime::transport
{

inline constexpr std::string_view tcp_endpoint_prefix = "tcp://";

inline constexpr char default_security_identity[] = "default";
inline constexpr char plaintext_security_identity[] = "plaintext";

namespace detail
{

struct ipv6_component_t
{
    int groups = 0;
    bool all_zero = false;
};

inline std::optional<ipv6_component_t> parse_ipv6_component (std::string_view component,
                                                             bool allow_ipv4_tail) noexcept
{
    if (component.empty ())
        return std::nullopt;
    if (component.find ('.') != std::string_view::npos) {
        if (!allow_ipv4_tail)
            return std::nullopt;
        int octets = 0;
        bool all_zero = true;
        std::size_t start = 0;
        while (start <= component.size ()) {
            const auto end = component.find ('.', start);
            const auto length =
              end == std::string_view::npos ? component.size () - start : end - start;
            if (length == 0 || length > 3)
                return std::nullopt;
            unsigned value = 0;
            for (std::size_t index = start; index < start + length; ++index) {
                const auto character = component[index];
                if (character < '0' || character > '9')
                    return std::nullopt;
                value = value * 10u + static_cast<unsigned> (character - '0');
            }
            if (value > 255u)
                return std::nullopt;
            all_zero = all_zero && value == 0;
            ++octets;
            if (end == std::string_view::npos)
                break;
            start = end + 1;
        }
        return octets == 4 ? std::optional<ipv6_component_t>{{2, all_zero}} : std::nullopt;
    }
    if (component.size () > 4)
        return std::nullopt;
    unsigned value = 0;
    for (const auto character : component) {
        unsigned digit = 0;
        if (character >= '0' && character <= '9')
            digit = static_cast<unsigned> (character - '0');
        else if (character >= 'a' && character <= 'f')
            digit = static_cast<unsigned> (character - 'a') + 10u;
        else if (character >= 'A' && character <= 'F')
            digit = static_cast<unsigned> (character - 'A') + 10u;
        else
            return std::nullopt;
        value = (value << 4u) | digit;
    }
    return ipv6_component_t{1, value == 0};
}

inline bool
parse_ipv6_side (std::string_view side, bool allow_ipv4_tail, int &groups, bool &all_zero) noexcept
{
    if (side.empty ())
        return true;
    std::size_t start = 0;
    while (start <= side.size ()) {
        const auto end = side.find (':', start);
        const auto component =
          side.substr (start, end == std::string_view::npos ? side.size () - start : end - start);
        const auto parsed =
          parse_ipv6_component (component, allow_ipv4_tail && end == std::string_view::npos);
        if (!parsed)
            return false;
        groups += parsed->groups;
        all_zero = all_zero && parsed->all_zero;
        if (end == std::string_view::npos)
            break;
        start = end + 1;
    }
    return true;
}

inline bool is_zero_ipv6 (std::string_view host) noexcept
{
    if (host.size () >= 2 && host.front () == '[' && host.back () == ']')
        host = host.substr (1, host.size () - 2);
    if (const auto scope = host.find ('%'); scope != std::string_view::npos) {
        if (scope == 0 || scope + 1 >= host.size ())
            return false;
        host = host.substr (0, scope);
    }
    if (host.empty () || host.find (':') == std::string_view::npos
        || host.find ('[') != std::string_view::npos || host.find (']') != std::string_view::npos)
        return false;

    const auto compression = host.find ("::");
    if (compression != std::string_view::npos
        && host.find ("::", compression + 2) != std::string_view::npos)
        return false;

    int groups = 0;
    bool all_zero = true;
    if (compression == std::string_view::npos) {
        if (!parse_ipv6_side (host, true, groups, all_zero))
            return false;
        return groups == 8 && all_zero;
    }

    if (!parse_ipv6_side (host.substr (0, compression), false, groups, all_zero)
        || !parse_ipv6_side (host.substr (compression + 2), true, groups, all_zero))
        return false;
    return groups < 8 && all_zero;
}

} // namespace detail

inline bool is_wildcard_host (std::string_view host) noexcept
{
    return host == "0.0.0.0" || host == "*" || detail::is_zero_ipv6 (host);
}

namespace detail
{

inline bool is_ipv4_loopback (std::string_view host) noexcept
{
    int octets = 0;
    unsigned first_octet = 0;
    std::size_t start = 0;
    while (start <= host.size ()) {
        const auto end = host.find ('.', start);
        const auto length = end == std::string_view::npos ? host.size () - start : end - start;
        if (length == 0 || length > 3)
            return false;
        unsigned value = 0;
        for (std::size_t index = start; index < start + length; ++index) {
            const auto ch = host[index];
            if (ch < '0' || ch > '9')
                return false;
            value = value * 10u + static_cast<unsigned> (ch - '0');
        }
        if (value > 255u)
            return false;
        if (octets == 0)
            first_octet = value;
        ++octets;
        if (end == std::string_view::npos)
            break;
        start = end + 1;
    }
    return octets == 4 && first_octet == 127u;
}

inline bool is_ipv6_loopback (std::string_view host) noexcept
{
    if (host.size () >= 2 && host.front () == '[' && host.back () == ']')
        host = host.substr (1, host.size () - 2);
    if (host == "::1")
        return true;
    if (host.empty () || host.find (':') == std::string_view::npos)
        return false;
    // Check uncompressed/padded ::1 forms (7 zero groups followed by 0001).
    const auto last_colon = host.rfind (':');
    const auto tail = host.substr (last_colon + 1);
    if (tail.empty () || tail.size () > 4)
        return false;
    unsigned tail_val = 0;
    for (const auto ch : tail) {
        unsigned digit = 0;
        if (ch >= '0' && ch <= '9')
            digit = static_cast<unsigned> (ch - '0');
        else if (ch >= 'a' && ch <= 'f')
            digit = static_cast<unsigned> (ch - 'a') + 10u;
        else if (ch >= 'A' && ch <= 'F')
            digit = static_cast<unsigned> (ch - 'A') + 10u;
        else
            return false;
        tail_val = (tail_val << 4u) | digit;
    }
    if (tail_val != 1u)
        return false;
    std::string zeroed (host.substr (0, last_colon + 1));
    zeroed.push_back ('0');
    return is_zero_ipv6 (zeroed);
}

struct parsed_host_port_endpoint_t
{
    std::string_view scheme;
    std::string_view host;
    std::string_view port;
    std::string_view path;
};

inline std::optional<parsed_host_port_endpoint_t>
parse_host_port_endpoint (std::string_view endpoint) noexcept
{
    const auto sep = endpoint.find ("://");
    if (sep == std::string_view::npos || sep == 0)
        return std::nullopt;
    const auto scheme = endpoint.substr (0, sep);
    if (scheme == "ipc" || scheme == "inproc")
        return std::nullopt;
    const auto rest = endpoint.substr (sep + 3);
    const auto slash = rest.find ('/');
    const auto authority = slash == std::string_view::npos ? rest : rest.substr (0, slash);
    const auto path = slash == std::string_view::npos ? std::string_view{} : rest.substr (slash);
    if (authority.empty ())
        return std::nullopt;
    std::string_view host;
    std::string_view port;
    if (authority.front () == '[') {
        const auto close = authority.find (']');
        if (close == std::string_view::npos || close + 2 >= authority.size ()
            || authority[close + 1] != ':')
            return std::nullopt;
        host = authority.substr (1, close - 1);
        port = authority.substr (close + 2);
    } else {
        const auto colon = authority.rfind (':');
        if (colon == std::string_view::npos || colon == 0 || colon + 1 >= authority.size ())
            return std::nullopt;
        host = authority.substr (0, colon);
        port = authority.substr (colon + 1);
    }
    if (host.empty () || port.empty ())
        return std::nullopt;
    for (const auto ch : port) {
        if (ch < '0' || ch > '9')
            return std::nullopt;
    }
    return parsed_host_port_endpoint_t{scheme, host, port, path};
}

} // namespace detail

// Spec 03-client-server-channel.ko.md:172-176 (1ec69db828):
// A manual endpoint matches the same-process local Server when the Server binds
// wildcard or loopback, scheme/port/path match, and the manual host is a loopback
// notation (localhost, 127.0.0.0/8, ::1), with numeric addresses matching the
// listener's IPv4/IPv6 address family.
inline bool manual_matches_local_server (std::string_view manual_endpoint,
                                         std::string_view local_bound_endpoint)
{
    const auto norm_manual = normalize_endpoint (manual_endpoint);
    const auto norm_local = normalize_endpoint (local_bound_endpoint);
    const auto manual = detail::parse_host_port_endpoint (norm_manual);
    const auto local = detail::parse_host_port_endpoint (norm_local);
    if (!manual || !local)
        return false;
    if (manual->scheme != local->scheme || manual->port != local->port
        || manual->path != local->path)
        return false;
    const bool local_is_any = local->host == "*";
    const bool local_is_v4 = local->host == "0.0.0.0" || detail::is_ipv4_loopback (local->host)
                             || local->host == "localhost";
    const bool local_is_v6 =
      detail::is_zero_ipv6 (local->host) || detail::is_ipv6_loopback (local->host);
    if (!local_is_any && !local_is_v4 && !local_is_v6)
        return false;
    if (manual->host == "localhost")
        return true;
    if (detail::is_ipv4_loopback (manual->host))
        return local_is_v4 || local_is_any;
    if (detail::is_ipv6_loopback (manual->host))
        return local_is_v6 || local_is_any;
    return false;
}

/* Resolves the host that a remote process uses for a bound listener.  This is
 * the single policy seam shared by every listener kind: an omitted advertise
 * host preserves a concrete bind host and maps a wildcard bind to the
 * loopback address in the same address family. */
inline std::string advertised_host (std::string_view bound_host,
                                    const std::optional<std::string> &configured_advertise_host,
                                    std::string_view listener_kind)
{
    if (configured_advertise_host) {
        if (is_wildcard_host (*configured_advertise_host))
            throw std::invalid_argument (
              std::string (listener_kind)
              + " advertise host must be a remotely reachable, non-wildcard host");
        return *configured_advertise_host;
    }
    if (!is_wildcard_host (bound_host))
        return std::string (bound_host);
    return detail::is_zero_ipv6 (bound_host) ? "::1" : "127.0.0.1";
}

/* Resolves the endpoint that a remote process uses after a listener has bound.
 * The caller supplies the listener kind only for a useful configuration error;
 * endpoint parsing and IPv6 formatting remain in this one runtime seam. */
inline std::string advertised_tcp_endpoint (std::string bound_endpoint,
                                            const std::optional<std::string> &advertise_host,
                                            std::string_view listener_kind)
{
    const auto port_separator = bound_endpoint.rfind (':');
    if (!bound_endpoint.starts_with (tcp_endpoint_prefix) || port_separator == std::string::npos
        || port_separator < tcp_endpoint_prefix.size ()) {
        if (!advertise_host)
            return normalize_endpoint (bound_endpoint);
        throw std::invalid_argument (std::string (listener_kind)
                                     + " advertise host requires a TCP bind endpoint");
    }

    const auto bound_host =
      std::string_view (bound_endpoint)
        .substr (tcp_endpoint_prefix.size (), port_separator - tcp_endpoint_prefix.size ());
    const auto host =
      bracket_ipv6_host (advertised_host (bound_host, advertise_host, listener_kind));
    return normalize_endpoint (std::string (tcp_endpoint_prefix) + host
                               + bound_endpoint.substr (port_separator));
}

} // namespace zlink::framework::runtime::transport
