/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/application_envelope_encoder.hpp"

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace zlink::framework::runtime::protocol
{
struct application_payload_t
{
    using multipart_t = std::vector<zlink::message_t>;

    application_payload_t () = default;
    application_payload_t (const application_payload_t &other);
    application_payload_t &operator= (const application_payload_t &other);
    application_payload_t (application_payload_t &&) noexcept = default;
    application_payload_t &operator= (application_payload_t &&) noexcept = default;
    application_payload_t (std::string packet,
                           std::string content,
                           std::vector<std::uint8_t> bytes,
                           std::optional<std::string> flow = {},
                           std::optional<flow_origin_t> origin = {}) :
        flow_id (std::move (flow)),
        flow_origin (origin),
        _body (byte_payload_t{std::move (packet), std::move (content), std::move (bytes)})
    {
    }

    static application_payload_t from_envelope_encoder (application_envelope_encoder_t encode);
    const application_envelope_encoder_t *envelope_encoder () const noexcept
    {
        return std::get_if<application_envelope_encoder_t> (&_body);
    }
    static application_payload_t from_parts (const multipart_t &parts);
    static application_payload_t from_parts (multipart_t &&parts);
    const multipart_t *parts () const noexcept { return std::get_if<multipart_t> (&_body); }
    static application_payload_t from_service_frame (
      std::string packet, std::string content, zlink::message_t frame);
    const zlink::message_t *service_frame () const noexcept;
    std::span<const std::uint8_t> payload_view () const;
    const std::vector<std::uint8_t> &payload_bytes () const;
    std::vector<std::uint8_t> &payload_bytes ();

    void release_body ()
    {
        if (envelope_encoder () || parts ()) {
            _body = multipart_t{};
            return;
        }
        std::get<byte_payload_t> (_body).bytes = std::vector<std::uint8_t>{};
    }
    const std::string &packet_name () const noexcept;
    const std::string &content_type () const noexcept;
    std::optional<std::string> flow_id;
    std::optional<flow_origin_t> flow_origin;

    friend bool operator== (const application_payload_t &, const application_payload_t &);

  private:
    // The codec owns one body representation and materializes it only on demand.
    struct byte_payload_t
    {
        std::string packet_name;
        std::string content_type;
        std::variant<std::vector<std::uint8_t>, zlink::message_t> bytes;
    };
    void materialize_envelope () const;
    mutable std::variant<byte_payload_t, multipart_t, application_envelope_encoder_t> _body;
};

}
