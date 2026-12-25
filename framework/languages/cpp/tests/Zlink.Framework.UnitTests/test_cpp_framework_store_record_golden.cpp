/* SPDX-License-Identifier: Elastic-2.0 */

// Target-contract pin for checklist C-3 (store record golden fixture:
// 21-location-runtime.md#2.4, 22-location-store-redis.md#7). This test
// consumes golden/store-record-v1.json directly. Both the SHA-256 and the
// cmsgpack member decoder below are written from scratch against,
// respectively, FIPS 180-4 and the MessagePack type table in
// 22-location-store-redis.md#7 (str family for strings/bytes, unsigned int
// family for expiresAtMs, bool for tombstone), so this is a fourth
// independent cross-check alongside the node/java/dotnet decoders and the
// golden's own generation script (verified against real Redis Lua
// cmsgpack.pack output).
//
// The sol-review finding-3 block near the end of main() also drives a
// record through the real production writer (provider_location_repository_t
// over a fake in-memory store), which is why this target links zlink::framework
// unlike the rest of the file's from-scratch/no-link-library checks above it.

#include <algorithm>
#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <iostream>
#include <nlohmann/json.hpp>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

// Checklist C-4 (cpp store-record convergence): reuse the production
// SHA-256 and base64 codecs here (POSDDD) instead of hand-rolling a fourth
// copy of either. zlink/locations/redis.hpp's format-tag/cmsgpack decode
// helpers (zlink::framework::redis::detail::*) are header-only outside the
// ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT guard, so they link here
// with no redis++ dependency. in_memory_store_providers.hpp and
// provider_location_repository.hpp (below) are the real production writer
// driven by the finding-3 block near the end of main(); unlike the headers
// above, that does pull in zlink::framework (see the CMakeLists.txt target).
#include "../support/cpp_source_root.hpp"
#include "../support/provider_location_repository_test_access.hpp"
#include "runtime/locations/base64.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/sha256.hpp"
#include <zlink/locations/redis.hpp>

#include <chrono>

namespace
{

std::vector<std::byte> bytes (std::string_view value)
{
    const auto *first = reinterpret_cast<const std::byte *> (value.data ());
    return {first, first + value.size ()};
}

std::vector<std::uint8_t> from_hex (const std::string &value)
{
    const auto digit = [] (char ch) -> unsigned char {
        if (ch >= '0' && ch <= '9')
            return static_cast<unsigned char> (ch - '0');
        if (ch >= 'a' && ch <= 'f')
            return static_cast<unsigned char> (ch - 'a' + 10);
        assert (false);
        return 0;
    };
    assert (value.size () % 2 == 0);
    std::vector<std::uint8_t> result;
    result.reserve (value.size () / 2);
    for (std::size_t index = 0; index < value.size (); index += 2)
        result.push_back (
          static_cast<std::uint8_t> ((digit (value[index]) << 4) | digit (value[index + 1])));
    return result;
}

std::string to_hex (const std::uint8_t *data, std::size_t size)
{
    static const char digits[] = "0123456789abcdef";
    std::string result;
    result.reserve (size * 2);
    for (std::size_t index = 0; index < size; ++index) {
        result.push_back (digits[data[index] >> 4]);
        result.push_back (digits[data[index] & 0x0f]);
    }
    return result;
}

// Minimal from-scratch SHA-256 (FIPS 180-4), test-only.
std::array<std::uint8_t, 32> sha256 (const std::vector<std::uint8_t> &input)
{
    static const std::uint32_t k[64] = {
      0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
      0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
      0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
      0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
      0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
      0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
      0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
      0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
      0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
      0xc67178f2};
    std::uint32_t h[8] = {0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
                          0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19};

    std::vector<std::uint8_t> message (input);
    const std::uint64_t bit_length = static_cast<std::uint64_t> (input.size ()) * 8;
    message.push_back (0x80);
    while (message.size () % 64 != 56)
        message.push_back (0x00);
    for (int shift = 56; shift >= 0; shift -= 8)
        message.push_back (static_cast<std::uint8_t> (bit_length >> shift));

    const auto rotr = [] (std::uint32_t value, int bits) -> std::uint32_t {
        return (value >> bits) | (value << (32 - bits));
    };

    for (std::size_t chunk = 0; chunk < message.size (); chunk += 64) {
        std::uint32_t w[64];
        for (int index = 0; index < 16; ++index) {
            w[index] = (static_cast<std::uint32_t> (message[chunk + index * 4]) << 24)
                       | (static_cast<std::uint32_t> (message[chunk + index * 4 + 1]) << 16)
                       | (static_cast<std::uint32_t> (message[chunk + index * 4 + 2]) << 8)
                       | (static_cast<std::uint32_t> (message[chunk + index * 4 + 3]));
        }
        for (int index = 16; index < 64; ++index) {
            const std::uint32_t s0 =
              rotr (w[index - 15], 7) ^ rotr (w[index - 15], 18) ^ (w[index - 15] >> 3);
            const std::uint32_t s1 =
              rotr (w[index - 2], 17) ^ rotr (w[index - 2], 19) ^ (w[index - 2] >> 10);
            w[index] = w[index - 16] + s0 + w[index - 7] + s1;
        }

        std::uint32_t a = h[0], b = h[1], c = h[2], d = h[3];
        std::uint32_t e = h[4], f = h[5], g = h[6], hh = h[7];
        for (int index = 0; index < 64; ++index) {
            const std::uint32_t s1 = rotr (e, 6) ^ rotr (e, 11) ^ rotr (e, 25);
            const std::uint32_t ch = (e & f) ^ (~e & g);
            const std::uint32_t temp1 = hh + s1 + ch + k[index] + w[index];
            const std::uint32_t s0 = rotr (a, 2) ^ rotr (a, 13) ^ rotr (a, 22);
            const std::uint32_t maj = (a & b) ^ (a & c) ^ (b & c);
            const std::uint32_t temp2 = s0 + maj;
            hh = g;
            g = f;
            f = e;
            e = d + temp1;
            d = c;
            c = b;
            b = a;
            a = temp1 + temp2;
        }
        h[0] += a;
        h[1] += b;
        h[2] += c;
        h[3] += d;
        h[4] += e;
        h[5] += f;
        h[6] += g;
        h[7] += hh;
    }

    std::array<std::uint8_t, 32> digest{};
    for (int index = 0; index < 8; ++index) {
        digest[index * 4] = static_cast<std::uint8_t> (h[index] >> 24);
        digest[index * 4 + 1] = static_cast<std::uint8_t> (h[index] >> 16);
        digest[index * 4 + 2] = static_cast<std::uint8_t> (h[index] >> 8);
        digest[index * 4 + 3] = static_cast<std::uint8_t> (h[index]);
    }
    return digest;
}

struct opaque_member_t
{
    std::string original_key;
    std::vector<std::uint8_t> raw_bytes;
    std::string version;
    std::uint64_t expires_at_ms = 0;
    bool tombstone = false;
};

std::uint8_t next_byte (const std::vector<std::uint8_t> &bytes, std::size_t &offset)
{
    assert (offset < bytes.size ());
    return bytes[offset++];
}

std::vector<std::uint8_t> read_str (const std::vector<std::uint8_t> &bytes, std::size_t &offset)
{
    const std::uint8_t tag = next_byte (bytes, offset);
    std::size_t length = 0;
    if ((tag & 0xe0) == 0xa0) {
        length = tag & 0x1f;
    } else if (tag == 0xd9) {
        length = next_byte (bytes, offset);
    } else if (tag == 0xda) {
        length =
          (static_cast<std::size_t> (next_byte (bytes, offset)) << 8) | next_byte (bytes, offset);
    } else if (tag == 0xdb) {
        for (int shift = 0; shift < 4; ++shift)
            length = (length << 8) | next_byte (bytes, offset);
    } else {
        assert (false && "invalid msgpack str tag");
    }
    assert (offset + length <= bytes.size ());
    std::vector<std::uint8_t> value (bytes.begin () + static_cast<long> (offset),
                                     bytes.begin () + static_cast<long> (offset + length));
    offset += length;
    return value;
}

std::uint64_t read_uint (const std::vector<std::uint8_t> &bytes, std::size_t &offset)
{
    const std::uint8_t tag = next_byte (bytes, offset);
    if ((tag & 0x80) == 0)
        return tag;
    if (tag == 0xcc)
        return next_byte (bytes, offset);
    if (tag == 0xcd)
        return (static_cast<std::uint64_t> (next_byte (bytes, offset)) << 8)
               | next_byte (bytes, offset);
    if (tag == 0xce) {
        std::uint64_t value = 0;
        for (int shift = 0; shift < 4; ++shift)
            value = (value << 8) | next_byte (bytes, offset);
        return value;
    }
    if (tag == 0xcf) {
        std::uint64_t value = 0;
        for (int shift = 0; shift < 8; ++shift)
            value = (value << 8) | next_byte (bytes, offset);
        return value;
    }
    assert (false && "invalid msgpack uint tag");
    return 0;
}

bool read_bool (const std::vector<std::uint8_t> &bytes, std::size_t &offset)
{
    const std::uint8_t tag = next_byte (bytes, offset);
    if (tag == 0xc2)
        return false;
    if (tag == 0xc3)
        return true;
    assert (false && "invalid msgpack bool tag");
    return false;
}

opaque_member_t decode_opaque_member (const std::vector<std::uint8_t> &bytes)
{
    std::size_t offset = 0;
    const std::uint8_t array_tag = next_byte (bytes, offset);
    assert ((array_tag & 0xf0) == 0x90 && (array_tag & 0x0f) == 5);
    opaque_member_t member;
    {
        const auto value = read_str (bytes, offset);
        member.original_key.assign (value.begin (), value.end ());
    }
    member.raw_bytes = read_str (bytes, offset);
    {
        const auto value = read_str (bytes, offset);
        member.version.assign (value.begin (), value.end ());
    }
    member.expires_at_ms = read_uint (bytes, offset);
    member.tombstone = read_bool (bytes, offset);
    assert (offset == bytes.size ());
    return member;
}

std::string unescape_nul (std::string value)
{
    const std::string marker = "\\u0000";
    std::size_t position = 0;
    while ((position = value.find (marker, position)) != std::string::npos) {
        value.replace (position, marker.size (), std::string (1, '\0'));
        position += 1;
    }
    return value;
}

// 01-location-runtime §3.4: the ClientServer server and fanout publisher
// descriptors, driven through the production writer and reader. Every case
// reports on its own line, so one wrong field does not hide the others.
class channel_descriptor_golden_t
{
  public:
    explicit channel_descriptor_golden_t (const nlohmann::json &root) : _root (root) {}

    int run ()
    {
        verify<zlink::framework::client_server_server_descriptor_t> (
          "clientServerDescriptor-normal", "client-server-descriptor", "serverRoutingIdHex",
          &repository_t::update_client_server, &repository_t::list_client_servers);
        verify<zlink::framework::fanout_publisher_descriptor_t> (
          "fanoutPublisherDescriptor-normal", "fanout-publisher-descriptor",
          "publisherRoutingIdHex", &repository_t::update_fanout_publisher,
          &repository_t::list_fanout_publishers);
        verify_mesh_rejections ();
        return _failures;
    }

  private:
    using repository_t = zlink::framework::runtime::provider_location_repository_t;
    using store_t = zlink::framework::runtime::in_memory_location_store_t;

    void check (bool passed, const std::string &name)
    {
        std::cerr << (passed ? "ok   " : "FAIL ") << name << '\n';
        if (!passed)
            ++_failures;
    }

    const nlohmann::json &golden_record (std::string_view name) const
    {
        for (const auto &vector : _root.at ("valueVectors").at ("genericOpaqueRecord"))
            if (vector.at ("name").get<std::string> () == name)
                return vector.at ("decoded");
        throw std::runtime_error ("golden record is missing: " + std::string (name));
    }

    std::string golden_key (std::string_view record) const
    {
        for (const auto &vector : _root.at ("keyDerivation")) {
            if (vector.at ("record").get<std::string> () != record)
                continue;
            const auto raw = from_hex (vector.at ("preimageHex").get<std::string> ());
            return {reinterpret_cast<const char *> (raw.data ()), raw.size ()};
        }
        throw std::runtime_error ("golden key is missing: " + std::string (record));
    }

    static void put (store_t &store, const std::string &key, std::string_view value)
    {
        using namespace zlink::framework;
        (void) std::get<store_write_applied_t> (
          store.write ({{}, {store_put_t{{key}, bytes (value), std::nullopt}}}).result ().value ());
    }

    static nlohmann::json stored (store_t &store, const std::string &key)
    {
        using namespace zlink::framework;
        const auto read = store.read ({key}).result ().value ();
        const auto *found = std::get_if<store_found_t> (&read);
        if (found == nullptr)
            return nullptr;
        return nlohmann::json::parse (std::string (
          reinterpret_cast<const char *> (found->value.bytes.data ()), found->value.bytes.size ()));
    }

    // Issues the golden's own (OwnerId, LeaseGeneration): the provider-private
    // counter holds the next lease generation.
    static void
    claim_golden_owner (store_t &store, repository_t &repository, const nlohmann::json &record)
    {
        repository.configure_reclaim_margin (std::chrono::milliseconds::zero ());
        const auto generation = record.at ("leaseGeneration").get<std::string> ();
        put (store, "zlink:v11:owner-counter", generation);
        const auto claimed = repository
                               .claim_owner_lease (record.at ("ownerId").get<std::string> (),
                                                   std::chrono::seconds (30))
                               .result ()
                               .value ();
        if (std::get<zlink::framework::owner_lease_claimed_t> (claimed).token.lease_generation
            != std::stoll (generation))
            throw std::runtime_error ("golden lease generation was not issued");
    }

    static zlink::routing_id_t &
    routing_id (zlink::framework::client_server_server_descriptor_t &value)
    {
        return value.server_rid;
    }

    static zlink::routing_id_t &routing_id (zlink::framework::fanout_publisher_descriptor_t &value)
    {
        return value.publisher_rid;
    }

    template <class Descriptor>
    static Descriptor golden_descriptor (const nlohmann::json &value, const char *routing_id_field)
    {
        const auto text = [&] (const char *field) { return value.at (field).get<std::string> (); };
        Descriptor result;
        result.channel_name = text ("channelName");
        routing_id (result) = zlink::routing_id_t::from_hex (text (routing_id_field));
        result.lifecycle_generation = std::stoull (text ("lifecycleGeneration"));
        result.descriptor_revision = std::stoull (text ("descriptorRevision"));
        result.endpoint = text ("endpoint");
        if constexpr (requires { result.weight; })
            result.weight = value.at ("weight").get<int> ();
        if (text ("state") != "serving")
            throw std::runtime_error ("golden descriptor state changed");
        result.state = zlink::framework::framework_runtime_state_t::serving;
        result.security_identity = text ("securityIdentity");
        result.owner_id = text ("ownerId");
        result.lease_generation = std::stoll (text ("leaseGeneration"));
        result.updated_at = std::chrono::system_clock::time_point (
          std::chrono::milliseconds (std::stoll (text ("updatedAtEpochMs"))));
        return result;
    }

    template <class Descriptor> static bool same (Descriptor left, Descriptor right)
    {
        if constexpr (requires { left.weight; }) {
            if (left.weight != right.weight)
                return false;
        }
        return left.channel_name == right.channel_name && routing_id (left) == routing_id (right)
               && left.lifecycle_generation == right.lifecycle_generation
               && left.descriptor_revision == right.descriptor_revision
               && left.endpoint == right.endpoint && left.state == right.state
               && left.security_identity == right.security_identity
               && left.owner_id == right.owner_id && left.lease_generation == right.lease_generation
               && left.updated_at == right.updated_at;
    }

    template <class Read> void rejects (const std::string &name, Read read)
    {
        try {
            (void) read ();
            check (false, name + " (the record was accepted)");
        }
        catch (const std::exception &error) {
            check (true, name + ": " + error.what ());
        }
    }

    // An unknown state name and a JSON number in a string field are not read
    // as a guess. MeshNode, ClientServer and fanout follow the same rule.
    template <class Read>
    void rejects_wrong_values (const std::string &name, const nlohmann::json &golden, Read read)
    {
        const auto with = [&] (const char *field, nlohmann::json value) {
            auto record = golden;
            record.at ("descriptor").at (field) = std::move (value);
            return record;
        };
        rejects (name + " rejects an unknown state",
                 [&] { return read (with ("state", "paused")); });
        rejects (name + " rejects a numeric state", [&] { return read (with ("state", 1)); });
        for (const char *field :
             {"lifecycleGeneration", "descriptorRevision", "leaseGeneration", "updatedAtEpochMs"})
            rejects (name + " rejects a numeric " + field, [&] {
                return read (with (
                  field, std::stoll (golden.at ("descriptor").at (field).get<std::string> ())));
            });
    }

    template <class Descriptor, class Update, class List>
    void verify (const std::string &name,
                 std::string_view key_record,
                 const char *routing_id_field,
                 Update update,
                 List list)
    {
        using namespace zlink::framework;
        const auto &golden = golden_record (name);
        const auto key = golden_key (key_record);
        const auto descriptor =
          golden_descriptor<Descriptor> (golden.at ("descriptor"), routing_id_field);

        {
            store_t store;
            repository_t repository (store);
            claim_golden_owner (store, repository, golden);
            const auto written =
              (repository.*update) (descriptor, location_write_intent_t::new_claim)
                .result ()
                .value ();
            const auto record = stored (store, key);
            check (written.status == location_write_status_t::stored && record == golden,
                   name + " write: " + record.dump ());
        }

        const auto read = [&] (const nlohmann::json &record) {
            store_t store;
            repository_t repository (store);
            put (store, key, record.dump ());
            return (repository.*list) (descriptor.channel_name, location_page_request_t{})
              .result ()
              .value ()
              .items;
        };
        try {
            const auto items = read (golden);
            check (items.size () == 1 && same (items.front (), descriptor), name + " read");
        }
        catch (const std::exception &error) {
            check (false, name + " read: " + error.what ());
        }

        // Renew compares the stored row, here the bytes another language wrote.
        try {
            store_t store;
            repository_t repository (store);
            claim_golden_owner (store, repository, golden);
            put (store, key, golden.dump ());
            auto next = descriptor;
            ++next.descriptor_revision;
            const auto renewed =
              (repository.*update) (next, location_write_intent_t::renew).result ().value ();
            auto expected = golden;
            expected["descriptorRevision"] = std::to_string (next.descriptor_revision);
            expected["descriptor"]["descriptorRevision"] = expected["descriptorRevision"];
            check (renewed.status == location_write_status_t::stored
                     && stored (store, key) == expected,
                   name + " renew");
        }
        catch (const std::exception &error) {
            check (false, name + " renew: " + error.what ());
        }

        rejects_wrong_values (name, golden, read);
        for (const auto &field : golden.at ("descriptor").items ()) {
            auto record = golden;
            record.at ("descriptor").erase (field.key ());
            rejects (name + " rejects a missing " + field.key (), [&] { return read (record); });
        }
    }

    void verify_mesh_rejections ()
    {
        const std::string name = "meshNodeDescriptor-normal";
        const auto &golden = golden_record (name);
        const auto key = golden_key ("mesh-node-descriptor");
        const auto read = [&] (const nlohmann::json &record) {
            store_t store;
            repository_t repository (store);
            put (store, key, record.dump ());
            return repository
              .list_mesh_nodes (golden.at ("descriptor").at ("meshName").get<std::string> ())
              .result ()
              .value ()
              .items.size ();
        };
        check (read (golden) == 1, name + " read");
        rejects_wrong_values (name, golden, read);
        const auto rejects_unknown = [&] (const std::string &path) {
            auto record = golden;
            record.at ("descriptor").at (nlohmann::json::json_pointer (path)) = "unknown";
            rejects (name + " rejects an unknown " + path, [&] { return read (record); });
        };
        rejects_unknown ("/objectRole");
        rejects_unknown ("/objectCapabilities/0/objectKind");
        rejects_unknown ("/objectCapabilities/0/policy");
    }

    const nlohmann::json &_root;
    int _failures = 0;
};

}

int main (int, char **)
{
    std::ifstream fixture (zlink::framework::test::wire_golden ("store-record-v1.json"));
    assert (fixture.good ());
    const auto root = nlohmann::json::parse (fixture);
    const auto prefix = root.at ("prefixExample").get<std::string> ();
    const auto namespace_tag = root.at ("namespace").get<std::string> ();
    const auto &key_derivations = root.at ("keyDerivation");
    const auto request_key_vector =
      std::find_if (key_derivations.begin (), key_derivations.end (),
                    [] (const auto &vector) { return vector.at ("record") == "creation-request"; });
    if (request_key_vector == key_derivations.end ()) {
        std::cerr << "creation-request golden key vector is missing\n";
        return 1;
    }

    for (const auto &key : key_derivations) {
        const auto preimage = from_hex (key.at ("preimageHex").get<std::string> ());
        const auto digest = sha256 (preimage);
        const auto sha256_hex = to_hex (digest.data (), digest.size ());
        assert (sha256_hex == key.at ("sha256Hex").get<std::string> ());
        const auto expected_key = prefix + ":" + namespace_tag + ":" + sha256_hex;
        assert (expected_key == key.at ("redisKey").get<std::string> ());
    }

    // zlink-location-v3 and zlink-relocation-v1 are Redis Cluster hashtags
    // ({...}) so a multi-key EVAL script (record + sequence counter + index,
    // 22-location-store-redis.md#7) stays same-slot atomic under Cluster; a
    // brace-less key would let Cluster route the keys to different slots.
    assert (namespace_tag == "{zlink-location-v3}:opaque");

    const auto &relocation_blob = root.at ("relocationBlob");
    const auto relocation_bytes = from_hex (relocation_blob.at ("rawBytesHex").get<std::string> ());
    assert (!relocation_bytes.empty ());
    const auto expected_relocation_key = prefix + ":{zlink-relocation-v1}:blob:"
                                         + relocation_blob.at ("reference").get<std::string> ();
    assert (expected_relocation_key == relocation_blob.at ("redisKey").get<std::string> ());

    for (const auto &vector : root.at ("valueVectors").at ("genericOpaqueRecord")) {
        const auto full = from_hex (vector.at ("fullValueHex").get<std::string> ());
        assert (full[0] == 0x01);
        const std::vector<std::uint8_t> member_bytes (full.begin () + 1, full.end ());
        const auto decoded = decode_opaque_member (member_bytes);

        const auto expected_original_key =
          unescape_nul (vector.at ("originalKey").get<std::string> ());
        assert (decoded.original_key == expected_original_key);
        assert (to_hex (decoded.raw_bytes.data (), decoded.raw_bytes.size ())
                == vector.at ("jsonBytesHex").get<std::string> ());
        assert (decoded.version == vector.at ("version").get<std::string> ());
        assert (std::to_string (decoded.expires_at_ms)
                == vector.at ("expiresAtMs").get<std::string> ());
        assert (decoded.tombstone == vector.at ("tombstone").get<bool> ());

        const auto expected_member = from_hex (vector.at ("cmsgpackMemberHex").get<std::string> ());
        assert (expected_member == member_bytes);

        if (!vector.at ("tombstone").get<bool> ()) {
            const auto parsed = nlohmann::json::parse (
              std::string (decoded.raw_bytes.begin (), decoded.raw_bytes.end ()));
            assert (parsed == vector.at ("decoded"));
        } else {
            assert (decoded.raw_bytes.empty ());
        }

        // Production redis.hpp cross-check: the real provider's value
        // decoder (zlink::framework::redis::detail::decode_opaque_value),
        // not just this file's from-scratch one, must decode every vector
        // identically.
        const auto full_bytes = from_hex (vector.at ("fullValueHex").get<std::string> ());
        const std::string full_string (reinterpret_cast<const char *> (full_bytes.data ()),
                                       full_bytes.size ());
        const auto production_decoded =
          zlink::framework::redis::detail::decode_opaque_value (full_string);
        assert (production_decoded.original_key
                == unescape_nul (vector.at ("originalKey").get<std::string> ()));
        assert (production_decoded.version == vector.at ("version").get<std::string> ());
        assert (production_decoded.expires_at_ms
                == std::stoull (vector.at ("expiresAtMs").get<std::string> ()));
        assert (production_decoded.tombstone == vector.at ("tombstone").get<bool> ());
        assert (production_decoded.raw_bytes.size () == decoded.raw_bytes.size ());
        // An empty value may have null data, which memcmp does not accept.
        assert (decoded.raw_bytes.empty ()
                || std::memcmp (production_decoded.raw_bytes.data (), decoded.raw_bytes.data (),
                                decoded.raw_bytes.size ())
                     == 0);
    }

    // Checklist C-4: the authority record's `payload` field converts from
    // hex to base64 (21-location-runtime.md#2.4, 22-location-store-redis.md
    // #7). Round-trip every authority payload vector in the fixture through
    // the production base64 codec, and confirm it's the standard ('+'/'/')
    // alphabet, not URL-safe -- both authority vectors' payloads contain
    // '+', which a URL-safe decoder would reject.
    bool checked_base64_payload = false;
    for (const auto &vector : root.at ("valueVectors").at ("genericOpaqueRecord")) {
        if (vector.at ("tombstone").get<bool> () || !vector.at ("decoded").contains ("payload"))
            continue;
        const auto payload_b64 = vector.at ("decoded").at ("payload").get<std::string> ();
        const auto decoded_payload = zlink::framework::runtime::base64_decode (payload_b64);
        const auto reencoded = zlink::framework::runtime::base64_encode (decoded_payload);
        assert (reencoded == payload_b64);
        checked_base64_payload = true;
    }
    assert (checked_base64_payload);

    // Production sha256.hpp cross-check, independent of this file's
    // from-scratch sha256() above: every key-derivation vector must also
    // hash correctly through the real header the production store uses.
    for (const auto &key : root.at ("keyDerivation")) {
        const auto preimage_hex = key.at ("preimageHex").get<std::string> ();
        const auto raw = from_hex (preimage_hex);
        std::vector<std::byte> preimage_bytes;
        preimage_bytes.reserve (raw.size ());
        for (const auto byte : raw)
            preimage_bytes.push_back (static_cast<std::byte> (byte));
        const auto digest = zlink::framework::runtime::sha256 (preimage_bytes);
        std::string digest_hex;
        static const char digits[] = "0123456789abcdef";
        for (const auto byte : digest) {
            const auto value = std::to_integer<unsigned char> (byte);
            digest_hex.push_back (digits[value >> 4]);
            digest_hex.push_back (digits[value & 0x0f]);
        }
        assert (digest_hex == key.at ("sha256Hex").get<std::string> ());
    }

    // Clean break (22-location-store-redis.md#7): an unrecognized format tag
    // must fail explicitly against the real production decoder, never be
    // guessed at. Byte 0 is the format tag; flip 0x01 to 0x02 on a real
    // vector and confirm zlink::framework::redis::detail::decode_opaque_value
    // throws instead of silently reading it as a tag-0x01 record.
    {
        const auto &vector = root.at ("valueVectors").at ("genericOpaqueRecord").at (0);
        auto tampered = from_hex (vector.at ("fullValueHex").get<std::string> ());
        assert (tampered[0] == 0x01);
        tampered[0] = 0x02;
        const std::string tampered_string (reinterpret_cast<const char *> (tampered.data ()),
                                           tampered.size ());
        bool threw = false;
        try {
            (void) zlink::framework::redis::detail::decode_opaque_value (tampered_string);
        }
        catch (const std::invalid_argument &) {
            threw = true;
        }
        assert (threw && "unrecognized format tag must fail explicitly, not be guessed at");
    }

    // Drive the owner-lease record through the production writer
    // (provider_location_repository_t::claim_owner_lease) and byte-compare it
    // with the golden's jsonBytesHex. Records that no Value condition reads
    // are field-compared in the block below.
    {
        using namespace zlink::framework;
        using namespace zlink::framework::runtime;

        in_memory_location_store_t store;
        provider_location_repository_t repository (store);
        repository.configure_reclaim_margin (std::chrono::milliseconds::zero ());

        // provider_location_repository_t's private owner-generation counter
        // key (framework/src/runtime/locations/provider_location_repository
        // .hpp, `counter_key`: "zlink:v11:owner-counter"). It is
        // provider-private, not part of the cross-language contract --
        // pre-seeding it here is test setup (to reach the golden vector's
        // leaseGeneration "5" deterministically), not a protocol
        // assumption.
        const store_key_t counter_key{"zlink:v11:owner-counter"};
        const std::string five = "5";
        std::vector<std::byte> counter_bytes (five.size ());
        for (std::size_t index = 0; index < five.size (); ++index)
            counter_bytes[index] = static_cast<std::byte> (five[index]);
        const auto seeded =
          store
            .write ({.conditions = {store_missing_condition_t{counter_key}},
                     .mutations = {store_put_t{counter_key, counter_bytes, std::nullopt}}})
            .result ()
            .value ();
        assert (std::holds_alternative<store_write_applied_t> (seeded));

        const auto claimed =
          repository.claim_owner_lease ("owner-a", std::chrono::seconds (30)).result ().value ();
        const auto *claim = std::get_if<owner_lease_claimed_t> (&claimed);
        assert (claim != nullptr);
        assert (claim->token.owner_id == "owner-a");
        assert (claim->token.lease_generation == 5);

        // key_owner(owner_id) == preimage({"owner-lease", owner_id}) ==
        // "owner-lease\0" + owner_id -- exactly the golden's own "owner-lease"
        // keyDerivation preimage, so this is not a guess at the provider's
        // private key scheme.
        const std::string owner_key_value = std::string ("owner-lease") + '\0' + "owner-a";
        const auto stored = store.read ({owner_key_value}).result ().value ();
        const auto *found = std::get_if<store_found_t> (&stored);
        assert (found != nullptr);

        const auto &owner_lease_vector = root.at ("valueVectors").at ("genericOpaqueRecord").at (4);
        assert (owner_lease_vector.at ("name").get<std::string> () == "ownerLease-expired");

        // Byte-compare against the golden's jsonBytesHex. The owner lease is
        // checked with a Value condition (01-location-runtime §3.1), so a
        // host's lease bytes must equal the bytes every other language writes
        // for the same (OwnerId, LeaseGeneration).
        const auto expected = from_hex (owner_lease_vector.at ("jsonBytesHex").get<std::string> ());
        assert (found->value.bytes.size () == expected.size ());
        assert (std::equal (expected.begin (), expected.end (), found->value.bytes.begin (),
                            [] (std::uint8_t left, std::byte right) {
                                return left == std::to_integer<std::uint8_t> (right);
                            }));
    }

    if (const auto failures = channel_descriptor_golden_t (root).run (); failures != 0) {
        std::cerr << failures << " descriptor golden cases failed\n";
        return 1;
    }

    // Drive both marker variants through the production ACK path. The marker
    // and revision bytes come from the shared wire golden; the resulting key
    // and ACK bytes must match the same fixture after a real lease renewal.
    {
        using namespace zlink::framework;
        using namespace zlink::framework::runtime;
        const auto &vectors = root.at ("valueVectors").at ("genericOpaqueRecord");
        const auto value_vector = [&] (std::string_view name) -> const nlohmann::json & {
            const auto found = std::find_if (vectors.begin (), vectors.end (), [&] (const auto &v) {
                return v.at ("name").template get<std::string> () == name;
            });
            assert (found != vectors.end ());
            return *found;
        };
        const auto key_preimage = [&] (std::string_view record) {
            const auto found = std::find_if (
              key_derivations.begin (), key_derivations.end (), [&] (const auto &key) {
                  return key.at ("record").template get<std::string> () == record;
              });
            assert (found != key_derivations.end ());
            const auto raw = from_hex (found->at ("preimageHex").get<std::string> ());
            return std::string (reinterpret_cast<const char *> (raw.data ()), raw.size ());
        };
        const auto fixture_bytes = [] (const nlohmann::json &vector) {
            const auto raw = from_hex (vector.at ("jsonBytesHex").get<std::string> ());
            std::vector<std::byte> bytes;
            bytes.reserve (raw.size ());
            for (const auto byte : raw)
                bytes.push_back (static_cast<std::byte> (byte));
            return bytes;
        };
        const auto &revision_vector = value_vector ("authorityIsolationRevision");
        const auto &ack_vector = value_vector ("authorityIsolationAck");
        for (const auto marker_name :
             {"authorityIsolationMarker-pending", "authorityIsolationMarker-confirmed"}) {
            in_memory_location_store_t store;
            provider_location_repository_t repository (store);
            const store_key_t owner_counter{"zlink:v11:owner-counter"};
            const auto counter_write =
              store
                .write ({{store_missing_condition_t{owner_counter}},
                         {store_put_t{owner_counter, bytes ("5"), std::nullopt}}})
                .result ()
                .value ();
            assert (std::holds_alternative<store_write_applied_t> (counter_write));
            const auto claimed = repository.claim_owner_lease ("owner-a", std::chrono::seconds (30))
                                   .result ()
                                   .value ();
            const auto *token = std::get_if<owner_lease_claimed_t> (&claimed);
            assert (token != nullptr && token->token.lease_generation == 5);

            const store_key_t revision_key{key_preimage ("authority-isolation-revision")};
            const store_key_t marker_key{key_preimage ("authority-isolation")};
            const auto marker_write =
              store
                .write (
                  {{store_missing_condition_t{revision_key}, store_missing_condition_t{marker_key}},
                   {store_put_t{revision_key, fixture_bytes (revision_vector), std::nullopt},
                    store_put_t{marker_key, fixture_bytes (value_vector (marker_name)),
                                std::nullopt}}})
                .result ()
                .value ();
            assert (std::holds_alternative<store_write_applied_t> (marker_write));

            const auto isolation_scan =
              provider_location_repository_test_access_t::scan_isolation (repository)
                .result ()
                .value ();
            const auto *revision_condition =
              std::get_if<store_version_condition_t> (&isolation_scan.first);
            assert (revision_condition != nullptr
                    && revision_condition->key.value == revision_key.value);
            assert (isolation_scan.second.size () == 1
                    && isolation_scan.second.front ().key.value == marker_key.value
                    && isolation_scan.second.front ().value.bytes
                         == fixture_bytes (value_vector (marker_name)));

            const auto renewed =
              repository.renew_owner_lease (token->token, std::chrono::seconds (30))
                .result ()
                .value ();
            assert (std::holds_alternative<owner_lease_renewed_t> (renewed));
            const store_key_t ack_key{key_preimage ("authority-isolation-ack")};
            const auto ack = store.read (ack_key).result ().value ();
            const auto *found = std::get_if<store_found_t> (&ack);
            assert (found != nullptr);
            assert (found->value.bytes == fixture_bytes (ack_vector));
            provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
        }
    }

    // Checklist C-4d: extend the finding-3 pattern above to the mesh
    // descriptor and authority real writers now that provider_location_
    // repository.hpp's encode_mesh_record/encode(mesh_node_descriptor_t)/
    // encode_authority/encode_allocation/encode_bundle have been aligned to
    // §2.4's canonical field names (camelCase, generation-typed strings,
    // objectKind/policy/objectRole/state spelled out, no rid/nodeGeneration/
    // role/storeVersion/generation provider-internal aliases).
    {
        using namespace zlink::framework;
        using namespace zlink::framework::runtime;

        in_memory_location_store_t store;
        provider_location_repository_t repository (store);
        repository.configure_reclaim_margin (std::chrono::milliseconds::zero ());

        // Pre-seed the owner-lease counter (provider-private, same as the
        // owner-lease block above) to reach the golden's leaseGeneration "5"
        // deterministically.
        const store_key_t owner_counter_key{"zlink:v11:owner-counter"};
        const std::string five = "5";
        std::vector<std::byte> five_bytes (five.size ());
        for (std::size_t index = 0; index < five.size (); ++index)
            five_bytes[index] = static_cast<std::byte> (five[index]);
        assert (std::holds_alternative<store_write_applied_t> (
          store
            .write ({.conditions = {store_missing_condition_t{owner_counter_key}},
                     .mutations = {store_put_t{owner_counter_key, five_bytes, std::nullopt}}})
            .result ()
            .value ()));

        const auto claimed =
          repository.claim_owner_lease ("owner-a", std::chrono::seconds (30)).result ().value ();
        const auto *claim = std::get_if<owner_lease_claimed_t> (&claimed);
        assert (claim != nullptr);
        assert (claim->token.owner_id == "owner-a");
        assert (claim->token.lease_generation == 5);

        // The golden's meshNodeDescriptor/authority-actor/authority-spot
        // vectors all reference the same mesh node (mesh "main", routing id
        // hex "01020304"), so build it once. object_creation_target_t's
        // node_rid_t is a raw-bytes opaque string (read_target_descriptor
        // reconstructs it via zlink::routing_id_t::from(std::string(...)),
        // NOT from_hex/to_string's printable/numeric special-casing), so the
        // target below is built from the identical 4 raw bytes as the
        // descriptor's routing id -- not routing_id_t::to_string(), which
        // would round-trip a 4-byte id through a decimal string instead and
        // silently point reservations at the wrong store key.
        const std::array<std::uint8_t, 4> rid_bytes{0x01, 0x02, 0x03, 0x04};
        const auto mesh_rid = zlink::routing_id_t::from (rid_bytes.data (), rid_bytes.size ());
        assert (mesh_rid.to_hex () == "01020304");
        const std::string rid_raw (reinterpret_cast<const char *> (rid_bytes.data ()),
                                   rid_bytes.size ());

        mesh_node_descriptor_t descriptor;
        descriptor.mesh_name = "main";
        descriptor.rid = mesh_rid;
        descriptor.lifecycle_generation = 1;
        descriptor.descriptor_revision = 3;
        descriptor.endpoint = "tcp://node-a:5000";
        descriptor.entry_spot_id = "entry-1";
        descriptor.channel_weights = {{"billing", 100}};
        descriptor.application_version = 2;
        descriptor.object_capabilities = {{placement_object_kind_t::actor, "chat",
                                           maintenance_policy_kind_t::disabled, false, 0, true},
                                          {placement_object_kind_t::user_spot, "game",
                                           maintenance_policy_kind_t::snapshot, true, 500}};
        descriptor.object_role = object_role_t::server;
        descriptor.placement_weight = 100;
        descriptor.capacity.actors = {3, 1, 0};
        descriptor.capacity.spots = {2, 0, 100};
        descriptor.capacity.spot_types = {
          {placement_object_kind_t::user_spot, "game", {2, 0, 100}}};
        descriptor.activation_concurrency = {0, 128};
        descriptor.state = framework_runtime_state_t::serving;
        descriptor.security_identity = "node-a-identity";
        descriptor.owner_id = claim->token.owner_id;
        descriptor.lease_generation = claim->token.lease_generation;
        descriptor.updated_at =
          std::chrono::system_clock::time_point (std::chrono::milliseconds (1700000000000));

        const auto stored_descriptor =
          repository.update_mesh_node (descriptor, location_write_intent_t::new_claim)
            .result ()
            .value ();
        assert (stored_descriptor.status == location_write_status_t::stored);

        // key_mesh(mesh_name, rid) ==
        // preimage({"mesh-node", mesh_name, rid.to_hex()}) -- exactly the
        // golden's own "mesh-node" keyDerivation preimage.
        const std::string mesh_key_value =
          std::string ("mesh-node") + '\0' + "main" + '\0' + "01020304";
        const auto mesh_stored = store.read ({mesh_key_value}).result ().value ();
        const auto *mesh_found = std::get_if<store_found_t> (&mesh_stored);
        assert (mesh_found != nullptr);

        const auto &mesh_vector = root.at ("valueVectors").at ("genericOpaqueRecord").at (0);
        assert (mesh_vector.at ("name").get<std::string> () == "meshNodeDescriptor-normal");
        const auto mesh_produced = nlohmann::json::parse (
          std::string (reinterpret_cast<const char *> (mesh_found->value.bytes.data ()),
                       mesh_found->value.bytes.size ()));
        assert (mesh_produced == mesh_vector.at ("decoded"));

        // authority-actor-normal (index 5): reserve then commit an actor
        // against the mesh node above, reaching state=active with
        // pendingCreation reset to null -- exactly what reserve()+commit()
        // legitimately produce. Spec 22 §7's golden counter vectors seed
        // the next values 7 and 3, then require bare-decimal rows 8 and 4.
        const auto seed_counter = [&] (std::string_view key, std::string_view value) {
            assert (std::holds_alternative<store_write_applied_t> (
              store
                .write ({.conditions = {store_missing_condition_t{store_key_t{std::string (key)}}},
                         .mutations = {store_put_t{store_key_t{std::string (key)}, bytes (value),
                                                   std::nullopt}}})
                .result ()
                .value ()));
        };
        seed_counter (std::string ("zlink:v12:object-counter") + '\0' + "actor" + '\0' + "user:42",
                      "7");
        seed_counter (std::string ("zlink:v12:authority-owner-counter") + '\0' + "actor" + '\0'
                        + "user:42",
                      "3");

        object_creation_target_t target{"main", node_rid_t::from_string (rid_raw), 1, claim->token};
        object_reserve_request_t actor_request;
        actor_request.key = {placement_object_kind_t::actor, "user:42"};
        actor_request.intent.stable_type = "chat";
        actor_request.target = target;
        actor_request.creating_payload = {std::byte{0}};
        actor_request.creation_request = bytes (std::string_view ("\x00\x01\x7f\x80\xff", 5));
        actor_request.capacity_bundle.actor_slots = 1;
        const auto reserved = repository.reserve (actor_request).result ().value ();
        const auto *reservation = std::get_if<object_reserved_t> (&reserved);
        assert (reservation != nullptr);
        assert (reservation->fence.object_generation == 7);
        assert (reservation->fence.authority_owner_generation == 3);
        assert (reservation->creating.pending_creation);
        auto pending = *reservation->creating.pending_creation;
        assert (pending.request_content_reference == "record-v1");
        assert (pending.request_encoded_size == actor_request.creation_request.size ());
        const auto expected_request_digest =
          from_hex ("0150a92bb1212cd00516b65fde0704614760000963874fcbb11eaa734ee87809");
        assert (std::equal (expected_request_digest.begin (), expected_request_digest.end (),
                            pending.request_sha256.begin (), [] (auto expected, auto actual) {
                                return expected == std::to_integer<std::uint8_t> (actual);
                            }));
        assert (repository.read_creation_request (pending).result ().value ()
                == actor_request.creation_request);

        // The shared key vector uses r1. Seed its preimage so the production
        // reader must derive that exact key to retrieve the raw request.
        const auto request_key_raw =
          from_hex (request_key_vector->at ("preimageHex").get<std::string> ());
        const auto request_key_value = std::string (
          reinterpret_cast<const char *> (request_key_raw.data ()), request_key_raw.size ());
        assert (request_key_value
                == unescape_nul (request_key_vector->at ("preimagePrintable").get<std::string> ()));
        const auto request_key_digest =
          zlink::framework::redis::detail::sha256_hex (request_key_value);
        assert (request_key_digest == request_key_vector->at ("sha256Hex").get<std::string> ());
        assert (prefix + ":" + namespace_tag + ":" + request_key_digest
                == request_key_vector->at ("redisKey").get<std::string> ());
        const auto request_seeded =
          store
            .write ({.conditions = {store_missing_condition_t{{request_key_value}}},
                     .mutations = {store_put_t{
                       {request_key_value}, actor_request.creation_request, std::nullopt}}})
            .result ()
            .value ();
        assert (std::holds_alternative<store_write_applied_t> (request_seeded));
        pending.reservation_id = "r1";
        assert (repository.read_creation_request (pending).result ().value ()
                == actor_request.creation_request);

        auto rejected = pending;
        rejected.request_content_reference = "inline-v1:AA";
        assert (!repository.read_creation_request (rejected).result ().value ());
        rejected = pending;
        rejected.reservation_id = "missing";
        assert (!repository.read_creation_request (rejected).result ().value ());
        rejected = pending;
        ++rejected.request_encoded_size;
        assert (!repository.read_creation_request (rejected).result ().value ());
        rejected = pending;
        rejected.request_sha256.front () ^= std::byte{1};
        assert (!repository.read_creation_request (rejected).result ().value ());

        const auto object_counter = std::get<store_found_t> (
          store
            .read ({std::string ("zlink:v12:object-counter") + '\0' + "actor" + '\0' + "user:42"})
            .result ()
            .value ());
        const auto authority_owner_counter =
          std::get<store_found_t> (store
                                     .read ({std::string ("zlink:v12:authority-owner-counter")
                                             + '\0' + "actor" + '\0' + "user:42"})
                                     .result ()
                                     .value ());
        assert (object_counter.value.bytes == bytes ("8"));
        assert (authority_owner_counter.value.bytes == bytes ("4"));

        const auto ready_payload = base64_decode ("3q2+78r+8A0=");
        const auto committed =
          repository.commit ({actor_request.key, reservation->fence, ready_payload})
            .result ()
            .value ();
        const auto *created = std::get_if<object_committed_t> (&committed);
        assert (created != nullptr);
        assert (created->ready.payload == ready_payload);

        const std::string actor_authority_key_value =
          std::string ("authority") + '\0' + "actor" + '\0' + "user:42";
        const auto actor_stored = store.read ({actor_authority_key_value}).result ().value ();
        const auto *actor_found = std::get_if<store_found_t> (&actor_stored);
        assert (actor_found != nullptr);

        const auto &authority_vector = root.at ("valueVectors").at ("genericOpaqueRecord").at (5);
        assert (authority_vector.at ("name").get<std::string> () == "authority-actor-normal");
        const auto authority_produced = nlohmann::json::parse (
          std::string (reinterpret_cast<const char *> (actor_found->value.bytes.data ()),
                       actor_found->value.bytes.size ()));
        assert (authority_produced == authority_vector.at ("decoded"));

        // The creation terminal key uses the same NUL-delimited preimage builder
        // as the records above. Its value is the terminal envelope itself.
        object_reserve_request_t terminal_request = actor_request;
        terminal_request.key.global_id = "user:43";
        const auto terminal_reserve = repository.reserve (terminal_request).result ().value ();
        const auto *terminal_fence = std::get_if<object_reserved_t> (&terminal_reserve);
        if (terminal_fence == nullptr) {
            std::cerr << "creation terminal golden reservation failed\n";
            return 1;
        }
        const auto node_terminal_raw =
          from_hex ("01000000250000000000000000010200180f6163746f722d63616e6f6e6963616c"
                    "000000000000000100");
        std::vector<std::byte> node_terminal;
        node_terminal.reserve (node_terminal_raw.size ());
        for (const auto byte : node_terminal_raw)
            node_terminal.push_back (static_cast<std::byte> (byte));
        const creation_operation_identity_t terminal_operation{
          node_rid_t::from_string (rid_raw), 7, {0x2a, 1}};
        const creation_terminal_publication_t terminal_publication{
          terminal_operation, node_terminal,
          std::chrono::system_clock::now () + std::chrono::minutes (1)};
        const auto terminal_result =
          repository
            .complete_creation ({terminal_request.key, terminal_fence->fence,
                                 object_creation_completed_t{ready_payload, terminal_publication}})
            .result ()
            .value ();
        if (!std::holds_alternative<object_creation_completed_result_t> (terminal_result)) {
            std::cerr << "creation terminal golden publication failed\n";
            return 1;
        }
        const auto terminal_key_vector =
          std::find_if (key_derivations.begin (), key_derivations.end (), [] (const auto &vector) {
              return vector.at ("record").template get<std::string> () == "creation-terminal";
          });
        if (terminal_key_vector == key_derivations.end ()) {
            std::cerr << "creation terminal golden key vector is missing\n";
            return 1;
        }
        const auto terminal_key_raw =
          from_hex (terminal_key_vector->at ("preimageHex").template get<std::string> ());
        const std::string terminal_key_value (
          reinterpret_cast<const char *> (terminal_key_raw.data ()), terminal_key_raw.size ());
        const auto terminal_stored = store.read ({terminal_key_value}).result ().value ();
        const auto *terminal_found = std::get_if<store_found_t> (&terminal_stored);
        if (terminal_found == nullptr) {
            std::cerr << "creation terminal golden key does not match production\n";
            return 1;
        }
        if (terminal_found->value.bytes != node_terminal) {
            std::cerr << "creation terminal golden value is not the envelope bytes\n";
            return 1;
        }

        // authority-spot-normal (index 6) is NOT driven through the real
        // writer here: its reservationId "reservation-1" has no "-<owner
        // generation>" suffix, but reserve_once always mints
        // "reservation-<objectGeneration>-<authorityOwnerGeneration>", and
        // its state:"active" coexists with a populated pendingCreation,
        // which reserve()+commit() never produce together (commit() clears
        // pendingCreation exactly when it sets state to active). Both are
        // therefore unreachable through the legitimate reserve/commit state
        // machine -- this vector looks hand-authored rather than sampled
        // from a real writer, so per the checklist C-4d handoff notes this
        // is reported, not forced: encode_allocation/encode_bundle/
        // encode_pending's *shapes* are exercised and golden-matched above
        // via the actor vector (which shares every field golden fixture's
        // shape with the spot vector except objectKind/spotType), but the
        // spot vector's exact byte content is not independently verified by
        // a real-writer round trip.
    }

    return 0;
}
