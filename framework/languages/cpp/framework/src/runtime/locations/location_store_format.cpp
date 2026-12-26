/* SPDX-License-Identifier: Elastic-2.0 */

#include "provider_location_repository.hpp"
#include "runtime/locations/store_location_resolvers.hpp"

#include "runtime/execution/task_result.hpp"
#include "runtime/locations/aggregate_inventory.hpp"
#include "runtime/locations/authority_aggregate_relocation.hpp"
#include "runtime/locations/base64.hpp"
#include "runtime/locations/location_record_fields.hpp"
#include "runtime/locations/location_store_id.hpp"
#include "runtime/locations/location_store_write.hpp"
#include "runtime/locations/sha256.hpp"

#include <zlink/framework/detail/binary_text_codec.hpp>

#include <nlohmann/json.hpp>

#include <openssl/rand.h>

#include <charconv>
#include <iostream>
#include <limits>
#include <span>
#include <syncstream>

namespace zlink::framework
{

std::optional<std::string> authority_object_id (const authority_key_t &key)
{
    auto decoded = runtime::authority_key_codec_detail::decode_authority_key (key.value);
    if (!decoded)
        return std::nullopt;
    return std::move (decoded->object_id);
}

} // namespace zlink::framework

namespace zlink::framework::runtime
{
namespace
{
[[noreturn]] void unreadable_authority_payload (std::string_view kind,
                                                std::string_view id,
                                                const authority_key_t &key)
{
    const auto diagnostic = "Unreadable authority record kind=" + std::string (kind)
                            + " id=" + nlohmann::json (id).dump () + " store_key=" + key.value;
    std::osyncstream (std::clog) << diagnostic << '\n';
    throw framework_exception_t (framework_error_kind_t::data_lost, diagnostic);
}

user_spot_authority_state_t read_active_spot_state (const authority_snapshot_t &snapshot,
                                                    std::string_view spot_id)
{
    switch (snapshot.allocation.object_kind) {
        case placement_object_kind_t::user_spot:
            if (const auto user = decode_direct_user_spot_authority_payload (snapshot.payload);
                user && user->spot_id == spot_id
                && user->state != user_spot_authority_state_t::creating)
                return user->state;
            break;
        case placement_object_kind_t::instance_spot:
            if (const auto instance = decode_instance_spot_authority_payload (snapshot.payload);
                instance && instance->spot_id == spot_id) {
                if (instance->state == instance_spot_authority_state_t::ready)
                    return user_spot_authority_state_t::ready;
                if (instance->state == instance_spot_authority_state_t::closing)
                    return user_spot_authority_state_t::closing;
            }
            break;
        case placement_object_kind_t::actor:
            break;
    }
    unreadable_authority_payload ("spot", spot_id, spot_authority_key (spot_id));
}
} // namespace

void unreadable_actor_authority (std::string_view actor_id)
{
    unreadable_authority_payload ("actor", actor_id, actor_authority_key (actor_id));
}

namespace
{
const store_key_t store_id_key{"store-id"};

std::optional<store_id_t> decode_store_id (const store_read_result_t &read)
{
    const auto *found = std::get_if<store_found_t> (&read);
    if (!found)
        return std::nullopt;
    store_id_t id;
    if (found->value.bytes.size () != id.bytes.size ())
        throw framework_exception_t (framework_error_kind_t::data_lost,
                                     "The Location Store ID is not 16 bytes");
    std::ranges::copy (found->value.bytes, id.bytes.begin ());
    return id;
}
} // namespace

store_id_t new_store_id ()
{
    store_id_t id;
    if (RAND_bytes (reinterpret_cast<unsigned char *> (id.bytes.data ()),
                    static_cast<int> (id.bytes.size ()))
        != 1)
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     "Could not generate a Location Store ID");
    return id;
}

store_condition_t store_id_condition (const store_id_t &id)
{
    return store_value_condition_t{store_id_key, {id.bytes.begin (), id.bytes.end ()}};
}

task_t<std::optional<store_id_t>> read_store_id (location_store_t &store)
{
    co_return decode_store_id (co_await store.read (store_id_key));
}

task_t<store_id_t> read_or_create_store_id (location_store_t &store)
{
    for (;;) {
        if (const auto current = co_await read_store_id (store))
            co_return *current;
        const auto candidate = new_store_id ();
        store_write_request_t create{
          {store_missing_condition_t{store_id_key}},
          {store_put_t{
            store_id_key, {candidate.bytes.begin (), candidate.bytes.end ()}, std::nullopt}}};
        const auto result = co_await await_result (store.write (std::move (create)));
        if (result && std::holds_alternative<store_write_applied_t> (result.value ()))
            co_return candidate;
        if (result && std::holds_alternative<store_write_conflict_t> (result.value ()))
            continue;
        // A lost response may hide a stored ID. Only the Store can tell.
        if (const auto stored = co_await read_store_id (store))
            co_return *stored;
        (void) result.value ();
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     "The Location Store rejected the Store ID");
    }
}

class provider_location_repository_t::store_format_t
{
  public:
    store_format_t (location_store_t &store,
                    const store_id_t &store_id,
                    std::stop_token cancellation) :
        _store (store), _store_id (store_id), _cancellation (cancellation)
    {
    }

    bool store_changed () const noexcept { return _store_changed; }

    static void validate_marker (const std::vector<std::byte> &bytes);
    static void validate_generation_floor (const store_read_result_t &row)
    {
        (void) migration_generation (row);
    }

    task_t<std::uint64_t> convert ()
    {
        auto completed = co_await read_completed_floor ();
        if (!completed)
            completed = co_await settle_legacy_aggregates ();
        if (completed)
            co_return *completed;

        const auto floor = co_await ensure_floor ();
        co_await move_capacity ();
        const auto marker = co_await put_missing (format_key, to_bytes (single_store));
        validate_marker (marker);
        co_return floor;
    }

  private:
    inline static const store_key_t format_key{"zlink:v12:format"};
    static constexpr std::string_view single_store = "single-store";
    // Framework 0.36 and earlier left this value.
    static constexpr std::string_view before_single_store = "converted";
    static constexpr std::string_view legacy_capacity = "zlink:v11:capacity:";

    [[noreturn]] static void invalid_format (std::string message)
    {
        throw framework_exception_t (framework_error_kind_t::protocol_error, std::move (message));
    }

    void check_cancelled () const
    {
        if (_cancellation.stop_requested ())
            std::rethrow_exception (
              detail::make_cancellation_exception ("Location Store conversion was cancelled"));
    }

    task_t<store_read_result_t> read (store_key_t key)
    {
        check_cancelled ();
        return _store.read (std::move (key));
    }

    // Location runtime §5.1: the process holds no owner lease yet, so every batch of this
    // preparation requires the Store ID it joined.
    static store_write_request_t in_store (const store_id_t &id, store_write_request_t request)
    {
        request.conditions.push_back (store_id_condition (id));
        return request;
    }

    task_t<result_t<store_write_result_t>> write (const store_write_request_t &request)
    {
        check_cancelled ();
        auto result = co_await await_result (_store.write (request));
        if (result && std::holds_alternative<store_write_conflict_t> (result.value ())) {
            const auto current = co_await runtime::read_store_id (_store);
            _store_changed = current != _store_id;
            if (_store_changed)
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "The Location Store changed during its preparation");
        }
        co_return result;
    }

    task_t<store_scan_result_t> scan (std::string scan_prefix,
                                      std::optional<store_scan_cursor_t> cursor)
    {
        check_cancelled ();
        return _store.scan (
          {std::move (scan_prefix), std::move (cursor), location_page_item_limit});
    }

    static std::uint64_t migration_generation (const std::vector<std::byte> &bytes)
    {
        const auto value = parse_location_counter (to_string (bytes));
        if (!value || *value == 0)
            invalid_format ("Invalid Location Store generation floor input");
        return static_cast<std::uint64_t> (*value);
    }

    static std::uint64_t migration_generation (const store_read_result_t &row)
    {
        const auto *found = std::get_if<store_found_t> (&row);
        return found ? migration_generation (found->value.bytes) : 1;
    }

    task_t<std::optional<std::uint64_t>> read_completed_floor ()
    {
        const auto marker = co_await read (format_key);
        const auto *found = std::get_if<store_found_t> (&marker);
        if (!found)
            co_return std::nullopt;
        validate_marker (found->value.bytes);
        const auto floor = co_await read (generation_floor_key);
        co_return migration_generation (floor);
    }

    enum class legacy_state_t
    {
        staging,
        prepared,
        committed,
        aborted
    };
    enum class legacy_writer_t
    {
        cpp,
        cpp_inline,
        java,
        dotnet,
        node
    };

    struct legacy_aggregate_t
    {
        legacy_writer_t writer;
        legacy_state_t state;
        std::string identity;
        std::string id;
        std::uint64_t generation{};
        std::string mesh;
        std::string rid_hex;
        std::string capacity_rid;
        std::uint64_t lifecycle{};
        location_owner_token_t owner;
        placement_capacity_bundle_t bundle;
        json_t header;
    };

    static const char *legacy_state_field (const json_t &record)
    {
        const auto state = record.find ("state");
        return state != record.end () && !state->is_null () ? "state" : "status";
    }

    static legacy_state_t legacy_state (const json_t &state)
    {
        if (state == "staging" || state == aggregate_status::preparing || state == 0)
            return legacy_state_t::staging;
        if (state == aggregate_status::prepared || state == "committing" || state == 1)
            return legacy_state_t::prepared;
        if (state == aggregate_status::committed || state == 2)
            return legacy_state_t::committed;
        if (state == aggregate_status::aborted || state == 3)
            return legacy_state_t::aborted;
        invalid_format ("Invalid v11 aggregate state");
    }

    static std::uint64_t legacy_generation (const json_t &field,
                                            std::uint64_t limit = max_generation)
    {
        const auto &value = field.is_object () ? field.at ("$bigint") : field;
        const auto decimal = value.is_string () ? value.get<std::string> () : value.dump ();
        std::uint64_t number{};
        const auto end = decimal.data () + decimal.size ();
        const auto [parsed, error] = std::from_chars (decimal.data (), end, number);
        if (error != std::errc{} || parsed != end || decimal.front () == '0' || number > limit)
            invalid_format ("Invalid v11 aggregate generation");
        return number;
    }

    static std::uint32_t legacy_count (const json_t &field)
    {
        const auto number = parse_location_counter (field.dump ());
        if (!number || *number > std::numeric_limits<std::uint32_t>::max ())
            invalid_format ("Invalid v11 aggregate capacity count");
        return static_cast<std::uint32_t> (*number);
    }

    static std::string dashed_uuid (std::string hex_id)
    {
        for (const auto offset : {20u, 16u, 12u, 8u})
            hex_id.insert (offset, "-");
        return hex_id;
    }

    static std::string foreign_rid_display (const zlink::routing_id_t &rid)
    {
        auto display = rid.to_string ();
        if (display != raw_rid (rid))
            return display;

        // Java and .NET also reject UTF-8 C1 controls in their display form.
        const auto is_c1 = [] (unsigned char first, unsigned char second) {
            return first == 0xc2 && second >= 0x80 && second <= 0x9f;
        };
        if (detail::is_valid_non_nul_utf8 (display)
            && std::adjacent_find (display.begin (), display.end (), is_c1) == display.end ())
            return display;
        const auto rid_hex = rid.to_hex ();
        if (rid.size () == 4) {
            std::uint32_t value = 0;
            std::from_chars (rid_hex.data (), rid_hex.data () + rid_hex.size (), value, 16);
            return std::to_string (value);
        }
        if (rid.size () == 16)
            return dashed_uuid (rid_hex);
        return "hex:" + rid_hex;
    }

    static std::string compact_uuid (std::string_view id)
    {
        if (id.size () != 32
            && (id.size () != 36 || id[8] != '-' || id[13] != '-' || id[18] != '-'
                || id[23] != '-'))
            invalid_format ("Invalid v11 aggregate UUID");
        std::string compact;
        for (const auto ch : id) {
            if (ch != '-')
                compact += ch;
        }
        return hex (unhex_array<16> (compact));
    }

    static placement_object_kind_t legacy_spot_kind (const json_t &kind)
    {
        if (kind == 2 || kind == "user_spot"
            || kind == object_kind3_name (placement_object_kind_t::user_spot))
            return placement_object_kind_t::user_spot;
        if (kind == 3 || kind == "instance_spot"
            || kind == object_kind3_name (placement_object_kind_t::instance_spot))
            return placement_object_kind_t::instance_spot;
        invalid_format ("Invalid v11 aggregate spot kind");
    }

    static placement_capacity_bundle_t legacy_bundle (const json_t &bundle)
    {
        placement_capacity_bundle_t result{legacy_count (bundle.at ("actors")),
                                           legacy_count (bundle.at ("spots")), std::nullopt};
        if (const auto spot = bundle.find ("spotType"); spot != bundle.end () && !spot->is_null ())
            result.spot_type = spot_type_capacity_delta_t{
              legacy_spot_kind (spot->at ("objectKind")),
              spot->at ("stableType").get<std::string> (), legacy_count (spot->at ("count"))};
        return result;
    }

    class java_aggregate_reader_t
    {
      public:
        explicit java_aggregate_reader_t (std::span<const std::byte> bytes) : _bytes (bytes) {}

        std::span<const std::byte> take (std::uint64_t size)
        {
            if (size > _bytes.size ())
                invalid_format ("Truncated Java v11 aggregate");
            const auto head = _bytes.first (static_cast<std::size_t> (size));
            _bytes = _bytes.subspan (head.size ());
            return head;
        }

        std::uint64_t number (std::size_t width)
        {
            std::uint64_t result = 0;
            for (auto octet : take (width))
                result = (result << 8) | std::to_integer<unsigned> (octet);
            return result;
        }

        std::string text ()
        {
            // DataOutputStream.writeUTF uses modified UTF-8 over UTF-16 code units.
            const auto input = take (number (2));
            std::u16string utf16;
            for (std::size_t i = 0; i < input.size ();) {
                const auto first = std::to_integer<unsigned> (input[i++]);
                unsigned value = first;
                if (first >= 0x80) {
                    const auto width = first < 0xe0 ? 2u : 3u;
                    if (first < 0xc0 || first >= 0xf0 || input.size () - i < width - 1)
                        invalid_format ("Invalid Java v11 aggregate text");
                    value = first & (width == 2 ? 0x1f : 0x0f);
                    for (unsigned j = 1; j < width; ++j) {
                        const auto next = std::to_integer<unsigned> (input[i++]);
                        if ((next & 0xc0) != 0x80)
                            invalid_format ("Invalid Java v11 aggregate text");
                        value = (value << 6) | (next & 0x3f);
                    }
                }
                utf16 += static_cast<char16_t> (value);
            }
            std::string utf8;
            for (std::size_t i = 0; i < utf16.size (); ++i) {
                unsigned cp = utf16[i];
                if (cp >= 0xd800 && cp <= 0xdbff && i + 1 < utf16.size () && utf16[i + 1] >= 0xdc00
                    && utf16[i + 1] <= 0xdfff) {
                    cp = 0x10000 + ((cp - 0xd800) << 10) + (utf16[++i] - 0xdc00);
                } else if (cp >= 0xd800 && cp <= 0xdfff) {
                    invalid_format ("Invalid Java v11 aggregate surrogate");
                }
                if (cp < 0x80) {
                    utf8 += static_cast<char> (cp);
                } else {
                    const unsigned width = cp < 0x800 ? 2 : cp < 0x10000 ? 3 : 4;
                    utf8 += static_cast<char> ((0xff << (8 - width)) | (cp >> (6 * (width - 1))));
                    for (unsigned shift = 6 * (width - 1); shift != 0;) {
                        shift -= 6;
                        utf8 += static_cast<char> (0x80 | ((cp >> shift) & 0x3f));
                    }
                }
            }
            return utf8;
        }

        bool empty () const { return _bytes.empty (); }

      private:
        std::span<const std::byte> _bytes;
    };

    static legacy_aggregate_t decode_java (const std::vector<std::byte> &bytes)
    {
        java_aggregate_reader_t reader (bytes);
        legacy_aggregate_t root{};
        root.writer = legacy_writer_t::java;
        root.state = legacy_state (reader.number (1));
        root.id = dashed_uuid (detail::encode_hex (reader.take (16)));
        root.generation = legacy_generation (reader.number (8));
        root.identity = root.id + ":" + std::to_string (root.generation);
        root.mesh = reader.text ();
        const auto rid = zlink::routing_id_t::from_hex (reader.text ());
        root.rid_hex = rid.to_hex ();
        root.capacity_rid = foreign_rid_display (rid);
        root.lifecycle = reader.number (8);
        root.owner.owner_id = reader.text ();
        root.owner.lease_generation =
          static_cast<std::int64_t> (legacy_generation (reader.number (8)));
        (void) reader.take (reader.number (4)); // Inventory digest.
        root.bundle.actor_slots = legacy_count (reader.number (4));
        root.bundle.spot_slots = legacy_count (reader.number (4));
        const auto has_spot = reader.number (1);
        if (has_spot > 1)
            invalid_format ("Invalid Java v11 aggregate capacity vector");
        if (has_spot) {
            const auto kind = legacy_spot_kind (reader.number (4) + 1); // Java enum ordinal.
            auto type = reader.text ();
            root.bundle.spot_type =
              spot_type_capacity_delta_t{kind, std::move (type), legacy_count (reader.number (4))};
        }
        if (legacy_count (reader.number (4)) == 0 || reader.number (4) != 32)
            invalid_format ("Invalid Java v11 aggregate inventory header");
        (void) reader.take (32);
        if (!reader.empty ())
            invalid_format ("Trailing bytes in Java v11 aggregate");
        return root;
    }

    static legacy_aggregate_t decode_json_aggregate (const json_t &record, std::string_view suffix)
    {
        legacy_aggregate_t root{};
        root.state = legacy_state (record.at (legacy_state_field (record)));
        if (record.contains ("header")) {
            root.writer = legacy_writer_t::dotnet;
            root.header = record.at ("header");
            root.id = compact_uuid (root.header.at ("aggregateId").get<std::string> ());
            root.generation = legacy_generation (root.header.at ("aggregateGeneration"));
            root.identity = root.id + ":" + std::to_string (root.generation);
        } else if (record.contains ("targetDescriptor")
                   && record.at ("targetDescriptor").contains ("routingIdHex")) {
            root.writer = legacy_writer_t::cpp_inline;
            root.id = record.at ("aggregateId").get<std::string> ();
            if (!detail::is_lowercase_uuid_text (root.id))
                invalid_format ("Invalid C++ v11 aggregate ID");
            root.generation = legacy_generation (record.at ("aggregateGeneration"));
            root.identity = aggregate_inventory::key_suffix (root.id, root.generation);
        } else if (record.contains ("targetDescriptor")) {
            root.writer = legacy_writer_t::node;
            const auto separator = suffix.rfind (':');
            if (separator == std::string_view::npos)
                invalid_format ("Invalid Node v11 aggregate key");
            root.id = decode_component (suffix.substr (0, separator));
            root.generation = legacy_generation (std::string (suffix.substr (separator + 1)));
            root.identity =
              encode_legacy_component (root.id) + ":" + std::to_string (root.generation);
        } else {
            root.writer = legacy_writer_t::cpp;
            root.id = compact_uuid (record.at ("aggregateId").get<std::string> ());
            root.generation = legacy_generation (record.at ("aggregateGeneration"));
            root.identity = root.id;
        }

        const auto &header = root.writer == legacy_writer_t::dotnet ? root.header : record;
        const bool cpp = root.writer == legacy_writer_t::cpp;
        const auto &descriptor = cpp ? header : header.at ("targetDescriptor");
        root.mesh = descriptor.at (cpp ? "targetMeshName" : "meshName").get<std::string> ();
        if (cpp) {
            // The v11 C++ writer stored the display RID used in the capacity key.
            root.capacity_rid = descriptor.at ("targetNodeRid").get<std::string> ();
        } else if (root.writer == legacy_writer_t::node) {
            const auto &rid = descriptor.at ("rid");
            if (rid.is_string ()) {
                root.capacity_rid = rid.get<std::string> ();
                root.rid_hex = zlink::routing_id_t::from (root.capacity_rid).to_hex ();
            } else {
                root.capacity_rid = rid.at ("text").get<std::string> ();
                root.rid_hex =
                  zlink::routing_id_t::from_hex (rid.at ("hex").get<std::string> ()).to_hex ();
            }
        } else {
            const auto rid =
              zlink::routing_id_t::from_hex (descriptor.at ("routingIdHex").get<std::string> ());
            root.capacity_rid = root.writer == legacy_writer_t::cpp_inline
                                  ? raw_rid (rid)
                                  : foreign_rid_display (rid);
            root.rid_hex = rid.to_hex ();
        }
        root.lifecycle = legacy_generation (
          header.at (cpp ? "targetLifecycleGeneration" : "targetDescriptorLifecycleGeneration"),
          std::numeric_limits<std::uint64_t>::max ());
        const auto &owner = header.at ("targetOwner");
        root.owner = {owner.at ("ownerId").get<std::string> (),
                      static_cast<std::int64_t> (legacy_generation (owner.at (
                        root.writer == legacy_writer_t::cpp_inline ? "ownerLeaseGeneration"
                                                                   : "leaseGeneration")))};
        root.bundle = legacy_bundle (header.at (cpp ? "capacityBundle" : "capacity"));
        return root;
    }

    static legacy_aggregate_t decode_legacy_aggregate (const store_scan_item_t &item)
    {
        try {
            const auto suffix = std::string_view (item.key.value).substr (aggregate_prefix.size ());
            const auto &bytes = item.value.bytes;
            auto root = !bytes.empty () && std::to_integer<unsigned> (bytes.front ()) <= 3
                          ? decode_java (bytes)
                          : decode_json_aggregate (parse_json (bytes), suffix);
            if (root.identity != suffix || root.id.empty () || root.capacity_rid.empty ()
                || root.lifecycle == 0 || root.mesh.empty ()
                || root.mesh.find ('\0') != std::string::npos || root.owner.owner_id.empty ()
                || root.owner.owner_id.find ('\0') != std::string::npos
                || root.owner.lease_generation <= 0)
                invalid_format ("Invalid v11 aggregate identity or target");
            return root;
        }
        catch (const json_t::exception &) {
            invalid_format ("Invalid v11 aggregate: " + item.key.value);
        }
        catch (const std::invalid_argument &) {
            invalid_format ("Invalid v11 aggregate: " + item.key.value);
        }
        catch (const std::out_of_range &) {
            invalid_format ("Invalid v11 aggregate: " + item.key.value);
        }
    }

    static bool legacy_inline_child (std::string_view key)
    {
        const auto suffix = key.substr (aggregate_prefix.size ());
        const auto id_end = suffix.find (':');
        const auto generation_end =
          id_end == std::string_view::npos ? id_end : suffix.find (':', id_end + 1);
        return generation_end != std::string_view::npos
               && (suffix.substr (generation_end).starts_with (":participant:")
                   || suffix.substr (generation_end).starts_with (":inventory:"));
    }

    template <typename Rows, typename Collect>
    task_t<Rows> scan_legacy_rows (std::string prefix, Collect collect)
    {
        Rows rows;
        std::optional<store_scan_cursor_t> cursor;
        for (;;) {
            auto scanned = co_await scan (prefix, cursor);
            auto *page = std::get_if<store_scan_page_t> (&scanned);
            if (!page) {
                rows.clear ();
                cursor.reset ();
                continue;
            }
            for (auto &item : page->items)
                collect (rows, std::move (item));
            cursor = std::move (page->next_cursor);
            if (!cursor)
                co_return rows;
        }
    }

    task_t<std::vector<store_scan_item_t>> scan_legacy_rows (std::string prefix)
    {
        return scan_legacy_rows<std::vector<store_scan_item_t>> (
          std::move (prefix), [] (auto &rows, auto item) { rows.push_back (std::move (item)); });
    }

    task_t<store_condition_t> expired_target_condition (const legacy_aggregate_t &root)
    {
        const auto key = key_owner (root.owner.owner_id);
        const auto current = co_await read (key);
        if (const auto *found = std::get_if<store_found_t> (&current)) {
            if (!found->value.expires_at)
                invalid_format ("Invalid v11 target owner lease expiry: " + root.identity);
            const auto lease = decode_owner_lease (*found);
            if (lease.token.owner_id != root.owner.owner_id)
                invalid_format ("Invalid v11 target owner lease: " + root.identity);
            if (owner_lease_is_live (lease, root.owner))
                invalid_format ("Live v11 aggregate target owner: " + root.identity);
        }
        co_return condition_for (key, current);
    }

    static std::string encode_legacy_component (std::string_view value)
    {
        constexpr char digits[] = "0123456789ABCDEF";
        std::string encoded;
        for (const unsigned char byte : value) {
            if ((byte >= 'A' && byte <= 'Z') || (byte >= 'a' && byte <= 'z')
                || (byte >= '0' && byte <= '9')
                || std::string_view ("-_.!~*'()").find (byte) != std::string_view::npos) {
                encoded += static_cast<char> (byte);
            } else {
                encoded += '%';
                encoded += digits[byte >> 4];
                encoded += digits[byte & 0xf];
            }
        }
        return encoded;
    }

    static bool return_pending (json_t &record, const placement_capacity_bundle_t &bundle)
    {
        std::map<std::string, std::uint32_t> remaining;
        if (bundle.actor_slots != 0)
            remaining.emplace ("actors", bundle.actor_slots);
        if (bundle.spot_slots != 0)
            remaining.emplace ("spots", bundle.spot_slots);
        if (bundle.spot_type && bundle.spot_type->slots != 0) {
            const auto &spot = *bundle.spot_type;
            remaining.emplace (capacity_type_dimension (spot.object_kind, spot.stable_type),
                               spot.slots);
        }
        bool sufficient = true;
        for_each_capacity_count (
          record, [&] (std::string_view name, std::string_view state, json_t &field) {
              if (state != "pending")
                  return;
              const auto count = remaining.find (std::string (name));
              if (count == remaining.end ())
                  return;
              const auto previous = read_capacity_count (field);
              if (count->second > previous)
                  sufficient = false;
              else
                  field = previous - count->second;
              remaining.erase (count);
          });
        return sufficient && remaining.empty ();
    }

    task_t<bool> append_legacy_release (const legacy_aggregate_t &root,
                                        store_write_request_t &batch)
    {
        const auto &bundle = root.bundle;
        if (bundle.actor_slots == 0 && bundle.spot_slots == 0
            && (!bundle.spot_type || bundle.spot_type->slots == 0))
            co_return true;
        const store_key_t key{std::string (legacy_capacity) + encode_legacy_component (root.mesh)
                              + ":" + encode_legacy_component (root.capacity_rid)};
        const auto current = co_await read (key);
        const auto *found = std::get_if<store_found_t> (&current);
        if (!found)
            co_return false;
        try {
            auto record = parse_json (found->value.bytes);
            if (!return_pending (record, bundle))
                co_return false;
            batch.conditions.push_back (version_condition (key, found->value.version));
            batch.mutations.push_back (store_put_t{key, to_bytes (record.dump ()), std::nullopt});
        }
        catch (const json_t::exception &) {
            invalid_format ("Invalid v11 aggregate target capacity: " + key.value);
        }
        co_return true;
    }

    task_t<bool> settle_batch (const store_write_request_t &batch)
    {
        const auto request = in_store (_store_id, batch);
        if (!batch_fits (request))
            invalid_format ("v11 aggregate settlement exceeds Store batch limits");
        co_return applied (co_await write (request));
    }

    task_t<void> settle_child (const store_scan_item_t &root,
                               const store_condition_t &lease,
                               const store_scan_item_t &child,
                               store_mutation_t mutation)
    {
        const store_write_request_t batch{{version_condition (root.key, root.value.version), lease,
                                           version_condition (child.key, child.value.version)},
                                          {std::move (mutation)}};
        auto current_child = co_await read (child.key);
        if (const auto *found = std::get_if<store_found_t> (&current_child);
            found && found->value.version.value == child.value.version.value) {
            if (co_await settle_batch (batch))
                co_return;
            current_child = co_await read (child.key);
        }
        const auto *found = std::get_if<store_found_t> (&current_child);
        const auto *put = std::get_if<store_put_t> (&batch.mutations.front ());
        if ((put && found && found->value.bytes == put->bytes) || (!put && !found))
            co_return;
        const auto current_root = co_await read (root.key);
        if (!std::holds_alternative<store_missing_t> (current_root))
            invalid_format ("Could not settle v11 aggregate child: " + child.key.value);
    }

    task_t<void> delete_legacy_children (const store_scan_item_t &root,
                                         const store_condition_t &lease,
                                         std::string prefix)
    {
        for (const auto &child : co_await scan_legacy_rows (std::move (prefix)))
            co_await settle_child (root, lease, child, store_delete_t{child.key});
    }

    using legacy_fence_t = std::pair<std::string, std::uint64_t>;
    using legacy_participants_t = std::map<legacy_fence_t, std::vector<store_scan_item_t>>;

    static legacy_fence_t legacy_fence (const legacy_aggregate_t &aggregate)
    {
        return {aggregate.identity, aggregate.generation};
    }

    task_t<legacy_participants_t>
    scan_legacy_participants (const std::map<legacy_fence_t, legacy_writer_t> &writers)
    {
        const auto cpp_count =
          std::count_if (writers.begin (), writers.end (),
                         [] (const auto &entry) { return entry.second == legacy_writer_t::cpp; });
        legacy_participants_t participants;
        if (cpp_count != 0) {
            participants = co_await scan_legacy_rows<legacy_participants_t> (
              std::string (prefix) + "aggregate-lock:",
              [&] (auto &by_fence, store_scan_item_t item) {
                  const auto lock = decode_aggregate_lock (item.value.bytes);
                  if (!lock)
                      invalid_format ("Invalid C++ v11 aggregate lock: " + item.key.value);
                  legacy_fence_t fence{hex (lock->aggregate_id.value), lock->aggregate_generation};
                  if (writers.contains (fence))
                      by_fence[std::move (fence)].push_back (std::move (item));
              });
        }
        if (static_cast<std::size_t> (cpp_count) == writers.size ())
            co_return participants;

        auto embedded = co_await scan_legacy_rows<legacy_participants_t> (
          prefix_authority (), [&] (auto &by_fence, store_scan_item_t item) {
              const auto authority = parse_json (item.value.bytes);
              const auto dotnet = authority.find ("aggregateFence");
              const auto common = authority.find ("aggregate");
              const bool dotnet_marker = dotnet != authority.end () && !dotnet->is_null ();
              const auto marker = dotnet_marker ? dotnet : common;
              if (marker == authority.end () || !marker->contains ("aggregateId"))
                  return;
              const auto id = marker->at ("aggregateId").get<std::string> ();
              const auto generation = legacy_generation (marker->at ("aggregateGeneration"));
              const auto identity =
                (dotnet_marker ? compact_uuid (id) : encode_legacy_component (id)) + ":"
                + std::to_string (generation);
              legacy_fence_t fence{identity, generation};
              const auto writer = writers.find (fence);
              if (writer != writers.end () && writer->second != legacy_writer_t::cpp
                  && (writer->second == legacy_writer_t::dotnet) == dotnet_marker)
                  by_fence[std::move (fence)].push_back (std::move (item));
          });
        participants.merge (embedded);
        co_return participants;
    }

    struct aggregate_commit_entry_t
    {
        std::string authority_key;
        std::vector<std::byte> before;
        std::vector<std::byte> after;
    };

    struct aggregate_lock_t
    {
        aggregate_id_t aggregate_id;
        std::uint64_t aggregate_generation = 0;
        std::string authority_key;
        std::string expected_store_version;
        std::string status;
        std::optional<std::size_t> page_index;
        std::optional<std::size_t> entry_index;
    };

    static constexpr std::size_t aggregate_commit_page_item_limit = 512;
    static constexpr std::size_t aggregate_commit_page_byte_limit =
      aggregate_inventory::page_byte_limit;
    static std::optional<std::vector<aggregate_commit_entry_t>>
    decode_aggregate_commit_page (const std::vector<std::byte> &bytes,
                                  std::optional<std::size_t> expected_page_index = std::nullopt)
    {
        if (bytes.empty () || bytes.size () > aggregate_commit_page_byte_limit)
            return std::nullopt;
        try {
            const auto record = parse_json (bytes);
            if (record.value (location_record_fields::version, 0) != 1
                || !record.at ("pageIndex").is_number_unsigned ()
                || (expected_page_index
                    && record.at ("pageIndex").get<std::size_t> () != *expected_page_index)
                || !record.at (location_record_fields::entries).is_array ()
                || record.at (location_record_fields::entries).empty ()
                || record.at (location_record_fields::entries).size ()
                     > aggregate_commit_page_item_limit)
                return std::nullopt;
            std::vector<aggregate_commit_entry_t> result;
            result.reserve (record.at (location_record_fields::entries).size ());
            for (const auto &entry : record.at (location_record_fields::entries))
                result.push_back (
                  {entry.at (location_record_fields::authorityKey).get<std::string> (),
                   unhex (entry.at ("before").get<std::string> ()),
                   unhex (entry.at ("after").get<std::string> ())});
            return result;
        }
        catch (...) {
            return std::nullopt;
        }
    }

    static std::optional<aggregate_lock_t>
    decode_aggregate_lock (const std::vector<std::byte> &bytes)
    {
        try {
            const auto record = parse_json (bytes);
            aggregate_lock_t result;
            result.aggregate_id.value =
              unhex_array<16> (record.at (location_record_fields::aggregateId).get<std::string> ());
            result.aggregate_generation =
              record.at (location_record_fields::aggregateGeneration).get<std::uint64_t> ();
            result.authority_key =
              record.at (location_record_fields::authorityKey).get<std::string> ();
            result.expected_store_version =
              record.at (location_record_fields::expectedStoreVersion).get<std::string> ();
            result.status = record.at ("status").get<std::string> ();
            if (!record.at ("pageIndex").is_null ())
                result.page_index = record.at ("pageIndex").get<std::size_t> ();
            if (!record.at ("entryIndex").is_null ())
                result.entry_index = record.at ("entryIndex").get<std::size_t> ();
            if (result.aggregate_generation == 0 || result.authority_key.empty ()
                || (result.status != aggregate_status::prepared && result.status != "committing"
                    && result.status != aggregate_status::committed))
                return std::nullopt;
            return result;
        }
        catch (...) {
            return std::nullopt;
        }
    }

    static store_key_t key_aggregate_commit_page (const aggregate_id_t &id, std::size_t page_index)
    {
        return {std::string (prefix) + "aggregate-commit:" + hex (id.value) + ":"
                + std::to_string (page_index)};
    }

    static store_key_t key_aggregate_lock (std::string_view authority_key)
    {
        const auto digest = sha256 (to_bytes (authority_key));
        return {std::string (prefix) + "aggregate-lock:" + hex (digest)};
    }

    task_t<void> settle_cpp_lock (const legacy_aggregate_t &aggregate,
                                  const store_scan_item_t &root,
                                  const store_condition_t &lease,
                                  const store_scan_item_t &item)
    {
        const auto lock = decode_aggregate_lock (item.value.bytes);
        if (!lock || item.key.value != key_aggregate_lock (lock->authority_key).value)
            invalid_format ("Invalid C++ v11 aggregate lock: " + item.key.value);
        if (aggregate.state != legacy_state_t::committed && lock->status == "committing") {
            const auto current_lock = co_await read (item.key);
            const auto *held = std::get_if<store_found_t> (&current_lock);
            if (!held)
                co_return;
            if (held->value.version.value != item.value.version.value)
                invalid_format ("C++ v11 aggregate participant lock changed: " + item.key.value);
            if (!lock->page_index || !lock->entry_index)
                invalid_format ("Missing C++ v11 aggregate commit entry");
            const auto page =
              co_await read (key_aggregate_commit_page (lock->aggregate_id, *lock->page_index));
            const auto *found = std::get_if<store_found_t> (&page);
            const auto entries =
              found ? decode_aggregate_commit_page (found->value.bytes, *lock->page_index)
                    : std::nullopt;
            if (!entries || *lock->entry_index >= entries->size ()) {
                const auto current = co_await read (item.key);
                if (std::holds_alternative<store_missing_t> (current))
                    co_return;
                invalid_format ("Missing C++ v11 aggregate commit page");
            }
            const auto &entry = (*entries)[*lock->entry_index];
            const auto authority_key = key_authority (lock->authority_key);
            const auto authority = co_await read (authority_key);
            const auto *stored = std::get_if<store_found_t> (&authority);
            if (entry.authority_key != lock->authority_key || !stored
                || (stored->value.bytes != entry.before && stored->value.bytes != entry.after)) {
                const auto current = co_await read (item.key);
                if (std::holds_alternative<store_missing_t> (current))
                    co_return;
                invalid_format ("Invalid C++ v11 aggregate rollback authority");
            }
            store_write_request_t rollback{
              {version_condition (root.key, root.value.version), lease,
               version_condition (item.key, item.value.version),
               version_condition (authority_key, stored->value.version)},
              {store_delete_t{item.key}}};
            if (stored->value.bytes != entry.before)
                rollback.mutations.push_back (
                  store_put_t{authority_key, entry.before, std::nullopt});
            if (!(co_await settle_batch (rollback))) {
                const auto current = co_await read (item.key);
                if (!std::holds_alternative<store_missing_t> (current))
                    invalid_format ("Could not roll back C++ v11 aggregate participant");
            }
            co_return;
        }
        co_await settle_child (root, lease, item, store_delete_t{item.key});
    }

    task_t<void> normalize_legacy_participant (const legacy_aggregate_t &aggregate,
                                               const store_scan_item_t &root,
                                               const store_condition_t &lease,
                                               const store_scan_item_t &item)
    {
        auto authority = parse_json (item.value.bytes);
        const bool dotnet = aggregate.writer == legacy_writer_t::dotnet;
        const bool cpp_inline = aggregate.writer == legacy_writer_t::cpp_inline;
        if (aggregate.state == legacy_state_t::committed) {
            const auto index = legacy_count (dotnet ? authority.at ("aggregateParticipantIndex")
                                                    : authority.at ("aggregate").at ("index"));
            const auto index_suffix = std::to_string (index);
            const bool java = aggregate.writer == legacy_writer_t::java;
            const auto child =
              dotnet ? root.key.value + ":participant:" + index_suffix
                     : std::string (prefix)
                         + (java || cpp_inline ? "aggregate-inventory:" : "aggregate-participant:")
                         + aggregate.identity + (java || cpp_inline ? ":participant:" : ":")
                         + index_suffix;
            auto marker = dotnet ? json_t{} : authority.at ("aggregate");
            if (dotnet) {
                const store_key_t meta_key{child + ":meta"};
                const auto metadata = co_await read (meta_key);
                if (const auto *found = std::get_if<store_found_t> (&metadata))
                    marker = parse_json (found->value.bytes);
                else
                    marker = nullptr;
            }
            const store_key_t payload_key{child
                                          + (cpp_inline       ? ":authorityPayload"
                                             : dotnet || java ? ":payload"
                                                              : ":authority")};
            const auto payload = co_await read (payload_key);
            const auto *found = std::get_if<store_found_t> (&payload);
            if (!found || marker.is_null ()) {
                // Normalization precedes deletion of these children.
                const auto current = co_await read (item.key);
                if (const auto *after = std::get_if<store_found_t> (&current);
                    after && after->value.version.value != item.value.version.value)
                    co_return;
                const auto current_root = co_await read (root.key);
                if (std::holds_alternative<store_missing_t> (current_root))
                    co_return;
                invalid_format ("Missing committed v11 aggregate participant: " + item.key.value);
            }
            const auto digest = marker.at ("authorityPayloadSha256").get<std::string> ();
            const auto actual = sha256 (found->value.bytes);
            const bool valid_payload =
              dotnet
                ? base64_decode (digest) == std::vector<std::byte> (actual.begin (), actual.end ())
                : digest == hex (actual);
            if (!valid_payload
                || (dotnet
                    && (marker.at ("index") != index
                        || key_authority (marker.at ("key").get<std::string> ()).value
                             != item.key.value)))
                invalid_format ("Invalid committed v11 aggregate participant: " + item.key.value);
            authority["payload"] = base64_encode (found->value.bytes);
            if (java)
                authority["pendingCreation"] = nullptr;
            const auto &transition = marker.at ("ownerTransition");
            if (transition == "newOwner" || (dotnet && transition == 2)) {
                const auto generation =
                  legacy_generation (marker.at ("targetAuthorityOwnerGeneration"));
                if (generation <= legacy_generation (authority.at ("authorityOwnerGeneration")))
                    invalid_format ("Invalid v11 aggregate authority owner generation");
                authority["authorityOwnerGeneration"] = std::to_string (generation);
                authority["ownerId"] = aggregate.owner.owner_id;
                authority["ownerLeaseGeneration"] =
                  std::to_string (aggregate.owner.lease_generation);
                auto &allocation = authority.at ("allocation");
                if (java)
                    allocation["state"] = "active";
                allocation["descriptor"] = {{"meshName", aggregate.mesh},
                                            {"routingIdHex", aggregate.rid_hex}};
                allocation["descriptorLifecycleGeneration"] = std::to_string (aggregate.lifecycle);
            } else if (transition != "preserve" && (!dotnet || transition != 1)) {
                invalid_format ("Invalid v11 aggregate participant owner transition");
            }
        }
        authority.erase ("visibleStoreVersion");
        if (dotnet) {
            authority.erase ("aggregateFence");
            authority.erase ("aggregateParticipantIndex");
            authority.erase ("aggregateExpectedStoreVersion");
            if (aggregate.state == legacy_state_t::committed) {
                if (const auto relocation = aggregate.header.find ("relocation");
                    relocation != aggregate.header.end () && !relocation->is_null ()) {
                    authority["aggregate"] = {{"relocation", *relocation}};
                } else if (aggregate.header.value ("clearRelocation", false)) {
                    authority.erase ("aggregate");
                }
            }
        } else if (const auto relocation = authority.at ("aggregate").find ("relocation");
                   relocation != authority.at ("aggregate").end ()) {
            if (cpp_inline && aggregate.state == legacy_state_t::committed) {
                const auto committed = authority_aggregate_codec::commit_aggregate_authority (
                  authority_aggregate_codec::read ({{"relocation", *relocation}}));
                if (committed)
                    authority["aggregate"] = committed->encoded;
                else
                    authority.erase ("aggregate");
            } else {
                auto saved = *relocation;
                if (aggregate.writer == legacy_writer_t::java
                    && aggregate.state == legacy_state_t::committed)
                    saved["phase"] = "committed";
                authority["aggregate"] = {{"relocation", std::move (saved)}};
            }
        } else {
            authority.erase ("aggregate");
        }
        co_await settle_child (root, lease, item,
                               store_put_t{item.key, to_bytes (authority.dump ()), std::nullopt});
    }

    task_t<void> settle_legacy_aggregate (store_scan_item_t root,
                                          const legacy_aggregate_t &aggregate,
                                          const store_condition_t &lease,
                                          const std::vector<store_scan_item_t> &participants)
    {
        // Keep the root discoverable until all children are settled. For Prepared,
        // the terminal transition and capacity return must commit together.
        const bool prepared = aggregate.state == legacy_state_t::prepared;
        const bool java_release = prepared && aggregate.writer == legacy_writer_t::java;
        if (prepared && !java_release) {
            auto record = parse_json (root.value.bytes);
            const auto state = legacy_state_field (record);
            record[state] = record.at (state).is_number () ? json_t (3) : json_t ("aborted");
            const auto aborted = to_bytes (record.dump ());
            store_write_request_t batch{{version_condition (root.key, root.value.version), lease},
                                        {store_put_t{root.key, aborted, std::nullopt}}};
            const auto before_release = co_await read (root.key);
            const auto *before = std::get_if<store_found_t> (&before_release);
            if (!before)
                co_return;
            if (before->value.version.value == root.value.version.value) {
                const auto release_available = co_await append_legacy_release (aggregate, batch);
                if (release_available)
                    (void) co_await settle_batch (batch);
            }
            const auto published = co_await read (root.key);
            const auto *found = std::get_if<store_found_t> (&published);
            if (!found)
                co_return;
            if (found->value.bytes != aborted
                && decode_legacy_aggregate ({root.key, found->value}).state
                     != legacy_state_t::aborted)
                invalid_format ("Could not abort v11 aggregate: " + root.key.value);
            root.value = found->value;
        }

        for (const auto &participant : participants) {
            if (aggregate.writer == legacy_writer_t::cpp)
                co_await settle_cpp_lock (aggregate, root, lease, participant);
            else
                co_await normalize_legacy_participant (aggregate, root, lease, participant);
        }
        if (aggregate.writer == legacy_writer_t::dotnet) {
            co_await delete_legacy_children (root, lease, root.key.value + ":participant:");
            co_await delete_legacy_children (root, lease, root.key.value + ":inventory:");
        } else {
            const auto suffix = aggregate.identity + ":";
            co_await delete_legacy_children (
              root, lease, std::string (prefix) + "aggregate-inventory:" + suffix);
            if (aggregate.writer == legacy_writer_t::cpp) {
                co_await delete_legacy_children (
                  root, lease, std::string (prefix) + "aggregate-inventory-index:" + suffix);
                co_await delete_legacy_children (
                  root, lease, std::string (prefix) + "aggregate-commit:" + suffix);
            } else if (aggregate.writer == legacy_writer_t::node) {
                co_await delete_legacy_children (
                  root, lease, std::string (prefix) + "aggregate-participant:" + suffix);
            }
        }
        store_write_request_t remove_root{{version_condition (root.key, root.value.version), lease},
                                          {store_delete_t{root.key}}};
        // Java's Prepared capacity return commits in the same batch as the root deletion.
        bool ready = true;
        if (java_release)
            ready = co_await append_legacy_release (aggregate, remove_root);
        if (ready) {
            if (co_await settle_batch (remove_root))
                co_return;
        }
        const auto current = co_await read (root.key);
        if (!std::holds_alternative<store_missing_t> (current))
            invalid_format ("Could not remove v11 aggregate root: " + root.key.value);
    }

    task_t<std::optional<std::uint64_t>> settle_legacy_aggregates ()
    {
        auto rows = co_await scan_legacy_rows (std::string (aggregate_prefix));
        if (const auto complete = co_await read_completed_floor (); complete)
            co_return complete;
        std::map<legacy_fence_t, legacy_writer_t> writers;
        struct settlement_t
        {
            store_scan_item_t item;
            legacy_aggregate_t aggregate;
            store_condition_t lease;
        };
        std::vector<settlement_t> aggregates;
        for (auto &item : rows) {
            if (legacy_inline_child (item.key.value))
                continue;
            const auto current = co_await read (item.key);
            const auto *found = std::get_if<store_found_t> (&current);
            if (!found)
                continue;
            item.value = found->value;
            auto aggregate = decode_legacy_aggregate (item);
            // Preflight every root before mutating any of them.
            auto lease = co_await expired_target_condition (aggregate);
            if (!writers.emplace (legacy_fence (aggregate), aggregate.writer).second)
                invalid_format ("Duplicate v11 aggregate fence: " + item.key.value);
            aggregates.push_back ({std::move (item), std::move (aggregate), std::move (lease)});
        }
        if (aggregates.empty ())
            co_return std::nullopt;
        // Shared target capacity is updated by every startup in the same root order.
        std::sort (aggregates.begin (), aggregates.end (), [] (const auto &a, const auto &b) {
            return a.item.key.value < b.item.key.value;
        });
        legacy_participants_t participants;
        try {
            participants = co_await scan_legacy_participants (writers);
        }
        catch (const json_t::exception &) {
            invalid_format ("Invalid v11 aggregate participant record");
        }
        catch (const std::invalid_argument &) {
            invalid_format ("Invalid v11 aggregate participant identity");
        }
        if (const auto complete = co_await read_completed_floor (); complete)
            co_return complete;
        const std::vector<store_scan_item_t> none;
        for (auto &[item, aggregate, lease] : aggregates) {
            const auto selected = participants.find (legacy_fence (aggregate));
            try {
                co_await settle_legacy_aggregate (
                  std::move (item), aggregate, lease,
                  selected == participants.end () ? none : selected->second);
            }
            catch (const json_t::exception &) {
                invalid_format ("Invalid participant of v11 aggregate: " + aggregate.identity);
            }
            catch (const std::invalid_argument &) {
                invalid_format ("Invalid participant of v11 aggregate: " + aggregate.identity);
            }
        }
        co_return std::nullopt;
    }

    task_t<std::uint64_t> ensure_floor ()
    {
        const auto floor = co_await read (generation_floor_key);
        if (const auto *stored = std::get_if<store_found_t> (&floor))
            co_return migration_generation (stored->value.bytes);

        const store_key_t legacy_object{"zlink:v11:object-counter"};
        const store_key_t legacy_owner{"zlink:v11:authority-owner-counter"};
        const auto object = co_await read (legacy_object);
        const auto owner = co_await read (legacy_owner);
        const auto candidate =
          std::max (migration_generation (object), migration_generation (owner));
        const auto bytes =
          co_await put_missing (generation_floor_key, to_bytes (std::to_string (candidate)));
        co_return migration_generation (bytes);
    }

    static bool applied (const result_t<store_write_result_t> &result)
    {
        if (!result) {
            if (detail::failure_kind (result) == framework_error_kind_t::unavailable)
                return false;
            (void) result.value ();
        }
        if (std::holds_alternative<store_write_corrupt_t> (result.value ()))
            invalid_format ("The Location Store rejected a conversion batch");
        return std::holds_alternative<store_write_applied_t> (result.value ());
    }

    task_t<std::vector<std::byte>> put_missing (store_key_t key, std::vector<std::byte> bytes)
    {
        const auto request = in_store (
          _store_id, {{store_missing_condition_t{key}}, {store_put_t{key, bytes, std::nullopt}}});
        for (;;) {
            const auto result = co_await write (request);
            if (applied (result))
                co_return bytes;
            const auto current = co_await read (key);
            if (const auto *found = std::get_if<store_found_t> (&current))
                co_return found->value.bytes;
            // An unavailable write with no durable result fails this startup.
            (void) result.value ();
        }
    }

    static std::string decode_component (std::string_view encoded)
    {
        std::string decoded;
        decoded.reserve (encoded.size ());
        for (std::size_t i = 0; i < encoded.size (); ++i) {
            if (encoded[i] != '%') {
                decoded += encoded[i];
                continue;
            }
            unsigned byte = 0;
            if (encoded.size () - i < 3)
                invalid_format ("Malformed percent escape in v11 Location Store capacity key");
            const auto end = encoded.data () + i + 3;
            const auto parsed = std::from_chars (end - 2, end, byte, 16);
            if (parsed.ec != std::errc{} || parsed.ptr != end)
                invalid_format ("Malformed percent escape in v11 Location Store capacity key");
            decoded += static_cast<char> (byte);
            i += 2;
        }
        return decoded;
    }

    static std::pair<std::string, std::string> decode_capacity_key (const store_key_t &key)
    {
        const auto suffix = std::string_view (key.value).substr (legacy_capacity.size ());
        const auto separator = suffix.find (':');
        if (separator == 0 || separator == std::string_view::npos || separator + 1 == suffix.size ()
            || suffix.find (':', separator + 1) != std::string_view::npos)
            invalid_format ("Malformed v11 capacity key: " + key.value);
        auto mesh = decode_component (suffix.substr (0, separator));
        if (mesh.find ('\0') != std::string::npos)
            invalid_format ("Invalid v11 capacity mesh name");
        try {
            (void) json_t (mesh).dump ();
        }
        catch (const json_t::type_error &) {
            invalid_format ("Invalid UTF-8 in v11 capacity mesh name");
        }
        return {std::move (mesh), decode_component (suffix.substr (separator + 1))};
    }

    using descriptor_rids_t = std::map<std::string, std::set<std::string>>;

    task_t<descriptor_rids_t> read_mesh_rids (const std::string &mesh)
    {
        descriptor_rids_t rids;
        std::optional<store_scan_cursor_t> cursor;
        for (;;) {
            const auto scan_result = co_await scan (prefix_mesh (mesh), cursor);
            const auto *page = std::get_if<store_scan_page_t> (&scan_result);
            if (!page) {
                rids.clear ();
                cursor.reset ();
                continue;
            }
            for (const auto &item : page->items) {
                try {
                    const auto row = parse_json (item.value.bytes);
                    const auto rid =
                      zlink::routing_id_t::from_hex (row.at (location_record_fields::descriptor)
                                                       .at (location_record_fields::routingIdHex)
                                                       .get<std::string> ());
                    const auto rid_hex = rid.to_hex ();
                    rids[raw_rid (rid)].insert (rid_hex);
                    rids[rid.to_string ()].insert (rid_hex);
                    rids[foreign_rid_display (rid)].insert (rid_hex);
                }
                catch (const json_t::exception &) {
                    invalid_format ("Invalid descriptor while converting v11 capacity: "
                                    + item.key.value);
                }
                catch (const std::invalid_argument &) {
                    invalid_format ("Invalid descriptor RID while converting v11 capacity: "
                                    + item.key.value);
                }
            }
            cursor = page->next_cursor;
            if (!cursor)
                co_return rids;
        }
    }

    static std::string resolve_rid (const std::string &raw, const descriptor_rids_t &rids)
    {
        const auto matches = rids.find (raw);
        if (matches != rids.end ()) {
            if (matches->second.size () != 1)
                invalid_format ("Ambiguous RoutingId in v11 capacity key");
            return *matches->second.begin ();
        }
        try {
            // Binding RoutingId limits literal values to 255 bytes.
            if (raw.size () > 255 && raw.starts_with ("hex:"))
                return zlink::routing_id_t::from_hex (raw.substr (4)).to_hex ();
            return zlink::routing_id_t::from (raw).to_hex ();
        }
        catch (const std::invalid_argument &) {
            invalid_format ("Invalid RoutingId in v11 capacity key");
        }
    }

    static std::string dimension (std::string_view legacy, bool nested)
    {
        const auto separator = legacy.find (nested ? '\0' : ':');
        if (separator == std::string_view::npos)
            invalid_format ("Invalid v11 capacity spot type");
        const auto kind = legacy.substr (0, separator);
        const auto type = legacy.substr (separator + 1);
        if (type.empty () || type.find ('\0') != std::string_view::npos)
            invalid_format ("Invalid v11 capacity spot type");
        if (kind == (nested ? "user_spot" : "2"))
            return capacity_type_dimension (placement_object_kind_t::user_spot, type);
        if (kind == (nested ? "instance_spot" : "3"))
            return capacity_type_dimension (placement_object_kind_t::instance_spot, type);
        invalid_format ("Invalid v11 capacity spot kind");
    }

    static std::uint64_t read_capacity_count (const json_t &value)
    {
        const auto parsed =
          value.is_number_unsigned () ? parse_location_counter (value.dump ()) : std::nullopt;
        if (!parsed)
            invalid_format ("Invalid v11 capacity count");
        return static_cast<std::uint64_t> (*parsed);
    }

    template <typename Visit> static void for_each_capacity_count (json_t &record, Visit visit)
    {
        const bool nested = record.contains (location_record_fields::active)
                            || record.contains (location_record_fields::pending);
        for (const std::string_view state : {"active", "pending"}) {
            const bool active = state == "active";
            auto &usage = nested ? record.at (state) : record;
            visit ("actors", state,
                   usage.at (nested ? "actors" : (active ? "actorsActive" : "actorsPending")));
            visit ("spots", state,
                   usage.at (nested ? "spots" : (active ? "spotsActive" : "spotsPending")));
            auto &types = usage.at ("spotTypes");
            if (!types.is_object ())
                invalid_format ("Invalid v11 capacity spot types");
            for (auto &[type, value] : types.items ())
                visit (dimension (type, nested), state, nested ? value : value.at (state));
        }
    }

    static store_write_request_t capacity_move (const store_id_t &store_id,
                                                const std::string &scope,
                                                const store_key_t &key,
                                                const std::vector<std::byte> &bytes)
    {
        auto request = in_store (store_id, {{store_value_condition_t{key, bytes}}, {}});
        try {
            auto record = parse_json (bytes);
            for_each_capacity_count (
              record, [&] (std::string_view name, std::string_view state, const json_t &value) {
                  const auto count = read_capacity_count (value);
                  if (count != 0) {
                      store_key_t counter{capacity_counter_key (scope, name, state)};
                      request.conditions.push_back (store_missing_condition_t{counter});
                      request.mutations.push_back (store_put_t{
                        std::move (counter), to_bytes (std::to_string (count)), std::nullopt});
                  }
              });
        }
        catch (const json_t::exception &) {
            invalid_format ("Invalid v11 capacity record: " + key.value);
        }
        request.mutations.push_back (store_delete_t{key});
        if (!batch_fits (request))
            invalid_format ("v11 capacity conversion exceeds Store batch limits: " + key.value);
        return request;
    }

    task_t<void> move_capacity_row (store_key_t key)
    {
        auto [mesh, raw] = decode_capacity_key (key);
        auto descriptors = _descriptor_rids.find (mesh);
        if (descriptors == _descriptor_rids.end ()) {
            auto rids = co_await read_mesh_rids (mesh);
            descriptors = _descriptor_rids.emplace (mesh, std::move (rids)).first;
        }
        // Recheck the old row after reading descriptors that another startup may
        // now publish.
        auto current = co_await read (key);
        if (!std::holds_alternative<store_found_t> (current))
            co_return;
        const auto scope = capacity_prefix (mesh, resolve_rid (raw, descriptors->second));
        for (;;) {
            const auto bytes = std::get<store_found_t> (current).value.bytes;
            const auto request = capacity_move (_store_id, scope, key, bytes);
            const auto result = co_await write (request);
            if (applied (result))
                co_return;

            current = co_await read (key);
            if (std::holds_alternative<store_missing_t> (current))
                co_return;
            if (bytes != std::get<store_found_t> (current).value.bytes)
                continue;
            for (const auto &mutation : request.mutations) {
                if (const auto *put = std::get_if<store_put_t> (&mutation)) {
                    auto destination = co_await read (put->key);
                    if (std::holds_alternative<store_found_t> (destination))
                        invalid_format ("A destination counter already exists for v11 capacity: "
                                        + key.value);
                }
            }
        }
    }

    task_t<void> move_capacity ()
    {
        std::optional<store_scan_cursor_t> cursor;
        for (;;) {
            const auto scan_result = co_await scan (std::string (legacy_capacity), cursor);
            const auto *page = std::get_if<store_scan_page_t> (&scan_result);
            if (!page) {
                cursor.reset ();
                continue;
            }
            if (!cursor && page->items.empty () && !page->next_cursor)
                co_return;
            for (const auto &item : page->items)
                co_await move_capacity_row (item.key);
            cursor = page->next_cursor;
        }
    }

    location_store_t &_store;
    const store_id_t _store_id;
    std::stop_token _cancellation;
    bool _store_changed = false;
    std::map<std::string, descriptor_rids_t> _descriptor_rids;
};

void provider_location_repository_t::store_format_t::validate_marker (
  const std::vector<std::byte> &bytes)
{
    const auto value = to_string (bytes);
    if (value == before_single_store)
        invalid_format ("The Location Store was used by Framework 0.36 or earlier. Stop every "
                        "server, empty the store, and start again.");
    if (value != single_store)
        invalid_format ("The Location Store format is unrecognized");
}

task_t<void> provider_location_repository_t::validate_existing_format (std::stop_token cancellation)
{
    if (cancellation.stop_requested ())
        std::rethrow_exception (
          detail::make_cancellation_exception ("Location Store conversion was cancelled"));
    const auto marker = co_await _store.read ({"zlink:v12:format"}, cancellation);
    if (const auto *found = std::get_if<store_found_t> (&marker)) {
        store_format_t::validate_marker (found->value.bytes);
        if (cancellation.stop_requested ())
            std::rethrow_exception (
              detail::make_cancellation_exception ("Location Store conversion was cancelled"));
        const auto floor = co_await _store.read (generation_floor_key, cancellation);
        store_format_t::validate_generation_floor (floor);
    }
}

task_t<store_format_result_t>
provider_location_repository_t::ensure_store_format (std::stop_token cancellation)
{
    return ensure_store_format (cancellation, std::nullopt);
}

task_t<store_format_result_t>
provider_location_repository_t::ensure_store_format (std::stop_token cancellation,
                                                     std::optional<store_id_t> expected_store_id)
{
    store_id_t store_id;
    if (expected_store_id) {
        const auto joined = current_joined_store ();
        if (!joined || joined->store_id != *expected_store_id)
            co_return store_format_result_t::store_changed;
        if (joined->generation_floor != 0)
            co_return store_format_result_t::ready;
        store_id = joined->store_id;
    } else {
        if (const auto joined = current_joined_store (); joined && joined->generation_floor != 0)
            co_return store_format_result_t::ready;
        store_id = co_await join_store (cancellation);
    }
    store_format_t format (_store, store_id, cancellation);
    const auto floor = co_await await_result (format.convert ());
    if (format.store_changed ())
        co_return store_format_result_t::store_changed;
    const auto resolved_floor = floor.value ();
    {
        const std::lock_guard lock (_store_id_mutex);
        if (!_joined_store || _joined_store->store_id != store_id)
            co_return store_format_result_t::store_changed;
        _joined_store->generation_floor = resolved_floor;
    }
    co_return store_format_result_t::ready;
}

std::optional<provider_location_repository_t::joined_store_t>
provider_location_repository_t::current_joined_store () const
{
    const std::lock_guard lock (_store_id_mutex);
    return _joined_store;
}

std::optional<store_id_t> provider_location_repository_t::remembered_store_id () const
{
    const auto joined = current_joined_store ();
    return joined ? std::optional<store_id_t>{joined->store_id} : std::nullopt;
}

task_t<std::optional<store_id_t>>
provider_location_repository_t::read_store_id (location_store_cancellation_t cancellation)
{
    co_return decode_store_id (co_await _store.read (store_id_key, cancellation));
}

task_t<store_id_t> provider_location_repository_t::join_store (std::stop_token cancellation)
{
    if (const auto joined = current_joined_store ())
        co_return joined->store_id;
    co_await validate_existing_format (cancellation);
    const auto joined = co_await read_or_create_store_id (_store);
    const std::lock_guard lock (_store_id_mutex);
    // A concurrent first use may have joined already; its conditions decide which Store is current.
    if (!_joined_store) {
        _joined_store = joined_store_t{joined, 0};
        _store_join_generation->fetch_add (1, std::memory_order_acq_rel);
        _observation.identified (joined);
    }
    co_return _joined_store->store_id;
}

void provider_location_repository_t::forget_store ()
{
    {
        const std::lock_guard lock (_store_id_mutex);
        _joined_store.reset ();
        _store_join_generation->fetch_add (1, std::memory_order_acq_rel);
        _isolation_attempt_sequence->fetch_add (1, std::memory_order_acq_rel);
        _latest_renewal_number->store (0, std::memory_order_release);
        _observation.forget ();
    }
    forget_isolation_waits ();
    location_repository_t::forget_store ();
}

store_location_runtime_query_t::store_location_runtime_query_t (
  location_repository_t &store,
  location_runtime_t &runtime,
  const location_options_t &options,
  std::shared_ptr<actor_location_observer_t> actor_locations) :
    _owned_reader (std::make_unique<live_location_reader_t> (store, options)),
    _store (_owned_reader.get ()),
    _runtime (&runtime),
    _options (options),
    _actor_locations (std::move (actor_locations))
{
}

store_location_runtime_query_t::store_location_runtime_query_t (
  live_location_reader_t &store,
  location_runtime_t &runtime,
  const location_options_t &options,
  std::shared_ptr<actor_location_observer_t> actor_locations) :
    _store (&store),
    _runtime (&runtime),
    _options (options),
    _actor_locations (std::move (actor_locations))
{
}

task_t<location_runtime_status_t> store_location_runtime_query_t::get_status ()
{
    location_runtime_status_t value;
    value.watch_enabled = false;
    value.polling_interval = _options.polling_interval;
    value.owner_lease_healthy = _runtime->owner_lease_healthy ();
    value.owner_lease_renewed_at = _runtime->owner_lease_renewed_at ();
    value.last_refresh_at = value.owner_lease_renewed_at;
    value.last_error = _runtime->last_error ();
    value.store_healthy = !value.last_error.has_value ();
    return completed (std::move (value));
}

task_t<location_page_t<location_topology_entry_t>>
store_location_runtime_query_t::list_topology (location_topology_filter_t filter,
                                               location_page_request_t page)
{
    auto rows =
      co_await _store->live_page (_store->query_mesh_nodes (filter.mesh_name.value_or (""), {}));
    std::vector<location_topology_entry_t> entries;
    entries.reserve (rows.items.size ());
    for (const auto &row : rows.items) {
        const auto state = topology_state (row.state);
        location_topology_entry_t entry{.mesh_name = row.mesh_name,
                                        .node_rid = row.rid,
                                        .endpoint = row.endpoint,
                                        .draining =
                                          row.state == framework_runtime_state_t::draining,
                                        .state = state,
                                        .updated_at = row.updated_at};
        if (matches (entry, filter))
            entries.push_back (std::move (entry));
    }
    co_return page_in_memory (std::move (entries), page);
}

task_t<location_page_t<location_service_summary_t>>
store_location_runtime_query_t::list_service_summaries (location_service_summary_filter_t filter,
                                                        location_page_request_t page)
{
    using summary_page_t = location_page_t<location_service_summary_t>;
    std::map<std::string, location_service_summary_t> grouped;
    location_page_request_t descriptor_page;
    do {
        auto listed = co_await await_result (
          _store->query_mesh_nodes (filter.mesh_name.value_or (""), descriptor_page));
        if (!listed.has_value ())
            co_return detail::propagate_failure<summary_page_t> (
              listed, "Location Store MeshNode lookup failed");
        auto descriptors = std::move (listed).value ();
        for (const auto &descriptor : descriptors.items) {
            /* Location runtime §7.4: the owner lease alone classifies a
                 * descriptor, and a lease lookup failure fails the query. */
            location_owner_token_t owner{descriptor.owner_id, descriptor.lease_generation};
            auto live = co_await await_result (_store->owner_available (std::move (owner)));
            if (!live.has_value ())
                co_return detail::propagate_failure<summary_page_t> (
                  live, "Location Store owner lease lookup failed");
            auto &summary = grouped[descriptor.mesh_name];
            summary.mesh_name = descriptor.mesh_name;
            ++summary.total_count;
            if (live.value ())
                ++summary.ready_count;
            else
                ++summary.stopped_count;
            summary.last_updated_at = std::max (summary.last_updated_at, descriptor.updated_at);
        }
        descriptor_page.continuation_token = descriptors.continuation_token;
    } while (descriptor_page.continuation_token);
    std::vector<location_service_summary_t> result;
    result.reserve (grouped.size ());
    for (auto &[_, summary] : grouped) {
        result.push_back (std::move (summary));
    }
    co_return page_in_memory (std::move (result), page);
}

task_t<std::optional<location_object_entry_t>>
store_location_runtime_query_t::find_actor_location (actor_id_t actor_id)
{
    return find_object (actor_authority_key (actor_id.value ()), std::string (actor_id.value ()));
}

task_t<std::optional<location_object_entry_t>>
store_location_runtime_query_t::find_spot_location (spot_id_t spot_id)
{
    zlink::framework::detail::require_spot_id (spot_id);
    auto key = spot_authority_key (spot_id);
    return find_object (std::move (key), std::move (spot_id));
}

task_t<location_page_t<location_object_entry_t>>
store_location_runtime_query_t::list_object_locations (location_object_filter_t filter,
                                                       location_page_request_t page)
{
    validate_page (page);
    if (filter.object_kind != location_object_kind_t::actor
        && filter.object_kind != location_object_kind_t::user_spot
        && filter.object_kind != location_object_kind_t::instance_spot) {
        throw std::invalid_argument ("location object kind is invalid");
    }
    return scan_object_locations (std::move (filter), std::move (page));
}

task_t<location_page_t<location_object_entry_t>>
store_location_runtime_query_t::scan_object_locations (location_object_filter_t filter,
                                                       location_page_request_t page)
{
    const auto authority_kind = filter.object_kind == location_object_kind_t::actor ? 'a' : 's';
    std::optional<authority_scan_cursor_t> cursor;
    if (page.continuation_token)
        cursor.emplace (*page.continuation_token);
    location_page_t<location_object_entry_t> output;
    output.items.reserve (static_cast<std::size_t> (page.page_size));
    std::vector<std::pair<std::optional<authority_scan_cursor_t>, std::size_t>> item_rows;
    const auto prefix = std::string (authority_key_codec_detail::prefix) + authority_kind + ":";
    std::size_t encoded_items_bytes = 0;
    do {
        const auto batch_cursor = cursor;
        const auto remaining = static_cast<std::size_t> (page.page_size) - output.items.size ();
        auto read = co_await _store->list_authorities (prefix, batch_cursor, remaining);
        const auto *stored_page = std::get_if<authority_page_t> (&read);
        if (stored_page == nullptr)
            co_return co_await unavailable<location_page_t<location_object_entry_t>> (
              "Location Store object scan cursor expired");
        std::size_t index = 0;
        for (; index < stored_page->items.size ()
               && output.items.size () < static_cast<std::size_t> (page.page_size);
             ++index) {
            const auto &item = stored_page->items[index];
            const auto decoded = authority_key_codec_detail::decode_authority_key (item.key.value);
            if (!decoded || decoded->kind != authority_kind || !matches (item.snapshot, filter))
                continue;
            auto projected = co_await project_object (decoded->object_id, item.snapshot);
            const auto entry_bytes = encoded_object_size (projected);
            const auto candidate_items_bytes = encoded_items_bytes + entry_bytes;
            const auto continuation =
              stored_page->next_cursor
                ? std::optional<std::string_view> (stored_page->next_cursor->encoded ())
                : std::nullopt;
            if (!encoded_object_page_fits (candidate_items_bytes, output.items.size () + 1,
                                           continuation)) {
                if (output.items.empty ())
                    co_return co_await unavailable<location_page_t<location_object_entry_t>> (
                      "Location Store encoded object entry exceeds 4 MiB");
                break;
            }
            output.items.push_back (std::move (projected));
            item_rows.emplace_back (batch_cursor, index + 1);
            encoded_items_bytes = candidate_items_bytes;
        }
        cursor = stored_page->next_cursor;
        if (index < stored_page->items.size ()) {
            if (index == 0)
                cursor = batch_cursor;
            else {
                auto consumed = co_await _store->list_authorities (prefix, batch_cursor, index);
                const auto *consumed_page = std::get_if<authority_page_t> (&consumed);
                if (consumed_page == nullptr)
                    co_return co_await unavailable<location_page_t<location_object_entry_t>> (
                      "Location Store object scan cursor expired");
                cursor = consumed_page->next_cursor;
            }
            while (!encoded_object_page_fits (
              encoded_items_bytes, output.items.size (),
              cursor ? std::optional<std::string_view> (cursor->encoded ()) : std::nullopt)) {
                const auto entry_bytes = encoded_object_size (output.items.back ());
                output.items.pop_back ();
                encoded_items_bytes -= entry_bytes;
                const auto [start, rows] = item_rows.back ();
                item_rows.pop_back ();
                if (output.items.empty ())
                    co_return co_await unavailable<location_page_t<location_object_entry_t>> (
                      "Location Store encoded object entry exceeds 4 MiB");
                if (rows == 1) {
                    cursor = start;
                    continue;
                }
                auto prior = co_await _store->list_authorities (prefix, start, rows - 1);
                const auto *prior_page = std::get_if<authority_page_t> (&prior);
                if (prior_page == nullptr)
                    co_return co_await unavailable<location_page_t<location_object_entry_t>> (
                      "Location Store object scan cursor expired");
                cursor = prior_page->next_cursor;
            }
            break;
        }
    } while (output.items.size () < static_cast<std::size_t> (page.page_size) && cursor);
    if (cursor)
        output.continuation_token = std::string (cursor->encoded ());
    co_return std::move (output);
}

task_t<std::optional<location_object_entry_t>>
store_location_runtime_query_t::find_object (authority_key_t key, std::string global_id)
{
    auto read = co_await _store->query_authority (std::move (key));
    const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
    if (snapshot == nullptr)
        co_return std::optional<location_object_entry_t>{};
    auto projected = co_await project_object (std::move (global_id), *snapshot);
    co_return std::optional<location_object_entry_t>{std::move (projected)};
}

task_t<location_object_entry_t>
store_location_runtime_query_t::project_object (std::string global_id,
                                                authority_snapshot_t snapshot)
{
    if (snapshot.allocation.state == placement_allocation_state_t::reserved) {
        co_return location_object_entry_t{.global_id = std::move (global_id),
                                          .object_generation = snapshot.object_generation,
                                          .mesh_name = snapshot.allocation.target.mesh_name,
                                          .node_rid = zlink::routing_id_t::from (std::string (
                                            snapshot.allocation.target.node_rid.value ())),
                                          .state = location_object_state_t::creating,
                                          .stable_type = snapshot.allocation.stable_type};
    }
    auto owner = co_await _store->owner_available (snapshot.owner);
    co_return location_object_entry_t{
      .global_id = std::move (global_id),
      .object_generation = snapshot.object_generation,
      .mesh_name = snapshot.allocation.target.mesh_name,
      .node_rid =
        zlink::routing_id_t::from (std::string (snapshot.allocation.target.node_rid.value ())),
      .state = owner ? location_object_state_t::ready : location_object_state_t::unavailable,
      .stable_type = snapshot.allocation.stable_type};
}

std::size_t store_location_runtime_query_t::json_string_size (std::string_view value)
{
    std::size_t bytes = value.size () + 2;
    for (const auto character : value) {
        const auto byte = static_cast<unsigned char> (character);
        if (byte == '"' || byte == '\\')
            ++bytes;
        else if (byte < 0x20)
            bytes +=
              byte == '\b' || byte == '\t' || byte == '\n' || byte == '\f' || byte == '\r' ? 1 : 5;
    }
    return bytes;
}

std::string_view store_location_runtime_query_t::object_state_name (location_object_state_t state)
{
    switch (state) {
        case location_object_state_t::creating:
            return "creating";
        case location_object_state_t::ready:
            return "ready";
        case location_object_state_t::unavailable:
            return "unavailable";
    }
    return "unavailable";
}

std::size_t
store_location_runtime_query_t::encoded_object_size (const location_object_entry_t &entry)
{
    const auto rid = entry.node_rid.to_string ();
    return std::string_view ("{\"globalId\":").size () + json_string_size (entry.global_id)
           + std::string_view (",\"objectGeneration\":").size ()
           + std::to_string (entry.object_generation).size ()
           + std::string_view (",\"meshName\":").size () + json_string_size (entry.mesh_name)
           + std::string_view (",\"nodeRid\":").size () + json_string_size (rid)
           + std::string_view (",\"state\":").size ()
           + json_string_size (object_state_name (entry.state))
           + std::string_view (",\"stableType\":").size () + json_string_size (entry.stable_type)
           + 1;
}

bool store_location_runtime_query_t::encoded_object_page_fits (
  std::size_t encoded_items_bytes,
  std::size_t item_count,
  std::optional<std::string_view> continuation_token)
{
    return std::string_view ("{\"items\":[").size () + encoded_items_bytes
             + (item_count == 0 ? 0 : item_count - 1)
             + std::string_view ("],\"continuationToken\":").size ()
             + (continuation_token ? json_string_size (*continuation_token) : 4) + 1
           <= 4u * 1024u * 1024u;
}

bool store_location_runtime_query_t::matches (const authority_snapshot_t &snapshot,
                                              const location_object_filter_t &filter)
{
    const auto expected_kind = [&] {
        switch (filter.object_kind) {
            case location_object_kind_t::actor:
                return placement_object_kind_t::actor;
            case location_object_kind_t::user_spot:
                return placement_object_kind_t::user_spot;
            case location_object_kind_t::instance_spot:
                return placement_object_kind_t::instance_spot;
        }
        return placement_object_kind_t::actor;
    }();
    return snapshot.allocation.object_kind == expected_kind
           && (!filter.stable_type || snapshot.allocation.stable_type == *filter.stable_type)
           && (!filter.mesh_name || snapshot.allocation.target.mesh_name == *filter.mesh_name);
}

void store_location_runtime_query_t::validate_page (const location_page_request_t &page)
{
    if (page.page_size < 1 || page.page_size > location_page_item_limit)
        throw std::invalid_argument ("location query page size must be between 1 and 1000");
}

bool store_location_runtime_query_t::matches (const location_topology_entry_t &entry,
                                              const location_topology_filter_t &filter)
{
    return (!filter.mesh_name || entry.mesh_name == *filter.mesh_name)
           && (!filter.node_rid || entry.node_rid == *filter.node_rid)
           && (!filter.state || entry.state == *filter.state);
}

location_topology_state_t
store_location_runtime_query_t::topology_state (framework_runtime_state_t state)
{
    switch (state) {
        case framework_runtime_state_t::serving:
        case framework_runtime_state_t::draining:
            return location_topology_state_t::ready;
        case framework_runtime_state_t::stopped:
            return location_topology_state_t::stopped;
        case framework_runtime_state_t::error:
            return location_topology_state_t::error;
        default:
            return location_topology_state_t::discovered;
    }
}

std::size_t store_location_runtime_query_t::parse_offset (const std::string &value)
{
    try {
        return static_cast<std::size_t> (std::stoull (value));
    }
    catch (...) {
        return 0;
    }
}

task_t<std::vector<mesh_node_descriptor_t>>
store_location_resolvers_t::list_live_mesh_nodes (std::string mesh_name)
{
    try {
        std::vector<mesh_node_descriptor_t> descriptors;
        location_page_request_t page;
        do {
            auto current_result = co_await await_result (_store->list_mesh_nodes (mesh_name, page));
            if (!current_result.has_value ()) {
                co_return detail::propagate_failure<std::vector<mesh_node_descriptor_t>> (
                  current_result, "live MeshNode lookup failed");
            }
            auto current = std::move (current_result).value ();
            for (auto &descriptor : current.items) {
                if (descriptor.state == framework_runtime_state_t::stopped
                    || descriptor.state == framework_runtime_state_t::error)
                    continue;
                location_owner_token_t owner{descriptor.owner_id, descriptor.lease_generation};
                if (co_await _store->owner_admission_lifetime (std::move (owner)))
                    descriptors.push_back (std::move (descriptor));
            }
            page.continuation_token = current.continuation_token;
        } while (page.continuation_token);
        co_return std::move (descriptors);
    }
    catch (const std::invalid_argument &error) {
        co_return result_t<std::vector<mesh_node_descriptor_t>>::failure (
          framework_error_kind_t::internal_failure, error.what ());
    }
}

task_t<std::optional<spot_address_t>>
store_location_resolvers_t::resolve_spot_address (std::string mesh_name, std::string spot_id)
{
    return resolve_spot_address (std::move (mesh_name), std::move (spot_id), false);
}

task_t<std::optional<spot_address_t>> store_location_resolvers_t::resolve_spot_address (
  std::string mesh_name, std::string spot_id, bool instance_intent)
{
    const auto lookup = lookup_route (_spot_routes, spot_id);
    if (lookup.action == route_cache_action_t::hit
        || lookup.action == route_cache_action_t::use_retained_during_outage) {
        co_return lookup.value;
    }
    const bool revalidating = lookup.action == route_cache_action_t::revalidate && lookup.value;
    route_retry_guard_t guard{this, _spot_routes, spot_id, lookup.handle};

    const auto start_recovery_generation =
      revalidating ? lookup.handle.recovery_generation
                   : _lane.run ([&] { return current_recovery_generation_owned (); }).get ();
    const auto read_sequence = owner_lease_read_order_t::begin (0).sequence;
    auto snapshot_result =
      co_await await_result (_store->read_authority (spot_authority_key (spot_id), read_sequence));
    if (!snapshot_result.has_value ()) {
        if (revalidating
            && route_cache_policy_t::is_communication_failure (
              detail::failure_kind (snapshot_result))) {
            if (record_route_retry_failed (_spot_routes, spot_id, lookup.handle))
                co_return lookup.value;
        }
        co_return detail::propagate_failure<std::optional<spot_address_t>> (
          snapshot_result, "spot authority lookup failed");
    }
    auto snapshot_read = std::move (snapshot_result.value ());
    const auto authority_changed = [&] (const authority_snapshot_t &snap) {
        if (!revalidating)
            return false;
        const auto &cached = *lookup.value;
        const auto rid =
          zlink::routing_id_t::from (std::string (snap.allocation.target.node_rid.value ()));
        return !route_cache_policy_t::store_versions_equal (cached.store_version,
                                                            snap.store_version)
               || cached.mesh_name != snap.allocation.target.mesh_name || cached.node_rid != rid
               || cached.node_generation != snap.allocation.target.node_lifecycle_generation
               || cached.object_generation != snap.object_generation
               || cached.authority_owner_generation != snap.authority_owner_generation
               || cached.owner.owner_id != snap.owner.owner_id
               || cached.owner.lease_generation != snap.owner.lease_generation;
    };
    bool saw_new_authority = false;
    if (const auto *snapshot = std::get_if<authority_snapshot_t> (&snapshot_read)) {
        saw_new_authority = authority_changed (*snapshot);
        if (saw_new_authority) {
            observe_route_version (_spot_routes, spot_id, start_recovery_generation,
                                   snapshot->store_version, read_sequence, &lookup.handle);
        }
        if (instance_intent
            && snapshot->allocation.object_kind == placement_object_kind_t::instance_spot
            && snapshot->allocation.state == placement_allocation_state_t::reserved
            && snapshot->pending_creation) {
            const auto &target = snapshot->allocation.target;
            if (co_await creation_target_is_live (target)) {
                observe_route_version (_spot_routes, spot_id, start_recovery_generation,
                                       std::nullopt, read_sequence);
                if (revalidating)
                    evict_route_if_matches (_spot_routes, spot_id, lookup.handle);
                spot_address_t address{
                  target.mesh_name,
                  zlink::routing_id_t::from (std::string (target.node_rid.value ())), spot_id,
                  snapshot->object_generation};
                address.node_generation = target.node_lifecycle_generation;
                address.store_version = snapshot->store_version;
                address.stable_type = snapshot->allocation.stable_type;
                address.authority_state = user_spot_authority_state_t::creating;
                co_return std::optional<spot_address_t>{std::move (address)};
            }
        }
    }
    auto authority_result = co_await await_result (
      admit_ready_authority (std::move (snapshot_read), spot_id, instance_intent));
    if (!authority_result.has_value ()) {
        if (revalidating
            && route_cache_policy_t::is_communication_failure (
              detail::failure_kind (authority_result))) {
            if (saw_new_authority) {
                evict_route_if_matches (_spot_routes, spot_id, lookup.handle);
                co_return detail::propagate_failure<std::optional<spot_address_t>> (
                  authority_result, "spot owner lease lookup failed");
            }
            if (record_route_retry_failed (_spot_routes, spot_id, lookup.handle))
                co_return lookup.value;
        }
        co_return detail::propagate_failure<std::optional<spot_address_t>> (
          authority_result, "spot owner lease lookup failed");
    }
    if (authority_result.value ().owner_lease_invalid) {
        observe_route_version (_spot_routes, spot_id, start_recovery_generation, std::nullopt,
                               read_sequence);
        if (revalidating)
            evict_route_if_matches (_spot_routes, spot_id, lookup.handle);
        co_return result_t<std::optional<spot_address_t>>::failure (
          framework_error_kind_t::unavailable, "Location authority owner lease is unavailable");
    }
    if (const auto &authority = authority_result.value ().authority) {
        const auto &snapshot = authority->snapshot;
        auto address = spot_address_t{
          snapshot.allocation.target.mesh_name,
          zlink::routing_id_t::from (std::string (snapshot.allocation.target.node_rid.value ())),
          spot_id, snapshot.object_generation};
        address.node_generation = snapshot.allocation.target.node_lifecycle_generation;
        apply_authority (address, snapshot);
        if (snapshot.authority_owner_generation == 0) {
            observe_route_version (_spot_routes, spot_id, start_recovery_generation, std::nullopt,
                                   read_sequence);
            if (revalidating)
                evict_route_if_matches (_spot_routes, spot_id, lookup.handle);
            address.stable_type = snapshot.allocation.stable_type;
            co_return std::optional<spot_address_t>{std::move (address)};
        }
        address.authority_state = *authority->spot_state;
        if (address.authority_state == user_spot_authority_state_t::ready) {
            const bool cached = co_await cache_ready_route (
              _spot_routes, spot_id, address, authority->owner_lease_expires_at,
              start_recovery_generation, read_sequence,
              revalidating ? std::optional<route_revalidation_handle_t>{lookup.handle}
                           : std::nullopt);
            if (!cached) {
                if (const auto current = find_cached_route (_spot_routes, spot_id))
                    co_return current;
                co_return result_t<std::optional<spot_address_t>>::failure (
                  framework_error_kind_t::unavailable,
                  "spot route was invalidated during resolution");
            }
        } else {
            observe_route_version (_spot_routes, spot_id, start_recovery_generation, std::nullopt,
                                   read_sequence);
            if (revalidating)
                evict_route_if_matches (_spot_routes, spot_id, lookup.handle);
        }
        co_return std::optional<spot_address_t>{std::move (address)};
    }
    observe_route_version (_spot_routes, spot_id, start_recovery_generation, std::nullopt,
                           read_sequence);
    if (revalidating)
        evict_route_if_matches (_spot_routes, spot_id, lookup.handle);
    if (!mesh_name.empty ()) {
        const auto descriptors = co_await _store->list_mesh_nodes (mesh_name, {});
        const auto found =
          std::find_if (descriptors.items.begin (), descriptors.items.end (),
                        [&] (const mesh_node_descriptor_t &descriptor) {
                            return descriptor.entry_spot_id && *descriptor.entry_spot_id == spot_id
                                   && descriptor.state != framework_runtime_state_t::stopped
                                   && descriptor.state != framework_runtime_state_t::error;
                        });
        if (found != descriptors.items.end ())
            co_return std::optional<spot_address_t>{spot_address_t{found->mesh_name,
                                                                   found->rid,
                                                                   spot_id,
                                                                   found->lifecycle_generation,
                                                                   {},
                                                                   0,
                                                                   0,
                                                                   {},
                                                                   found->lifecycle_generation}};
    }
    co_return std::optional<spot_address_t>{};
}

task_t<std::optional<spot_address_t>>
store_location_resolvers_t::resolve_actor_address (std::string actor_id)
{
    const auto lookup = lookup_route (_actor_routes, actor_id);
    if (lookup.action == route_cache_action_t::hit
        || lookup.action == route_cache_action_t::use_retained_during_outage) {
        co_return lookup.value;
    }
    const bool revalidating = lookup.action == route_cache_action_t::revalidate && lookup.value;
    route_retry_guard_t guard{this, _actor_routes, actor_id, lookup.handle};

    const auto start_recovery_generation =
      revalidating ? lookup.handle.recovery_generation
                   : _lane.run ([&] { return current_recovery_generation_owned (); }).get ();
    const auto read_sequence = owner_lease_read_order_t::begin (0).sequence;
    auto read_result = co_await await_result (
      _store->read_authority (actor_authority_key (actor_id), read_sequence));
    if (!read_result.has_value ()) {
        if (revalidating
            && route_cache_policy_t::is_communication_failure (
              detail::failure_kind (read_result))) {
            if (record_route_retry_failed (_actor_routes, actor_id, lookup.handle))
                co_return lookup.value;
        }
        co_return detail::propagate_failure<std::optional<spot_address_t>> (
          read_result, "actor authority lookup failed");
    }
    bool saw_new_authority = false;
    if (const auto *snapshot = std::get_if<authority_snapshot_t> (&read_result.value ());
        revalidating && snapshot) {
        const auto &cached = *lookup.value;
        const auto rid =
          zlink::routing_id_t::from (std::string (snapshot->allocation.target.node_rid.value ()));
        saw_new_authority =
          !route_cache_policy_t::store_versions_equal (cached.store_version,
                                                       snapshot->store_version)
          || cached.mesh_name != snapshot->allocation.target.mesh_name || cached.node_rid != rid
          || cached.node_generation != snapshot->allocation.target.node_lifecycle_generation
          || cached.object_generation != snapshot->object_generation
          || cached.authority_owner_generation != snapshot->authority_owner_generation
          || cached.owner.owner_id != snapshot->owner.owner_id
          || cached.owner.lease_generation != snapshot->owner.lease_generation;
        if (saw_new_authority) {
            observe_route_version (_actor_routes, actor_id, start_recovery_generation,
                                   snapshot->store_version, read_sequence, &lookup.handle);
        }
    }
    auto resolved_result =
      co_await await_result (project_actor_address (actor_id, std::move (read_result.value ())));
    if (!resolved_result.has_value ()) {
        if (revalidating
            && route_cache_policy_t::is_communication_failure (
              detail::failure_kind (resolved_result))) {
            if (saw_new_authority) {
                evict_route_if_matches (_actor_routes, actor_id, lookup.handle);
                co_return detail::propagate_failure<std::optional<spot_address_t>> (
                  resolved_result, "actor owner lease lookup failed");
            }
            if (record_route_retry_failed (_actor_routes, actor_id, lookup.handle))
                co_return lookup.value;
        }
        co_return detail::propagate_failure<std::optional<spot_address_t>> (
          resolved_result, "actor owner lease lookup failed");
    }
    if (resolved_result.value ().owner_lease_invalid) {
        observe_route_version (_actor_routes, actor_id, start_recovery_generation, std::nullopt,
                               read_sequence);
        if (revalidating)
            evict_route_if_matches (_actor_routes, actor_id, lookup.handle);
        co_return result_t<std::optional<spot_address_t>>::failure (
          framework_error_kind_t::unavailable, "Location authority owner lease is unavailable");
    }
    auto &resolved = resolved_result.value ().resolved;
    if (!resolved) {
        observe_route_version (_actor_routes, actor_id, start_recovery_generation, std::nullopt,
                               read_sequence);
        if (revalidating)
            evict_route_if_matches (_actor_routes, actor_id, lookup.handle);
        co_return std::optional<spot_address_t>{};
    }
    const bool cached = co_await cache_ready_route (
      _actor_routes, actor_id, resolved->address, resolved->owner_lease_expires_at,
      start_recovery_generation, read_sequence,
      revalidating ? std::optional<route_revalidation_handle_t>{lookup.handle} : std::nullopt);
    if (!cached) {
        if (const auto current = find_cached_route (_actor_routes, actor_id))
            co_return current;
        co_return result_t<std::optional<spot_address_t>>::failure (
          framework_error_kind_t::unavailable, "actor route was invalidated during resolution");
    }
    co_return std::optional<spot_address_t>{std::move (resolved->address)};
}

task_t<std::optional<spot_address_t>>
store_location_resolvers_t::resolve_actor_session_binding_address (actor_ref_t actor)
{
    const auto matches_actor = [&actor] (const spot_address_t &address) {
        return address.node_rid
                 == zlink::routing_id_t::from (std::string (actor.node_rid ().value ()))
               && (actor.mesh_name ().empty () || address.mesh_name == actor.mesh_name ())
               && address.authority_owner_generation != 0 && address.node_generation != 0
               && address.owner.lease_generation > 0;
    };
    const auto start_recovery_generation =
      _lane.run ([&] { return current_recovery_generation_owned (); }).get ();
    const auto read_sequence = owner_lease_read_order_t::begin (0).sequence;
    const auto actor_id = std::string (actor.actor_id ().value ());
    auto read = co_await _store->read_authority (actor_authority_key (actor_id));
    if (std::holds_alternative<authority_missing_t> (read)) {
        throw framework_exception_t (framework_error_kind_t::not_found,
                                     "Actor session binding authority was not found");
    }
    auto projected = co_await project_actor_address (actor_id, std::move (read));
    if (projected.owner_lease_invalid) {
        throw framework_exception_t (framework_error_kind_t::unavailable,
                                     "Location authority owner lease is unavailable");
    }
    auto &resolved = projected.resolved;
    if (resolved && resolved->address.object_generation != actor.object_generation ()) {
        throw framework_exception_t (
          framework_error_kind_t::invalid_operation,
          "Actor session binding ObjectGeneration differs from the current Actor");
    }
    if (!resolved || !matches_actor (resolved->address))
        co_return std::nullopt;
    const bool cached = co_await cache_ready_route (_actor_routes, actor_id, resolved->address,
                                                    resolved->owner_lease_expires_at,
                                                    start_recovery_generation, read_sequence);
    if (!cached) {
        if (const auto current = find_cached_route (_actor_routes, actor_id);
            current && current->object_generation == actor.object_generation ()
            && matches_actor (*current)) {
            co_return current;
        }
        throw framework_exception_t (
          framework_error_kind_t::unavailable,
          "Actor session binding route was invalidated during resolution");
    }
    co_return std::optional<spot_address_t>{std::move (resolved->address)};
}

task_t<bool> store_location_resolvers_t::is_peer_ready (std::string mesh_name,
                                                        location_role_t role,
                                                        std::optional<zlink::routing_id_t> node_rid)
{
    auto descriptors = co_await await_result (list_live_mesh_nodes (std::move (mesh_name)));
    if (!descriptors || (role != location_role_t::router && role != location_role_t::spot))
        co_return false;
    co_return std::any_of (descriptors.value ().begin (), descriptors.value ().end (),
                           [&] (const auto &descriptor) {
                               return !node_rid || descriptor.rid.to_hex () == node_rid->to_hex ();
                           });
}

task_t<store_location_resolvers_t::project_actor_result_t>
store_location_resolvers_t::project_actor_address (std::string actor_id,
                                                   authority_read_result_t read)
{
    const auto admitted = co_await admit_ready_authority (std::move (read), std::nullopt);
    if (admitted.owner_lease_invalid)
        co_return project_actor_result_t{std::nullopt, true};
    const auto &authority = admitted.authority;
    if (!authority)
        co_return project_actor_result_t{};
    const auto &snapshot = authority->snapshot;
    const auto projection =
      decode_actor_authority_payload (snapshot.payload, snapshot.object_generation, actor_id);
    if (!projection)
        co_return project_actor_result_t{};
    auto address = spot_address_t{
      snapshot.allocation.target.mesh_name,
      zlink::routing_id_t::from (std::string (snapshot.allocation.target.node_rid.value ())),
      projection->spot_id, projection->spot_generation};
    address.node_generation = snapshot.allocation.target.node_lifecycle_generation;
    apply_authority (address, snapshot);
    co_return project_actor_result_t{
      resolved_actor_address_t{std::move (address), authority->owner_lease_expires_at}, false};
}

std::uint64_t store_location_resolvers_t::current_recovery_generation_owned () const noexcept
{
    return _store_recovery_generation + (_store ? _store->store_recovery_generation () : 0);
}

store_location_resolvers_t::route_lookup_t
store_location_resolvers_t::lookup_route (route_cache_table_t<spot_address_t> &routes,
                                          std::string_view key)
{
    if (_options.route_cache_max_age <= std::chrono::milliseconds::zero ())
        return {};
    const auto confirmed = _store->confirmed_store_time ();
    const auto now = std::chrono::steady_clock::now ();
    return _lane
      .run ([&] () -> route_lookup_t {
          return routes.lookup (key, now, _options, current_recovery_generation_owned (),
                                confirmed);
      })
      .get ();
}

std::optional<spot_address_t>
store_location_resolvers_t::find_cached_route (route_cache_table_t<spot_address_t> &routes,
                                               std::string_view key)
{
    if (_options.route_cache_max_age <= std::chrono::milliseconds::zero ())
        return std::nullopt;
    const auto confirmed = _store->confirmed_store_time ();
    const auto now = std::chrono::steady_clock::now ();
    return _lane
      .run ([&] () -> std::optional<spot_address_t> {
          return routes.find_live_value (key, now, _options, current_recovery_generation_owned (),
                                         confirmed);
      })
      .get ();
}

bool store_location_resolvers_t::record_route_retry_failed (
  route_cache_table_t<spot_address_t> &routes,
  std::string_view key,
  const route_revalidation_handle_t &handle)
{
    const auto confirmed = _store->confirmed_store_time ();
    const auto now = std::chrono::steady_clock::now ();
    return _lane
      .run ([&] {
          return routes.record_retry_failed (key, handle, now, _options,
                                             current_recovery_generation_owned (), confirmed);
      })
      .get ();
}

void store_location_resolvers_t::release_route_retry (route_cache_table_t<spot_address_t> &routes,
                                                      std::string_view key,
                                                      const route_revalidation_handle_t &handle)
{
    _lane.run ([&] { (void) routes.release_retry (key, handle); }).get ();
}

void store_location_resolvers_t::evict_route_if_matches (
  route_cache_table_t<spot_address_t> &routes,
  std::string_view key,
  const route_revalidation_handle_t &handle)
{
    _lane.run ([&] { (void) routes.evict_if_matches (key, handle); }).get ();
}

void store_location_resolvers_t::observe_route_version (
  route_cache_table_t<spot_address_t> &routes,
  std::string_view key,
  std::uint64_t start_recovery_generation,
  const std::optional<std::string> &version,
  std::uint64_t read_sequence,
  const route_revalidation_handle_t *evict_handle)
{
    _lane
      .run ([&] {
          const auto current_gen = current_recovery_generation_owned ();
          if (start_recovery_generation != current_gen)
              return;
          const bool evicted = routes.observe_version (key, current_gen, version, read_sequence);
          if (!evicted && evict_handle && version
              && route_cache_policy_t::store_versions_equal (evict_handle->store_version,
                                                             *version)) {
              (void) routes.evict_if_matches (key, *evict_handle);
          }
      })
      .get ();
}

task_t<bool> store_location_resolvers_t::cache_ready_route (
  route_cache_table_t<spot_address_t> &routes,
  std::string key,
  spot_address_t address,
  std::optional<std::chrono::system_clock::time_point> owner_lease_expires_at,
  std::uint64_t start_recovery_generation,
  std::uint64_t read_sequence,
  std::optional<route_revalidation_handle_t> expected_handle)
{
    const auto max_age = _options.route_cache_max_age;
    if (max_age <= std::chrono::milliseconds::zero ())
        co_return true;
    if (address.store_version.empty () || address.object_generation == 0
        || address.authority_owner_generation == 0 || address.owner.owner_id.empty ()
        || address.owner.lease_generation <= 0 || !owner_lease_expires_at) {
        co_return true;
    }
    const auto now = std::chrono::steady_clock::now ();
    co_return _lane
      .run ([&] {
          // Explicit eviction fences cache publication. The admitted caller can still use
          // its own cold read within the same Store generation.
          const auto generation = current_recovery_generation_owned ();
          if (!expected_handle && start_recovery_generation == generation
              && routes.invalidated_after (key, read_sequence))
              return true;
          auto store_version = address.store_version;
          return routes.commit (std::move (key), std::move (address), now, max_age,
                                owner_lease_expires_at, std::move (store_version),
                                start_recovery_generation, generation, read_sequence,
                                expected_handle);
      })
      .get ();
}

task_t<bool>
store_location_resolvers_t::creation_target_is_live (const object_creation_target_t &target)
{
    // A reservation remains live up to lease expiry. Ready route admission
    // stops earlier at the fencing margin.
    if (!co_await _store->owner_available (target.owner))
        co_return false;
    const auto rid = zlink::routing_id_t::from (std::string (target.node_rid.value ()));
    location_page_request_t page;
    do {
        const auto descriptors =
          co_await _store->list_mesh_nodes_without_lease (target.mesh_name, page);
        if (std::any_of (
              descriptors.items.begin (), descriptors.items.end (), [&] (const auto &descriptor) {
                  return descriptor.rid == rid
                         && descriptor.lifecycle_generation == target.node_lifecycle_generation;
              }))
            co_return true;
        page.continuation_token = descriptors.continuation_token;
    } while (page.continuation_token);
    co_return false;
}

task_t<store_location_resolvers_t::admit_authority_result_t>
store_location_resolvers_t::admit_ready_authority (authority_read_result_t read,
                                                   std::optional<std::string_view> spot_id,
                                                   bool instance_intent)
{
    auto *snapshot = std::get_if<authority_snapshot_t> (&read);
    if (snapshot == nullptr)
        co_return admit_authority_result_t{};
    const auto expected_kind = snapshot->allocation.object_kind;
    if (snapshot->allocation.state != placement_allocation_state_t::active)
        co_return admit_authority_result_t{};
    std::optional<user_spot_authority_state_t> spot_state;
    if (spot_id)
        spot_state = read_active_spot_state (*snapshot, *spot_id);
    const auto owner_lease_result = co_await _store->owner_lease_window (snapshot->owner);
    const auto *owner_lease =
      std::get_if<live_location_reader_t::owner_lease_window_t> (&owner_lease_result);
    if (owner_lease == nullptr) {
        if (instance_intent && expected_kind == placement_object_kind_t::instance_spot
            && spot_state == user_spot_authority_state_t::ready) {
            snapshot->store_version.clear ();
            snapshot->object_generation = 0;
            snapshot->authority_owner_generation = 0;
            snapshot->owner = {};
            co_return admit_authority_result_t{
              ready_authority_t{std::move (*snapshot), std::nullopt, spot_state}, false};
        }
        co_return admit_authority_result_t{std::nullopt, true};
    }
    co_return admit_authority_result_t{
      ready_authority_t{std::move (*snapshot), owner_lease->expires_at, spot_state}, false};
}

void store_location_resolvers_t::apply_authority (spot_address_t &address,
                                                  const authority_snapshot_t &authority)
{
    address.store_version = authority.store_version;
    address.object_generation = authority.object_generation;
    address.authority_owner_generation = authority.authority_owner_generation;
    address.owner = authority.owner;
}

std::string store_location_resolvers_t::router_channel_for (const location_options_t &options,
                                                            const std::string &mesh_name)
{
    const auto found = options.spot_router_channels.find (mesh_name);
    return found == options.spot_router_channels.end () ? mesh_name : found->second;
}

std::string store_location_resolvers_t::router_channel_for (const std::string &mesh_name) const
{
    return router_channel_for (_options, mesh_name);
}

} // namespace zlink::framework::runtime
