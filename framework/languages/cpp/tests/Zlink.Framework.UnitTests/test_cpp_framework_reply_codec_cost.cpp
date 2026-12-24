/* SPDX-License-Identifier: Elastic-2.0 */
#include "allocation_counter.hpp"
#include "runtime/foundation/operation_registry.hpp"
#include "runtime/protocol/service_record_codec.hpp"
#include <iostream>
#include <stdexcept>
#include <string_view>

namespace wire_pb = ::zlink::framework::service::v1;

namespace
{
void require (bool condition, const char *message)
{
    if (!condition)
        throw std::runtime_error (message);
}
void verify_reply_header_cost ()
{
    namespace wire = zlink::framework::runtime::protocol;
    using namespace zlink::framework;
    const std::vector<std::uint8_t> golden{0xa2, 0x01, 0x08, 0x08, 0x07, 0x10,
                                           0x01, 0x22, 0x02, 0x42, 0x00};
    std::vector<std::uint8_t> baseline;
    const void *volatile baseline_sink = nullptr;
    const auto budget = tests::measure_allocations ([&] {
        baseline.reserve (golden.size ());
        baseline_sink = baseline.data ();
    });
    require (baseline_sink != nullptr, "reply header baseline reserve did not allocate");
    std::vector<std::uint8_t> encoded;
    const auto encode = [&] {
        encoded = wire::encode_route_mesh_reply (
          wire::service_command_t::kBoundSessionClose,
          {7, wire_pb::REQUEST_TERMINAL_RESULT_OK, wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED});
    };
    const auto encoding = tests::measure_allocations (encode);
    std::vector<zlink::message_t> frames;
    frames.push_back (zlink::message_t::from (encoded));
    const auto decoded = std::get<wire::reply_header_t> (
      wire::complete_service_infrastructure_reply (wire::service_command_t::kBoundSessionClose, 7,
                                                   std::move (frames))
        .value);
    require (encoded == golden && decoded.correlation == 7,
             "reply header wire representation changed");
    std::cout << "reply-header count=" << encoding.count << " bytes=" << encoding.bytes
              << " budget-count=" << budget.count << " budget-bytes=" << budget.bytes << '\n';
    require (encoding.count <= budget.count && encoding.bytes <= budget.bytes,
             "reply header allocates more than its final wire buffer");
    const auto injected = tests::measure_allocations ([&] {
        encode ();
        void *(*volatile allocate) (std::size_t) = &::operator new;
        auto *memory = allocate (golden.size ());
        ::operator delete (memory);
    });
    require (injected.count > budget.count && injected.bytes > budget.bytes,
             "reply header cost check did not reject an added allocation");

    runtime::foundation::completion_payload_t delivered;
    const auto project = [&] { delivered = decoded; };
    const auto actual = tests::measure_allocations (project);
    require (delivered.reply_status () && delivered.reply_status ()->correlation == 7,
             "native completion lost the projected reply status");
    std::cout << "reply status completion count=" << actual.count << " bytes=" << actual.bytes
              << '\n';
    require (actual.count == 0 && actual.bytes == 0, "reply status completion allocates a buffer");
}

void verify_payload_accounting_cost ()
{
    namespace wire = zlink::framework::runtime::protocol;
    using namespace zlink::framework;
    // Framework multipart profile, one 1024-byte part (wire protocol §2).
    std::vector<std::uint8_t> payload{0, 0, 0, 1, 0, 0, 4, 0};
    payload.resize (payload.size () + 1024, 'x');
    std::size_t bytes = 0;
    const auto actual =
      tests::measure_allocations ([&] { bytes = wire::service_multipart_hwm_bytes (payload); });
    std::cout << "payload-accounting count=" << actual.count << " bytes=" << actual.bytes
              << " application-bytes=" << bytes << '\n';
    require (bytes == 1024, "payload HWM accounting changed");
    require (actual.count == 0 && actual.bytes == 0,
             "payload HWM accounting copies header strings");
}

void verify_borrowed_decode_cost ()
{
    namespace wire = zlink::framework::runtime::protocol;
    using namespace zlink::framework;
    constexpr std::size_t body_size = 1024;
    std::vector<std::uint8_t> payload{0, 0, 0, 1, 0, 0, 4, 0};
    payload.resize (payload.size () + body_size, 'x');
    auto source = zlink::message_t::from (payload);
    const auto base = reinterpret_cast<std::uintptr_t> (source.bytes ().data ());
    const auto end = base + source.size ();
    std::vector<zlink::message_t> vector_baseline;
    const void *volatile vector_baseline_sink = nullptr;
    const auto vector_cost = tests::measure_allocations ([&] {
        vector_baseline.reserve (1);
        vector_baseline_sink = vector_baseline.data ();
    });
    require (vector_baseline_sink != nullptr, "borrowed decode baseline reserve did not allocate");
    const auto owner_cost = tests::measure_allocations ([] {
        void *(*volatile allocate) (std::size_t) = &::operator new;
        auto *memory = allocate (1);
        ::operator delete (memory);
    });
    const auto budget = vector_cost.count + owner_cost.count;
    std::vector<zlink::message_t> decoded;
    const auto actual = tests::measure_allocations (
      [&] { decoded = wire::decode_service_multipart (std::move (source)); });
    require (decoded.size () == 1 && decoded.front ().size () == body_size,
             "borrowed decode changed multipart contents");
    const auto address = reinterpret_cast<std::uintptr_t> (decoded.front ().bytes ().data ());
    require (address >= base && address < end && body_size <= end - address,
             "borrowed decode copied the wire body");
    require (decoded.front ().bytes ().back () == std::byte{'x'},
             "borrowed part did not retain its native source");
    std::cout << "borrowed-decode count=" << actual.count << " bytes=" << actual.bytes
              << " budget-count=" << budget << '\n';
    require (actual.count <= budget, "borrowed decode retains temporary profile strings");
    source = zlink::message_t::from (payload);
    std::vector<std::uint8_t> copied;
    const auto injected = tests::measure_allocations ([&] {
        decoded = wire::decode_service_multipart (std::move (source));
        copied = decoded.front ().to_bytes ();
    });
    require (copied.size () == body_size && injected.count > budget,
             "borrowed decode cost check did not reject a body copy");
}

}
int main (int argc, char **argv)
{
    try {
        if (argc == 2 && std::string_view (argv[1]) == "--borrowed-decode-only") {
            verify_borrowed_decode_cost ();
            return 0;
        }
        if (argc == 2 && std::string_view (argv[1]) == "--payload-accounting-only") {
            verify_payload_accounting_cost ();
            return 0;
        }
        verify_reply_header_cost ();
        verify_payload_accounting_cost ();
        verify_borrowed_decode_cost ();
        return 0;
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << '\n';
        return 1;
    }
}
