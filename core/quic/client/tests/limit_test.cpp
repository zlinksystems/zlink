/* SPDX-License-Identifier: MPL-2.0 */

// The unreliable body limit (decision 9): D = min(peer - frame overhead, path - packet overhead -
// frame overhead), limit = min(890, D - 10), 0 below 0. Checked at the boundaries and against an
// independent brute-force search.

#include <algorithm>
#include <cstdint>

#include "datagram_limit.hpp"
#include "test_support.hpp"

using zlink_quic::DatagramBodyLimit;

namespace {

uint64_t VarintLength(uint64_t n) { return n <= 63 ? 1 : n <= 16383 ? 2 : n <= 1073741823 ? 4 : 8; }

// Largest DATAGRAM payload n whose frame (type byte + length varint + n) fits in `bytes`.
uint64_t BruteMaxPayload(uint64_t bytes) {
    uint64_t best = 0;
    for (uint64_t n = 0; n <= bytes; ++n)
        if (n + 1 + VarintLength(n) <= bytes) best = n;
    return best;
}

uint64_t Reference(uint64_t peer, uint64_t path, uint64_t dcid) {
    const uint64_t overhead = 1 + dcid + 4 + 16;
    const uint64_t path_bytes = path > overhead ? path - overhead : 0;
    const uint64_t d = std::min(BruteMaxPayload(peer), BruteMaxPayload(path_bytes));
    return d > 10 ? std::min<uint64_t>(890, d - 10) : 0;
}

}  // namespace

int main() {
    // The peer advertises 903 (900 payload + 3 frame bytes) or more: the full 890.
    CHECK(DatagramBodyLimit(903, 1200, 8) == 890);
    CHECK(DatagramBodyLimit(904, 1200, 8) == 890);
    CHECK(DatagramBodyLimit(65535, 1200, 20) == 890);
    // Below that it shrinks one byte per byte.
    CHECK(DatagramBodyLimit(902, 1200, 8) == 889);
    CHECK(DatagramBodyLimit(500, 1200, 8) == 487);
    // At and below the prefix (10 bytes) nothing fits; a small frame costs 2 bytes of overhead.
    CHECK(DatagramBodyLimit(14, 1200, 8) == 2);
    CHECK(DatagramBodyLimit(13, 1200, 8) == 1);
    CHECK(DatagramBodyLimit(12, 1200, 8) == 0);
    CHECK(DatagramBodyLimit(11, 1200, 8) == 0);
    CHECK(DatagramBodyLimit(2, 1200, 8) == 0);
    CHECK(DatagramBodyLimit(1, 1200, 8) == 0);
    CHECK(DatagramBodyLimit(0, 1200, 8) == 0);
    // The path can be the narrower side: 100-byte UDP payload, 20-byte CID = 41 bytes of packet overhead.
    CHECK(DatagramBodyLimit(65535, 100, 20) == 47);
    CHECK(DatagramBodyLimit(65535, 41, 20) == 0);
    CHECK(DatagramBodyLimit(65535, 10, 20) == 0);
    CHECK(DatagramBodyLimit(65535, 0, 0) == 0);
    // The shipped floor: a 1200-byte path never cuts the 890 limit, even with a 20-byte CID.
    CHECK(DatagramBodyLimit(65535, 1200, 20) == 890);
    // Varint length changes at payload 63/64 and the frame size must still fit.
    CHECK(DatagramBodyLimit(65, 1200, 8) == 53);  // D = 63
    CHECK(DatagramBodyLimit(66, 1200, 8) == 53);
    CHECK(DatagramBodyLimit(67, 1200, 8) == 54);

    // Exhaustive against the brute-force reference.
    for (uint64_t peer = 0; peer <= 1100; ++peer)
        for (uint64_t path = 0; path <= 1500; path += 7)
            for (uint64_t dcid = 0; dcid <= 20; dcid += 4)
                if (DatagramBodyLimit(peer, path, dcid) != Reference(peer, path, dcid)) {
                    CHECK(DatagramBodyLimit(peer, path, dcid) == Reference(peer, path, dcid));
                    std::fprintf(stderr, "peer=%llu path=%llu dcid=%llu\n", static_cast<unsigned long long>(peer),
                                 static_cast<unsigned long long>(path), static_cast<unsigned long long>(dcid));
                    return test::Result("limit_test");
                }
    return test::Result("limit_test");
}
