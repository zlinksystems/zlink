/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/authority_aggregate_relocation.hpp"

#include <stdexcept>

namespace zlink::framework::test
{
inline void check_authority_aggregate_relocation_case (const nlohmann::ordered_json &item)
{
    namespace codec = runtime::authority_aggregate_codec;
    const auto &aggregate = item.at ("aggregate");
    const auto retiring_completion =
      aggregate.contains ("relocation") && aggregate.at ("relocation").contains ("completion");
    const auto expected = item.at ("expect").get<std::string> ();
    if (expected != "accept" && expected != "reject")
        throw std::runtime_error ("unknown authority aggregate expectation");
    try {
        const auto decoded = codec::read (aggregate);
        if (expected == "reject" || retiring_completion)
            throw std::runtime_error ("malformed authority aggregate accepted");
        if (!decoded || decoded->encoded.dump () != aggregate.dump ())
            throw std::runtime_error ("authority aggregate differs from golden");
        if (decoded->relocation) {
            const auto rewritten = codec::replace (decoded, aggregate.at ("relocation"));
            if (rewritten->encoded.dump () != aggregate.dump ())
                throw std::runtime_error ("rewritten authority aggregate differs from golden");
        }
    }
    catch (const framework_exception_t &error) {
        if (!retiring_completion || expected != "reject"
            || error.kind () != framework_error_kind_t::data_lost)
            throw;
    }
    catch (const std::invalid_argument &) {
        if (retiring_completion || expected != "reject")
            throw;
    }
}
} // namespace zlink::framework::test
