# SPDX-License-Identifier: MPL-2.0
# Static ngtcp2 with its OpenSSL 3.5 crypto helper, built from the vendored tree only.
function(zlink_quic_add_ngtcp2 target ngtcp2_dir)
    file(GLOB lib_sources CONFIGURE_DEPENDS "${ngtcp2_dir}/lib/*.c")
    add_library(${target} STATIC ${lib_sources}
        "${ngtcp2_dir}/crypto/shared.c"
        "${ngtcp2_dir}/crypto/ossl/ossl.c")
    target_include_directories(${target}
        PUBLIC "${ngtcp2_dir}/lib/includes" "${ngtcp2_dir}/crypto/includes"
        PRIVATE "${ngtcp2_dir}/lib" "${ngtcp2_dir}/crypto"
                "${ZLINK_CORE_SOURCE_DIR}/quic/client/cmake/ngtcp2_config")
    target_compile_definitions(${target}
        PUBLIC NGTCP2_STATICLIB
        PRIVATE HAVE_CONFIG_H BUILDING_NGTCP2)
    target_link_libraries(${target} PUBLIC OpenSSL::SSL OpenSSL::Crypto)
    set_target_properties(${target} PROPERTIES
        C_VISIBILITY_PRESET hidden
        POSITION_INDEPENDENT_CODE ON
        INTERPROCEDURAL_OPTIMIZATION OFF)
    # Vendored code: its warnings are upstream's to fix.
    target_compile_options(${target} PRIVATE -w)
endfunction()
