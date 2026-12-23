# SPDX-License-Identifier: MPL-2.0
# Vendored ngtcp2 and its OpenSSL 3.5 crypto helper, pinned together.
function(zlink_add_ngtcp2_client)
  if(NOT TARGET ZlinkClientOpenSSL::SSL OR NOT TARGET ZlinkClientOpenSSL::CRYPTO)
    message(FATAL_ERROR "Define the client-only OpenSSL targets before zlink_add_ngtcp2_client")
  endif()

  set(ENABLE_LIB_ONLY ON CACHE BOOL "Build ngtcp2 libraries only" FORCE)
  set(ENABLE_OPENSSL ON CACHE BOOL "Build ngtcp2 OpenSSL crypto helper" FORCE)
  set(ENABLE_STATIC_LIB ON CACHE BOOL "Build static ngtcp2 libraries" FORCE)
  set(ENABLE_SHARED_LIB OFF CACHE BOOL "Do not build ngtcp2 shared libraries" FORCE)
  set(BUILD_TESTING OFF CACHE BOOL "Do not build ngtcp2 tests in the client closure" FORCE)
  set(OPENSSL_ROOT_DIR "${ZLINK_CLIENT_OPENSSL_ROOT}")
  set(OPENSSL_USE_STATIC_LIBS TRUE)
  add_subdirectory("${CMAKE_CURRENT_FUNCTION_LIST_DIR}/../../third_party/ngtcp2"
                   "${CMAKE_CURRENT_BINARY_DIR}/ngtcp2" EXCLUDE_FROM_ALL)

  # Replace the helper's generic finder result in its consumer interface with
  # the client-only imported static archives. The server has its own targets.
  set_property(TARGET ngtcp2_crypto_ossl_static PROPERTY INTERFACE_LINK_LIBRARIES
    "ngtcp2_static;ZlinkClientOpenSSL::SSL;ZlinkClientOpenSSL::CRYPTO")
  set_target_properties(ngtcp2_static ngtcp2_crypto_ossl_static PROPERTIES
    POSITION_INDEPENDENT_CODE ON)
endfunction()
