/* SPDX-License-Identifier: MPL-2.0 */

/* Build configuration for the vendored ngtcp2 (core/third_party/ngtcp2), Linux with glibc.
 * The upstream build generates this file from cmakeconfig.h.in; the module is Linux only, so the
 * answers are fixed here. */
#ifndef ZLINK_QUIC_NGTCP2_CONFIG_H
#define ZLINK_QUIC_NGTCP2_CONFIG_H

#define HAVE_ARPA_INET_H 1
#define HAVE_NETINET_IN_H 1
#define HAVE_UNISTD_H 1
#define HAVE_ENDIAN_H 1
#define HAVE_BYTESWAP_H 1
#define HAVE_DECL_BE64TOH 1
#define HAVE_DECL_BSWAP_64 1
#define HAVE_EXPLICIT_BZERO 1

#endif
