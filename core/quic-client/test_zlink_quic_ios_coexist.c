/* SPDX-License-Identifier: MPL-2.0 */
#include "zlink_quic_client.h"

#include <arpa/inet.h>
#include <errno.h>
#include <ngtcp2/ngtcp2.h>
#include <openssl/crypto.h>
#include <openssl/sha.h>
#include <openssl/ssl.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define CHECK(expr) do { if (!(expr)) { \
    fprintf(stderr, "%s:%d: %s (errno=%d)\n", __FILE__, __LINE__, #expr, errno); \
    exit(EXIT_FAILURE); \
} } while (0)

static void check_peer_libraries(void)
{
    const unsigned char sha256_abc[SHA256_DIGEST_LENGTH] = {
        0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea,
        0x41, 0x41, 0x40, 0xde, 0x5d, 0xae, 0x22, 0x23,
        0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c,
        0xb4, 0x10, 0xff, 0x61, 0xf2, 0x00, 0x15, 0xad
    };
    unsigned char digest[SHA256_DIGEST_LENGTH];

    CHECK(OpenSSL_version_num() == OPENSSL_VERSION_NUMBER);
    const char *directory = OpenSSL_version(OPENSSL_DIR);
    CHECK(strcmp(directory, "OPENSSLDIR: \"/zlink-quic-coexist\"") == 0);
    SSL_CTX *ctx = SSL_CTX_new(TLS_client_method());
    CHECK(ctx != NULL);
    SSL_CTX_free(ctx);
    CHECK(SHA256((const unsigned char *)"abc", 3, digest) == digest);
    CHECK(memcmp(digest, sha256_abc, sizeof(digest)) == 0);

    ngtcp2_settings settings;
    ngtcp2_settings_default(&settings);
    CHECK(settings.initial_rtt == NGTCP2_DEFAULT_INITIAL_RTT);
    printf("PASS independent OpenSSL TLS/SHA-256 and ngtcp2 (%s)\n", directory);
}

static void check_packaged_client(const char *ca_file)
{
    int peer = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    CHECK(peer >= 0);
    struct sockaddr_in local = {.sin_family = AF_INET, .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    CHECK(bind(peer, (const struct sockaddr *)&local, sizeof(local)) == 0);
    socklen_t length = sizeof(local);
    CHECK(getsockname(peer, (struct sockaddr *)&local, &length) == 0);

    zlink_quic_client_config config = {
        .size = sizeof(config), .host = "127.0.0.1", .port = ntohs(local.sin_port)
    };
    CHECK(zlink_quic_client_create(&config) == NULL && errno == EINVAL);
    config.ca_file = ca_file;
    zlink_quic_client *client = zlink_quic_client_create(&config);
    CHECK(client != NULL);

    /* Receiving the Initial proves the product loaded the PEM, initialized TLS
     * and sent through ngtcp2 from the packaged archive. */
    const uint8_t token[ZLINK_QUIC_CONNECT_TOKEN_BYTES] = {0};
    CHECK(zlink_quic_client_connect(client, token, sizeof(token)) == 0);
    struct pollfd ready = {.fd = peer, .events = POLLIN};
    CHECK(poll(&ready, 1, 5000) == 1 && (ready.revents & POLLIN));
    uint8_t packet[1500];
    CHECK(recv(peer, packet, sizeof(packet), 0) >= NGTCP2_MAX_UDP_PAYLOAD_SIZE);
    CHECK((packet[0] & 0xf0) == 0xc0 && packet[1] == 0 && packet[2] == 0 &&
          packet[3] == 0 && packet[4] == 1);

    zlink_quic_client_destroy(&client);
    CHECK(client == NULL);
    CHECK(close(peer) == 0);
    puts("PASS packaged client create, PEM load, QUIC v1 Initial and destroy");
}

int main(int argc, char **argv)
{
    CHECK(argc == 2);
    check_peer_libraries();
    check_packaged_client(argv[1]);
    return EXIT_SUCCESS;
}
