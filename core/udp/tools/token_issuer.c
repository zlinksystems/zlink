#include "zlink_udp_issuer.h"
#include "../issuer/secure_zero.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef ZLINK_UDP_SLOT_QUERY
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/un.h>
#include <unistd.h>

enum { SLOT_QUERY_FAILED = 4, NO_FREE_SLOTS = 5, IPV4_ENDPOINT_BYTES = 22 };

static FILE *open_slot_query(const char *path)
{
    struct sockaddr_un address = {0};
    address.sun_family = AF_UNIX;
    if (!path[0] || strlen(path) >= sizeof(address.sun_path)) return NULL;
    strcpy(address.sun_path, path);

    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) return NULL;
    const struct timeval timeout = {2, 0};
    FILE *response = NULL;
    if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0 &&
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) == 0 &&
        connect(fd, (struct sockaddr *)&address, sizeof(address)) == 0) {
        response = fdopen(fd, "r");
    }
    if (!response) close(fd);
    return response;
}

// The snapshot does not reserve a slot. If connection is denied, the caller requests a new token.
static int select_server(const char *path, char selected[IPV4_ENDPOINT_BYTES])
{
    FILE *response = open_slot_query(path);
    if (!response) return SLOT_QUERY_FAILED;

    // Rows contain the token address, connected count and capacity. A dot ends the snapshot.
    int status = SLOT_QUERY_FAILED;
    int have_rows = 0;
    unsigned most_free = 0;
    char line[64];
    while (fgets(line, sizeof(line), response)) {
        if (strcmp(line, ".\n") == 0) {
            if (have_rows) status = most_free ? 0 : NO_FREE_SLOTS;
            break;
        }

        char endpoint[IPV4_ENDPOINT_BYTES], extra;
        unsigned connected, capacity;
        if (sscanf(line, "%21s %5u %5u %c", endpoint, &connected, &capacity, &extra) != 3 ||
            !capacity || connected > capacity) break;

        have_rows = 1;
        const unsigned free_slots = capacity - connected;
        if (free_slots > most_free) {
            most_free = free_slots;
            strcpy(selected, endpoint);
        }
    }
    fclose(response);
    return status;
}
#endif

int main(int argc, char **argv)
{
    if (argc == 2 && strcmp(argv[1], "--help") == 0) {
        puts("Usage: udp_token_issuer <address> <lifetime> <client-id> <protocol> <key> <output>");
#ifdef ZLINK_UDP_SLOT_QUERY
        puts("       udp_token_issuer --slots-socket <path> <lifetime> <client-id> <protocol> <key> <output>\n"
             "The issuer selects the server object with the most free slots. Ties use server order.\n"
             "The snapshot does not reserve a slot. If the connection is denied, request a new token.");
#endif
        return 0;
    }
#ifdef ZLINK_UDP_SLOT_QUERY
    const int use_slots = argc == 8 && strcmp(argv[1], "--slots-socket") == 0;
    if (use_slots) {
        --argc;
        ++argv;
    }
#endif
    if (argc != 7)
        return 64;

    char *end;
    errno = 0;
    unsigned long lifetime = strtoul(argv[2], &end, 10);
    if (errno || end == argv[2] || *end || argv[2][0] == '-' ||
        lifetime > UINT32_MAX)
        return 64;

    const char *address = argv[1];
#ifdef ZLINK_UDP_SLOT_QUERY
    char selected[IPV4_ENDPOINT_BYTES] = {0};
    if (use_slots) {
        const int status = select_server(argv[1], selected);
        if (status != 0) {
            fprintf(stderr, "%s\n", status == NO_FREE_SLOTS
                    ? "all UDP server objects are full" : "UDP slot query failed");
            return status;
        }
        address = selected;
    }
#endif
    uint64_t client_id = strtoull(argv[3], NULL, 0);
    uint64_t protocol_id = strtoull(argv[4], NULL, 0);
    uint8_t key[ZLINK_UDP_TOKEN_KEY_BYTES];
    if (strlen(argv[5]) != sizeof key * 2)
        return 64;
    for (size_t i = 0; i < sizeof key; ++i) {
        unsigned byte;
        if (sscanf(argv[5] + 2 * i, "%2x", &byte) != 1) {
            zlink_udp_secure_zero(key, sizeof key);
            return 64;
        }
        key[i] = (uint8_t)byte;
    }

    uint8_t token[ZLINK_UDP_CONNECT_TOKEN_BYTES];
    size_t length;
    zlink_udp_issue_result result = zlink_udp_issue_connect_token(
        protocol_id, client_id, &address, 1, NULL, 0,
        (uint32_t)lifetime, key, sizeof key, token, sizeof token, &length);
    zlink_udp_secure_zero(key, sizeof key);
    if (result != ZLINK_UDP_ISSUE_OK)
        return 1;

    FILE *file = fopen(argv[6], "wb");
    if (!file)
        return 2;
    size_t written = fwrite(token, 1, length, file);
    int closed = fclose(file);
    return written == length && closed == 0 ? 0 : 3;
}
