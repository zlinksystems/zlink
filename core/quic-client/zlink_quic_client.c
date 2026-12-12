#include "zlink_quic_client.h"
#include <stdlib.h>

struct zlink_quic_client {
    unsigned char reserved;
};

zlink_quic_client *zlink_quic_client_create(void)
{
    return (zlink_quic_client *)calloc(1, sizeof(zlink_quic_client));
}

void zlink_quic_client_destroy(zlink_quic_client **client)
{
    if (client == NULL || *client == NULL)
        return;
    free(*client);
    *client = NULL;
}
