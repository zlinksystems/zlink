#include "zlink_quic_client.h"

int main(void)
{
    zlink_quic_client *client = zlink_quic_client_create();
    if (client == 0)
        return 1;
    zlink_quic_client_destroy(&client);
    if (client != 0)
        return 2;
    zlink_quic_client_destroy(&client);
    zlink_quic_client_destroy(0);
    return 0;
}
