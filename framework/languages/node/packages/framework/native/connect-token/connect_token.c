#include <node_api.h>
#include <string.h>
#include <zlink_udp_issuer.h>

static void clear_bytes(void *data, size_t size)
{
    volatile unsigned char *bytes = data;
    while (size-- > 0)
        *bytes++ = 0;
}

static napi_value invalid_token(napi_env env)
{
    napi_value result;
    return napi_get_undefined(env, &result) == napi_ok ? result : NULL;
}

static napi_value open_token(napi_env env, napi_callback_info info)
{
    napi_value arguments[3];
    size_t count = 3;
    uint64_t protocol_id;
    bool lossless;
    void *token, *key;
    size_t token_size, key_size;
    if (napi_get_cb_info(env, info, &count, arguments, NULL, NULL) != napi_ok
        || count != 3
        || napi_get_value_bigint_uint64(env, arguments[0], &protocol_id, &lossless) != napi_ok
        || !lossless
        || napi_get_buffer_info(env, arguments[1], &token, &token_size) != napi_ok
        || token_size != ZLINK_UDP_CONNECT_TOKEN_BYTES
        || napi_get_buffer_info(env, arguments[2], &key, &key_size) != napi_ok
        || key_size != ZLINK_UDP_TOKEN_KEY_BYTES)
        return invalid_token(env);

    uint8_t local_key[ZLINK_UDP_TOKEN_KEY_BYTES];
    memcpy(local_key, key, sizeof local_key);
    zlink_udp_token_claims claims;
    int32_t status = zlink_udp_open_connect_token(
        protocol_id, token, token_size, local_key, sizeof local_key, &claims);
    clear_bytes(local_key, sizeof local_key);
    if (status != ZLINK_UDP_OPEN_OK)
        return invalid_token(env);

    napi_value result, client_id, expires_at, address, user_data;
    bool success = napi_create_object(env, &result) == napi_ok
        && napi_create_bigint_uint64(env, claims.client_id, &client_id) == napi_ok
        && napi_create_bigint_uint64(env, claims.expire_timestamp, &expires_at) == napi_ok
        && napi_create_string_utf8(env, claims.spot_address, NAPI_AUTO_LENGTH, &address) == napi_ok
        && napi_create_buffer_copy(env, sizeof claims.user_data, claims.user_data, NULL, &user_data)
            == napi_ok
        && napi_set_named_property(env, result, "clientId", client_id) == napi_ok
        && napi_set_named_property(env, result, "expiresAt", expires_at) == napi_ok
        && napi_set_named_property(env, result, "spotAddress", address) == napi_ok
        && napi_set_named_property(env, result, "userData", user_data) == napi_ok;
    clear_bytes(&claims, sizeof claims);
    if (!success) {
        napi_throw_error(env, NULL, "Cannot return STREAM connect token claims.");
        return NULL;
    }
    return result;
}

NAPI_MODULE_INIT()
{
    napi_value open;
    if (napi_create_function(env, "open", NAPI_AUTO_LENGTH, open_token, NULL, &open) != napi_ok
        || napi_set_named_property(env, exports, "open", open) != napi_ok)
        return NULL;
    return exports;
}
