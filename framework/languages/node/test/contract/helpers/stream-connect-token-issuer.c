#include <node_api.h>
#include <zlink_udp_issuer.h>

static napi_value issue_token(napi_env env, napi_callback_info info)
{
    napi_value arguments[6];
    size_t count = 6;
    uint64_t protocol_id, client_id;
    bool protocol_lossless, client_lossless;
    char address[256];
    size_t address_length, data_length, key_length;
    void *user_data, *key;
    uint32_t lifetime;
    if (napi_get_cb_info(env, info, &count, arguments, NULL, NULL) != napi_ok
        || count != 6
        || napi_get_value_bigint_uint64(env, arguments[0], &protocol_id, &protocol_lossless) != napi_ok
        || napi_get_value_bigint_uint64(env, arguments[1], &client_id, &client_lossless) != napi_ok
        || !protocol_lossless || !client_lossless
        || napi_get_value_string_utf8(env, arguments[2], address, sizeof address, &address_length) != napi_ok
        || address_length == sizeof address - 1
        || napi_get_buffer_info(env, arguments[3], &user_data, &data_length) != napi_ok
        || napi_get_value_uint32(env, arguments[4], &lifetime) != napi_ok
        || napi_get_buffer_info(env, arguments[5], &key, &key_length) != napi_ok) {
        napi_throw_type_error(env, NULL, "Invalid Core test issuer arguments.");
        return NULL;
    }

    const char *addresses[] = {address};
    uint8_t bytes[ZLINK_UDP_CONNECT_TOKEN_BYTES];
    size_t length;
    int32_t status = zlink_udp_issue_connect_token(
        protocol_id, client_id, addresses, 1, user_data, data_length,
        lifetime, key, key_length, bytes, sizeof bytes, &length);
    if (status == ZLINK_UDP_ISSUE_INVALID_ARGUMENT) {
        napi_throw_error(env, "ERR_UDP_ISSUE_INVALID_ARGUMENT", "Core test issuer rejected the arguments.");
        return NULL;
    }

    napi_value result;
    if (status != ZLINK_UDP_ISSUE_OK || length != sizeof bytes
        || napi_create_buffer_copy(env, length, bytes, NULL, &result) != napi_ok) {
        napi_throw_error(env, NULL, "Core test issuer failed.");
        return NULL;
    }
    return result;
}

NAPI_MODULE_INIT()
{
    napi_value issue;
    if (napi_create_function(env, "issue", NAPI_AUTO_LENGTH, issue_token, NULL, &issue) != napi_ok
        || napi_set_named_property(env, exports, "issue", issue) != napi_ok)
        return NULL;
    return exports;
}
