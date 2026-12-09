[English](./bindings-cpp-1.30.1.md) | [한국어](./bindings-cpp-1.30.1.ko.md)

# ZLink C++ binding 1.30.1 릴리스 노트

Core 1.30.0을 사용합니다. Core 변경은 없습니다.

## 변경

- STREAM socket에서 Core 1.30.0의 UDP 서버 API를 쓸 수 있습니다(실험 기능, 지원하지 않음). STREAM 옵션의 `udp_server_settings(key, previous_key, protocol_id, public_address)`, `stream_socket::send_unreliable(target_rid, channel, binding_generation, header_length, body)`, 받은 packet의 `udp_message_info()`(`stream_udp_message_info_t`: sequence, binding generation, channel)가 추가됩니다(#6787).
- UDP(실험 기능, 지원하지 않음): 0.37.0에서 QUIC 기반으로 바뀝니다. 지금은 `udp://` 리스너 하나가 동시 연결 64개까지 받고, 65번째는 즉시 거절됩니다(#6819).
