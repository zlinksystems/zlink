[English](./bindings-python-1.30.0.md) | [한국어](./bindings-python-1.30.0.ko.md)

# ZLink Python binding 1.30.0 릴리스 노트

Core 1.30.0을 사용합니다.

## 변경

- request/reply hot path(request staging, completion drain, reply delivery)가 빨라졌고, 정확히 `bytes`/`bytearray`인 request part는 크기와 관계없이 `bytes` 스냅샷으로 유지합니다. 공개 Future, cancel, timeout, reply 수명 계약은 그대로입니다(#6801).

## 포함된 Core 1.30.0 변경

- STREAM socket이 `udp://` endpoint로 listen할 수 있습니다(preview). `zlink_stream_send_unreliable`은 channel로 비신뢰 메시지를 보내고, `zlink_stream_get_udp_message_info`는 받은 packet header의 UDP 정보를 읽습니다(#6765, #6772).
- 새 STREAM 옵션: `ZLINK_STREAM_OPT_UDP_PRIVATE_KEY`, `ZLINK_STREAM_OPT_UDP_PREVIOUS_PRIVATE_KEY`, `ZLINK_STREAM_OPT_UDP_PROTOCOL_ID`, `ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY`, `ZLINK_STREAM_OPT_UDP_PUBLIC_ADDRESS`.
- 릴리스 archive와 Zlink NuGet 패키지에 `zlink_udp_client` 라이브러리가 들어갑니다(#6764).
- UDP는 preview입니다. API가 minor 릴리스에서 바뀔 수 있습니다.
- request 제출 실패 정리가 반환 결과와 `errno`를 한 값에서 함께 정합니다. 동작은 같습니다(#6730).
