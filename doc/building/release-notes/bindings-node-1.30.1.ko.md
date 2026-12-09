[English](./bindings-node-1.30.1.md) | [한국어](./bindings-node-1.30.1.ko.md)

# ZLink Node.js binding 1.30.1 릴리스 노트

Core 1.30.0을 사용합니다. Core 변경은 없습니다.

## 변경

- STREAM socket에서 Core 1.30.0의 UDP 서버 API를 쓸 수 있습니다(실험 기능, 지원하지 않음). `configureUdp(key, previousKey, protocolId, publicAddress?)`는 UDP 키와 protocol id를 정하고, `sendUnreliable(routingId, channel, bindingGeneration, headerLength, body)`는 비신뢰 메시지를 보내며, 받은 `StreamPacket`은 `unreliable`로 channel·sequence·binding generation을 알려 줍니다(#6782).
- UDP(실험 기능, 지원하지 않음): 0.37.0에서 QUIC 기반으로 바뀝니다. 지금은 `udp://` 리스너 하나가 동시 연결 64개까지 받고, 65번째는 즉시 거절됩니다(#6819).
- 이 패키지의 `zlink_udp_client` 라이브러리는 Core 1.30.0 판입니다. 그 뒤 main에서 바뀐 UDP client(`send` 시그니처 변경, `send_unreliable`·`update_now`·`poll_packet` 추가)는 들어 있지 않습니다.
