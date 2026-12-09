[English](./bindings-dotnet-1.30.1.md) | [한국어](./bindings-dotnet-1.30.1.ko.md)

# ZLink .NET binding 1.30.1 릴리스 노트

Core 1.30.0을 사용합니다. Core 변경은 없습니다.

## 변경

- STREAM socket에서 Core 1.30.0의 UDP 서버 API를 쓸 수 있습니다(실험 기능, 지원하지 않음). STREAM 옵션의 `ConfigureUdp(privateKey, previousPrivateKey, protocolId, publicAddress)`와 `UdpMaxUnreliableBody`, `IStreamSocket.TrySendUnreliable(routingId, channel, bindingGeneration, headerLength, body)`, 받은 packet의 `StreamPacket.UdpInfo`(`StreamUdpMessageInfo`: sequence, binding generation, channel)가 추가됩니다(#6784).
- `ZlinkSubmitException.IsMessageTooLarge` 설명이 STREAM 계약대로 크기를 넘은 비신뢰 STREAM body 경우만 적습니다(#6784).
- UDP(실험 기능, 지원하지 않음): 0.37.0에서 QUIC 기반으로 바뀝니다. 지금은 `udp://` 리스너 하나가 동시 연결 64개까지 받고, 65번째는 즉시 거절됩니다(#6819).
- 이 패키지의 `zlink_udp_client` 라이브러리는 Core 1.30.0 판입니다. 그 뒤 main에서 바뀐 UDP client(`send` 시그니처 변경, `send_unreliable`·`update_now`·`poll_packet` 추가)는 들어 있지 않습니다.
