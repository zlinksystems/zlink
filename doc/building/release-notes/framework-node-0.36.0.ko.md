[English](./framework-node-0.36.0.md) | [한국어](./framework-node-0.36.0.ko.md)

# ZLink Node.js Framework 0.36.0 릴리스 노트

Framework 0.36.0은 Node.js binding 1.30.1과 Core 1.30.0을 사용합니다.

## 배포

- linux-x64 및 win-x64 Framework tgz 패키지에 UDP issuer와 connect token addon을 포함합니다. (#6609)
- UDP(실험 기능, 지원하지 않음): 0.37.0에서 QUIC 기반으로 바뀝니다. 지금은 `udp://` 리스너 하나가 동시 연결 64개까지 받고, 65번째는 즉시 거절됩니다(#6819).

## 결함 수정

- relocation batch의 마지막 unit이 성공하면 batch를 완료 처리합니다. (#6656)

## 성능

- 공개 상태가 바뀌지 않은 RouteMesh 조회는 기존 peer·channel 투영을 재사용합니다. (#6629)

## 접속 토큰 검증

- `ZLinkConnectTokens`가 STREAM 접속 토큰 검증을 위해 `tryVerify(token: Uint8Array, clientId: bigint): ZLinkConnectTokenClaims | undefined;`를 제공합니다. (#6566)

## 소스 빌드

- Node.js Framework는 `framework/runtime/wire`의 wire 생성 파일을 찾으며, 디렉터리가 없으면 `scripts/wire/fetch-wire.sh` 실행을 안내합니다. (#6603)

## 설치

```bash
npm install @zlink-systems/framework@0.36.0 @zlink-systems/http-client@0.36.0
```

릴리스 태그는 [`framework-node/v0.36.0`](https://github.com/zlink-systems/zlink/releases/tag/framework-node%2Fv0.36.0)입니다.

## 공개 API 변경

- stream connector 옵션의 `maxSendPayloadSize`·`maxReceivePayloadSize`와 상수 `ZLINK_STREAM_DEFAULT_PAYLOAD_BYTES`를 제거했습니다. connector는 메시지 한 건의 크기에 한도를 두지 않고, 메시지 크기 상한은 서버 `MaxMessageSize`만 둡니다(stream-connector 공통 스펙 §4.7). 0.35.x에서 이 옵션을 쓰던 코드는 그 설정을 지워야 합니다. (#6793, 04aa673072)
- 같은 변경으로 오류 코드 `ZlinkStreamErrorCode.FrameTooLarge`를 제거했고, `ZlinkStreamCompressionCodec.decompress(payload, maxDecompressedSize)`는 `decompress(payload)`가 됐습니다. `@zlink-systems/stream-wire`의 `defaultMaxDecompressedPayloadSize` export도 제거했습니다. 압축 해제 결과에도 크기 상한을 두지 않습니다. (#6793)

## 동작 변화 후보

- 위 connector 크기 옵션 제거 말고는 확인된 공개 API 파괴 변경이 없습니다. #6656은 마지막 unit이 성공한 relocation batch를 완료로 처리합니다. 이전 실패 결과에 의존한 코드는 동작 변화를 보일 수 있습니다. 이는 성공 사례를 올바르게 처리하는 수정입니다.
- #6609는 패키지 자산에 native addon과 issuer를 추가합니다. native 파일을 별도로 배치하는 구성과의 호환성은 확인되지 않았습니다.
