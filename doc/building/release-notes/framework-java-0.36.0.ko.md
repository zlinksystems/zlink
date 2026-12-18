[English](./framework-java-0.36.0.md) | [한국어](./framework-java-0.36.0.ko.md)

# ZLink Java·Kotlin Framework 0.36.0 릴리스 노트

Framework 0.36.0은 Java binding 1.30.0과 Core 1.30.0을 사용합니다.

## 배포

- Java Framework core JAR에 linux-x64 및 win-x64 UDP issuer를 포함합니다. loader는 JAR resource에서 issuer를 추출합니다. Kotlin도 공통 Java core JAR을 통해 이 동작을 사용합니다. (#6607)
- UDP(실험 기능, 지원하지 않음): 0.37.0에서 QUIC 기반으로 바뀝니다. 지금은 `udp://` 리스너 하나가 동시 연결 64개까지 받고, 65번째는 즉시 거절됩니다(#6819).

## 성능

- 공개 상태가 바뀌지 않은 RouteMesh 조회는 기존 peer·channel 투영을 재사용합니다. (#6596)

## 접속 토큰 검증

- `ZLinkConnectTokens`가 STREAM 접속 토큰 검증을 위해 `Optional<ZLinkConnectTokenClaims> tryVerify(byte[] token, long clientId);`를 제공하며, stream-node builder는 `connectTokenVerification(ZLinkConnectTokenVerificationOptions options);`로 이를 설정합니다. (#6560, #6584, #6600)

## 소스 빌드

- Java 빌드는 `framework/runtime/wire`의 생성 source, schema, golden file을 사용합니다. Windows 빌드 스크립트는 빌드 전에 `scripts/wire/fetch-wire.sh`를 실행합니다. (#6605)

## 설치

```kotlin
dependencies {
    implementation("systems.zlink:zlink-framework-core:0.36.0")
    implementation("systems.zlink:zlink-http-client:0.36.0")
}
```

릴리스 태그는 [`framework-java/v0.36.0`](https://github.com/zlink-systems/zlink/releases/tag/framework-java%2Fv0.36.0)입니다.

## 공개 API 변경

- `ZLinkStreamConnectorOptions`의 `maxSendPayloadSize`·`maxReceivePayloadSize`와 그 `int` 인자를 받던 생성자를 제거했습니다. connector는 메시지 한 건의 크기에 한도를 두지 않고, 메시지 크기 상한은 서버 `MaxMessageSize`만 둡니다(stream-connector 공통 스펙 §4.7). 0.35.x에서 이 옵션을 쓰던 코드는 그 설정을 지워야 합니다. (#6793, e621f9a79d)
- 같은 변경으로 오류 코드 `ZLinkStreamErrorCode.FRAME_TOO_LARGE`를 제거했고, `ZLinkStreamCompressionCodec.decompress(byte[] payload, int maxDecompressedSize)`는 `decompress(byte[] payload)`가 됐습니다. 압축 해제 결과에도 크기 상한을 두지 않습니다. (#6793)

## 동작 변화 후보

- 위 connector 크기 옵션 제거 말고는 확인된 공개 API 파괴 변경이 없습니다. #6607은 `ZLINK_UDP_NATIVE_DIR`, JAR resource, `java.library.path` 순서로 issuer를 찾습니다. JAR와 `java.library.path`에 서로 다른 native issuer가 있는 구성은 호환성을 확인해야 합니다.
- #6620은 Java binding의 send 예약 gate를 제거하며 닫힌 socket에서 multipart send를 할 때의 예외 종류는 유지합니다. 고정된 Java binding 1.30.0에는 이 변경이 포함됩니다. 그 밖의 사용자 오류 차이는 확인되지 않았습니다.
