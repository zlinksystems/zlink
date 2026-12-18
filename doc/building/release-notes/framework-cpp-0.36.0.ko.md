[English](./framework-cpp-0.36.0.md) | [한국어](./framework-cpp-0.36.0.ko.md)

# ZLink C++ Framework 0.36.0 릴리스 노트

Framework 0.36.0은 C++ binding 1.30.1과 Core 1.30.0을 사용합니다.

## 배포

- linux-x64 및 win-x64 Framework archive에 UDP issuer를 포함합니다. (#6608)
- linux-arm64 및 macos-arm64 prebuilt archive에 UDP issuer를 포함합니다. (#6634, #6645)
- UDP(실험 기능, 지원하지 않음): 0.37.0에서 QUIC 기반으로 바뀝니다. 지금은 `udp://` 리스너 하나가 동시 연결 64개까지 받고, 65번째는 즉시 거절됩니다(#6819).

## 결함 수정

- Store 없이 수동 설정한 ClientServer Server가 공개 target snapshot에 포함됩니다. (#6666)

## 동작 변경

- mesh가 없는 Stream node는 TLS와 WebSocket을 사용하지 않을 때 Core STREAM transport를 사용합니다. (#6652)

## 성능

- plain TCP Core STREAM 수신은 readiness batch에서 permit을 묶어 사용하고 batch 끝에서 대기 작업을 깨웁니다. (#6684)
- STREAM trace 설정을 수신 packet마다 읽는 대신 프로세스당 한 번 읽습니다. (#6710)
- `active_actor_count`는 Actor 목록을 만들지 않고 inventory의 공유 개수를 읽습니다. (#6642)
- 공개 상태가 바뀌지 않은 RouteMesh 조회는 기존 peer·channel 투영을 재사용합니다. (#6630)

## 소스 빌드

- 진단 credential 마스킹 코드를 별도 번역 단위에서 컴파일하여 C++ 헤더 컴파일 작업을 줄입니다. (#6657)
- authority·relocation 번역 단위는 사용하는 생성 codec 헤더만 포함합니다. (#6693, #6694)
- authority·relocation 함수를 여러 번역 단위로 나누어 컴파일러 최대 메모리 사용량을 줄입니다. (#6704)
- 저장소에서 C++ Framework를 빌드하려면 `framework/runtime/wire`의 생성 header가 필요합니다. header가 없으면 CMake가 `scripts/wire/fetch-wire.sh`를 안내합니다. Source archive에는 `framework/wire.lock`이 지정한 wire 사본을 포함합니다. (#6602)

## 접속 토큰 검증

- `stream_t`는 `connect_tokens_t connect_tokens () const;`를 제공하며, 그 검증 API는 `std::optional<connect_token_claims_t> try_verify (std::span<const std::uint8_t> token, std::uint64_t client_id) const;`입니다. (#6568)
- runtime metrics에 `zlink.stream.connect_token.validations` counter를 추가합니다. (#6614, #6616)

## 알려진 한계

- Stream client→server 처리량: Framework는 C++ binding의 30.15%입니다(C++ session-echo-only 측정, 1 KiB 메시지, 연결 100). Framework는 typed JSON 메시지를, binding은 raw bytes를 보냅니다. (#1644)
- Instance Spot을 처음 만들 때 받는 노드가 배치를 다시 검사하지 않아, 보낸 쪽이 고른 첫 서버가 이미 가득 차 있으면 생성과 첫 메시지가 `unavailable`로 끝납니다. 0.37.0에서 고칩니다(#6831).

## 설치

플랫폼에 맞는 Framework archive를 [GitHub Release](https://github.com/zlink-systems/zlink/releases/tag/framework-cpp%2Fv0.36.0)에서 선택하십시오.

릴리스 태그는 [`framework-cpp/v0.36.0`](https://github.com/zlink-systems/zlink/releases/tag/framework-cpp%2Fv0.36.0)입니다.

## 공개 API 변경

- `zlink::stream_connector::connector_options_t`의 `max_send_payload_size`·`max_receive_payload_size`를 제거했습니다. connector는 메시지 한 건의 크기에 한도를 두지 않고, 메시지 크기 상한은 서버 `MaxMessageSize`만 둡니다(stream-connector 공통 스펙 §4.7). 0.35.x에서 이 옵션을 쓰던 코드는 그 설정을 지워야 합니다. (#6793, d901301e19)
- 같은 변경으로 오류 코드 `error_code_t::frame_too_large`(Unreal `EZLinkStreamErrorCode::FrameTooLarge`)를 제거했고, `compression_codec_t::decompress(payload, max_decompressed_size)`는 `decompress(payload)`가 됐습니다. 압축 해제 결과에도 크기 상한을 두지 않습니다. (#6793, 56ec62322a)

## 동작 변화 후보

- 위 connector 크기 옵션 제거 말고는 확인된 공개 API 파괴 변경이 없습니다. #6652는 mesh가 없고 TLS와 WebSocket을 사용하지 않는 Stream node의 내부 transport를 바꿉니다. 기존 Asio 경로의 연결 수명·오류·주소 동작에 의존하는 사용자는 호환성을 확인해야 합니다. PR은 drain 거절, Actor detach, session 주소를 Core 경로에 맞췄다고 설명합니다.
