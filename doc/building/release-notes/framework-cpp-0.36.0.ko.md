[English](./framework-cpp-0.36.0.md) | [한국어](./framework-cpp-0.36.0.ko.md)

# ZLink C++ Framework 0.36.0 릴리스 노트

Framework 0.36.0은 C++ binding 1.27.0과 Core 1.27.0을 사용합니다.

## 배포

- linux-x64 및 win-x64 Framework archive에 UDP issuer를 포함합니다. (#6608)
- linux-arm64 및 macos-arm64 prebuilt archive에 UDP issuer를 포함합니다. (#6634, #6645)

## 동작 변경

- mesh가 없는 Stream node는 TLS와 WebSocket을 사용하지 않을 때 Core STREAM transport를 사용합니다. (#6652)

## 성능

- `active_actor_count`는 Actor 목록을 만들지 않고 inventory의 공유 개수를 읽습니다. (#6642)
- 공개 상태가 바뀌지 않은 RouteMesh 조회는 기존 peer·channel 투영을 재사용합니다. (#6630)

## 소스 빌드

- 저장소에서 C++ Framework를 빌드하려면 `framework/runtime/wire`의 생성 header가 필요합니다. header가 없으면 CMake가 `scripts/wire/fetch-wire.sh`를 안내합니다. Source archive에는 `framework/wire.lock`이 지정한 wire 사본을 포함합니다. (#6602)

## 접속 토큰 검증

- `stream_t`는 `connect_tokens_t connect_tokens () const;`를 제공하며, 그 검증 API는 `std::optional<connect_token_claims_t> try_verify (std::span<const std::uint8_t> token, std::uint64_t client_id) const;`입니다. (#6568)
- runtime metrics에 `zlink.stream.connect_token.validations` counter를 추가합니다. (#6614, #6616)

## 알려진 한계

- Stream client→server 처리량: Framework는 C++ binding의 30.15%입니다(C++ session-echo-only 측정, 1 KiB 메시지, 연결 100). Framework는 typed JSON 메시지를, binding은 raw bytes를 보냅니다. (#1644)

## 설치

플랫폼에 맞는 Framework archive를 [GitHub Release](https://github.com/zlink-systems/zlink/releases/tag/framework-cpp%2Fv0.36.0)에서 선택하십시오.

릴리스 태그는 [`framework-cpp/v0.36.0`](https://github.com/zlink-systems/zlink/releases/tag/framework-cpp%2Fv0.36.0)입니다.

## 동작 변화 후보

- 확인된 공개 API 파괴 변경은 없습니다. #6652는 mesh가 없고 TLS와 WebSocket을 사용하지 않는 Stream node의 내부 transport를 바꿉니다. 기존 Asio 경로의 연결 수명·오류·주소 동작에 의존하는 사용자는 호환성을 확인해야 합니다. PR은 drain 거절, Actor detach, session 주소를 Core 경로에 맞췄다고 설명합니다.
