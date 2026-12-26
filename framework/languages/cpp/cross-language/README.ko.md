# C++ cross-language smoke

C++ framework/connector 패키지를 이미 G7을 통과한 다른 언어(.NET, Node.js)의 실제
패키지와 맞대어 실행한다. 한 언어의 자체 E2E 성공은 cross-language 성공이 아니므로,
producer/consumer 방향을 각각 한 스테이지로 나눠 실제 wire로 검증한다.

## 실행

```bash
cd framework/languages/cpp/cross-language
ZLINK_CPP_BUILD_DIR=../build-redis-vcpkg ./run_cross_language_smoke.sh
```

- C++ 호스트 구성(etcd 포함):
  `cmake --preset linux-ninja-cross-language-etcd -B <build-dir>`
  (또는 `-DVCPKG_MANIFEST_FEATURES=etcd -DZLINK_FRAMEWORK_CPP_WITH_ETCD=ON -DZLINK_FRAMEWORK_CPP_BUILD_CROSS_LANGUAGE=ON`)
- C++ 호스트 타깃: `cmake --build <build-dir> --target zlink_cpp_cross_language_host`
- `build-xlang.sh`는 STREAM kind 6(`zlink_kind6`) 전용이므로 etcd/gRPC와 `zlink_cpp_cross_language_host`를 켜지 않는다.
- 저장소 지원 범위: `actor-destroy`, `login-admission-queue`, `spot-publish`(16셀 전체), `remote-actor-create`(4셀 전체), 그리고 C++이 포함되지 않은 `user-spot-join`/`entry-spot-join`/`relocation`/`outage-relocation` 셀은 etcd를 사용한다. C++의 `preserve_state`/`recreate` relocation store가 필요한 셀(`user-spot-join`, `entry-spot-join`, `outage-relocation`의 C++ 포함 셀)은 `#624` ②·③ 병합 전까지 Redis를 사용하며, Java 호스트가 `--redis-endpoint`를 거부하므로 해당 C++↔Java 혼합 셀은 `#624` 대기 범위다.
- 비 C++ `entry-spot-join` 셀(`entry-spot-join-dotnet-java`, `entry-spot-join-java-dotnet`, `entry-spot-join-dotnet-node`, `entry-spot-join-node-dotnet`, `entry-spot-join-java-node`, `entry-spot-join-node-java`)은 개별 선택자로 실행하며 etcd를 사용하고 `entry_join_store_fence_etcd`를 직접 검증한다. `entry-spot-join` 묶음 선택자는 C++ 포함 셀만 순회한다.
- .NET 피어: `framework/languages/dotnet/cross-language/Zlink.Framework.TestHost` (`dotnet run`)
- Node 피어: `node_peer_host.js` (Node workspace의 배포된 `packages/*/dist` 사용)
- 실행 로그를 남기려면 `ZLINK_CPP_CROSS_KEEP_RUN_DIR=1`

## 원격 Actor 생성 셀 (`remote-actor-create`, 기본 실행에서 제외)

```bash
ZLINK_CPP_CROSS_LANGUAGE_STAGE=remote-actor-create ./run_cross_language_smoke.sh
# 개별 셀: remote-actor-create-cpp-dotnet / -cpp-node / -cpp-java
# 대조군:  remote-actor-create-dotnet-java (#559 이후 통과하므로 기본 실행에 있다)
# 격리 가드만: ZLINK_CPP_CROSS_LANGUAGE_STAGE=quarantine
```

user-spot-join 12칸 행렬은 원격 Actor 생성 경로를 지나가지 않는다(#550). 대상 host는
자기 User Spot을 만든 뒤 placement weight를 `0`으로 낮추므로, 요청하는 쪽에는 후보가
자기 자신만 남는다. 위 셀은 그 한 값만 뒤집는다 — 대상은 `--placement-weight 100`으로
남고 요청하는 쪽은 `--placement-weight 0`이 되므로, 생성 요청은 반드시 다른 언어 노드가
받는다. 두 host 모두 자기 framework Entry Spot을 Location Store로 배치하므로, weight는
구성 시점이 아니라 그 Spot이 만들어진 뒤 runtime에 적용한다.

`#549` 수정으로 .NET 대상은 authority payload 거절 지점을 지나 Actor를 실제로 만들고, 그
뒤 예약 commit이 fence된다. `#559`가 `requestContentReference` 형식을 정하면서 대조군
`remote-actor-create-dotnet-java`가 통과해 기본 실행으로 옮겨졌다 — 다른 runtime이 만든
예약을 Java 대상이 완료할 수 있다는 뜻이다.

나머지 세 셀은 아직 통과하지 않아 기본 실행에 넣지 않는다. 남은 원인은 상대 runtime이나
예약 record 규칙이 소유한다 — 예약 row의 key 유도와 필드가 정해지지 않은 것(#560), 원격
생성을 받을 수 있다고 알리는 것이 Actor factory인지 Entry Spot인지(#561), `entrySpotId`
공개 시점이 둘로 갈리는 것(#562)이다. C++이 요청하는 두 셀(`-cpp-dotnet`, `-cpp-java`)은
모두 #560을 기다린다.

제외는 가드가 지킨다. 기본 실행은 마지막에 `run_quarantine_guard`를 돌려 알려진 실패 셀을
모두 실행하고, **그중 하나라도 통과하면 스모크를 실패시킨다.** 통과하기 시작한 셀은 그
변경에서 기본 실행으로 옮기고 `QUARANTINED_CELLS` 목록에서 지워야 한다. 목록의 각 항목은
무엇을 기다리는지 issue 번호로 적어 둔다.

## Actor destroy 셀 (`actor-destroy`, 기본 실행에서 제외)

```bash
(cd ../../node && npm ci && npm run build)
ZLINK_CPP_CROSS_LANGUAGE_STAGE=actor-destroy ./run_cross_language_smoke.sh
# 셀 하나: ZLINK_CPP_CROSS_ACTOR_DESTROY_CELL=cpp:dotnet
# 시나리오 하나: ZLINK_CPP_CROSS_ACTOR_DESTROY_SCENARIO=a
```

두 node 사이의 전송은 `actor_destroy_wire.cjs`가 중계하며 관찰한다. Service record는 Node Framework의
해독 함수로 읽으므로, Node host가 없는 셀에도 Node workspace의 빌드 결과(`packages/*/dist`)가 필요하다.
`run_cross_language_smoke.sh`는 이것을 만들지 않으며, 없으면 단계가 시작할 때 실패한다. 해독하지 못한
record가 있으면 그 시나리오는 실패한다.

## Logical Multicast 셀 (`spot-publish`)

```bash
ZLINK_CPP_CROSS_LANGUAGE_STAGE=spot-publish ./run_cross_language_smoke.sh
# 셀 하나: ZLINK_CPP_CROSS_LANGUAGE_STAGE=spot-publish-cpp-dotnet
```

네 언어의 모든 producer/consumer 조합 16개에서 한 node가 publish한 것을 다른 node의 User Spot이 구독해
handler까지 받는지 본다. 아래 표의 flow-wire(fanout channel)와는 다른 경로다. Node → Node는 독립적인
Spot send 결함 때문에 marker에 의존하지 않고 publish 결과만 확인한다.

## 검증하는 행

| feature | producer | consumer | 확인 marker |
|---------|----------|----------|-------------|
| messaging | C++ | `.NET` / Node.js | request/reply + one-way send |
| messaging | `.NET` / Node.js | C++ | request/reply (+ Node는 one-way send) |
| flow-wire | C++ | `.NET` / Node.js | fanout `<topic>:<value>` |
| flow-wire | `.NET` / Node.js | C++ | fanout `<topic>:<value>` |
| codec | C++ | `.NET` | STREAM 프레임 + JSON payload |
| codec | `.NET` / Node.js | C++ | STREAM 프레임 + LZ4 압축 payload |
| login admission (`login-admission`) | C++ / `.NET` / Java / Node.js 서버 | raw wire probe와 네 언어 connector | 한도를 넘은 인증 요청이 handler 전에 거절되고, connector는 `retry` 지연 뒤 같은 session으로 다시 보낸다 |

## 계약 메모

- packet identity: DTO의 `static constexpr packet_name`을 쓴다. 다른 언어는 타입 이름을
  기본 packet 이름으로 쓰므로 이름을 그 타입명에 맞춘다.
- payload: JSON 본문. 피어 언어의 필드 표기(`value`/`Value`)를 모두 수용한다.
- STREAM 압축: LZ4 **pickle** 프레이밍(`[헤더][size-diff LE][LZ4 block]`)이 공통 wire다.
  C++이 쓰던 raw `[u32][block]` 프레이밍은 상호운용되지 않아 pickle로 교체했다.

## STREAM kind 6 교차 언어 행렬

릴리스 게이트와 STREAM kind 6 변경 PR 검증에서는 GitHub Actions의 **Framework STREAM
kind 6 cross-language** workflow를 수동으로 실행한다. 릴리스에서는 `main_sha`에
검증할 main 커밋의 전체 SHA를 지정한다. PR 검증에서는 workflow에 하니스가 들어 있는
ref를 선택하고 `main_sha`에 검증할 커밋을 지정한다. 입력을 비우면 선택한 ref의
커밋을 사용한다. 검증할 SHA는 checkout에서 접근할 수 있어야 한다.

`cell`을 비우면 네 서버와 .NET·Java·C++ connector의 TCP 12개, Chromium에서 실행하는
TS connector의 WS 4개를 검증한다. 특정 조합을 확인하려면 `cell`에
`dotnet/dotnet/tcp`와 같은 값을 지정한다. `build_only`를 선택하면 어댑터를
빌드하고 빌드 결과를 기록한다. 실제 연결 결과는 workflow 요약에 표시되고 로그와
캡처는 `framework-kind6-evidence` 아티팩트에서 확인할 수 있다.

Linux 또는 WSL에서는 저장소 루트에서 다음 명령을 실행할 수 있다.

```bash
harness=framework/languages/cpp/cross-language/run-xlang.sh
bash "$harness" --plan
XLANG_MAX_CELL_LOAD=15 bash "$harness" --cell dotnet/dotnet/tcp
bash "$harness" --build-only
```

전체 빌드에는 .NET SDK 8·10, JDK 25, Node.js 22, Python 3, CMake·Ninja, OpenSSL
개발 헤더와 `VCPKG_ROOT`가 필요하다. 실행기는 대상 SHA의 작업 사본과 로그를
시스템 임시 디렉터리에 생성한다. 보존 경로를 정하려면 `XLANG_OUTPUT_DIR`을 설정한다.
Core 패키지의 재사용 조건과 셀별 판정 기준은 [kind 6 하니스 보고서](./kind6-report.md)에
있다.
