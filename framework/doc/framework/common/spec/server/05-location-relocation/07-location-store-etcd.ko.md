---
title: "공식 etcd Location Store provider"
---

# 공식 etcd Location Store provider

[Location·Relocation 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 06. 장애 대응과 failover 범위](06-failure-failover-policy.ko.md)

> 합의(Raft)로 복제하는 etcd cluster에 Location Store를 두는 공식 provider가 지켜야 하는 운영 구성,
> 언어 간에 상호 읽어야 하는 key·byte 형식, Store 시각을 만드는 방법과 각 SPI operation의 구현 규칙을 정의한다.

## 1. etcd provider 개요

현재 owner와 상태를 여러 node가 함께 확인하는 저장소인
[Location Store](../00-foundation/02-glossary.ko.md#location-store)는 장애 전환 뒤에도 성공한 변경을
잃지 않아야 한다([Location Store SPI §1](02-location-store.ko.md#1-범위와-독자)). 비동기 복제를
쓰는 저장소는 primary가 바뀔 때 이미 성공을 반환한 쓰기를 잃을 수 있다.

etcd cluster에서 투표권을 갖고 기록을 확인하는 member를 voter라고 한다. etcd는 voter 과반수가 기록을
확인한 뒤에만 쓰기 성공을 반환한다. 따라서 voter 과반수가 정상 동작하는 동안 leader가 바뀌어도 성공한
변경과 generation counter가 그대로 남는다. 이 provider는 그 성질 위에서 SPI를 구현한다.

이 문서가 정의하지 않는 것은 다음 문서가 소유한다.

| 내용 | 소유 문서 |
|---|---|
| 세 operation(exact read, conditional atomic batch, snapshot scan)의 공통 결과와 크기 한도 | [Location Store SPI §2~§6](02-location-store.ko.md#2-공개-spi의-책임) |
| Owner lease, 실행권과 해제 대기 | [Location runtime §5~§6](01-location-runtime.ko.md#5-store-장애-중-실행권과-새-작업-수용) |
| Store 시계 오차의 운영 한계 | [Location Store SPI §1](02-location-store.ko.md#1-범위와-독자)의 시계 운영 한계 |

Framework는 이 provider에도 다른 provider와 같은 key와 bytes를 넘기며, Framework의 동작은 provider
종류에 따라 달라지지 않는다. 각 언어(C++, .NET, Java, Node.js)의 공식 extension이 이 provider를
제공하고, Kotlin은 Java provider를 사용한다. 서로 다른 언어의 provider가 같은 cluster를 함께 쓸 수
있도록 §3의 형식은 **MUST-level 공개 계약**이며 코드가 이와 다르면 코드를 고친다.

책임은 다음과 같이 나뉜다.

| 주체 | 결정·수행하는 것 |
|---|---|
| Application | Provider를 생성해 Framework에 등록한다. SPI operation을 직접 호출하지 않는다. |
| Framework | Key와 bytes, condition과 retention을 정해 SPI를 호출한다. Generation 발급과 실행권 판정을 소유한다. |
| etcd provider | §3 형식으로 저장하고, §4의 Store 시각으로 만료를 판정하며, SPI 결과를 만든다. |
| Location 서버(`zlink-location`) | etcd를 안에 품고 실행한다. 새 namespace를 초기화하고, Store 시각 key를 앞으로 갱신하고, 만료된 record를 지운다(§4, §8). Owner나 실행권을 결정하지 않는다. |
| 운영자 | Location 서버를 켜고, §2의 구성과 복구 절차를 지킨다. |

## 2. 운영 구성 요구

이 절의 요구를 지키지 않으면 provider가 정상으로 동작해도 저장소가 되돌아갈 수 있다. Framework와
provider는 이 요구를 검사하지 않으며, 지키는 책임은 운영자에게 있다.

- **Voter는 3대 또는 5대로 두고, 서로 다른 물리 host에 배치한다.** Voter 과반수가 동시에 멈추면
  쓰기가 멈추는 것으로 끝나고 기록은 잃지 않는다. 같은 물리 host에 voter가 몰리면 host 하나의 장애가
  과반수 장애가 된다.
- **Data directory는 fsync가 동작하는 영구 저장장치에 둔다.** fsync를 끄는 설정(`--unsafe-no-fsync`)은
  사용하지 않는다. 과반수가 기록했다고 확인한 변경이 전원 장애로 함께 사라질 수 있기 때문이다.
- **Member 교체는 etcd runtime reconfiguration으로 한 번에 한 대씩 한다.** 교체할 member는 cluster에서
  제거한 뒤 새 member로 추가하고 빈 data directory로 시작하며, catch-up이 끝난 뒤 다음 교체를 진행한다.
  Data를 잃은 member를 이전 member ID로 다시 참여시키지 않는다. 기록을 잃은 member가 이전 ID로
  과반수 계산에 들어가면 이미 확인된 기록이 과반수에서 빠질 수 있다.
- **백업 snapshot으로 cluster를 복원하는 것은, 그 snapshot이 마지막 성공 변경까지 담고 있을 때만 같은
  namespace의 복구로 사용한다.** 모든 writer를 멈춘 뒤 만들고 그 뒤로 쓰기를 재개하지 않은 snapshot이
  여기에 해당한다. 그 밖의 snapshot은 조사와 데이터 추출에만 쓴다. `--bump-revision`은 etcd 내부
  revision만 올리며 counter와 authority 값을 복원하지 않으므로 이 조건을 대신하지 않는다.
- **복원하거나 비우고 다시 만들 때는 이전에 쓴 적 없는 `--initial-cluster-token`을 사용하고, 새 cluster의 cluster ID가
  이전 cluster와 다른지 확인한다.** etcd는 member 구성과 token으로 cluster ID를 만들므로 같은 입력으로
  만들면 같은 ID가 다시 나올 수 있다. §3.4의 version이 다른 cluster의 version과 일치하지 않는다는
  성질은 이 절차에 의존한다. 복원하는 동안 이전 cluster와 그 writer는 접속할 수 없게 막는다.
- **Provider는 설정된 cluster endpoint에만 접속하고 linearizable read만 사용한다.** Serializable read는
  연결된 member의 로컬 상태를 반환해, 과반수에서 떨어진 member가 오래된 값을 성공으로 돌려줄 수 있다.
- **Voter는 모두 Location 서버다.** Location 서버가 아닌 etcd를 provider에 연결하지 않는다. Store 시각을 갱신하는
  곳이 없어 lease가 만료되지 않는다(§4.1).
- **Location 서버를 실행하는 host의 local monotonic 진행률을 1.0005 이하로 설정·확인한다(§4.1).**
- **etcd 설정은 §9.2의 하한을 지킨다.**

## 3. 저장 형식

이 절의 형식은 서로 다른 언어의 provider가 같은 cluster에서 서로의 record를 읽기 위해 따라야 하는
MUST-level 계약이다. Framework가 넘긴 key와 value bytes는 그대로 저장하며 provider가
해석하거나 바꾸지 않는다.

### 3.1 Key 배치

Framework의 key 하나는 etcd key 두 개로 저장한다. 작은 metadata key에는 만료 시각과 payload 길이를,
payload key에는 value bytes를 둔다. Condition 판정에 필요한 정보만 읽기 위해서다. Version 조건
2,048개가 각각 1 MiB value를 가리켜도 판정 단계에서 그 payload를 읽지 않는다.

| etcd key | Bytes 구성 | Value |
|---|---|---|
| Metadata | `namespace` · `0x00` · `m` · `0x00` · Framework key | §3.2의 14 bytes |
| Payload | `namespace` · `0x00` · `p` · `0x00` · Framework key | Framework가 넘긴 value bytes |
| Store 시각 | `namespace` · `0x00` · `c` | §3.3의 8 bytes |

`namespace`는 provider 생성 option으로 받는 UTF-8 `1..64` bytes이며 `0x00`을 포함하지 않는다.
Framework key는 escape 없이 bytes 그대로 붙인다. 앞부분 길이가 namespace마다 고정되므로 key를
구분할 수 있다. 가장 긴 etcd key는 `64 + 3 + 1024 = 1091` bytes다.

Metadata key와 payload key는 항상 같은 transaction에서 함께 만들고, 바꾸고, 지운다. 따라서 두 key의
`mod_revision`은 항상 같다. 어느 한쪽만 있거나 두 `mod_revision`이 다르면 저장 형식이 손상된
것이며 provider는 Store failure를 반환한다. 이를 `Missing`으로 반환하지 않는다.

### 3.2 Metadata 형식

```text
offset 0   u8      formatTag     // 0x01. 다른 값이면 Store failure
offset 1   u8      flags         // bit 0: 만료 시각 있음. 나머지 bit는 0
offset 2   u64 BE  expiresAtMs   // Store 시각 기준 밀리초 만료 시각. 만료 없음이면 0
offset 10  u32 BE  payloadLength // payload key의 bytes 길이 (0..1,048,576)
```

`expiresAtMs`는 그 record를 쓴 commit의 Store 시각에 retention을 밀리초 단위로 올림해 더한 값이다.
`payloadLength`가 실제 payload 길이와 다르면 Store failure다.

**저장하는 시각은 9,223,372,036,854(2262-04-11T23:47:16.854Z) 이하다.** 네 언어의 공개 시각 타입 중 가장
좁은 C++ `std::chrono::system_clock::time_point`가 signed 64-bit nanosecond로 표현될 때의 최대 밀리초
시각이다. `Put`의 `expiresAtMs`가 이 값을 넘으면
provider는 그 batch를 caller 입력 오류로 거부하고 아무것도 쓰지 않는다. 읽은 `expiresAtMs`나 Store 시각이
이 값을 넘으면 저장 형식 손상으로 보고 Store failure를 반환한다.

### 3.3 Store 시각 key 형식

Store 시각 key의 value는 밀리초 단위 시각을 **8-byte big-endian unsigned 정수**로 담는다. 값의 의미는
§4가 정한다.

### 3.4 `StoreVersion` 형식

Provider가 반환하는 version은 다음 ASCII 문자열이다.

```text
e1:<cluster id>:<mod revision>
// cluster id   : etcd 응답 header의 cluster_id를 16자리 소문자 hex로 쓴 값
// mod revision : 그 key의 metadata mod_revision을 앞자리 0 없는 10진수로 쓴 값
```

etcd revision은 cluster 안에서 계속 증가하므로, 같은 key를 지운 뒤 다시 만들어도 이전 version이
다시 나오지 않는다. §2의 복원 절차를 지키면 다른 cluster의 version과도 일치하지 않는다. Framework는
이 문자열을 해석하지 않는다. 다른 언어 provider가 같은 record에서 같은 문자열을 만들어야 condition을
서로 판정할 수 있으므로 형식은 위와 같이 고정한다.

## 4. Store 시각

etcd에는 SPI가 요구하는 provider wall clock(`StoreNow`)이 없다. 이 provider는 etcd에 저장한 Store
시각 key의 값을 `StoreNow`로 사용한다. 모든 read, commit과 scan page의 `StoreNow`와 만료 판정은 이 값만
기준으로 한다. Provider instance가 실행되는 host의 clock으로 대신하지 않는다.

**etcd의 lease(서버가 남은 시간을 관리하는 TTL)로 만료를 구현하지 않는다.** etcd lease는 SPI가 요구하는
`StoreNow`와 record별 만료 시각을 같은 관측으로 반환하지 않고, leader가 바뀌면 남은 시간을 연장한다.

### 4.1 Store 시각이 지키는 성질

**Store 시각의 증가량에는 실제 경과 시간에 대한 상한이 있다.** Location 서버가 실행되는 host의
local monotonic이 실제 시간보다 최대 `ρ`배 빠르게 간다고 하면, 어떤 실제 시간 구간 `L`에서도 Store
시각이 늘어나는 양은 `ρ × L + 1초` 이하다. 1초는 한 번의 기록이 늘릴 수 있는 최대량이다(§4.2). 이 문서는
`ρ`를 1.0005로 둔다. 이 값은 운영
상한이다. Local monotonic은 시각 동기 도구의 속도 보정을 받으며, 운영체제와 도구의 기본 보정 한도는
이보다 클 수 있다(예: chrony의 기본 최대 보정률은 0.05%보다 크다). 운영자는 Location 서버 host의
시각 보정 한도와 하드웨어 시계 오차를 합한 진행률이 1.0005 이하가 되도록 설정하고 확인한다. Lease는 Store 시각으로
만료되고 혼자 남은 owner는 자기 local monotonic으로 새 작업을 닫는 때를 재므로, Store 시각이 실제보다 빨리 가면 그 owner가
닫기 전에 다른 owner가 아직 실행 중인 객체를 해제할 수 있다. 반대로 Store 시각이
느리게 가거나 멈추면 lease가 늦게 만료될 뿐 실행이 겹치지 않는다.

그래서 Store 시각은 host의 wall clock 값을 그대로 옮겨 적지 않는다. Location 서버가 직접 잰 경과
시간만큼만, 그리고 한 번에 1초 이하로만 값을 더한다. Location 서버가 모두 멈췄다가 다시
시작하거나, 한 서버가 읽은 뒤 오래 멈췄다가 기록해도 Store 시각은 한 번에 앞으로 뛰지 않는다.

**뒤처진 Store 시각을 따라잡지 않는다.** Store 시각은 서버가 멈춰 있던 시간과 기록에 걸린 시간만큼 실제 시각보다
늦어지며, 서버는 그 시간을 뒤의 기록에 더하지 않는다. 늦어지는 쪽은 안전하고, lease의 남은 시간은 같은 read의 두 Store 시각을 빼서
구하므로 뒤처진 양의 영향을 받지 않는다. 따라잡으려고 실제보다 빨리 가게 하면 아래 식의 여유가 줄어든다.

[Location Store SPI §1](02-location-store.ko.md#1-범위와-독자)은 Store 시계가 앞으로 뛰는 양과
node local monotonic의 진행 차이를 합한 오차가 fencing margin 안에 있도록 요구한다. Lease 하나의 판정에
관여하는 가장 긴 구간은 옛 owner의 마지막 성공 갱신부터 다른 host의 해제까지인 `owner isolation timeout + margin`이다.
이 provider를 쓰는 domain은 다음을 만족해야 한다.

```text
(ρ − 1) × (owner isolation timeout + margin) + 1초 + D ≤ margin
// ρ : Location 서버 host의 local monotonic 진행률 상한 (1.0005)
// D : 그 구간에서 owner·해제자 node의 local monotonic 진행 차이
```

기본 설정(owner isolation timeout 60초, margin 5초)에서 앞의 두 항의 합은 약 1.03초이므로 `D`는 3.9초까지 허용된다. Framework는
`D`를 0으로 둔 이 식을 startup에서 확인한다([Location runtime §5](01-location-runtime.ko.md#5-store-장애-중-실행권과-새-작업-수용)).
`D`가 0이 아닌 만큼은 운영자가 확인한다. 예를 들어 TTL 7일·margin 5초는 첫 항만 300초를 넘으므로 startup이
실패한다.

**Store 시각이 멈추면 lease가 만료되지 않는다.** Location 서버가 읽기와 쓰기를 계속 처리하더라도 Store 시각의
갱신만 멈추면, 그동안 죽은 owner의 lease가 만료되지 않고 해제 대기도 진행하지 않아 다른 node에서의 재생성과 만료에
의존하는 relocation 정리가 시작되지 않는다. 실행은 겹치지 않으며 가용성만 줄어든다. Read와 write의
성공은 Store 시각이 진행하고 있다는 증거가 아니므로, 운영자는 Store 시각 key의 갱신을 감시한다.

### 4.2 Location 서버의 갱신 절차

- **Store 시각 갱신을 provider instance 안에서 하지 않는다.** 같은 절차를 provider instance에서 실행해도
  §4.1의 상한은 성립한다. 그러나 그러면 `ρ`의 조건을 application을 실행하는 모든 host가
  지켜야 하고, host 수만큼 Store 시각 key를 1초마다 읽게 된다. 갱신을 운영자가 관리하는 소수의 host로
  한정하고, 초기화(§4.3)와 만료 정리(§8)도 같은 서버에 둔다.

각 Location 서버는 다음을 반복한다.

1. Store 시각 key를 linearizable read로 읽는다. 응답을 받은 local monotonic 시각을 `a`, 읽은 값을 `C`,
   `mod_revision`을 `v`라 한다.
2. `a`부터 1초가 지난 뒤 다시 읽는다. `mod_revision`이 `v`와 다르면 다른 서버가 갱신한 것이므로 이 값으로
   1단계부터 다시 시작한다.
3. 같으면 쓰기를 보내기 직전의 local monotonic 시각 `b`로 더할 값 `e = min(b − a, 1000)`(밀리초, 내림)을
   구한다.
4. `mod_revision`이 아직 `v`인 조건으로 Store 시각 key에 `C + e`를 기록한다. 성공하면 응답을 받은 시각을 새 `a`,
   `C + e`를 새 `C`, 기록한 `mod_revision`을 새 `v`로 두고 2단계로 간다. 조건이 거짓이거나 결과를 받지 못했으면
   1단계부터 다시 시작한다.

이 절차가 §4.1의 상한을 만드는 근거는 다음과 같다.

- `a`는 `C`가 기록된 뒤의 시각이고 `b`는 새 값이 기록되기 전의 시각이므로, local monotonic으로 잰
  `b − a`는 두 기록 사이 실제 경과 시간의 `ρ`배를 넘지 않는다.
- 한 번의 기록은 최대 1초를 더한다. 2단계에서 local monotonic 1초 동안 값이 그대로인 것을
  확인해야 기록하므로, 어느 서버가 기록하든 연속된 두 기록은 실제 시간으로 `1/ρ`초 이상 떨어져 있다.
  따라서 구간 `L`의 기록은 `ρ × L + 1`번 이하이고, 늘어나는 양은 `ρ × L + 1초` 이하다.
- `b − a`가 1초보다 길면(서버가 읽은 뒤 멈춘 경우) 1초만 더하므로 Store 시각이 뒤처질 뿐이다.

Location 서버 여럿이 함께 실행되면 2단계와 4단계의 조건 때문에 1초에 한 번 정도 하나만 기록한다.

이 절차는 Store 시각만 진행시키며 owner, lease나 generation을 결정하지 않는다. 실행권은
Framework와 SPI commit이 결정한다.

### 4.3 새 namespace의 초기화와 Store 시각 key 소실

Store 시각 key는 Location 서버가 새 namespace를 처음 열 때 한 번만 만든다. 서버는 namespace에 key가 하나도 없다는
비교와 Store 시각 key의 생성을 하나의 transaction으로 보내며, 처음 값은 host wall clock이다. 여러 서버가 동시에
시작해도 하나만 성공한다. 먼저 조회한 뒤 따로 쓰면 그 사이에 다른 초기화나 쓰기가 끼어들 수 있기 때문이다.

갱신 절차(§4.2)는 Store 시각 key를 만들지 않는다. 다른 key가 있는 namespace에 Store 시각 key가 없으면
Location 서버는 기록하지 않고 오류를 보고하며, provider는 모든 operation에 Store failure를
반환한다. Store 시각을 다시 만들면 이전보다 작은 값에서 시작해 이미 기록된 만료 시각의 의미가 바뀔 수
있으므로 같은 namespace에서 다시 초기화하지 않는다.

Location 서버가 출력하는 오류와 log에는 비밀번호, 인증서 내용과 etcd 응답 본문을 담지 않는다.

## 5. Exact read

Provider는 linearizable read-only transaction 하나에서 Store 시각 key, metadata key와 payload key를
함께 읽는다. 세 값은 같은 revision의 관측이다. Store 시각 값을 `c`라 하면 결과는 다음과 같다.

| 관측 | 결과 |
|---|---|
| Metadata 없음, payload 없음 | `Missing(c)` |
| `expiresAtMs ≤ c` | `Missing(c)` |
| 만료되지 않음 | `Found(payload bytes, version, expiry, c)` — version은 §3.4 |
| Store 시각 key 없음, 한쪽 key만 있음, `mod_revision` 불일치, 알 수 없는 `formatTag` | Store failure |

## 6. Conditional atomic batch

etcd transaction은 비교 결과에 따라 쓰기를 적용할 수 있지만, 읽은 값으로 새 값을 계산하지는 못한다.
그래서 provider는 먼저 읽어서 condition을 판정하고 새 값과 만료 시각을 계산한 뒤, 판정에 쓴 key의 metadata가
그대로이고 만료되지 않았던 record가 아직 만료되지 않았을 때만 적용하는 transaction을 보낸다.

**판정 key**는 condition이 가리키는 key와 `Add`([SPI §4.1](02-location-store.ko.md#41-수용-공간-counter))가 바꾸는
key다. `Add`는 지금 값을 읽어 새 값을 계산하므로 조건이 없어도 그 key가 그대로인지 비교한다.

```mermaid
sequenceDiagram
    participant P as etcd provider
    participant E as etcd cluster
    P->>E: Store 시각과 판정 key를 한 번에 읽는다
    E-->>P: 같은 revision의 값 (Store 시각 c)
    Note over P: c 기준으로 모든 condition을 판정한다. 하나라도 거짓이면 Conflict(c)로 끝낸다
    P->>E: 판정 key 상태 유지와 record 미만료를 비교하고 모든 쓰기를 담은 transaction
    alt 비교가 모두 참
        E-->>P: 적용됨 (revision r)
        Note over P: Applied(version, c)를 반환한다
    else 비교가 하나라도 거짓
        E-->>P: 적용 안 됨
        Note over P: 새로 읽은 값으로 다시 판정한다
    end
```

1. **판정을 위한 읽기.** Provider는 linearizable read-only transaction 하나로 Store 시각 key와 모든
   판정 key의 metadata key를 읽는다. 그 응답의 revision을 `R`, Store 시각 값을 `c`라 한다. 판정에 payload가
   필요한 key는 다음 둘이다.
   - `Value` 조건의 key 중 만료되지 않았고 `payloadLength`가 기대 bytes 길이와 같은 key
   - `SumAtMost`·`Add`의 key 중 만료되지 않았고 `payloadLength`가 19 이하인 key. `2^63-1`이 19자리이므로
     더 긴 값은 읽지 않아도 counter가 아니다.

   Payload는 metadata와 같은 transaction에서 함께 읽거나 revision `R`로 이어서 읽는다. 둘은 같은 revision의
   값이므로 결과가 같다. 함께 읽을 때는 metadata를 보기 전이라 필요 없는 payload도 올 수 있다. 응답이 최대
   크기여도 §9.2의 수신 한도를 넘지 않는 만큼만 함께 읽고, 필요 없는 payload는 판정과 손상 확인에 쓰지 않는다.
   이어서 읽는 읽기가 compaction으로 실패하면 1단계부터 다시 수행한다.
2. **Condition 판정.** 읽은 metadata의 `formatTag`가 알 수 없는 값이거나, 1단계에서 판정에 필요하다고 정한
   payload가 없거나 그 길이·`mod_revision`이 metadata와 다르면 Store failure로 끝낸다. 그다음
   [SPI §4](02-location-store.ko.md#4-conditional-atomic-batch)의 정의를 `c` 기준으로 판정한다.
   - `Missing`은 metadata가 없거나 `expiresAtMs ≤ c`일 때 참이다.
   - `Version`은 만료되지 않았고 읽은 metadata로 만든 version이 기대값과 같을 때 참이다.
   - `Value`는 만료되지 않았고 payload bytes가 기대 bytes와 같을 때 참이다. `payloadLength`가 기대
     bytes 길이와 다르면 거짓이다.
   - `SumAtMost`와 `Add`는 [SPI §4.1](02-location-store.ko.md#41-수용-공간-counter)을 따른다. Metadata가 없거나
     만료된 key의 값은 `0`이고, `payloadLength`가 19보다 크면 canonical decimal이 아닌 값이다.

   Condition은 요청에 적힌 순서로 판정하고, 처음 만난 결과로 끝낸다. Condition이 거짓이면 `Conflict(c)`를, `SumAtMost`가
   읽은 값이 올바른 counter가 아니면 `Corrupt(c)`를 반환한다. 모든 condition이 참일 때만 `Add`를 계산하고, 읽은 값이나 결과가 SPI §4.1의 범위를 벗어나면
   `Corrupt(c)`를 반환한다. 두 결과 모두 아무것도 쓰지 않는다. Commit은 판정에 payload가 필요한 key에 대해서만
   §3.1의 손상을 확인한다. 나머지 key의 손상은 그 key의 exact read가 Store failure로 드러낸다.
3. **적용 transaction.** Provider는 다음 비교를 모두 담은 transaction 하나를 보낸다.
   - Store 시각 key가 있다(`create_revision > 0`). 없으면 비교가 거짓이 되고, 다시 수행한 1단계가 Store
     failure로 끝낸다.
   - 1단계에서 만료되지 않았던 판정 key 중 만료 시각이 있는 key가 있으면, Store 시각 key의 value가 그 만료 시각 중
     가장 이른 값을 8-byte big-endian으로 쓴 값보다 작다. 길이가 고정된 big-endian이므로 etcd가 value를
     bytes 순서로 비교한 결과가 숫자 크기 비교와 같다. 그런 key가 없으면 Store 시각은 비교하지 않는다.
   - 판정 key마다 metadata 상태가 1단계와 같다. 없던 key는 여전히 없고(`create_revision = 0`),
     있던 key는 `mod_revision`이 같다. 두 key는 항상 함께 바뀌므로 payload는 따로 비교하지 않는다.

   비교가 모두 참일 때 실행할 쓰기로 각 `Put`의 metadata·payload key 기록과 각 `Delete`의 두 key
   삭제를 담는다. `Add`는 계산한 값을 만료 없는 `Put`으로 기록한다. `Put`의 `expiresAtMs`는 `c`에 retention을 밀리초 단위로 올림해 더한 값이며,
   retention이 없으면 만료 없음이다.
4. **결과.** Transaction이 적용되면 모든 쓰기가 같은 revision `r`을 가진다. 각 `Put`의 version은 `e1:<cluster id>:r`이며 `Applied`는 그 version들과 `StoreNow = c`를
   반환한다. 비교가 하나라도 거짓이면 아무것도 적용되지 않았으므로 1단계부터 다시 수행한다. 적용 transaction은
   비교가 거짓일 때 실행할 읽기로 1단계의 읽기를 담을 수 있다. 그 응답은 한 revision의 linearizable read이므로
   1단계의 결과로 쓰고, 읽지 못한 payload만 그 revision으로 이어서 읽는다.

**`Conflict`와 `Corrupt`는 1~2단계의 판정에서만 나온다.** 3단계 비교가 거짓인 이유는 판정 key의 변경뿐 아니라
그 사이 판정 key가 만료된 것일 수도 있으므로, 그것만으로는 caller의 condition이 거짓이라고 말할 수
없다. 다시 수행한 1~2단계가 판정한다.

**적용 시점에도 1단계의 판정이 그대로 성립한다.** 그래서 Store 시각이 그 사이 갱신돼도 다시 수행하지
않으며, 큰 batch도 Store 시각 갱신 주기와 경쟁하지 않는다.

- `Missing`이 참이던 key는 비교로 여전히 없거나 같은 만료 record이며, 만료된 record는 Store 시각이 늘어도
  만료 상태다.
- `Version`·`Value`가 참이던 key와 값을 읽은 counter key는 Store 시각 비교로 적용 시점에도 만료되지 않았다.
- 새 `Put`의 만료 시각은 읽을 때의 `c`를 기준으로 하므로, 적용 시점의 Store 시각을 기준으로 할 때보다
  이르거나 같다. `Applied`가 반환하는 `StoreNow = c`도 이 계산과 같은 관측이다.

다시 수행하는 동안 operation timeout이나 cancellation에 도달하면 Store failure로 끝낸다. 보낸
transaction의 결과를 받지 못한 경우에는 commit 여부가 불명확하며
[SPI §6](02-location-store.ko.md#6-cancellation-결과-유실과-오류)을 따른다.

### 6.1 여러 batch를 한 transaction으로 보내기

같은 counter를 바꾸는 batch들을 따로 보내면 하나만 적용되고 나머지는 비교가 거짓이 되어 다시 수행한다.
그래서 provider는 한 instance에 겹쳐 들어온 batch 여러 개를 읽기 하나와 적용 transaction 하나로 처리할 수 있다.
**각 batch의 결과는 정한 순서대로 하나씩 수행했을 때와 같다.**

- **묶을 수 있는 batch.** 앞 batch가 `Put`이나 `Delete`로 바꾸는 key를 뒤 batch가 판정하거나 바꾸면 함께 묶지
  않는다. 앞 batch가 `Add`로 바꾸는 key는 뒤 batch가 `SumAtMost`와 `Add`로만 쓸 때 함께 묶는다. 묶음 전체의 unique
  key와 encoded 크기는 batch 하나의 한도(§9.1)를 넘지 않는다.
- **판정.** Batch마다 2단계를 따로 판정하고, 손상도 그 batch의 판정에 필요한 payload만 확인한다. Counter 값은 앞에서 받아들인 batch의 `Add`를 더한 값을 쓴다. 한
  batch의 `Conflict`, `Corrupt`, 저장 형식 손상이나 입력 오류는 다른 batch의 결과를 바꾸지 않는다.
- **같은 key의 `Add`.** 받아들인 batch마다 순서대로 더하면서 SPI §4.1의 범위를 검사하고, transaction에는 마지막 값만 key마다
  한 번 쓴다. etcd는 한 transaction에서 같은 key를 두 번 쓰는 것을 거절한다.
- **결과를 반환하는 때.** 앞 batch의 `Add`를 더한 값으로 정한 `Conflict`와 `Corrupt`는 적용 transaction이 적용된 뒤에
  반환한다. 그 판정에 쓴 key도 모두 3단계의 비교에 넣는다. 넣지 않으면 그 사이 다른 key가 바뀌어, 어느 시점에도 맞지
  않는 `Conflict`를 반환할 수 있다. 비교가 거짓이면 앞 batch도 적용되지 않았으므로, 아직 결과를 반환하지 않은 batch를 모두 다시 판정한다.
- **취소와 제한 시간.** 한 batch가 취소되거나 제한 시간에 닿으면 그 batch만 끝난다. 적용 transaction을 보내기
  전이면 묶음에서 빼고 남은 batch를 다시 판정한다. 보낸 뒤면 그 batch의 commit 여부는 불명이고, 다른 batch를 위해
  transaction을 취소하지 않는다.
- **결과 유실.** 적용 transaction의 결과를 받지 못하면 그 transaction에 결과가 달린 모든 batch가 commit 여부 불명으로
  끝난다(§10).

## 7. Snapshot scan

첫 page에서 provider는 linearizable read-only transaction 하나로 Store 시각 key를 읽고, 그 응답의
revision을 `R`, Store 시각을 `c0`로 고정한다. 이 `(R, c0)`가 snapshot이다. 첫 page를 포함한 모든 page는
metadata key와 payload key를 revision `R`로 읽고, `StoreNow = c0`를 반환하며 만료 판정도 `c0`로
한다([SPI §5](02-location-store.ko.md#5-크기를-제한한-snapshot-scan)).

- Metadata key는 prefix 범위에서 한 번에 최대 1,000개씩 순서대로 읽는다. `expiresAtMs ≤ c0`인 key는
  건너뛴다. Metadata의 `payloadLength`로 page에 넣을 item을 먼저 고르고 그 payload만 읽는다. 읽은
  payload가 없거나 길이·`mod_revision`이 metadata와 다르면 Store failure다. Metadata 없이 payload만 남은
  key는 scan이 찾지 않으며 그 key의 exact read가 드러낸다. Page bound는 SPI의 1,000 item·encoded 4 MiB다.
- Cursor는 마지막으로 처리한 Framework key를 진행 위치로 담는다. 건너뛴 만료 key도 처리한 것으로 보고,
  page 크기 때문에 넣지 못한 item은 다음 page에서 다시 처리한다. Cursor에는 cluster id, namespace,
  prefix, `R`, `c0`도 함께 담는다. 다른 cluster나 다른 namespace의 cursor는 `Expired`다.
- Cursor encoding은 **구현별 재량**이다. Cursor는 그 cursor를 받은 provider instance에만 되돌아오므로
  언어 간에 읽을 필요가 없다. 길이는 SPI의 4,096 bytes 한도를 지키며, 위 필드를 담고도 한도 안에 드는지
  §12의 시험으로 확인한다.
- Snapshot은 첫 page의 읽기 요청을 보낸 시각부터 그 요청을 보낸 provider instance의 local monotonic으로
  5분 동안 유효하다. 그 뒤의
  cursor와, revision `R`이 compaction으로 사라진 경우(etcd `ErrCompacted`)는 `Expired`를 반환한다.
  Metadata를 읽은 뒤 payload를 읽기 전에 compaction이 일어나도 그 page를 버리고 `Expired`를 반환한다.
  일부 item만 성공으로 반환하거나 최신 revision으로 대신 읽지 않는다.

## 8. 만료 record 정리

만료된 record는 Store 시각 기준으로 이미 `Missing`이지만 etcd에는 남아 있다. Location 서버는 정리를
회차 단위로 수행한다. 한 회차는 namespace의 metadata를 최대 1,000개씩 page로 나눠 끝까지 읽고,
`expiresAtMs ≤ Store 시각`인 record의 metadata key와 payload key를 함께 지운다. 한 회차가 끝나고 60초가
지나면 다음 회차를 시작한다. 지울 때는 읽은 metadata의 `mod_revision`이 그대로인 조건을 건다. 그 사이 lease가 다시
기록됐다면 지우지 않는다. 만료 시각이 없는 record(counter와 durable record)는 정리 대상이 아니다.

정리가 늦어도 결과는 바뀌지 않는다. 지우지 않은 만료 record는 read와 commit에서 계속 `Missing`이다.

## 9. 크기 한도와 etcd 설정

### 9.1 SPI 한도와 etcd 요청 크기

Provider는 [SPI §3~§5](02-location-store.ko.md#3-key-value-version과-clock)의 한도(value 1 MiB,
batch 2,048 unique key·encoded 4 MiB, page 1,000 item·4 MiB)를 낮추지 않는다. etcd 요청에서는 Framework
key 하나가 metadata 읽기·비교, metadata 쓰기와 payload 쓰기에 나온다. 가장 큰 SPI batch에서 판정을 위한
읽기 transaction은 metadata 읽기만으로 최대 2,049개(Store 시각 1개, metadata 2,048개)이고, payload를 함께 읽어도
4,096개를 넘지 않는다. 이어지는 payload 읽기는 최대 2,048개, 적용 transaction은 비교 최대 2,050개(Store 시각 존재·값 2개, metadata 2,048개)와 쓰기 최대 4,096개이며 encoded 약 11 MiB다. 이 크기는
계산값이며 §12의 시험으로 확인한다.

### 9.2 etcd와 client 설정의 하한

| 설정 | 하한 | 이유 |
|---|---|---|
| `--max-txn-ops` | 4,096 | 위 transaction 중 가장 긴 목록(적용 transaction의 쓰기 4,096개). etcd는 transaction의 비교·성공·실패 목록 길이를 각각 검사한다(기본값 128로는 부족). |
| `--max-request-bytes` | 16 MiB | 가장 큰 batch transaction(기본값 1.5 MiB로는 부족) |
| Provider client 송신 한도 | 16 MiB | 같은 이유 |
| Provider client 수신 한도 | 8 MiB | 1 MiB read와 4 MiB scan page |
| `--auto-compaction-mode`·`--auto-compaction-retention` | `periodic`, `10m` | Snapshot 유효 시간 5분보다 길게 revision을 남긴다. 단위 없는 periodic 값은 시간 단위로 해석되므로 단위를 붙인다. |
| `--quota-backend-bytes` | 운영 데이터 크기에 맞춤 | 공간이 차면(`NOSPACE`) 쓰기가 오류가 된다(§10). |

`--grpc-keepalive-min-time`은 10초보다 크게 두지 않는다. Provider는 응답이 없는 연결을 찾으려고 최소 10초 간격으로
PING을 보내며([§10.1](#101-etcd-호출-규칙)), etcd는 이 값보다 잦은 PING이 되풀이되면 연결을 닫는다.

etcd는 큰 요청이 다른 요청의 지연을 늘릴 수 있다고 안내한다. 가장 큰 batch를 처리하는 동안에도 owner
lease 갱신이 renew timeout(기본 3초) 안에 끝나는지 §12의 시험으로 확인한다.

## 10. 결과 유실과 오류

| 상황 | Provider 결과 |
|---|---|
| Voter 과반수에 닿지 않음, leader 선출 중, 요청 timeout | Store failure. 보낸 쓰기의 결과를 받지 못했으면 commit 여부 불명([SPI §6](02-location-store.ko.md#6-cancellation-결과-유실과-오류)) |
| `NOSPACE`를 포함해 etcd가 쓰기에 오류를 반환 | Store failure. etcd는 오류를 반환하면서 쓰기를 적용했을 수 있으므로 미적용으로 추정하지 않고 commit 여부 불명으로 처리한다. |
| Store 시각 key 없음, 저장 형식 손상(§3.1, §3.2) | Store failure |
| Scan 중 compaction, snapshot 유효 시간 초과, 다른 cluster의 cursor | `Expired` |

이 오류들을 `Missing`, `Conflict`나 빈 page로 반환하지 않는다. etcd 오류 code와 endpoint 정보는
application 공개 API에 노출하지 않는다. etcd 오류를 위 상황 중 무엇으로 분류하는지와 인증 오류로 거절된
요청의 처리는 [§10.1](#101-etcd-호출-규칙)이 정한다.

### 10.1 etcd 호출 규칙

**공식 provider는 etcd v3.6.16의 공식 gRPC 정의(proto)로 etcd를 직접 호출한다.** 언어별
etcd client library를 사용하지 않는다. 기존 client들은 결과를 받지 못한 요청을 다시 보내는 정책이나 응답의
cluster ID·오류 설명을 버리는 변환을 각자 가지고 있어, 네 언어가 같은 결과를 내도록 맞추기 어렵기 때문이다.
네 언어는 저장소에 한 벌 보관한 같은 proto 사본을 사용한다.

- **gRPC 수준의 재시도(retry)와 hedging을 끈다.** 요청을 다시 보내는 경우는 아래 두 가지뿐이다.
  - [§6](#6-conditional-atomic-batch)이 정한 경우(적용 비교가 거짓, 판정용 payload 읽기의 compaction)에는
    §6의 절차를 1단계부터 다시 수행한다.
  - 인증 오류(아래 표)로 거절된 RPC는 재인증한 뒤 같은 RPC를 한 번 다시 보낸다. etcd는 인증을 검사한 뒤에만
    요청을 처리하므로 이 RPC는 적용되지 않았음이 확정이다.
- **그 밖에 결과를 받지 못한 쓰기는 다시 보내지 않는다.** 연결이 다른 endpoint로 바뀌었거나 재인증에
  성공했다는 사실은 이전 쓰기가 적용되지 않았다는 근거가 아니다. 그 operation은
  [§10](#10-결과-유실과-오류)대로 commit 여부 불명으로 끝난다.
- **끊긴 연결을 다시 잇는 간격은 endpoint마다 최대 1초다.** 연결이 거부되거나 끊기면 1초 안에 다시 연결을
  시도하며, 실패가 이어져도 간격을 늘리지 않는다. gRPC가 간격에 더하는 ±20%의 흔들림은 허용한다. gRPC의 기본 동작은
  실패할 때마다 간격을 늘리며 그 상한은 120초다. 다음 시도를 기다리는 동안(`TRANSIENT_FAILURE`) 보낸 호출은 바로
  실패한다. 그대로 두면 Location 서버가 돌아온 뒤에도 다음 연결 시도까지 owner lease 갱신이 실패할 수 있다.
  연결이 복구됐다는 이유로 실패한 RPC를 다시 보내지는 않는다.
- **응답이 없는 연결은 버린다.** 호출이 진행 중인데 그 연결로 10초 동안 아무것도 받지 못하면 HTTP/2 PING을
  보내고, 3초 안에 답이 없으면 연결을 닫고 새로 연결한다. 서버가 연결을 끊는다는 신호 없이 사라지거나 중간
  장비가 packet을 버리면, 이 확인이 없는 client는 닫히지 않은 옛 연결로 호출을 계속 보낸다. 호출마다 deadline에
  실패하고, 운영체제가 TCP 연결을 포기할 때까지 다른 연결을 만들지 않는다.
  - 10초는 그 연결로 마지막 데이터를 받은 때부터 재며, 호출이 끝나고 다음 호출이 시작돼도 다시 재지 않는다.
    10초가 이미 지난 연결로 호출을 시작하면 바로 PING을 보낸다. 답을 기다리는 PING은 연결마다 하나다. 그동안
    호출이 시작되거나 끝나도 PING을 더 보내지 않고, 처음 보낸 PING의 3초 시한도 바꾸지 않는다. 호출이
    바뀔 때마다 처음부터 재면, 짧은 호출이 이어지는 동안에는 응답이 없는 연결을 찾지 못한다. gRPC library의 keepalive 설정이 이렇게 동작하지 않으면 provider가 직접 지킨다.
  - 진행 중인 호출이 없으면 PING을 보내지 않는다. etcd는 호출이 없는 연결의 PING이나
    `--grpc-keepalive-min-time`(기본 5초)보다 잦은 PING이 되풀이되면 연결을 닫는다.
  - TCP 연결이 맺어진 때부터 13초 안에 TLS handshake와 HTTP/2 연결 준비가 끝나지 않으면, 그동안 데이터를
    받았더라도 연결을 닫고 새로 연결한다. 이때는 아직 PING을 보낼 수 없다.
  - 연결을 닫으면서 끝난 호출도 위 규칙을 따른다. 결과를 받지 못한 쓰기를 새 연결로 다시 보내지 않는다.
- **TCP 연결 시도 한 번의 시한은 3초다.** 시한이 지나면 그 시도를 끝내고 위의 간격으로 다시 시도한다. gRPC library가
  이 시한을 설정으로 제공하지 않으면 provider가 직접 지킨다.
- **오류는 gRPC status code와 status 설명을 함께 보고 분류한다.** etcd는 서로 다른 오류에 같은 code를
  쓰기 때문이다. 이 표가 오류 분류를 소유하며 §6·§7·§10은 분류 결과를 사용한다.

| gRPC status | 설명에 포함된 문구 | 분류 |
|---|---|---|
| `OUT_OF_RANGE` | `required revision has been compacted` | Compaction(처리: [§6](#6-conditional-atomic-batch), [§7](#7-snapshot-scan)) |
| `RESOURCE_EXHAUSTED` | `database space exceeded` | `NOSPACE`(처리: [§10](#10-결과-유실과-오류)) |
| `UNAUTHENTICATED` | `invalid auth token` | 인증 오류 |
| `INVALID_ARGUMENT` | `revision of auth store is old` | 인증 오류 |
| 그 밖의 모든 오류 | — | Store failure(처리: [§10](#10-결과-유실과-오류)) |

- 한 operation 안의 모든 RPC(재인증 포함)는 그 operation의 남은 시간을 deadline으로 사용한다. RPC마다
  시간을 새로 주지 않는다.
- Revision, cluster ID와 시각 값은 64-bit 정수 또는 그 10진 문자열로 다루며 부동소수점으로 바꾸지 않는다.

## 11. 공개 option

공식 etcd extension의 공개 option은 instance 생성에 필요한 다음 값으로 제한한다. 언어별 이름은 각
언어 interface 문서가 정한다.

```text
endpoints         // etcd client endpoint URL 목록 (필수, 1개 이상). 모두 http:// 이거나 모두 https://
tls               // 선택. https endpoint에만 사용
  trustedCa       //   선택. 신뢰할 CA 인증서(PEM). 없으면 운영체제 신뢰 저장소
  clientIdentity  //   선택. client 인증서 chain과 개인 key(PEM)를 함께 담는 값. 둘 다 필수
credentials       // 선택. etcd 사용자 인증의 user와 password. 둘 다 필수
namespace         // §3.1의 namespace, UTF-8 1..64 bytes, 0x00 불가 (필수)
operationTimeout  // operation 하나의 전체 시간 상한, 다시 수행하는 시간 포함 (선택, 기본 5초, 0보다 큼)
```

Provider는 생성할 때 위 조건을 검사하고, 어긋나면 etcd에 접속하기 전에 언어별 argument 오류로 거부한다.
http와 https endpoint를 섞은 목록, http endpoint에 준 `tls`, 비어 있는 인증서·key·user·password가
여기에 해당한다. Store 시각의 갱신 주기와 snapshot 유효 시간은 option이
아니다.

## 12. 검증 요구

공개 표면 — 네 언어 etcd provider의 SPI 세 operation 반환값, §3 형식으로 etcd에 저장된 key·value
bytes와 Location 서버의 실행·중지 — 만으로 다음을 확인한다. 각 항목은 test 하나로
이어진다. 연결과 재전송을 확인하는 항목은 provider와 endpoint 사이에 둔 시험용 프록시가 받은 연결과 요청의 수,
provider가 연결을 닫은 시각도 관찰한다. 프록시와 endpoint는 정상으로 처리하는 연결에서 연결 준비와 read 하나를
합해 0.5초 안에 끝내야 한다. [SPI §9](02-location-store.ko.md#9-검증-요구)의 모든 provider 공통 항목도 이 provider로
통과해야 한다.

**언어 간 형식**

- 한 언어 provider가 쓴 record를 다른 세 언어 provider가 같은 bytes, version, expiry로 읽는다(4×4).
- 한 언어가 읽은 version으로 다른 언어가 건 `Version` 조건이 참이고, 그 record를 바꾼 뒤에는 거짓이다.
- 알 수 없는 `formatTag`, 한쪽만 있는 key, `payloadLength` 불일치를 저장해 두면 그 key의 exact read가 Store failure를 반환한다. Metadata는 있고 payload가 없거나 길이·`mod_revision`이 다른 key는 그 key가 page에 들어갈 때 snapshot scan도 Store failure를 반환한다. 알 수 없는 `formatTag`는 그 key를 condition으로 건 write도 Store failure를 반환한다.

**Store 시각**

- Provider host의 clock을 Store 시각과 다르게 맞춰도 read·commit·scan의 `StoreNow`와 만료 결과가 같다.
- Location 서버를 모두 60초 멈췄다가 다시 시작하면, 멈추기 전 마지막으로 읽은 Store 시각과 재시작 뒤 처음 읽은 Store 시각의 차이는 서버가 읽기를 처리한 시간 `L`에 대해 `ρ × L + 1초`를 넘지 않는다. 멈춰 있던 60초는 더해지지 않는다.
- Location 서버가 Store 시각을 읽은 직후 20초 멈췄다가 기록하게 해도, Store 시각은 한 번에 1초보다 많이 늘지 않는다.
- Location 서버 host의 wall clock을 뒤로 돌리거나 크게 앞으로 돌려도 Store 시각이 줄어들지 않고, 어느 구간 `L`에서도 `ρ × L + 1초`보다 많이 늘지 않는다.
- Location 서버를 세 대 실행해도 Store 시각 key의 기록 빈도가 1초에 약 한 번이다.
- Location 서버 세 대가 빈 namespace를 동시에 열어도 Store 시각 key는 한 번만 만들어진다. 다른 key가 있는 namespace에서는 만들지 않는다.
- Store 시각 key를 지운 namespace에서 provider operation이 Store failure를 반환하고, Location 서버는 다시 시작해도 key를 만들지 않는다.

**Commit**

- `Value` 조건의 bytes가 저장된 값과 다르면 `Conflict`이며 mutation은 0이다. 길이가 같고 내용이 다른 경우와 길이가 다른 경우 모두 그렇다.
- 만료된 key에 읽기 때의 version으로 `Version` 조건을 걸면 `Conflict`다.
- 읽기 때는 만료되지 않았던 key가 적용 전에 Store 시각 갱신으로 만료되면, 그 key에 건 `Version` 조건은 `Conflict`가 된다.
- Condition key가 읽기와 적용 사이에 바뀌면 결과는 다시 판정한 condition에 따라 `Applied` 또는 `Conflict`이며, `Conflict`이면 mutation은 0이다.
- 2,048 unique key와 encoded 4 MiB인 batch가 §9.2 설정과 Location 서버 세 대가 정상 갱신하는 상태에서 하나의 commit으로 적용되고, 그동안 다른 provider의 owner lease 갱신이 3초 안에 끝난다.
- Provider 여러 개가 같은 counter에 상한보다 많은 `SumAtMost`·`Add` batch를 동시에 걸면, 저장된 값은 `Applied`를 받은 batch의 합과 같고 상한을 넘지 않는다. `Conflict`를 받은 batch의 `Put`은 저장되지 않는다. 결과 유실과 제한 시간이 없는 실행에서 확인한다.
- 같은 instance에 동시에 들어온 batch 중 하나가 canonical decimal이 아닌 counter를 가리키면 그 batch만 `Corrupt`이고, 다른 counter를 쓰는 batch는 `Applied`다.
- 공개 SPI로 batch 하나를 취소할 수 있는 언어에서는, 같은 instance에 동시에 들어온 batch 중 하나를 취소해도 나머지는
  취소되지 않고 각자의 결과로 끝난다.
- 읽기와 적용 사이에 Store 시각이 여러 번 갱신돼도, condition key가 그대로이고 만료되지 않았으면 commit은 `Applied`이며 반환된 `StoreNow`는 읽기 때의 Store 시각이다.

**장애**

- Leader를 commit 직후 종료해도 `Applied`를 받은 변경이 새 leader에서 같은 version으로 읽힌다.
- 결과를 받기 전에 leader를 종료하면 commit 여부 불명으로 끝나고, 직접 읽기와 version으로 적용 여부를 판정할 수 있다.
- Provider가 과반수에서 떨어진 member에만 닿으면 read와 commit이 Store failure를 반환하고 오래된 값을 성공으로 반환하지 않는다.
- Endpoint 하나만 쓰는 provider instance로 read를 계속 보내면서 그 endpoint가 60초 동안 연결을 거부하게 한다. Endpoint가 다시 연결을 받고 read를 처리할 수 있게 된 때부터 2초 안에, 그 instance로 계속 보내는 read가 성공한다.
- Endpoint 하나만 쓰는 provider instance로 1초마다 새 read를 보낸다. 앞의 read가 끝나기를 기다리지 않는다. 이미 맺은 연결만 닫지 않은 채 양방향 데이터를 모두 버리고 새 연결은 정상으로 처리한다. 그 연결로 마지막 데이터를 받은 때부터 16초 안에 read가 성공한다.
- 같은 방법으로 read를 하나씩, 앞의 read가 끝난 뒤에 이어서 보내도 옛 연결은 마지막 데이터를 받은 때부터 14초 안에 닫힌다.
- 같은 방법으로 1초마다 새 read를 보내면서, 연결 하나를 받아들이기만 하고 아무것도 보내지 않으며 그다음 연결부터 정상으로 처리한다. 첫 연결이 맺어진 때부터 16초 안에 read가 성공한다.
- 같은 방법으로 1초마다 새 read를 보내면서, 60초 동안 이미 맺은 연결의 데이터를 모두 버리고 TCP 연결 요청에도 응답하지 않는다. 옛 연결은 끝까지 되살리지 않는다. 새 연결을 받고 read를 처리할 수 있게 된 때부터 6초 안에 read가 성공한다.
- 쓰기 하나가 etcd에 도달한 뒤 그 응답부터 버린다. Provider가 그 연결을 닫고 새로 연결해 read가 다시 성공한 뒤에도, 프록시가 받은 그 쓰기 요청은 한 번이다.
- Quota를 채운 cluster에서 쓰기가 Store failure로 끝나고 `Conflict`나 `Applied`로 반환되지 않는다.

**Snapshot과 정리**

- 첫 page 뒤의 변경·삭제·만료와 leader 교체에도 같은 snapshot의 page가 같은 item과 `StoreNow`를 반환한다.
- 만료 key가 1,000개 넘게 연속된 prefix도 page마다 bound를 지키며 끝까지 읽힌다.
- 가장 긴 prefix와 key에서 cursor가 4,096 bytes를 넘지 않는다.
- Snapshot revision이 compaction된 뒤의 page 요청은 `Expired`다.
- 만료된 record는 정리 뒤 etcd에서 사라지고, 정리 직전에 다시 기록된 record는 남는다.

---

[Location·Relocation 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 06. 장애 대응과 failover 범위](06-failure-failover-policy.ko.md)
