---
title: "공식 PostgreSQL Location·Relocation Store provider"
---

# 공식 PostgreSQL Location·Relocation Store provider

[Location·Relocation 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 07. Location Store (etcd)](07-location-store-etcd.ko.md) · [다음: 09. JSON 저장 형식](09-json-storage-formats.ko.md)

> 동기 복제하는 PostgreSQL에 Location Store와 Relocation Store를 두는 공식 provider가 지켜야 하는 운영 구성,
> 언어 간에 상호 읽어야 하는 table·byte 형식, Store 시각과 각 SPI operation의 구현 규칙을 정의한다.

## 1. PostgreSQL provider 개요

[Location Store](../00-foundation/02-glossary.ko.md#location-store)는 장애 전환 뒤에도 성공한 변경을
잃지 않아야 한다([Location Store SPI §1](02-location-store-redis.ko.md#1-범위와-독자)). PostgreSQL은
동기 복제(`synchronous_commit = remote_apply`)로 이 요구를 만족할 수 있다. Commit 성공은 지정한 동기
standby가 그 기록을 적용한 뒤에만 반환되므로, 그 standby를 승격하면 성공한 변경이 남는다. 이미 운영하는
PostgreSQL을 그대로 쓰려는 배포를 위해 이 provider를 공식 provider로 둔다.

이 문서는 두 SPI의 PostgreSQL 구현을 함께 정의한다. 두 Store는 서로 다른 class이며 각각 정확히 한 번
등록한다([Relocation Store SPI §8](03-relocation-store-redis.ko.md#8-공식-redis-provider)의 결합 class 금지와 같은
원칙). 같은 database를 쓸 수도 있고 다른 database나 cluster에 둘 수도 있다.

이 문서가 정의하지 않는 것은 다음 문서가 소유한다.

| 내용 | 소유 문서 |
|---|---|
| Location Store 세 operation의 공통 결과와 크기 한도 | [Location Store SPI §2~§6](02-location-store-redis.ko.md#2-공개-spi의-책임) |
| Relocation Store 네 operation의 공통 결과와 크기 한도 | [Relocation Store SPI §2~§6](03-relocation-store-redis.ko.md#2-공개-spi와-책임-경계) |
| Store 시각이 지키는 성질, 갱신 절차와 상한식 | [etcd provider §4.1~§4.2](07-location-store-etcd.ko.md#41-store-시각이-지키는-성질) — 이 provider는 같은 성질과 절차를 따른다(§4) |
| Owner lease, 실행권, 보존과 해제 대기 | [Location runtime §5~§6](01-location-runtime.ko.md#5-store-장애-중-실행권과-새-작업-수용) |

Framework는 이 provider에도 다른 provider와 같은 key와 bytes를 넘기며, Framework의 동작은 provider
종류에 따라 달라지지 않는다. 각 언어의 공식 extension이 이 provider를 제공한다. 서로 다른 언어의 provider가
같은 database를 함께 쓸 수 있도록 §3의 형식은 **MUST-level 공개 계약**이며 코드가 이와 다르면 코드를 고친다.

| 주체 | 결정·수행하는 것 |
|---|---|
| Application | Provider를 생성해 Framework에 등록한다. SPI operation을 직접 호출하지 않는다. |
| Framework | Key와 bytes, condition과 retention을 정해 SPI를 호출한다. Generation 발급과 실행권 판정을 소유한다. |
| PostgreSQL provider | §3 형식으로 저장하고, §4의 Store 시각으로 만료를 판정하며, SPI 결과를 만든다. |
| Store 관리 process | Table을 만들고 namespace를 초기화하며(§4.2), Store 시각을 앞으로 갱신하고(§4.1), 만료된 행을 지운다(§8). Owner나 실행권을 결정하지 않는다. |
| 운영자 | §2의 복제·승격 구성과 복구 절차를 지킨다. |

## 2. 운영 구성 요구

이 절의 요구를 지키지 않으면 provider가 정상으로 동작해도 저장소가 되돌아갈 수 있다. Provider는 접속할 때
primary인지만 확인하고(§11), 복제와 승격 구성은 검사하지 않는다. 지키는 책임은 운영자에게 있다.

- **`fsync = on`, `full_page_writes = on`, `synchronous_commit = remote_apply`로 운영한다.** `off`,
  `local`, `remote_write`, `on`은 승격한 standby에 성공한 commit이 적용되었음을 보장하지 않는다.
- **`synchronous_standby_names`에 동기 standby를 지정하고, 그 standby가 연결되어 있는 동안만 쓰기를
  받는다.** 동기 standby가 없으면 commit은 기다리다 operation timeout으로 끝나며 이는 Store failure다(§11).
- **승격은 마지막 성공 commit을 적용했다고 확인된 standby만 한다.** `ANY n` 구성에서 어느 standby가 그
  commit을 확인했는지 모르면, 후보의 적용 LSN을 비교해 가장 앞선 standby만 승격한다. 이전 primary는 승격
  전에 쓰기를 받지 못하게 막고(fencing), 승격 뒤 다시 primary로 참여시키지 않는다.
- **백업 복원은 그 백업이 마지막 성공 변경까지 담고 있을 때만 같은 namespace의 복구로 쓴다.** 모든 writer를
  멈춘 뒤 만들고 그 뒤로 쓰기를 재개하지 않은 백업이 여기에 해당한다. 그 밖의 백업은 조사에만 쓴다.
- **이 provider 전용 database를 둔다.** Provider는 transaction advisory lock(§6)을 쓰며, 같은 database의
  다른 application이 쓰는 advisory lock과 번호가 겹치면 서로 기다리게 된다. 결과는 바뀌지 않고 지연만 는다.
- **Store 관리 process를 서로 다른 host 두 곳 이상에서 실행하고, 그 host의 local monotonic 진행률을
  1.0005 이하로 설정·확인한다(§4.1).**

## 3. 저장 형식

이 절의 table과 형식은 서로 다른 언어의 provider가 같은 database에서 서로의 행을 읽기 위해 따라야 하는
MUST-level 계약이다. Framework가 넘긴 key, value와 payload bytes는 그대로 저장하며 provider가 해석하거나
바꾸지 않는다.

### 3.1 Table

모든 table은 provider option `schema`(§12)가 가리키는 schema에 둔다. Table은 Store 관리 도구의 `init`만
만든다(§4.2). Provider는 DDL을 실행하지 않는다.

```sql
CREATE TABLE zlink_store_clock (
  namespace      text   PRIMARY KEY,
  now_ms         bigint NOT NULL,   -- Store 시각, Unix epoch 밀리초
  clock_revision bigint NOT NULL    -- 갱신할 때마다 1 증가
);

CREATE TABLE zlink_location_record (
  namespace  text   NOT NULL,
  key        bytea  NOT NULL,       -- Framework key bytes 그대로
  value      bytea  NOT NULL,
  version    bigint NOT NULL,       -- §3.3
  expires_ms bigint NULL,           -- 만료 없음이면 NULL
  PRIMARY KEY (namespace, key)
);
CREATE INDEX zlink_location_record_expiry
  ON zlink_location_record (namespace, expires_ms) WHERE expires_ms IS NOT NULL;

CREATE TABLE zlink_relocation_blob (
  namespace  text   NOT NULL,
  reference  bytea  NOT NULL,       -- Framework reference bytes 그대로
  payload    bytea  NOT NULL,
  expires_ms bigint NOT NULL,
  PRIMARY KEY (namespace, reference)
);
CREATE INDEX zlink_relocation_blob_expiry
  ON zlink_relocation_blob (namespace, expires_ms);

CREATE SEQUENCE zlink_location_version AS bigint MINVALUE 1 NO CYCLE;
```

`namespace`는 provider 생성 option으로 받는 UTF-8 `1..64` bytes다. Location Store와 Relocation Store가 같은
namespace를 쓰면 Store 시각 행을 함께 쓴다. `bytea` 비교는 byte 순서이므로 prefix scan(§7)은 Framework key의
byte 순서를 그대로 따른다.

### 3.2 시각 값

`now_ms`와 `expires_ms`는 Unix epoch 밀리초다. 저장하는 시각은 9,223,372,036,854 이하다(근거는
[etcd provider §3.2](07-location-store-etcd.ko.md#32-metadata-형식)와 같다). `Put`이나 Relocation Store `Renew`(§9)가 쓸 만료 시각이 이 값을
넘으면 provider는 그 요청(Location Store는 batch 전체)을 caller 입력 오류로 거부하고 아무것도 쓰지 않는다. 읽은 값이 이 값을 넘거나 음수면 저장
형식 손상으로 보고 Store failure를 반환한다.

### 3.3 `StoreVersion` 형식

`Put`과 `Add`는 sequence `zlink_location_version`의 `nextval`을 그 행의 `version`으로 저장한다. Provider가
반환하는 version은 다음 ASCII 문자열이다.

```text
p1:<version>
// version : version 열을 앞자리 0 없는 10진수로 쓴 값
```

Sequence는 같은 값을 두 번 내주지 않으므로, 같은 key를 지운 뒤 다시 만들어도 이전 version이 다시 나오지
않는다. Sequence가 내준 값은 그 값을 쓴 commit보다 앞서 WAL에 기록되므로, §2의 동기 복제와 승격 절차를
지키면 승격 뒤에도 이미 쓴 값을 다시 내주지 않는다. Framework는 이 문자열을 해석하지 않는다.

### 3.4 Lock 번호

Key 하나의 transaction advisory lock 번호는 `SHA-256(namespace bytes ‖ 0x00 ‖ key bytes)`의 앞 8 bytes를
big-endian signed 64-bit 정수로 읽은 값이다. 서로 다른 언어의 provider가 같은 key에 같은 lock을 잡아야
서로를 기다리므로 이 계산은 MUST-level이다. 서로 다른 key의 번호가 같아도 결과는 바뀌지 않고 한쪽이 기다릴
뿐이다.

## 4. Store 시각

PostgreSQL의 `now()`는 transaction 시작 시각에 고정되고 `clock_timestamp()`는 host wall clock을 그대로
따르므로, 어느 것도 [etcd provider §4.1](07-location-store-etcd.ko.md#41-store-시각이-지키는-성질)의 증가 상한을
지키지 못한다. 그래서 이 provider는 `zlink_store_clock`의 `now_ms`를 `StoreNow`로 사용한다. 모든 read, commit,
scan page와 Relocation operation의 `StoreNow`와 만료 판정은 이 값만 기준으로 한다. Provider instance가 실행되는
host의 clock으로 대신하지 않는다.

### 4.1 성질과 갱신 절차

Store 시각이 지키는 성질, 상한식과 Store 관리 process의 갱신 절차는
[etcd provider §4.1~§4.2](07-location-store-etcd.ko.md#41-store-시각이-지키는-성질)를 그대로 따른다. 그 절차의
etcd 표현은 다음과 같이 읽는다.

| etcd provider | 이 provider |
|---|---|
| Store 시각 key의 linearizable read | Primary에서 `SELECT now_ms, clock_revision FROM zlink_store_clock WHERE namespace = $1` |
| `mod_revision` | `clock_revision` |
| `mod_revision`이 `v`인 조건으로 `C + e`를 기록 | `UPDATE zlink_store_clock SET now_ms = C + e, clock_revision = v + 1 WHERE namespace = $1 AND clock_revision = v` (갱신 행 0이면 조건 거짓) |
| Voter VM마다 하나 | §2의 서로 다른 host 두 곳 이상 |

Store 시각 갱신은 provider instance 안에서 하지 않는다. 이유는 etcd provider §4.2와 같다.

Commit은 Store 시각 행에 공유 lock을 잡고 끝나므로(§6) 갱신은 진행 중인 commit이 끝날 때까지 기다린다.
그동안 기다린 시간은 다음 갱신에 더해지지 않으므로(한 번에 최대 1,010밀리초) Store 시각은 뒤처질 뿐 상한을
넘지 않는다.

### 4.2 Store 관리 도구

Store 관리 도구는 `zlink-location-postgresql-admin` 명령 하나다. 공식 구현은 .NET PostgreSQL extension과
따로 배포하는 .NET tool package `zlink-location-postgresql-admin`이며, 다른 언어의 extension에는 넣지 않는다. 세 하위 명령은 모두 `--config <파일>`로
같은 설정 파일을 받는다.

```text
zlink-location-postgresql-admin init    --config <파일>  // table이 없으면 §3.1대로 만들고, namespace의 Store 시각 행을 만든 뒤 끝난다
zlink-location-postgresql-admin run     --config <파일>  // §4.1 갱신과 §8 정리를 멈출 때까지 계속 수행한다
zlink-location-postgresql-admin cleanup --config <파일>  // §8 정리를 한 번 수행하고 끝난다
```

설정 파일은 UTF-8 JSON이며 provider option(§12)의 `connectionString`, `schema`, `namespace`,
`operationTimeout`(밀리초)을 같은 이름·조건으로 담는다. 비밀번호는 `passwordFile`로 파일 경로를 받아 설정
파일에 비밀 값을 직접 쓰지 않게 한다.

- **`init`은 namespace에 Store 시각 행도, record·blob 행도 없을 때만 Store 시각 행을 host wall clock 값으로
  만든다.** 확인과 생성을 한 transaction에서 하고, 행이 하나라도 있으면 아무것도 쓰지 않고 실패한다. 여러
  운영자가 동시에 실행해도 하나만 성공한다.
- **Store 시각 행이 없어진 운영 중 namespace에서 다시 `init`하지 않는다.** 이전보다 작은 값에서 시작해 이미
  기록된 만료 시각의 뜻이 바뀔 수 있기 때문이다. 이때 provider는 모든 operation에 Store failure를 반환하고,
  `run`은 기록하지 않고 종료한다.
- `run`은 database에 닿지 않는 동안 오류를 보고하고 다음 주기에 다시 시도하며 종료하지 않는다. `SIGINT`·
  `SIGTERM`을 받으면 새 요청을 시작하지 않고, 보낸 요청의 응답을 operation timeout 안에서 기다린 뒤 종료한다.
- 오류 메시지는 표준 오류로 쓰며 비밀번호와 database 응답 본문을 담지 않는다.

| 종료 코드 | 뜻 |
|---|---|
| 0 | 성공. `run`은 `SIGINT`·`SIGTERM`으로 멈춘 경우 |
| 1 | 설정 파일이나 명령 인자가 잘못됨. Database에 접속하기 전에 판정한다 |
| 2 | `init`: namespace에 행이 있어 초기화하지 않음 |
| 3 | `run`·`cleanup`: Store 시각 행이 없음 |
| 4 | Database에 닿지 않거나 요청이 timeout·오류로 끝남, 또는 접속한 server가 primary가 아님 |

## 5. Location exact read

Provider는 statement 하나로 Store 시각 행과 record 행을 함께 읽는다. 한 statement는 한 snapshot을 보므로 두
값은 같은 관측이다.

```sql
SELECT c.now_ms, r.value, r.version, r.expires_ms
  FROM zlink_store_clock c
  LEFT JOIN zlink_location_record r ON r.namespace = c.namespace AND r.key = $2
 WHERE c.namespace = $1;
```

Store 시각을 `c`라 하면 결과는 다음과 같다.

| 관측 | 결과 |
|---|---|
| Record 행 없음, 또는 `expires_ms ≤ c` | `Missing(c)` |
| 만료되지 않음 | `Found(value, p1:<version>, expiry, c)` |
| Store 시각 행 없음, §3.2 범위 밖의 시각 | Store failure |

## 6. Conditional atomic batch

Provider는 `READ COMMITTED` transaction 하나에서 다음을 순서대로 수행한다. 같은 key에 쓰는 모든 writer는
같은 lock을 같은 순서로 잡으므로, condition 판정부터 commit까지 그 key를 다른 writer가 바꾸지 못한다.

1. **Key lock.** Condition과 mutation에 나온 key의 lock 번호(§3.4)를 모아 중복을 없애고, **번호의 오름차순으로**
   `pg_advisory_xact_lock(번호)`를 잡는다. Key 순서가 아니라 번호 순서로 잡아야 한다. 서로 다른 key의 번호가
   같을 때 key 순서로 잡으면 두 transaction이 서로 다른 순서로 같은 lock을 기다릴 수 있기 때문이다.
2. **판정을 위한 읽기.** 다음 statement 하나로 Store 시각 `c`와 모든 condition·`Add` key의 행을 읽는다. Lock을
   잡은 뒤 시작한 statement이므로 그 key들의 최신 commit 상태를 본다.
3. **Condition 판정.** [SPI §4](02-location-store-redis.ko.md#4-conditional-atomic-batch)의 정의를 `c` 기준으로
   판정한다. `Missing`은 행이 없거나 `expires_ms ≤ c`일 때, `Version`은 만료되지 않았고 `p1:<version>`이 기대값과
   같을 때, `Value`는 만료되지 않았고 bytes가 기대값과 같을 때 참이다. `SumAtMost`와 `Add`는
   [SPI §4.1](02-location-store-redis.ko.md#41-수용-공간-counter)을 따른다. 하나라도 거짓이면 rollback하고
   `Conflict(c)`를, counter 값이 canonical decimal이 아니거나 범위를 벗어나면 rollback하고 `Corrupt(c)`를 반환한다.
4. **Mutation.** 각 `Put`·`Add`는 새 `version`(§3.3)과 `expires_ms = c + retention`(밀리초 올림, retention이
   없으면 NULL)으로 `INSERT … ON CONFLICT (namespace, key) DO UPDATE`하고, 각 `Delete`는 행을 지운다.
5. **적용 시각 확인.** `SELECT now_ms FROM zlink_store_clock WHERE namespace = $1 FOR SHARE`로 Store 시각 `c'`를
   읽고 commit까지 그 값을 고정한다. `Version`·`Value` 조건 key 중 만료 시각이 있는 key의 만료 시각이 모두
   `c'`보다 크면 commit한다. 하나라도 `c'` 이하면 rollback하고 1단계부터 다시 수행한다.
6. **결과.** Commit하면 `Applied(각 Put·Add의 version, StoreNow = c)`를 반환한다.

**`Conflict`는 3단계 판정에서만 나온다.** 5단계의 실패는 caller의 condition이 거짓이라는 뜻이 아니라 판정 뒤
Store 시각이 지나 condition record가 만료된 것이므로, 다시 수행한 판정이 결과를 정한다.

**적용 시점에도 3단계 판정이 그대로 성립한다.** 1단계의 lock으로 condition key는 commit까지 바뀌지 않는다.
`Missing`이던 key는 Store 시각이 늘어도 여전히 없거나 만료 상태이고, `Version`·`Value`이던 key는 5단계로 commit
시점에도 만료되지 않았다. 새 `Put`의 만료 시각은 `c ≤ c'`를 기준으로 하므로 적용 시점의 Store 시각을 기준으로
할 때보다 이르거나 같다. `Applied`가 반환하는 `StoreNow = c`도 이 계산과 같은 관측이다.

**Store 시각 행의 공유 lock은 5단계에서 잡는다.** 2단계에서 잡으면 큰 batch가 mutation을 쓰는 동안 Store 시각
갱신이 멈추고, 그 뒤의 다른 writer도 갱신 뒤에 줄을 서 함께 멈춘다. 5단계의 lock은 commit 동안만 유지된다.

`SERIALIZABLE`로 lock 없이 판정하는 방식은 쓰지 않는다. Serialization 실패를 provider 안에서 다시 수행해도,
timeout 뒤 commit 여부를 모르는 경우와 구분해야 하는 규칙이 하나 더 생기기 때문이다.

다시 수행하는 동안 operation timeout이나 cancellation에 도달하면 Store failure로 끝낸다. 보낸 `COMMIT`의 결과를
받지 못한 경우에는 commit 여부가 불명확하며 [SPI §6](02-location-store-redis.ko.md#6-cancellation-결과-유실과-오류)을
따른다.

## 7. Snapshot scan

첫 page에서 provider는 전용 connection에 `REPEATABLE READ READ ONLY` transaction을 열고 Store 시각 `c0`를
읽는다. 이 transaction의 snapshot과 `c0`가 scan의 snapshot이다. 모든 page는 같은 transaction에서 읽고,
`StoreNow = c0`를 반환하며 만료 판정도 `c0`로 한다([SPI §5](02-location-store-redis.ko.md#5-크기를-제한한-snapshot-scan)).

- 행은 `(namespace, key)` 순서로 prefix 범위에서 읽는다. `expires_ms ≤ c0`인 행은 건너뛴다. Page bound는 SPI의
  1,000 item·encoded 4 MiB다.
- Cursor는 마지막으로 처리한 Framework key와, 그 scan을 연 provider instance 안의 transaction 식별자를 담는다.
  Cursor encoding은 구현별 재량이며 SPI의 4,096 bytes 한도를 지킨다.
- **Snapshot은 첫 page의 요청을 보낸 시각부터 provider instance의 local monotonic으로 5분 동안 유효하다.**
  그 뒤의 cursor, 다른 provider instance나 다른 namespace의 cursor, connection이 끊긴 snapshot의 cursor는
  `Expired`다. 5분이 지나면 provider는 그 transaction을 닫는다.
- **Provider instance 하나는 snapshot을 동시에 최대 4개까지 연다.** 그 이상의 첫 page 요청은 Store failure다.
  열린 snapshot은 PostgreSQL의 오래된 행 정리(vacuum)를 그 snapshot 시점에 묶어 두므로 개수와 수명을 함께
  제한한다.

## 8. 만료 행 정리

만료된 행은 Store 시각 기준으로 이미 `Missing`이지만 table에는 남아 있다. Store 관리 process가 60초마다 한
회차를 수행한다.

- **Location record.** `expires_ms ≤ Store 시각`인 행을 expiry index 순서로 최대 1,000개씩 읽는다. Page마다
  transaction 하나에서 그 key들의 lock을 §6 1단계와 같은 규칙으로 잡고, 읽은 `version`이 그대로이고 여전히
  만료된 행만 지운다. 그 사이 다시 기록된 행은 지우지 않는다. 만료 시각이 없는 행은 대상이 아니다.
- **Relocation blob.** `expires_ms ≤ Store 시각`인 행을 같은 크기의 page로 `DELETE … WHERE expires_ms ≤ $c`한다.
  조건을 delete 문에 넣으므로 그 사이 `Put`·`Renew`로 연장된 행은 지우지 않는다.

정리가 늦어도 결과는 바뀌지 않는다. 지우지 않은 만료 행은 모든 operation에서 계속 `Missing`이다.

## 9. Relocation Store operation

각 operation은 transaction 하나이며, 그 namespace의 Store 시각 `c`를 같은 transaction에서 읽는다. 만료 시각은
`c + retention`(밀리초 올림)이다. 결과의 뜻은 [Relocation Store SPI §4](03-relocation-store-redis.ko.md#4-operation별-결과)가
정한다.

| Operation | 수행 | 결과 |
|---|---|---|
| `Put` | Reference 행을 `INSERT … ON CONFLICT DO NOTHING`한다. 넣었으면 끝. 넣지 못했으면 `SELECT … FOR UPDATE`로 그 행을 잠그고 읽는다(그 사이 정리로 행이 없어졌으면 처음부터 다시 수행한다). 만료됐으면(`expires_ms ≤ c`) payload와 만료 시각을 바꾼다. 살아 있고 bytes가 같으면 만료 시각만 바꾼다. | 넣거나 만료 행을 바꿈: `Stored`. 같은 bytes: `AlreadyStored`. 다른 bytes: `Conflict(c)` |
| `Read` | Store 시각 행과 blob 행을 statement 하나로 읽는다(§5와 같은 형태). | `Found(payload, expiry, c)` 또는 `Missing(c)` |
| `Renew` | `UPDATE … SET expires_ms = c + retention WHERE … AND expires_ms > c` | 갱신 행 1: `Renewed`. 0: `Missing(c)` |
| `Delete` | `DELETE … WHERE namespace = $1 AND reference = $2` | 지운 행이 없어도 성공 |

`Put`의 `AlreadyStored`와 `Renew`는 살아 있다고 판정한 행의 만료 시각을 바꾼다. 이 둘은 §6 5단계와 같이 commit
직전에 Store 시각 `c'`를 `FOR SHARE`로 읽어, 그 행의 원래 만료 시각이 `c'`보다 클 때만 commit하고 아니면
처음부터 다시 수행한다. 이미 만료된 blob이 다른 caller에게 `Missing`으로 보인 뒤 다시 살아나지 않게 하기
위해서다.

크기 한도는 [Relocation Store SPI §3](03-relocation-store-redis.ko.md#3-reference와-저장-크기)의 encoded blob
`64 MiB + 23 bytes`를 그대로 쓴다. PostgreSQL `bytea`의 한도(1 GiB) 안이다.

## 10. 크기 한도

Provider는 [SPI §3~§5](02-location-store-redis.ko.md#3-key-value-version과-clock)의 한도(key 1,024 bytes, value
1 MiB, batch 2,048 unique key·encoded 4 MiB, page 1,000 item·4 MiB)를 낮추지 않는다. 가장 큰 batch는 lock
2,048개를 잡는다. PostgreSQL의 lock table은 `max_locks_per_transaction × (max_connections + max_prepared_transactions)`
개이므로, 운영자는 provider와 Store 관리 process의 최대 동시 connection이 모두 가장 큰 batch를 실행해도 넘치지
않도록 `max_locks_per_transaction`을 정한다. 가장 큰 batch를 처리하는 동안 다른 provider의 owner lease 갱신이
renew timeout(기본 3초) 안에 끝나는지 §13의 시험으로 확인한다.

## 11. 결과 유실과 오류

**Provider는 접속할 때마다 `pg_is_in_recovery()`가 거짓이고 `transaction_read_only`가 `off`인지 확인한다.**
아니면 그 connection을 닫고 Store failure를 반환한다. Standby가 오래된 값을 성공으로 돌려주지 않게 하기
위해서다. Connection string에 여러 host를 주고 `Target Session Attributes=read-write`로 primary를 찾게 할 수
있으나, 이 확인을 대신하지 않는다.

| 상황 | Provider 결과 |
|---|---|
| Database에 닿지 않음, 접속한 server가 primary가 아님, 동기 standby를 기다리다 operation timeout | Store failure. 보낸 `COMMIT`의 결과를 받지 못했으면 commit 여부 불명([SPI §6](02-location-store-redis.ko.md#6-cancellation-결과-유실과-오류)) |
| Deadlock(`40P01`)이나 그 밖의 database 오류로 transaction이 rollback됨 | Store failure. `COMMIT` 전의 오류는 적용되지 않았음이 확정이다 |
| Store 시각 행 없음, §3.2 범위 밖의 시각, table 없음 | Store failure |
| Scan snapshot 유효 시간 초과, connection이 끊긴 snapshot, 다른 instance·namespace의 cursor | `Expired` |

이 오류들을 `Missing`, `Conflict`나 빈 page로 반환하지 않는다. PostgreSQL 오류 code와 server 정보는
application 공개 API에 노출하지 않는다.

- **Driver 수준의 자동 재시도를 쓰지 않는다.** 결과를 받지 못한 `COMMIT`을 다시 보내지 않는다. 연결이 다른
  host로 바뀌었다는 사실은 이전 commit이 적용되지 않았다는 근거가 아니다. Provider가 다시 수행하는 경우는
  §6 5단계뿐이다.
- 한 operation 안의 모든 statement는 그 operation의 남은 시간을 deadline으로 사용한다. Statement마다 시간을
  새로 주지 않는다.
- `version`, 시각 값과 counter는 64-bit 정수나 그 10진 문자열로 다루며 부동소수점으로 바꾸지 않는다.

## 12. 공개 option

두 Store class는 같은 option을 받는다. 언어별 이름과 `connectionString`의 문법(각 언어 PostgreSQL driver가 받는 형식)은 각 언어 interface 문서가 정한다.

```text
connectionString  // PostgreSQL connection string (필수). 비밀번호를 담을 수 있다
schema            // §3.1의 table이 있는 schema, 비어 있지 않고 NUL이 없는 문자열 (선택, 기본 "zlink")
namespace         // §3.1의 namespace, UTF-8 1..64 bytes (필수)
operationTimeout  // operation 하나의 전체 시간 상한, connection 획득과 다시 수행하는 시간 포함 (선택, 기본 5초, 0보다 큼)
```

Provider는 생성할 때 위 조건을 검사하고, 어긋나면 database에 접속하기 전에 언어별 argument 오류로 거부한다.
Store 시각의 갱신 주기, snapshot 유효 시간과 동시 snapshot 수는 option이 아니다.

## 13. 검증 요구

공개 표면 — 각 언어 PostgreSQL provider의 SPI operation 반환값, §3 형식으로 저장된 행과 Store 관리 도구의
명령 — 만으로 다음을 확인한다. 각 항목은 test 하나로 이어진다.
[Location Store SPI §10](02-location-store-redis.ko.md#10-검증-요구)과
[Relocation Store SPI §9](03-relocation-store-redis.ko.md#9-검증-요구)의 모든 provider 공통 항목도 이 provider로
통과해야 한다. 두 SPI의 공통 항목 중 provider 하나의 SPI operation으로 관측되는 항목은 언어마다 provider 하나를 받는 공통 계약 test 하나로
두고(chunk 복원·게시 순서·두 Store 등록처럼 Framework나 구성이 판정하는 항목은 Framework 시험이 맡는다), Redis·etcd·
PostgreSQL provider가 같은 test를 실행한다.

**언어 간 형식** (0.37.0에서 다른 언어 provider가 나온 뒤)

- 한 언어 provider가 쓴 record와 blob을 다른 언어 provider가 같은 bytes, version, expiry로 읽는다.
- 한 언어가 읽은 version으로 다른 언어가 건 `Version` 조건이 참이고, 그 record를 바꾼 뒤에는 거짓이다.
- 두 언어 provider가 같은 key에 동시에 건 `SumAtMost`+`Add` batch가 상한을 넘지 않는다(§3.4 lock 번호 일치).

**Store 시각**

- [etcd provider §12](07-location-store-etcd.ko.md#12-검증-요구)의 Store 시각 항목을 이 provider와 Store 관리
  도구로 모두 통과한다.
- 2,048 key batch가 commit하는 동안 Store 시각 갱신이 그 commit 시간만큼만 늦어지고, 다른 key의 writer가 batch의
  mutation 시간 동안 멈추지 않는다.

**Commit**

- 서로 다른 key의 lock 번호가 같은 두 batch를 반대 순서의 key로 동시에 실행해도 둘 다 끝난다. SHA-256 충돌은 찾을 수
  없으므로 이 항목만 공개 표면 대신 lock 번호 계산을 바꿀 수 있는 provider 내부 시험 경로로 확인한다.
- 판정 뒤 적용 전에 Store 시각이 `Version` 조건 record의 만료 시각을 지나면 그 batch는 `Applied`가 아니며, 다시
  수행한 판정의 결과(`Conflict`)를 반환한다.
- 2,048 unique key와 encoded 4 MiB인 batch가 하나의 commit으로 적용되고, 그동안 다른 provider의 owner lease
  갱신이 3초 안에 끝난다.

**장애**

- 동기 standby를 승격하면 `Applied`를 받은 변경이 같은 version으로 읽히고, sequence가 이미 쓴 version을 다시
  내주지 않는다.
- `COMMIT`을 보낸 뒤 결과를 받기 전에 primary를 종료하면 commit 여부 불명으로 끝나고, 직접 읽기와 version으로
  적용 여부를 판정할 수 있다.
- Standby나 `transaction_read_only = on`인 server에 접속하면 모든 operation이 Store failure다.
- 동기 standby가 끊긴 primary에서 쓰기가 operation timeout 뒤 Store failure로 끝나고 `Applied`로 반환되지 않는다.

**Snapshot과 정리**

- 첫 page 뒤의 변경·삭제·만료에도 같은 snapshot의 page가 같은 item과 `StoreNow`를 반환한다.
- 5분이 지난 cursor와 다섯 번째로 동시에 연 snapshot이 각각 `Expired`와 Store failure다.
- 가장 긴 prefix와 key에서 cursor가 4,096 bytes를 넘지 않는다.
- 만료된 record와 blob은 정리 뒤 사라지고, 정리 직전에 다시 기록된 행은 남는다.

---

[Location·Relocation 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 07. Location Store (etcd)](07-location-store-etcd.ko.md) · [다음: 09. JSON 저장 형식](09-json-storage-formats.ko.md)
