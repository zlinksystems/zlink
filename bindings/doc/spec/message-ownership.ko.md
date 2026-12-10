---
title: "바인딩 Message 객체와 ownership 공통 계약 — 구현 전 초안"
---

# 바인딩 Message 객체와 ownership 공통 계약

> 이 문서는 **구현 전 초안**이며 현재 공개 계약이 아니다. 모든 binding의 구현과
> contract test가 이 문서에 맞게 변경되고 언어별 exact interface가 확정된 뒤 정식
> 공통 spec으로 승격한다.

이 문서는 application이 `Message`를 만들고 송수신할 때 모든 binding에서 같은
ownership과 수명 규칙을 관찰하도록 목표 계약을 정의한다. 메서드 이름과 오류를
표현하는 문법은 언어 관례를 따를 수 있지만, native storage의 소유자와 send 이후
`Message`의 상태는 달라지면 안 된다.

이 계약의 기준은 Core의
[Message 계약](../../../core/doc/spec/core/02-message.ko.md)과
[socket 계약](../../../core/doc/spec/core/socket/README.ko.md)이다. 정확한 Core C
signature는 `core/include/zlink/message/api.h`와 `core/include/zlink/socket/api.h`가
정의한다.

## 범위

이 문서는 다음 질문에 답한다.

- `Message`의 payload는 누가 소유하는가?
- bytes와 문자열로 만든 `Message`는 어느 시점에 복사되는가?
- send, publish, request와 reply를 시도하면 입력 `Message`를 다시 사용할 수 있는가?
- backpressure나 validation 실패가 발생하면 ownership은 어디에 남는가?
- 수신한 `Message`는 누가 닫아야 하는가?
- 재시도할 payload는 언제 복사해야 하는가?

`Received`, `TopicMessage`와 request completion은 message part의 묶음과 metadata를
표현한다. 이 문서는 그 객체에 포함된 각 `Message` part의 ownership만 정의한다.
Socket별 routing, timeout과 callback 완료 의미는 Core socket 계약과 언어별 socket
spec이 소유한다.

## Application에서 보이는 기본 규칙

`Message`는 Core message part 하나에 대응하는 payload를 소유하는 객체다. 기본 구현은
그 객체가 native frame을 직접 소유한다. Send가 payload를 소비하면 같은 객체는 다시
읽거나 보낼 수 없다. 내부 storage 최적화는 이 public 동작을 바꾸지 않는 범위에서만
허용한다.

모든 binding은 다음 규칙을 같은 의미로 제공해야 한다.

1. `allocate(size)`는 `Message`가 소유하는 writable payload storage를 할당한다.
2. `from(bytes)`와 `from(string)`은 caller 입력과 수명이 분리된 payload를 만든다.
3. 수신 성공은 Core가 넘긴 payload의 ownership을 `Message`로 이전한다.
4. 기본 send 경로는 `Message`가 소유한 native frame을 Core에 직접 넘긴다.
5. Builder가 `Message`를 받아들이면 send operation이 payload를 독점적으로 보관한다.
   이후 원본 객체의 수명은 operation이 관리하며, Application은 원본 객체를 읽거나
   다른 operation에 넘길 수 없다.
6. Core가 frame을 소비한 뒤에는 `Message`가 consumed 상태가 된다. Application은
   그 객체의 payload를 읽거나 같은 객체로 다시 send할 수 없다.
7. 같은 payload가 다시 필요하면 send 전에 `copy()`로 별도 `Message`를 만든다.
8. 소유한 `Message`를 보내지 않으면 Application이 명시적으로 닫는다. 언어의
   `Dispose`, `Drop`, context manager와 같은 수명 문법은 이 close 책임을 표현한다.

## Message 상태

Application이 관찰하는 상태는 다음과 같다.

| 상태 | 소유자와 사용 가능 범위 | 허용되는 다음 동작 |
|---|---|---|
| owned | `Message`가 유효한 payload를 소유한다. Payload view는 이 상태에서만 유효하다. | 읽기, 쓰기, `Copy`/`Move`/`Clone`, send 제출, close |
| held | Send operation이 payload를 독점적으로 보관한다. Core에는 아직 ownership이 이전되지 않았을 수 있지만 Application은 원본 객체를 사용할 수 없다. | operation의 submit, retry 또는 cleanup |
| consumed | Core 또는 send operation이 payload를 소비했다. `Message`는 payload를 소유하지 않는다. | deterministic cleanup으로 wrapper를 반환한다. |
| closed | Application 또는 runtime이 payload resource를 해제했다. | 더 이상 사용하지 않는다. |

Consumed 또는 closed 객체의 reference는 Application에 ownership이 없으므로 다시
사용하면 안 된다. Binding은 접근 시 invalid-object 오류를 보고할 수 있지만, 오류 검출을
공통 계약으로 보장하지 않는다. Managed runtime은 명시적으로 반환된 wrapper를 내부 pool에
넣고 다음 수신이나 생성에 재사용할 수 있기 때문이다. 반환되지 않은 owned 또는 held
객체는 재사용하면 안 된다.

이미 얻은 payload view도 `Message`가 owned 상태인 동안만 사용할 수 있다. Builder가
입력을 받아 held 상태로 바꾸거나 send, close가 끝난 뒤에는 이전 view를 읽거나 쓰면 안
된다. Managed runtime은 owner reference, lease, refcount 또는 안전한 snapshot으로 이
수명 계약을 반드시 보장해야 한다. 구체적인 safety mechanism은 내부 구현이며 성능을
이유로 생략할 수 없다. Storage나 materialization 전략을 기본 구현과 다르게 선택할 때만
아래 기존 perf 검증을 적용한다.

## 생성과 복사

### 빈 Message와 크기 지정 할당

빈 생성자는 `zlink_msg_init()`과 같은 의미로 zero-length message를 만든다. 기본
구현에서 `allocate(size)`는 `zlink_msg_init_size()`와 같은 의미로 `size` bytes의
native payload storage를 만들며, Application이 그 storage를 채울 writable view를
제공한다.

VM이나 JavaScript runtime을 사용하는 binding도 먼저 이 native-owned 구조를 사용한다.
Managed storage나 lazy native materialization은 아래 성능 검증에서 실제 개선이 확인된
경우에만 내부 최적화로 사용할 수 있다. 어느 storage를 사용하더라도 writable view에 쓴
내용이 authoritative payload이며 send 결과가 같아야 한다.

### bytes와 문자열 입력

기본 구현의 `from(bytes)`는 caller가 제공한 bytes를 새 native frame에 복사한다. 호출이
반환된 뒤 caller는 원본 buffer를 변경하거나 해제할 수 있다. 문자열 입력은 언어별
UTF-8 변환을 마친 뒤 같은 규칙을 적용한다.

이 복사는 입력 storage와 `Message` ownership을 분리하기 위해 필요하다. 기본 send는
완성된 native frame을 그대로 넘기므로 payload를 다시 복사하지 않는다. 성능 검증을
통과한 binding은 caller와의 수명 분리를 유지하면서 이 materialization을 submit과 합칠
수 있다.

### 명시적 Copy / Move / Clone

`Message`는 payload를 공유·이전·복제하는 세 동작을 **모든 binding에서 같은 이름·같은
의미**로 제공한다. 이름은 Core C API와 1:1 대응하며, 언어별 케이싱만 관례를 따른다
(`Copy`/`Move`/`Clone` ↔ C `zlink_msg_copy`/`zlink_msg_move` + deep copy). 정확한 언어별
signature는 각 언어 spec의 Message 절이 소유한다.

**Copy (= `zlink_msg_copy`, reference-count 공유).** 호출 `Message`의 native payload
버퍼를 **공유하는 새 owned `Message`를 반환**한다. 원본과 반환본 모두 유효하며 각자
닫는다(refcount 증가). Core가 큰 payload storage를 reference count로 공유하므로 물리적
복사는 일어나지 않을 수 있고, Application에서 관찰하는 조건은 두 핸들의 ownership과
close가 서로 독립적이라는 점이다. `Copy`는 mutation이 격리된 deep copy를 **보장하지
않는다** — 공유 storage 구현에서는 한쪽 수정이 다른 쪽에도 보일 수 있다. 공유 중
payload는 immutable로 취급한다.

**Move (= `zlink_msg_move`, 소유권 이전).** 호출 `Message`의 소유권을 **대상 인자로
이전**한다. 대상의 이전 내용은 닫히고, **호출 `Message`는 empty(빈 상태)** 가 된다.
refcount는 증가하지 않는다. 받은 message를 그대로 다시 보내는 relay/echo 경로처럼
사본이 필요 없을 때 사용한다.

**Clone (= deep copy, 독립 버퍼).** payload를 **독립 storage로 깊은 복사**한 owned
`Message`를 반환한다. 원본과 refcount를 공유하지 않으므로 복제 뒤 어느 쪽을 수정해도
서로 영향이 없다. 독립적으로 수정할 payload가 필요할 때 사용한다. `Clone`은 모든
binding이 같은 이름으로 제공한다(API 통일). 기존에 깊은 복사 메서드를 **다른 이름**으로
갖고 있던 binding은 이 이름으로 정렬하고 이전 이름은 한 릴리스 사이클 동안 deprecated
alias로 유지한다. 다만 기존 깊은 복사가 **`copy`와 같은 시그니처**였던 binding(Node)은
`copy`가 ref-share로 재정의되므로 동일 시그니처 alias가 불가능하다 — 그 경우 deep copy를
`clone`으로 옮기는 **major 버전 breaking change**로 처리하고 마이그레이션을 문서로 안내한다.

일반 socket에서 재시도하거나 여러 socket에 같은 payload를 보내야 하는 Application은
첫 submit 전에 필요한 수만큼 `Copy`(공유) 또는 `Clone`(독립)을 만든다. Binding이 일반
socket의 send 실패 뒤 원본을 암묵적으로 복원하거나 submit할 때마다 내부 copy를 만드는
방식은 이 계약을 만족하지 않는다. 비동기 재제출의 staging은 [Submit 결과 투영](README.ko.md#submit-result-projection)을 따른다.

## Send operation의 ownership 이전

이 절의 send는 일반 send, routed send, publish, request와 reply처럼 Core에 message
part를 제출하는 모든 operation을 포함한다.

Builder가 `Message`를 받아들이면 send operation이 frame의 독점 보관 책임을 얻고
`Message`는 held 상태가 된다. Core로 ownership이 실제 이전되는 시점은 record 전체의
native submit 호출이다. Reference 객체를 사용하는 언어에서도 held 상태인 원본을
읽거나 변경하거나 다른 operation에 제출하면 안 된다. 값을 이동하는 언어에서는
builder가 값을 받는 시점에 type system으로 같은 제한을 표현할 수 있다.

다음 코드는 공통 동작을 설명하는 contract pseudocode이며 실제 언어별 signature가
아니다.

```text
message = Message.allocate(size)
fill(message.mutableData())

operation = socket.send().message(message)
// operation이 message를 보관하므로 이 시점부터 message를 직접 사용하지 않는다.
result = operation.submit()
```

기본 구현은 모든 native frame을 배열로 모아
[whole-message API](README.ko.md#whole-message-api-사용-의무-required)에 한 번 전달한다.
비동기 재제출의 staging copy는 [Submit 결과 투영](README.ko.md#submit-result-projection)이 정한다. Managed storage를 사용하는
성능 특화 경로는 submit에서 Core frame을 materialize할 수 있지만, 아래 기존 perf
검증을 통과해야 하며 ownership 전이는 기본 구현과 같아야 한다.

### Builder validation과 submit 시작

Builder가 `Message`를 받아들이기 전에 null, closed 객체 또는 argument 범위 오류를
발견하면 입력은 owned 상태를 유지한다. Builder가 입력을 받아 held 상태가 된 뒤에는
Application에 ownership을 암묵적으로 돌려주지 않는다.

`submit()`은 held part 전체를 검사한 뒤 [whole-message API](README.ko.md#whole-message-api-사용-의무-required)를
record마다 한 번 호출한다. 검사 실패 시 operation이 held part를 모두 닫고 원본을 재사용 불가
상태로 만든다. Core 호출이 시작되면 전체 배열의 소비는
[Core whole-message send](../../../core/doc/spec/core/socket/README.ko.md#whole-message-send와-pending-admission)를 따른다.

### 일반 socket의 submit 결과

Native 입력 슬롯의 소비는 [Core whole-message send](../../../core/doc/spec/core/socket/README.ko.md#whole-message-send와-pending-admission)가 소유한다. Binding은 [Submit 결과 투영](README.ko.md#submit-result-projection)의 staging record로 재제출을 준비한다.

| 결과 | Message 상태 | Application의 다음 동작 |
|---|---|---|
| submit 성공 | consumed | 새 `Message`를 만들어 다음 payload를 보낸다. |
| backpressure를 포함한 submit 실패 | consumed | send 전에 보관한 copy로 전체 record를 다시 제출한다. |
| Builder가 입력을 받기 전 validation 실패 | owned | 입력을 수정한 뒤 같은 객체를 다시 사용할 수 있다. |
| Held 상태에서 submit preflight 실패 | closed | operation이 입력을 닫으므로 새 `Message`로 다시 시작한다. |

Binding이 exception, result enum 또는 `Result` 타입 중 무엇을 사용하더라도 이 상태
전이는 같아야 한다.

### STREAM backpressure

STREAM backpressure 뒤 binding의 재제출은 [Submit 결과 투영](README.ko.md#submit-result-projection)의 staging record를 사용한다. Native 입력 슬롯의 소비는 [Core whole-message send](../../../core/doc/spec/core/socket/README.ko.md#whole-message-send와-pending-admission)를 따른다.

### Multipart submit

Multipart는 [Whole-message API 사용 의무](README.ko.md#whole-message-api-사용-의무-required)에 따라
모든 part를 한 배열로 한 번 제출한다. 재제출에는 [Submit 결과 투영](README.ko.md#submit-result-projection)의 staging record 전체를 사용한다. Native 입력 슬롯의 소비는 [Core whole-message send](../../../core/doc/spec/core/socket/README.ko.md#whole-message-send와-pending-admission)를 따른다.

## 수신과 전달

수신 성공은 Core에서 Application 쪽으로 ownership을 옮긴다. 기본 구현은 수신한
`zlink_msg_t`를 새 `Message`가 직접 소유하게 한다. Java의 `ByteBuffer`와 .NET의
`Span<byte>`처럼 native payload를 직접 가리키는 view는 payload를 복사하지 않는다.
Managed array나 runtime-owned buffer가 필요한 API만 호출 시점에 복사한다.

언어 runtime의 boundary 비용 때문에 다른 materialization이 더 빠를 수 있지만, managed
runtime이라는 이유만으로 receive 전체를 eager copy하지 않는다. 대체 구현은 기존 perf에서
실제 개선이 확인된 payload 크기와 pattern에만 적용한다. Node는 JS와 addon 사이의 호출을
줄이는 효과가 확인되어 일반 receive에서 JS-owned `Buffer`를 사용하는 binding별 예외다.

Application은 direct receive 결과와 callback으로 받은 `Message`를 같은 규칙으로
다룬다. 다른 send operation에 전달하면 해당 frame이 소비되고, 전달하지 않으면 수신
결과의 lifecycle 안에서 명시적으로 닫는다.

수신할 데이터가 없거나 수신 전에 오류가 발생하면 새 ownership이 생기지 않는다.
Caller가 재사용 가능한 output storage를 넘기는 언어에서는 실패 시 기존 output의
ownership과 payload를 변경하지 않는다.

### Managed runtime의 storage 선택

가상 머신이나 JavaScript runtime 위에서 동작한다는 이유만으로 하나의 storage 구현을
강제하지 않는다. 각 binding은 다음 순서로 receive storage를 선택한다.

1. 안전한 native payload view를 제공할 수 있으면 `zlink_msg_t` ownership을 유지하는
   단순한 구현을 먼저 사용한다. Java의 `ByteBuffer`와 .NET의 `Span<byte>`가 이 경우다.
2. 안전한 native view가 없거나 payload 접근마다 managed/native boundary 호출이 필요한
   경우에는 receive 시 runtime-owned buffer를 만드는 구현을 후보로 검토한다.
3. Runtime-owned buffer 후보는 direct receive, callback, request completion, subscription과
   multipart에서 같은 storage 의미를 제공해야 한다. Pattern별로 public `Message`의
   ownership과 close 동작이 달라지면 안 된다.
4. 후보는 이 문서가 정한 기존 perf의 같은 transport, pattern과 message size에서 순차
   A/B한 결과 실제 throughput 또는 latency가 개선될 때만 채택한다. 개선이 없거나 큰
   payload와 relay 성능을 유의미하게 낮추면 native-backed 기본 구현을 유지한다.

Runtime-owned buffer를 채택한 범위에서 send는 Core submit 직전에 native frame을 만들 수
있다. 이 구현 차이는 public ownership 전이, HWM, backpressure, timeout과 오류 결과를
바꾸지 않는다.

### STREAM packet body materialization

STREAM body storage 선택 option은 모든 managed runtime binding의 필수 API가 아니다. Native
relay와 managed payload 처리의 성능 특성이 실제로 다르고 두 사용 방식이 모두 필요한
binding에서만 제공한다. 두 방식을 기존 STREAM perf로 비교해 효과를 확인해야 하며,
일반적인 relay에 더 유리한 방식을 기본값으로 정한다.

현재 이 조건을 충족해 option을 제공하는 binding은 Node다.

Node STREAM packet callback의 header는 다른 Node receive와 같은 JS-owned `Buffer`에
복사한다. Body는 raw TCP frame을 다른 endpoint로 바로 relay하는 경우가 많으므로 Node
STREAM socket별 option으로 다음 두 방식을 선택할 수 있다.

| 값 | 동작 | 주 용도 |
|---|---|---|
| `Native` | Body `Message`가 Core native frame을 직접 소유한다. | Body를 읽지 않고 다른 STREAM send로 전달하는 relay |
| `Managed` | Callback을 호출하기 전에 body를 managed buffer로 복사한다. | Application이 body를 반복해서 읽거나 managed API에 전달하는 처리 |

기본값은 `Native`다. Node option 이름은 `packetBodyMaterialization`이고 값은 `Native`와
`Managed`다. Packet handler를 등록한 뒤에는 값을 바꿀 수 없다. 이 제한은 하나의
socket에서 callback마다 storage 의미가 달라지는 것을 막는다. Direct STREAM receive는
packet header와 body를 분리하지 않는 일반 receive이므로 이 option의 대상이 아니다.

이 Node option은 body storage만 선택한다. STREAM framing, routing id, header 내용, message
ordering, HWM 계산, blocking, send timeout과 backpressure 결과는 바꾸지 않는다. 두 방식의
public `Message` ownership과 close 동작도 같다. `Native`는 body를 읽기 위해 JavaScript
`Buffer`로 먼저 복사하지 않는다. 현재 STREAM submit은 header와 body를 하나의 연속 payload로
materialize하므로 `Native`도 Core frame 자체를 그대로 전송하는 zero-copy 계약은 아니다.

Java와 .NET은 native-backed receive에서 payload view가 zero-copy이고 큰 payload의 eager
copy가 성능을 낮추므로 이 option을 제공하지 않는다. STREAM body도 다른 receive와 같이
native `msg_t`를 유지한다.

## Close와 자동 정리

Owned `Message`의 close는 native frame의 ownership을 해제한다. Close 뒤 payload view는
유효하지 않다. Consumed `Message`에는 해제할 frame이 없으므로 binding의 dispose나
destructor가 같은 frame을 다시 닫으면 안 된다.

Message를 보관하는 builder는 deterministic cleanup을 제공해야 한다. 객체 참조와 자동
메모리 관리를 사용하는 언어는 `close()`, `Dispose()` 또는 같은 의미의 명시적 종료
동작을 제공한다. RAII나 값 수명을 사용하는 언어는 destructor 또는 `Drop`으로 종료를
보장한다. 언어별 exact interface는 그 언어의 표준 수명 문법에 맞는 이름을 정한다.

Submit하지 않고 builder를 종료하면 operation이 held `Message`를 모두 닫는다. STREAM
backpressure 뒤 retained payload의 재시도를 포기할 때도 그 payload의 owner가 같은 종료
책임을 진다. Caller가 held 상태의 원본을 따로 닫게 하거나 builder와 caller가 같은
frame을 함께 정리하면 안 된다.

GC와 finalizer는 누수를 막는 마지막 보호 수단으로 사용할 수 있다. 정상적인 lifecycle을
GC 시점에 맡기면 안 되며, 언어별 public API는 deterministic cleanup을 제공해야 한다.
RAII 언어는 destructor나 `Drop`으로 이 책임을 표현할 수 있다.

### Wrapper pool

객체 참조를 사용하는 binding은 종료된 `Message` wrapper를 다시 사용해 allocation과 GC
부담을 줄일 수 있다. Wrapper pool은 managed runtime의 필수 구현이 아니라 성능 후보이며,
기존 perf에서 개선을 확인한 binding과 경로에만 적용한다. 이 최적화는 payload ownership을
바꾸지 않으며 다음 규칙을 모두 지켜야 한다.

1. `owned` 또는 `held` 상태의 wrapper는 pool에 반환하지 않는다.
2. Send가 native frame을 소비한 시점과 wrapper를 pool에 반환하는 시점을 구분한다.
3. `close()`, `Dispose()` 또는 owner envelope 정리가 끝나고 남은 내부 reference를 제거한
   뒤에만 wrapper를 반환한다.
4. Pool에서 얻은 wrapper에는 payload, native handle, size cache, metadata, routing state와
   종료 상태를 모두 새 ownership 값으로 초기화한다.
5. Pool 상한을 넘은 wrapper의 native resource는 즉시 해제한다. Pool 크기는 무제한으로
   증가하면 안 된다.
6. Thread-local pool을 사용하면 반환 thread와 재사용 thread의 관계를 binding 내부에서
   관리한다. 다른 thread에서 종료할 수 있는 객체를 잘못된 thread의 native scope에
   연결하면 안 된다.
7. Pool 사용 여부, 크기와 재사용 순서는 내부 구현이며 새 public API나 선택 option으로
   노출하지 않는다.

Reference 객체를 사용하는 binding은 `close()`, `Dispose()` 또는 owner envelope 정리가
끝난 wrapper를 bounded pool에 보관할 수 있다. Send가 payload를 소비했다는 사실만으로
wrapper까지 즉시 pool에 넣으면 안 된다. Operation이나 수신 envelope가 그 wrapper를
아직 참조할 수 있기 때문이다. Pool에 반환한 객체 reference는 반복 cleanup을 포함해 다시
사용하지 않는 것이 Application의 책임이다. Runtime은 deterministic cleanup이 끝나지 않은
객체를 pool에 넣지 않으며, GC와 finalizer가 실행되기 전의 객체를 반환된 것으로 간주하지
않는다. 이 규칙으로 wrapper allocation을 줄이더라도 payload ownership과 native frame 정리
시점은 바뀌지 않는다.

Wrapper pool을 사용하는 binding에서는 반환 전후의 객체 identity가 같을 수 있다.
Application은 `Message` identity를 장기 `Map`, `WeakMap`이나 별도 metadata의 key로 사용하면
안 되며, 임의 property를 추가해 다음 ownership으로 전달한다고 가정하면 안 된다. Binding은
이 내부 최적화를 public API로 노출하지 않으며 pool 크기와 재사용 순서를 보장하지 않는다.

언어별 runtime은 같은 계약을 다음과 같이 표현할 수 있다. 아래 방식과 숫자는 구현 예이며
공개 계약이 아니다.

| Runtime | 허용되는 내부 표현 |
|---|---|
| Java | `ThreadLocal` free list에서 wrapper를 대여하고 `AutoCloseable.close()` 또는 owner 정리 뒤 반환한다. Native message slot pool과 wrapper pool은 서로의 ownership을 중복해서 가지면 안 된다. |
| .NET | `[ThreadStatic]` free list에서 wrapper를 대여하고 `Dispose()` 또는 owner 정리 뒤 반환한다. 다른 thread에서 dispose될 수 있는 경로는 해당 thread pool로 반환하거나 native state를 직접 해제한다. |
| Node | JavaScript isolate별 bounded free list에서 wrapper를 대여한다. `close()` 또는 owner envelope 정리가 part reference를 제거한 뒤 반환하며, send consume만으로 즉시 반환하지 않는다. |

## 언어별 표현 범위

언어별 이름과 ownership을 표현하는 문법은 달라도 된다. 다음 차이는 같은 의미로
인정한다.

| 언어 특성 | 허용되는 표현 |
|---|---|
| 값 이동을 type system으로 검사하는 언어 | Builder가 `Message` 값을 받아 compile time에 재사용을 막는다. |
| reference 객체를 사용하는 언어 | Builder가 입력을 받아들이면 객체를 held 상태로 바꾸고 이후 직접 접근에서 오류를 보고한다. |
| 명시적 resource lifecycle을 사용하는 언어 | `close()`, `Dispose()` 또는 context manager를 제공한다. |
| RAII를 사용하는 언어 | Destructor나 `Drop`이 owned frame을 해제한다. |
| exception이 없는 언어 | Result 또는 error 값으로 동일한 실패와 상태 전이를 표현한다. |

별도 `moveMessage()`를 선택해야만 Core와 같은 no-copy send를 사용하는 구조는 공통
기본 계약이 아니다. 기본 `Message` send가 ownership 이전 경로여야 한다. Bytes-like
편의 overload는 임시 native `Message`를 만들 수 있지만, caller의 원본 bytes까지
소비한다는 뜻은 아니다. (여기서의 send-시 ownership 이전은 send 경로의 기본 동작이며,
application이 명시적으로 소유권을 옮기는 `Move`(= `zlink_msg_move`)와는 별개다 — `Move`는
받은 message를 사본 없이 그대로 다시 보내는 relay/echo 같은 경로에서 사용한다.)

## 기본 구현과 성능 특화 범위

특별한 이유가 없으면 모든 binding은 다음과 같은 단순한 기본 구현을 사용한다.

- Public `Message` 하나가 유효한 native `zlink_msg_t` 하나를 소유한다.
- `allocate`와 receive가 native payload storage를 직접 노출한다.
- `from(bytes)` 이후 send에서 payload copy를 추가하지 않는다.
- Send가 `Message`의 native frame을 Core에 직접 제출한다.
- Single-part operation은 multipart용 list, vector, array와 part snapshot을 만들지 않고
  하나의 part를 직접 제출하거나 수신한다.
- Core 결과별 consume 또는 retain 규칙을 public 객체 상태에 즉시 반영하며, 상태 전이만
  처리하기 위한 native 호출을 추가하지 않는다.
- Consumed frame을 다시 close하는 double-close와 owned frame을 해제하지 않는 leak을
  각각 contract test로 차단한다.

언어 runtime과 FFI 특성 때문에 다른 내부 구현이 더 빠를 수 있다. Small payload copy,
managed storage, lazy native materialization, external buffer, native slot 재사용과 pool은
다음 조건을 모두 만족할 때 binding별 최적화로 허용한다.

- Public `Message`의 상태 전이, ownership, payload 내용과 오류 결과뿐 아니라 socket
  ordering, blocking과 poll 의미, callback 진행이 기본 구현과 같다. 명시적으로 반환된
  wrapper의 객체 identity는 pool에서 재사용할 수 있다.
- 일반 Application과 Framework가 사용하는 public 경로에서 효과가 있어야 한다. Perf
  runner만 호출하는 private 우회 경로는 허용하지 않는다.
- 해당 언어의 기존 perf에서 default 또는 current 구현과 후보 구현을 같은 조건으로
  순차 A/B하고, 같은 transport와 pattern의 C perf도 바로 이어서 비교해야 한다. 후보
  자체의 개선과 C 대비 비율을 함께 판정한다. 전체 언어 또는 전체 transport를 다시
  측정할 필요는 없다.
- 기본 구현과 후보 구현은 기존 perf runner가 제공하는 같은 message size와 설정으로
  비교한다. 이 문서는 별도 Message microbenchmark나 별도 size matrix를 요구하지 않는다.
- Perf process는 병렬로 실행하지 않고 한 번에 하나만 실행한다.
- 후보 채택은 기존 perf의 throughput과 latency 기준으로 판정한다. Ownership과 실제
  Framework가 사용하는 public 경로는 최적화 전과 같아야 한다.

Pool은 native slot, 내부 storage와 명시적으로 반환된 public `Message` wrapper에 적용할
수 있다. Owned 또는 held 상태처럼 반환되지 않은 객체와 native frame은 재사용하면 안
된다.

### Submit 경계와 명시적 batch

Binding은 public receive 한 번에 Application이 요청한 record 하나만 수신한다. 다음
receive를 미리 실행해 binding 내부 queue에 보관하지 않는다. 숨겨진 prefetch는 Core receive
queue를 먼저 비워 sender의 HWM과 backpressure 발생 시점을 바꿀 수 있고, 아직 Application에
전달하지 않은 message의 ownership을 별도로 관리하게 만들기 때문이다.

Send도 여러 독립 record를 내부 queue에 모아 나중에 전송하지 않는다. 기존 send API는
`submit()` 호출 안에서 성공, backpressure 또는 오류를 동기적으로 반환한다. Native 전송 전에
성공을 반환하면 실제 실패를 보고할 수 없고, 전송을 미루면 `DONTWAIT` 결과가 어느 record에
해당하는지 기존 interface로 표현할 수 없다.

Multipart operation은 하나의 record다. Binding은 첫 Core 호출 전에 모든 part의 validation,
native frame 준비와 request callback 상태 생성을 끝낸다. 그 뒤 Core `0.10.1`의 binding
substrate인 `*_part` API로 part를 순서대로 제출한다. Java와 .NET처럼 managed runtime에서
이 순서를 안전하게 관리할 수 있으면 각 part를 FFI로 직접 호출한다. Node처럼 part 준비
중간에 JavaScript와 native 경계를 다시 넘으면 열린 multipart sequence가 남을 수 있는
binding은 private addon 호출 하나에서 전체 준비와 `*_part` 반복을 함께 처리할 수 있다.
이 adapter는 독립 record를 묶는 batch가 아니며 Core aggregate symbol도 사용하지 않는다.

STREAM은 Core가 `MORE` part를 지원하지 않으므로 공통 multipart 반복의 대상이 아니다.
Public builder가 여러 part를 허용하는 binding은 모든 입력을 먼저 하나의 STREAM payload로
materialize하고 `FINAL` 한 번으로 제출한다. 이 과정에서도 실패할 수 있는 준비 작업은 Core
호출 전에 끝내며, 앞의 [Multipart submit](#multipart-submit)에서 정한 ownership과 실패
정리를 적용한다.

여러 독립 record를 한 번의 public 호출로 주고받는 방법은 아래 명시적 batch API 하나뿐이다.
Batch는 Application이 호출할 때만 동작하는 동기 호출이며 binding 내부 queue, receive
prefetch, 지연 전송이 아니다. Binding은 batch를 선택적으로 제공하고, 제공하면 아래 계약을
모두 지킨다. 언어별 이름과 signature는 각 언어 spec이 소유한다. Core aggregate send symbol과
Perf runner만 호출하는 우회 API는 추가하지 않는다. 구현은 기존 Core whole-message receive와
send를 record마다 한 번씩 호출하며, 이 반복을 binding 내부 호출 하나 안에서 수행하는 것은
내부 구현이다.

#### Receive batch

Receive batch는 최대 record 수(1 이상)를 받는다. Core receive를 `DONTWAIT`로 record마다 한
번씩 호출하고, 최대 수에 도달하거나 성공하지 않은 첫 호출(데이터 없음 포함)에서 멈춘다.
대기하지 않으므로 기다림이 필요하면 기존 poller나 receive로 readiness를 확인한 뒤 호출한다.

결과는 성공한 record 목록(Core 수신 순서)과 멈춘 이유(최대 수 도달, 데이터 없음 또는 오류
분류)다. 반환한 각 record의 ownership, routing id와 reply token 같은 수신 메타데이터의
수명은 아래 [수신과 전달](#수신과-전달)의 일반 receive 한 번과 같다. Batch는 Core receive를
호출한 만큼만 반환하므로 binding이 보관하는 record는 없다. 반환하지 않은 record는 Core에
남아 다음 receive가 받는다.

#### Send batch

Send batch는 record 목록을 받는다. Record 하나는 같은 socket의 일반 send 한 번이 받는 입력과
같다(routing 대상이 있는 socket은 그 대상과 part 목록). Request와 같이 completion이 나중에
오는 operation은 batch 대상이 아니다.

첫 Core 호출 전에 모든 record의 validation과 native frame 준비를 끝낸다. 하나라도 실패하면
Core를 호출하지 않으며, 입력의 상태는 record마다 [Builder validation과 submit 시작](#builder-validation과-submit-시작)
규칙을 따른다.

그 뒤 입력 순서대로 record마다 Core whole-message send를 `DONTWAIT`로 한 번씩 호출하고,
성공하지 않은 첫 record(backpressure 포함)에서 멈춘다. 그 뒤 record는 Core에 제출하지 않는다.
Batch는 pending admission이나 `WRITABLE` 대기를 만들지 않는다. 일반 send와 달리 STREAM에서도
backpressure 뒤 binding이 staging record로 다시 제출하지 않는다. Admission을 기다려야 하는
record는 Application이 일반 send(비동기 submit 포함)로 다시 제출한다.

결과는 Core가 수락한 앞쪽 record 수, 멈춘 record의 결과(성공, backpressure 또는 오류 분류),
그리고 멈춘 record부터 끝까지의 record를 `unsubmitted`로 돌려주는 목록이다. 수락된 record의
`Message`는 consumed다. `unsubmitted`의 `Message`는 owned 상태로 Application에 명시적으로
돌아오며 그대로 다시 제출할 수 있다. Core whole-message send는 성공과 실패에 관계없이 입력
슬롯을 모두 소비하므로([Core whole-message send](../../../core/doc/spec/core/socket/README.ko.md#whole-message-send와-pending-admission)),
binding은 각 record를 Core에 넘길 때 caller의 `Message`가 아니라 [Copy](#명시적-copy--move--clone)로
만든 staging part를 넘긴다. Core가 수락한 record만 caller의 `Message`를 consumed로 바꾼다.

같은 socket에서 record는 입력 순서대로 Core에 제출된다. Batch는 원자적이지 않으며, 뒤쪽
record가 실패해도 이미 수락된 앞쪽 record를 되돌리지 않는다. Batch는 일반 호출과 같은 thread와
socket 소유 규칙을 따른다.

Wrapper pool은 batch와 무관한 내부 최적화다. Deterministic cleanup이 끝나고 내부 reference를
제거한 wrapper만 pool에 반환한다.

이 규칙은 일반 `Message` public API를 언어마다 다르게 만들기 위한 근거가 아니다.
Storage 선택과 materialization 시점 같은 내부 구현만 달라질 수 있다. 앞에서 정한 STREAM
body option은 native relay와 managed 처리의 서로 다른 사용 방식이 기존 perf에서 확인된
경우에만 허용하는 예외다. 특별한 성능 근거가 사라지면 단순한 기본 구현으로 돌아갈 수
있어야 한다.

## Contract test 요구사항

모든 binding은 언어별 test 문법으로 다음 결과를 검증해야 한다.

1. `allocate(size)`로 만든 payload view에 사용한 bytes를 send가 그대로 전달한다.
2. 일반 socket의 성공한 submit 뒤 원본 `Message` 접근과 재전송이 실패한다.
3. 일반 socket의 `DONTWAIT` backpressure 뒤에도 원본 `Message`가 consumed 상태다.
4. Builder가 입력을 받아들이기 전 validation 실패 뒤에는 원본 `Message`를 다시 사용할
   수 있다.
5. Held 상태에서 submit preflight가 실패하면 operation이 모든 입력을 닫는다.
6. STREAM의 `DONTWAIT` backpressure 뒤에는 staging record로 다시 제출한다.
7. `Copy`(ref-count 공유)로 만든 source와 copy 중 하나를 보내도 다른 하나는 계속
   owned 상태이며, 각자 독립적으로 닫을 수 있다(refcount 관찰).
8. Builder가 각 payload를 받아 held 상태로 전환한 뒤 multipart 전송에 실패하면
   whole-message 호출이 전체 입력 배열을 소비하고 모든 입력이 재사용 불가 상태가 된다.
9. Submit하지 않은 builder를 명시적으로 종료하면 held part가 모두 닫힌다.
10. STREAM backpressure 뒤 operation을 종료하면 binding이 보관한 staging record를 정리한다.
11. 기본 구현에서 receive 성공으로 얻은 `Message`를 send하면 추가 payload copy 없이
    ownership이 이동한다. Binding별 managed materialization을 채택한 범위에서는 send
    직전에 native frame을 만들 수 있다.
12. Receive 실패는 caller가 제공한 output `Message`의 기존 상태를 변경하지 않는다.
13. Consumed 또는 closed 객체의 reference를 다시 사용하지 않아야 하며, 반환되지 않은
    객체가 pool에서 재사용되지 않는지 검증한다.
14. Close, destructor, finalizer와 submit이 같은 native frame을 두 번 해제하지 않는다.
15. Node의 direct receive, callback, request completion, SUB receive와 multipart part가
    모두 JS-owned `Buffer`를 사용한다.
16. Node STREAM body의 기본값은 `Native`이며 `Managed`로 선택하면 같은 payload와
    ownership을 제공한다. Packet handler 등록 뒤 option 변경은 실패한다.
17. Direct receive 한 번은 record 하나만 소비하며 다음 record를 binding 내부에 미리
    보관하지 않는다.
18. Multipart send는 모든 part를 준비한 뒤 Core whole-message API를 record당 한 번 호출한다.
    성공, HWM, timeout과 실패에서 모든 part는 같은 소비 규칙을 따른다.
19. `Move`(소유권 이전) 뒤 대상은 원본의 payload를 소유하고 **원본은 empty** 상태가 되어
    재사용/close가 안전하며(no-op), refcount는 증가하지 않는다. 대상의 이전 내용은 닫힌다.
20. `Clone`(deep copy)으로 만든 사본은 원본과 storage를 공유하지 않는다 — 사본을 수정해도
    원본 payload가 바뀌지 않고, 한쪽 close가 다른 쪽에 영향을 주지 않는다.

Batch를 제공하는 binding은 다음도 검증한다.

21. Receive batch는 쌓인 record가 최대 수보다 적으면 쌓인 만큼 수신 순서대로 반환하고 데이터
    없음으로 멈춘다. 더 많으면 최대 수만 반환하고, 나머지는 다음 receive가 그대로 받는다.
22. Send batch의 모든 record가 수락되면 수락 수가 입력 수와 같고 받는 쪽 순서가 입력 순서와 같다.
23. Send batch가 k번째 record에서 backpressure로 멈추면 수락 수는 k이고, k번째부터 끝까지의
    `Message`가 `unsubmitted`로 owned 상태로 돌아와 그대로 다시 제출할 수 있다. 받는 쪽에는 앞쪽
    k개만 도착하고, 수락된 record의 `Message`는 consumed다.
24. Send batch의 validation이 실패하면 Core 호출이 0회이고 입력 상태가 일반 send 규칙과 같다.
25. Receive batch로 받은 record를 그대로 send batch에 넘기는 relay가 일반 receive·send와 같은
    bytes를 보낸다.

Contract test는 public 동작과 ownership을 검증한다. 내부 최적화의 채택 여부는 별도
microbenchmark가 아니라 위에서 정한 기존 perf 비교 결과로 판정한다. Native
allocation/copy 계측과 source-level boundary test는 원인을 확인하는 진단 자료로만
사용한다.

## 현재 구현과의 gap

이 절은 목표 계약이 아니라 2026-08-12 기준 구현 상태를 기록한다. 구현이 바뀌면 이 표를
같이 갱신한다.

| Binding | 현재 구현 | 목표 계약과의 gap |
|---|---|---|
| C | `zlink_msg_t`와 Core `*_part` API를 직접 사용한다. | 기준 구현이다. Whole-message ownership을 wrapper binding test의 기준으로 사용해야 한다. |
| C++ | `message_t`가 native frame을 소유한다. Direct rvalue send는 frame을 move하지만 기본 builder helper는 각 part에 `zlink_msg_copy()`로 temporary native view를 만들어 모든 결과에서 원본을 보존한다. 이 copy는 작은 inline payload는 값으로 복사하고 큰 payload는 refcount storage를 공유한다. 일부 move 경로는 실패한 native part를 원본에 복원한다. | 기본 builder의 ownership을 Core consume 규칙과 맞춰야 한다. Temporary init/copy/close 제거의 성능 효과는 기존 perf에서 확인한 뒤 구현 방식을 선택해야 한다. |
| .NET | `Message`가 `ZlinkMsg`를 소유한다. `AsReadOnlySpan()`과 `AsSpan()`은 native payload view를 반환하고 `ToArray()`와 `AsReadOnlyMemory()`만 호출 시점에 복사한다. Routed single-part receive는 `[ThreadStatic]` wrapper pool을 사용한다. Multipart send는 전체 native frame을 먼저 준비한 뒤 Core part API를 직접 호출한다. | Receive eager managed copy는 256 B 이상과 큰 payload에서 성능이 하락하여 채택하지 않았다. Native payload의 size와 address 조회를 줄이는 최적화를 기존 perf로 검토해야 한다. whole-message 실패의 소비 규칙과 multipart ownership 이전도 목표 계약에 맞춰야 한다. |
| Java | `Message`가 FFM native frame을 소유한다. Routed receive는 owner `Received`가 part reference를 제거한 뒤 `ThreadLocal` bounded pool에 public wrapper를 반환한다. Public `Message.close()`처럼 owner alias가 남을 수 있는 종료와 receive 실패 경로는 wrapper를 pool에 반환하지 않는다. Single-part와 multipart send는 Core part API를 직접 호출한다. | Wrapper 반환 뒤 reference 사용 금지는 정식 공통 정책과 Java exact interface에 반영했다. Core가 실패에서 소비한 frame의 상태도 목표 계약에 맞춰야 한다. |
| Node | Direct receive, routed receive, SUB, request completion과 multipart는 JS-owned `Buffer`로 `Message`를 만든다. STREAM callback header도 JS-owned `Buffer`를 사용한다. STREAM callback body는 `packetBodyMaterialization`으로 `Native`와 `Managed`를 선택하며 기본값은 `Native`다. Receive는 한 번에 record 하나만 가져오고 deterministic cleanup이 끝난 public wrapper를 최대 64개까지 재사용한다. Multipart send는 private addon이 모든 part를 먼저 준비한 뒤 Core part API를 반복하고, STREAM은 하나로 materialize한 payload를 `FINAL`로 제출한다. | Core는 STREAM backpressure의 native frame 소비를 검증하지만 Node public wrapper와 staging의 ownership을 확인하는 contract test는 아직 없다. Wrapper 반환 뒤 접근 금지도 나머지 contract test에 맞춰야 한다. Node managed receive와 STREAM 두 방식의 기존 perf A/B 결과를 계속 기록한다. |
| Go | `Message`가 native frame을 소유한다. 기본 `Message(...)`는 submit용 frame을 copy하여 실패 시 원본을 보존하고 성공 시 원본을 닫아 moved 상태로 바꾼다. `MoveMessage(...)`만 처음부터 ownership을 이전한다. | 기본 `Message` send의 추가 copy를 없애고 결과별로 달라지는 원본 상태를 Core 규칙에 맞춰야 한다. 별도 move 선택 없이 기본 경로가 ownership을 이전해야 한다. |
| Rust | `Message`가 inline native frame을 소유하고 builder가 값을 받아 submit에서 Core로 전달한다. 일반 socket의 submit 뒤에는 builder part를 drop한다. STREAM backpressure에서도 결과를 판정하기 전에 part를 drop한다. | 일반 socket 구조는 목표에 가깝다. STREAM backpressure 재제출에는 호출 전 staging record가 필요하다. Multipart cleanup 범위도 contract test로 고정해야 한다. |
| Python | `Message`가 native frame을 소유하지만 send materializer가 `_clone_native_msg()`로 part를 복제하여 caller 원본을 보존한다. 일부 receive data view는 native storage 수명 문제를 피하기 위해 Python-owned bytes snapshot을 만든다. | 기본 send ownership을 Core 규칙과 맞춰야 한다. Receive snapshot과 native view 중 어느 쪽을 유지할지는 기존 perf와 실제 public lifecycle을 함께 비교해 결정한다. |

현재 정식 공통 정책인 [바인딩 API 정책](README.ko.md)은 일반 `message(...)` builder가
원본을 보존하고 별도 move 경로만 consume하도록 정의한다. 또한 closed 또는 moved-from
객체의 payload 접근 결과를 언어 관례에 맡기고, 한 번 submit한 builder의 재사용을
금지한다. 반환된 public `Message` wrapper reference의 반복 cleanup과 identity 기반 사용은
금지하도록 개정했다. 현재 builder 공통 계약에는 submit하지 않은 operation을 명시적으로
종료하는 동작도 없다.

이 초안은 기본 builder가 입력을 held 상태로 바꾸고 consumed 또는 closed 객체의 접근
오류를 공통으로 강제한다. STREAM backpressure에서는 staging record로 재제출하며, held part를 정리하는
deterministic builder 종료 동작도 요구한다. Builder ownership 전환을 구현하기 전에는 해당 정책과 언어별 exact interface를
함께 개정해야 한다.
