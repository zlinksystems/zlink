# 네트워크 동기화

[스펙 목차](../server/README.ko.md)

네트워크 동기화는 서버가 권위를 갖는 실시간 매치에서 여러 client의 화면을 같은 매치 시간에 맞추는 플러그인의 계약이다. 서버 플러그인과 client connector 플러그인이 짝을 이룬다. 두 플러그인 사이의 wire 정의는 [wire v1](../../../../../../plugins/network-sync/protocol/README.md)이 소유한다.

| 문서 | 범위 |
|---|---|
| [01. 범위와 구성](01-scope-and-architecture.ko.md) | 정하는 것과 정하지 않는 것, 구성 |
| [02. 시간 동기화](02-time-synchronization.ko.md) | RTT 측정, 표본 규칙, 지연과 지터 추정 |
| [03. 타임라인 앵커](03-timeline-anchor.ko.md) | 기준점 필드, epoch, 서버 틱 추정 |
| [04. 틱 루프](04-tick-loop.ko.md) | 틱 번호, 깨어남, 실행 예산, Spot 등록 |
| [05. 입력과 스냅샷](05-input-and-snapshot.ko.md) | 입력 수용 순서, 틱 입력 정하기, 스냅샷 |
| [06. 예측과 롤백](06-prediction-and-rollback.ko.md) | 입력 목표 틱, 틱 속도 조절, 보간, 예측과 되감기 |
| [07. 지연 보상](07-lag-compensation.ko.md) | 화면 시점 검증, 실패 정책, 과거 상태 기록 |
| [08. 재접속](08-reconnect.ko.md) | 끊김, 다시 붙을 때, 행동 번호 이어받기 |
| [09. 과부하와 늦은 행동](09-overload-and-late-actions.ko.md) | 재동기화, 늦은 일회성 행동 정책, 지표 |
| [10. 기법과 적용 범위](10-techniques-and-coverage.ko.md) | 기법별 채택·제외·필수·보류, 구현 위치와 상태, 시작 조건, 아래층·위층 |
| [11. 공개 인터페이스](11-public-interface.ko.md) | 서버 게임 계약·Spot·옵션·callback, session 연결, client 공개 표면, 선택 인터페이스(델타·관심 영역)의 시그니처·호출 시점·오류와 최소 사용 예시 |
| [12. 델타 스냅샷](12-delta-snapshot.ko.md) | 바뀐 상태만 보내는 델타의 기준·선택·wire·복구(제안) |
| [13. 관심 영역](13-area-of-interest.ko.md) | 수신자마다 다른 상태를 보내는 관심 영역(제안) |

## 사용하는 전송

현재 네트워크 동기화는 [Stream Connector](../stream-connector/README.ko.md)의 STREAM 위에서 동작한다.
