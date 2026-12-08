[English](./framework-node-0.35.0.md) | [한국어](./framework-node-0.35.0.ko.md)

# ZLink Node.js Framework 0.35.0 릴리스 노트

Framework 0.35.0은 Node.js binding 1.27.0과 Core 1.27.0을 사용합니다.

## 호환성 변경

- Actor saved work는 공통 `ZLinkFrameworkMultipart` payload를 사용합니다. Node.js reader는 이전 Node.js JSON과 .NET frame 형식을 읽지만, 이전 reader는 새 payload를 읽지 못하므로 relocation 중에는 Framework 버전을 혼합하지 마십시오. (#4789, #6457)
- Redis Location·Relocation provider는 `operationTimeoutMs`를 생략하면 5,000 ms를 사용합니다. 명시한 값은 그대로 적용합니다. (#5797, #6305)

## 동작 변경

- STREAM login admission은 node별 동시 인증 수를 제한합니다. admission이 가득 차면 서버는 retry delay가 포함된 unavailable error를 반환하고, connector는 `maxAdmissionWait` 안에서 같은 요청을 재시도합니다. 2단계는 서버와 connector의 대기열 동작을 추가합니다. (#4546, #5567, #5963)
- 같은 process에서 owner lease를 다시 얻은 뒤에는 새 owner descriptor를 게시한 다음 일반 작업을 받습니다. (#3877, #5565)
- relocation이 꺼진 Actor를 다른 node에서 Join하면 원격 admission 전에 source가 `Rejected`로 끝냅니다. (#5593, #5612)
- Instance Spot의 one-way send는 `Creating` 상태가 `Ready`가 될 때까지 기다립니다. send에는 activation deadline을 적용하지 않고, request에는 기존 request deadline을 적용합니다. (#4546, #6259)
- 원격 Actor Join preparation은 준비 시작 시점부터 고정 시간 동안 유지되지 않습니다. target이 `Accepted`한 뒤 target의 기본 request timeout이 지나면 만료됩니다. (#4789, #6315)
- `ZLinkSession.close()`를 해당 session의 handler turn 밖에서 호출하면 closed record를 쓴 뒤 완료합니다. 자기 turn 안에서는 turn의 완료를 기다리지 않고 종료를 시작합니다. (#5996, #6296)
- 진행 중인 Spot Close에 합류한 Close는 해당 Close의 결과를 받으며, 결과가 정해진 뒤 등록을 해제합니다. (#5947, #6235)
- In-memory Location Store의 Entry Spot claim은 provider와 같은 교차 kind 결과를 냅니다. 충돌한 claim은 `TypeMismatch`를 반환합니다. (#4046, #5470)

## 결함 수정

- owner commit과 같은 Store compare-and-set에서 aggregate relocation phase를 `committed`로 기록합니다. 새 owner와 `Prepared` phase가 함께 보이지 않습니다. (#4718, #5413)
- SpotWide relocation은 대표 authority 한 곳에 phase 변경을 기록하고, target member는 relocation inventory에 봉인된 version과 비교합니다. (#4718, #5760)
- 종료된 owner를 해제할 때 요청 node의 정책 대신 다음 incarnation을 생성할 node의 descriptor 정책을 사용합니다. (#5553, #5569)
- STREAM session 생성 실패는 해당 연결에서 한 번 종결하고 runtime logger와 message flow에 기록한 뒤 그 연결만 닫습니다. (#5394, #5574)
- Node는 envelope와 packed-frame 경로 모두에서 field 13 값의 합으로 1,024바이트 application metadata 상한을 적용합니다. (#4752, #5685)
- Node는 route가 끝난 뒤 Core가 반환한 application record도 해당 admitted generation의 record이면 전달합니다. (#5431, #5687)
- PerActor User Spot relocation은 바깥 Spot의 application timer를 target으로 옮기지 않습니다. (#5475, #5686)
- Host 종료는 backend를 닫기 전에 진행 중인 Spot discard가 끝나기를 기다립니다. (#5655, #5736)
- relocation 중 받은 Instance Spot 메시지를 activation 작업으로 저장하고 target에서 다시 실행합니다. (#5739, #5777)
- relocation staging은 committed target fence에서 온 Instance Spot Follow command를 받습니다. (#5846, #5924)
- deferred remote Join의 target `Accepted` completion에 원래 Join operation ID를 기록합니다. (#5797, #6013)
- host stop deadline까지 authority가 정해지지 않은 deferred remote Join은 source에서 `Unavailable`로 완료합니다. (#5797, #5976)
- 단독 Actor relocation은 source authority payload를 hash해 commit합니다. Aggregate commit은 owner 위치가 target과 다른 preserve participant를 거절하며 aggregate 일부를 갱신하지 않습니다. (#5354, #6253, #6421)
- Aggregate와 NewOwner commit은 Store version, target owner lease, 수용 공간을 확인하고 preparation 뒤 live target descriptor를 다시 확인하지 않습니다. (#5354, #6344)
- 종료 중 deferred Join의 accepted terminal 결과와 dispatch 진단을 기록한 뒤 telemetry lease를 해제합니다. (#6024, #6091)
- Membership epoch는 같은 owner tenure 안에서만 비교합니다. Node는 epoch 값을 비교하기 전에 tenure가 다른 transfer와 leave 요청을 거절합니다. (#5958, #5964)
- Ready Instance Spot one-way Message Follow는 공통 command 55 protocol 경로를 사용합니다. (#5452, #6221)

## 성능 개선

- Actor Message Follow ID에 process 접두사와 counter를 사용해 메시지마다 난수를 만들지 않습니다. (#4705, #5411)
- service-wire 정수 codec이 `Number`와 `DataView`를 사용합니다. 보고된 Node runtime benchmark는 6.2% 높아졌습니다. (#4705, #5780)
- binding과 route가 바뀌지 않은 bound Session push는 projection을 재사용합니다. (#5447, #5542)
- Redis Location script는 `EVALSHA`를 사용하고 `NOSCRIPT` 응답에만 `EVAL`로 대체해 반복 전송을 줄입니다. (#5458, #5564)
- I/O·relocation 경로의 runtime 진단을 worker로 전달해 stderr sink가 느려도 main event loop를 막지 않습니다. (#5996, #6106)

## 알려진 한계

- 1 Mbps 신뢰 전송에서 64 KiB payload를 네 block으로 나눈 시험은 packet loss 5%일 때 receipt-only 완료 시간이 이론상 기준 2.097152초의 1.633–1.656배였습니다. 재전송 간격은 200–250 ms, seed는 세 가지였습니다. (#3816)

## 설치

```bash
npm install @zlink-systems/framework@0.35.0 @zlink-systems/http-client@0.35.0
```

릴리스 태그는 [`framework-node/v0.35.0`](https://github.com/zlink-systems/zlink/releases/tag/framework-node%2Fv0.35.0)입니다.

`zlink-node-examples` 미러는 이번 릴리스에서 `v0.35.0` 태그 tree가 아니라 `main` 기준입니다. 태그 tree의 튜토리얼 lockfile이 이전 버전을 가리켜(#6571에서 수정) Node 예제 미러는 `main`으로 만들었습니다.
