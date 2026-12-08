[English](./framework-dotnet-0.35.0.md) | [한국어](./framework-dotnet-0.35.0.ko.md)

# ZLink .NET Framework 0.35.0 릴리스 노트

Framework 0.35.0은 .NET binding 1.27.0과 Core 1.27.0을 사용합니다.

## 호환성 변경

- Location Store가 ID별 generation counter와 capacity counter를 쓰는 v12 형식을 사용합니다. Provider SPI에 `ZLinkStoreCondition.SumAtMost`, `ZLinkStoreMutation.Add`, `ZLinkStoreWriteResult.Corrupt`가 추가됩니다. 시작할 때 v11 데이터를 v12로 변환하며, 변환 batch가 충돌하거나 응답을 잃으면 옛 record와 대상 counter key를 다시 읽어 끝내거나, 다시 시도하거나, 시작 설정 오류로 멈춥니다. (#4522, #5548, #5737)
- Aggregate Location record는 공용 §8.3 저장 형식을 사용합니다. Store 전환은 0.34.x가 남긴 v11 aggregate를 읽어 종결한 뒤 해당 root를 제거합니다. (#5354, #6355)
- 단독 Actor relocation은 옛 `ZLAP` wrapper 대신 target authority를 씁니다. 여러 participant relocation은 participant record를 seal한 source bytes 그대로 두고 aggregate commit만 owner 위치 값을 target으로 바꿉니다. 옛 `ZLAR`/`ZLAP` 입력은 읽고 현재 형식으로 씁니다. (#5354, #6314, #6323)
- Actor saved work는 private `application/x-zlink-actor-frame-v1` frame 대신 공용 `ZLinkFrameworkMultipart` payload(`application/x-zlink-multipart`)를 사용합니다. 새 reader는 이전 .NET frame과 Node.js JSON 형식을 읽지만, 이전 reader는 새 payload를 읽지 못합니다. (#4789, #6457)
- relocation data chunk의 encoded 크기 상한이 `64 MiB + 23 bytes`(67,108,887)가 됩니다. 이전에는 64 MiB를 채운 chunk를 decoder가 `limit`으로 거절했습니다. (#5040, #5466)
- STREAM 로그인 admission 설정 5개 `AdmissionQueueEnabled`, `AdmissionQueueKey`, `AdmissionQueuePreviousKey`, `AdmissionGlobalLimit`, `AdmissionQueueMeshName`이 추가됩니다. connector에는 요청 packet 이름, Actor ID(있을 때), 재시도 지연을 담은 `ZlinkStreamAdmissionWaiting` event가 추가됩니다. (#4546, #5566, #5937)

## 동작 변경

- STREAM node에서 TLS/WSS 대체 경로의 UDP 접속 토큰 검증을 선택적으로 켤 수 있습니다. 현재 키를 지정해 `ConnectTokenVerification`을 설정하고 검증을 활성화합니다. `IZLinkSessionContext.ConnectTokens.TryVerify`가 토큰을 검증하며, 인증 성공 후 Actor bind가 끝나야 토큰을 소비합니다. 기본값은 비활성화입니다. registry는 발급 시계와 netcode 만료 시계의 1초 차이를 허용하므로, 관측 수명 61초인 토큰은 수락하고 62초는 거절합니다. (#3816, #6530)
- STREAM 로그인 admission이 node별 동시 인증 수를 제한합니다(기본 effective core × 8). 가득 차면 서버가 handler 실행 전에 재시도 지연을 담은 `unavailable` 오류를 돌려주고, connector가 그 지연 뒤 `MaxAdmissionWait` 안에서 같은 요청을 다시 보냅니다. 2단계는 node 예산과 전역 한도를 갖는 대기열 Instance Spot `$zlink.AdmissionQueue`를 더합니다. (#4546, #5566, #5937)
- 서버 STREAM heartbeat가 node 전체 sweep 대신 세션마다 one-shot timer 하나를 씁니다. 첫 ping은 연결 시각에 interval을 더한 시점에 보내고, 무수신 기한은 연결 시각과 마지막 inbound 중 늦은 쪽부터 잽니다. (#5315, #5494)
- STREAM reader가 받은 frame을 반영한 뒤 무수신·idle 만료를 확정하며, application permit을 기다리는 동안에는 이 기한을 판정하지 않고 permit을 받은 시각부터 다시 잽니다. (#5583, #5637, #5642, #5660)
- STREAM 세션 생성 실패는 그 연결에서 한 번 종결하고, runtime logger와 message flow로 보고하며, 그 연결만 닫습니다. (#5394, #5574)
- 같은 process에서 owner lease를 다시 claim한 뒤, host는 새 owner descriptor를 게시한 다음에야 새 작업을 받습니다. (#3877, #5565)
- relocation 진행을 `aggregate.relocation`에 기록하며, 재시작 뒤 durable payload로 진행 중이던 relocation을 이어받던 복구를 없앱니다. (#5353, #5427)
- authority가 없는 Actor로의 session bind는 `Unavailable` 대신 `NotFound`를 돌려줍니다. (#5403, #5453)
- 재배치가 꺼진 Actor의 교차 node Actor Join은 원격 요청 전에 source에서 `Rejected`로 끝납니다. (#5593, #5613)
- 로컬 session Actor SEND relay는 handler 완료가 아니라 Actor mailbox가 메시지를 수락할 때 끝납니다. 봉인된 Actor mailbox의 거부는 `NotFound` 대신 `Rejected`입니다. (#5833, #5983, #6325)
- Join completion callback이 실패하면 Actor를 봉인하고, 늦게 온 일반 메시지는 같은 node와 다른 node에서 모두 `Unavailable`로 거절합니다. 이전에는 handler가 실행되고 정상 reply가 나갈 수 있었습니다. (#5788, #5829, #5857)
- Join commit 뒤 target `OnJoinedActor`가 예외를 던져도 Join 결과는 `Accepted`로 유지되며, 예외는 flow diagnostics와 처리되지 않은 callback 오류로 보고합니다. (#5040, #6391)
- 이전 owner에 도착한 Ready Instance Spot one-way는 command 55 `instanceSpotFollow`로 새 owner에게 Message Follow합니다. (#5452, #5782, #6221)
- Instance Spot send는 `Creating` Spot을 시간 상한 없이 기다리고, request는 자기 deadline을 유지하며 그 deadline을 첫 authority 읽기부터 적용합니다. (#4546, #6273, #6322, #6379)
- Actor 생성 caller는 deadline에 `DeadlineExceeded`로 끝나며 Store 응답을 기다리지 않습니다. caller deadline이 이미 지난 Actor 생성은 target으로 넘기지 않습니다. (#6065, #6280, #6324)
- command 42 relocation seal 요청은 한 번만 제출하며, seal 대기 기한까지 command 43이 오지 않으면 command 42를 다시 보내지 않고 relocation이 실패합니다. (#5996, #6435)
- 원격 Actor destroy는 admitted owner에게 one-way command 27로 한 번 보냅니다. Actor destroy는 `Closing`을 먼저 게시하므로, 종료 중에는 `GetOrCreate`와 `Find`가 §6.8을 따릅니다. (#4397, #5697, #5731)
- 공개 Actor·Spot lifecycle 결과는 Store·transport I/O 호출 stack이 아니라 completion dispatcher의 새 turn에서 완료합니다. (#5905, #5948)
- 닫힌 Message를 Framework application ingress에 넘기면 빈 payload로 복사하지 않고 `ObjectDisposedException`으로 거절합니다. (#5971, #6240)
- 진행 중인 Close에 합류한 Context Close는 공유 결과나 자기 취소로만 끝나며, Close 등록은 결과가 정해진 뒤에 풀립니다. (#5674, #5947, #5953, #6227)
- User Spot Close는 current owner로 가며, Spot이 이동 중이면 `SpotMoving`으로 거절합니다. 이전에는 `RouteNotConnected`로 거절될 수 있었습니다. (#5675, #5702)
- captured request의 relocation 결과를 request별 Location Store reply row로 기록·전달하며, target은 완료 결과를 전달하기 전에 먼저 저장합니다. (#5040, #5379, #5651, #5766, #6085)
- in-memory Location Store가 Entry Spot ID claim을 더 이상 검사하지 않아 provider와 같아집니다. (#4046, #5470)
- MeshNode 배치와 Entry Spot Join 대상 선택은 기존 discovery 관측을 사용합니다. 후보가 아직 `Preparing`이면 다음 discovery 갱신을 기다리고, 후보가 하나도 없을 때만 Store를 한 번 다시 읽습니다. (#4222, #4789, #4910, #5457, #6504)
- Actor 송신의 `encode_error`와 one-way Spot handler 예외를 typed diagnostics와 함께 flow 로그와 stderr에 기록합니다. telemetry provider 실패의 fallback 기록은 한 줄로 씁니다. (#5522, #5622; #5996, #6230)

## 결함 수정

- 원격 Actor Join의 source-leave 알림 수락에 실패하면 기록 없이 사라지던 것을 runtime 오류로 기록합니다. (#5440, #5474)
- connector disconnect는 끊긴 세션의 pending 요청만 실패시킵니다. (#5433, #5512)
- Location heartbeat가 시각 읽기와 타이머 등록 사이에 시계가 전진해도 예정 시각보다 늦게 돌지 않습니다. (#5448, #5532)
- Actor Join은 이전 relocation 정리가 끝나기를 기다린 뒤 시작합니다. (#5373, #5557)
- 끝난 owner의 해제는 다음 incarnation을 만들 node의 descriptor 정책으로 판정하므로, 요청 node에 factory가 없어도 원격 `GetOrCreate`가 `Unavailable`에 갇히지 않습니다. (#5400, #5570)
- SpotWide relocation 뒤 `FindAsync`가 target의 dispatch 준비 상태로 Spot을 투영하며, Store commit 뒤 dispatch가 열리기 전에 도착한 요청은 거절하지 않고 수락합니다. (#5556, #5576, #5602, #5615)
- 준비가 정지로 끝난 Spot은 생성 rollback하지 않고 정지 close가 정리합니다. (#5620, #5650)
- 자동 연결은 이미 선택된 route나 manual intent가 있는 상대에 두 번째 connection intent를 만들지 않습니다. (#5439, #5607)
- 재조정 호출이 중단된 relocation target attempt를 다시 이어받지 않아, target 종료가 멈추던 문제가 사라집니다. (#5609, #5661)
- generation 종료는 transport를 닫기 전에 수락한 discard 정리를 기다리고, drain 뒤 확정된 discard는 닫힌 transport를 정상 terminal로 처리하며, Spot discard의 대기 route는 local에서 해제합니다. (#5655, #5670, #5717, #5741)
- application metadata 크기를 envelope와 packed frame 경로 모두 field 13 합 하나로 판정합니다. (#4752, #5692)
- 선택 route의 application 수신은 상대 ADMIT가 아니라 local admission만 요구합니다. (#5431, #5716)
- Node에서 .NET으로 가는 Entry Spot Join이 target fence를 node descriptor로 검사하며, 더 이상 `InvalidState(111)`을 돌려주지 않습니다. (#4789, #6437)
- owner lease가 만료된 Actor `Closing`에는 release wait을 걸지 않습니다. (#4397, #5836)
- prepared aggregate가 있어도 Restore deadline의 source `Preserve`가 거절되지 않고 target `NewOwner`와 경쟁합니다. (#5797, #5847)
- relocation 중 받은 Instance Spot 메시지를 `instanceSpotActivation` record로 실어 target에서 replay하며, `Relocating` peer도 direct 전송 대상으로 둡니다. (#5739, #5770, #6388)
- relocation staging이 committed target fence를 담은 Instance Spot Follow를 수락합니다. (#5846, #5874)
- source가 이동 대상 목록과 진행 정보를 authority에 쓰고, 진행 정보를 지운 쪽이 목록을 정리합니다. (#5354, #5739, #6385)
- stop deadline에 미정인 relocation unit은 Store를 다시 부르지 않고 그 Join caller는 `Unavailable`을 받으며, 수락만 되고 claim되지 않은 Actor handoff는 shutdown drain에서 버립니다. (#5797, #5914, #6023, #6220)
- 강제 정지는 수락한 Actor·Spot target attempt의 정리를 관찰한 뒤 `ForceStopped`를 반환합니다. (#6029, #6340, #6354)
- 확정된 target commit이 unit의 결과이며 source 정리는 보고만 합니다. (#6029, #6236)
- 불확정 aggregate Store 단계의 내부 기한 만료는 취소 예외가 새지 않고 원인을 보존한 `Unavailable`로 끝납니다. (#6029, #6093)
- serial execution queue가 close 등록 뒤에 completion을 공개하므로, close가 queue에 들어가기 전에 drain이 끝나지 않습니다. (#6029, #6183)
- startup claim cleanup은 provider 원본 Task를 Stop deadline까지 기다리고, 자기 claim으로 확인되면 해제합니다. (#5950, #6196)
- Actor Join을 host shutdown deadline으로 제한하고, Spot closing terminal은 한 번만 판정합니다. (#5996, #6182)
- STREAM 진단과 처리 경로 로그를 process telemetry worker로 보내므로, logging provider가 막혀도 heartbeat pong과 세션 종료 frame이 늦어지지 않습니다. (#5996, #6103, #6459)
- 단독 Actor commit은 source authority payload를 hash하고, 단독 `NewOwner` commit은 target의 남은 수용 공간을 확인하며, aggregate·`NewOwner` commit은 Store version, target owner lease, 수용 공간만 확인합니다. (#5354, #6253, #6289, #6344)
- InMemory 수용 공간 record는 lifecycle이 바뀌어도 Mesh 이름과 RID마다 하나만 둡니다. (#5354, #6309)
- 같은 target의 새 attempt는 대표 authority record의 조건부 쓰기 한 번으로 받습니다. (#5354, #6365)
- aggregate commit은 owner 위치가 target과 다른 preserve participant를 aggregate를 일부만 갱신하지 않고 `DataLost`로 거절합니다. (#5354, #6423)
- 수락한 UserSpot·Actor 생성 operation은 callback 시작 전에 deadline이 지나도 callback을 실행합니다. (#5961, #6311)
- Location 복구 기록 제거와 admission 개방을 함께 게시하므로, 둘 사이에 수락된 Actor 작업이 `OwnershipLost`로 거절되지 않습니다. (#5322, #6518)
- relocation 뒤 source 정리가 command 29 완료를 기다리지 않으며, 통지는 source registry가 소유합니다. (#4789, #6472)
- owner lease admission이 아직 열리지 않아 거절하는 경우를 기한 만료로 표시하지 않습니다. (#5970, #6042)

## 성능 개선

- 서버 STREAM heartbeat가 tick마다 node 전체를 훑지 않고 세션마다 timer를 쓰므로, tick당 비용이 세션 수에 비례하지 않고 ping이 같은 tick에 몰리지도 않습니다. (#5315, #5494)
- connector가 요청 frame 버퍼를 pool로 재사용하며, 측정한 경우 요청 1,000회의 할당이 35.1 MB에서 2.6 MB로 줄었습니다. (#4546, #5566)
- 수용 공간 판정을 Store의 `SumAtMost` 조건으로 처리해, 공유 capacity record의 compare-and-set 재시도를 없앴습니다. (#4522, #5548)

## 알려진 한계

- 1 Mbps에서 64 KiB 신뢰성 block을 전송한 측정에서, 패킷 손실률 5%는 재전송 간격 200~250 ms 전반에 걸쳐 이론값 2.097152초 대비 receipt-only 완료 시간의 중앙값 1.633~1.656배였습니다. 1.5배 목표를 넘었습니다. (#3816)
- 같은 접속 토큰을 UDP 경로와 TLS/WSS 대체 경로에서 교차해 재사용하는 것은 스펙의 알려진 한계입니다. .NET registry는 TLS/WSS 경로의 토큰 재사용만 판정합니다. (#3816, #6530)
- UDP 접속 토큰 검증(`ConnectTokenVerification`)은 기본값이 비활성화(`Enabled` 꺼짐)입니다. (#3816, #6530)
- NetworkSync는 선택 기능이며 `fps-entry-lobby` 기본 프로필은 이를 쓰지 않습니다. (#3774, #5783)
- iOS 실기기(연결·장시간·suspend/resume·종료 중 닫기)와 Unity IL2CPP `__Internal` 링크는 알려진 한계로 "실기기 미검증"입니다. iOS 시뮬레이터 시험은 통과했습니다(run 47225201648). (#3816)

## 설치

```xml
<PackageReference Include="Zlink.Framework" Version="0.35.0" />
<PackageReference Include="Zlink.HttpClient" Version="0.35.0" />
```

릴리스 태그는 [`framework-dotnet/v0.35.0`](https://github.com/zlink-systems/zlink/releases/tag/framework-dotnet%2Fv0.35.0)입니다.
