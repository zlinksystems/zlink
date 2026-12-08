[English](./framework-cpp-0.35.0.md) | [한국어](./framework-cpp-0.35.0.ko.md)

# ZLink C++ Framework 0.35.0 릴리스 노트

Framework 0.35.0은 C++ binding 1.27.0과 Core 1.27.0을 사용합니다.

## 호환성 변경

- C++ Location Store가 v12 형식으로 옮겨 갑니다. Actor별 owner·object generation counter 행과 노드·차원별 active/pending 수용 공간 counter 행을 씁니다. 기존 v11 행은 시작할 때 한 번 변환하며, 그 뒤에는 v12 형식 표지를 읽습니다. (#4522, #5867)
- Location Store SPI에 수용 공간 counter 연산 `SumAtMost`, `Add`, `Corrupt`를 더했습니다. in-memory·Redis·etcd provider가 같은 의미로 처리합니다. (#4522, #5524)
- `logging_builder_t::captured_records()`는 const 참조 대신 `std::vector<log_record_t>` 사본을 값으로 반환하며 더 이상 `noexcept`가 아닙니다. C++ binding ABI가 바뀌므로 애플리케이션을 다시 빌드해야 합니다. (#5994, #6202)
- relocation 결과를 completion blob 대신 request별 reply row로 Location Store에 기록합니다. (#5379, #6082)
- SpotWide aggregate relocation은 공용 봉인 이동 대상 목록과 authority row의 `aggregate` marker·`visibleStoreVersion`을 사용하며, C++ 전용 lock row와 commit page는 없앴습니다. (#4718, #5728)
- relocation chunk의 encoded 상한 `relocationChunkEnvelopeBytes`를 64 MiB + 23 bytes(67,108,887)로 맞춰, 64 MiB를 꽉 채운 chunk가 `limit`으로 거부되지 않습니다. (#5040, #5466)
- 독립 Actor relocation commit은 source authority payload를 해시하고, target은 한 항목짜리 inventory를 다시 만들어 digest를 비교합니다. (#5354, #6253, #4789, #6090)

## 동작 변경

- STREAM 로그인 입장은 node당 동시 인증 수를 제한하며, 거절된 connector는 서버가 알린 재시도 지연 뒤 같은 요청을 다시 보냅니다. Object Server는 로그인 대기열(`$zlink.AdmissionQueue`)을 추가하고 connector가 여기에 들어가 기다립니다. (#4546, #5582, #5907)
- 같은 process에서 owner lease를 다시 claim한 뒤에는 새 descriptor 재게시를 확인한 다음에 새 작업을 받습니다. (#3877, #5565)
- 재배치가 꺼진 Actor의 교차 노드 Join은 원격 요청 전에 source에서 `Rejected`로 끝납니다. (#5593, #5624)
- Instance Spot 호출은 살아 있는 `Creating` attempt를 기다립니다. (#4546, #6361)
- Join preparation은 target의 기본 request timeout 뒤에 만료됩니다. (#4789, #6353)
- 로컬 activation이 해제된 Spot Context나 node에서 분리된 Spot의 Close는 진행 중인 Close에 합류합니다. (#5947, #6212; #6031, #6370)
- in-memory Location Store는 Entry Spot ID claim을 검사하지 않습니다. 유일성은 다른 provider와 같이 UUID v4 발급과 예약 형식 거부로 보장합니다. (#4046, #5470)
- Actor destroy는 `Closing`을 게시합니다. `Find`와 `GetOrCreate`는 destroy 중인 Actor를 더 이상 반환하지 않고, 두 번째 destroy는 진행 중인 destroy에 합류하며, 원격 destroy는 authority를 직접 지우지 않고 owner를 거칩니다. (#4397, #5722)
- 이동한 Ready Instance Spot으로 가는 one-way가 이전 owner에 도착하면 command 55 `instanceSpotFollow`로 새 owner에게 Message Follow합니다. (#5452, #5782, #6221)
- seal 대기 기한까지 command 43이 오지 않으면 C++ relocation은 이미 seal된 참가자에게 command 44를 보내 seal 상태로 남기지 않습니다. (#5996, #6436)
- application metadata 1,024-byte 한도는 송신·수신 모두 ChannelHeader field 13 크기 하나로 판정합니다. (#4752, #5726)
- RID 설정 없이 시작한 RouteMesh는 startup에서 `<prefix>-<lowercase UUID v4>`를 고르며, prefix가 없으면 MeshName을 씁니다. (#5676, #5856)
- commit 뒤 target의 `OnJoinedActor` callback이 예외를 던져도 Actor Join 결과는 `Accepted`이며, Join finalize는 commit 뒤에 callback을 실행합니다. (#5040, #6396, #6419)
- 닫힌 raw `Message`는 dispatch 전에 Actor `create`·`get_or_create` 입력에서 표준 argument 오류로 거절합니다. (#5971, #6249)
- authority가 없는 ActorRef로의 session bind는 `NotFound`로 보고합니다. (#5403, #5453)
- MeshNode placement는 기존 discovery 관측에서 target을 고르고, 후보가 없을 때만 Store를 한 번 다시 읽으며 요청마다 다시 읽지 않습니다. (#4222, #4910, #5457)
- Actor 생성은 caller 기한에 끝나며, 기한 뒤에는 원격 생성을 target으로 넘기지 않습니다. 만료 때 Store abort를 기다리지 않습니다. (#6065, #6386, #6404, #6411)
- Join completion이 실패한 Actor에 늦게 온 일반 message는 즉시 `Unavailable`로 거절하고 send는 drop합니다. (#5788, #5843, #5978)
- STREAM reader가 application permit을 기다리는 동안 무수신·idle 기한을 판정하지 않고, permit을 받은 시각부터 다시 잽니다. 서버 ping은 계속합니다. (#5583, #5635)
- `use_async`에서는 overflow 정책에 따라 앱 로그를 worker에서 기록하며, Framework 진단과 Host 종료 상태는 process telemetry worker로 기록합니다. (#5994, #6367, #6202; #5957, #6200)
- Actor payload encode 실패와 Spot handler 실패를 message flow의 dispatch 오류로 기록하며, typed JSON 오류에 message 이름과 field 경로를 붙입니다. (#5522, #5819)
- 수락한 local Spot·Actor send를 queue·owner·lane 종료로 publish하지 못하면 dispatch 오류(`shutdown`·`drop`)를 한 번 기록합니다. (#5833, #6363)
- `stream_t::close()`는 연결 종료와 closed metric 기록 뒤에 완료합니다. session callback turn 안의 `close()`는 그대로 즉시 반환합니다. (#5996, #6405)
- STREAM 세션 생성 실패는 그 연결의 admission에서 한 번 종결하고, error로 기록하며, 원인이 된 message flow를 `session_creation_failed`로 끝냅니다. (#5394, #5574)

## 결함 수정

- relocation이 source의 `Preparing`과 target의 `Prepared`를 Location authority에 기록하며, `Preparing` 기록에 실패하면 source는 application capture를 시작하지 않습니다. (#4761, #5467)
- 끝난 owner의 release는 다음 incarnation을 만들 node의 descriptor policy로 판정합니다. (#5553, #5594)
- relocation target은 commit된 owner generation의 요청을 dispatch 개방 전에 `stale_generation`으로 거절하지 않고 받습니다. (#5576, #5646)
- 끝난 route에서 이미 받은 application record는 그 route의 admitted generation으로 전달하고, 수신 측은 현재 route에서 admit한 peer의 record를 처리합니다. (#5431, #5634; #5662, #5707)
- STREAM 무수신·idle 만료는 reader가 수신 회전 뒤 확정하며, 평문 TCP reader는 이미 도착한 frame을 반영하기 전에 연결을 만료하지 않습니다. (#5637, #5668; #5855, #6099)
- STREAM(WS·TLS) 세션이 끝나지 않는 callback 뒤에서 Host 종료가 멈추지 않도록, 세션 대기와 worker join이 Host 종료 deadline을 따릅니다. (#5518, #5545)
- cancel이나 같은 이름 재등록으로 은퇴한 Spot timer를 timer 목록에서 지웁니다. (#5477, #5544)
- Location runtime 정지는 한 번만 수행하며, 시작하지 않은 Location runtime의 소멸자와 move·quiescence 완료가 닫힌 completion dispatcher를 빌려 프로세스가 종료되던 경로를 없앴습니다. (#5506, #5559; #5535, #5616; #5648, #5705)
- Stream Connector의 `wait_for` 조건 함수 안에서 호출한 동기 `close()`가 자기 strand를 기다리며 막히지 않고 반환합니다. (#5432, #5639)
- 주소 없는 ClientServer client·Fanout subscriber 때문에 host `Relocate`가 `Blocked/ManualTopologyUnsupported`로 끝나지 않습니다. (#5663, #5718)
- STREAM·HTTP listener 목록은 시작 rollback과 종료 worker가 한 경계에서 기록합니다. (#5684, #5778, #5848)
- Windows에서 Stream listener는 더 이상 `SO_REUSEADDR`를 설정하지 않아, 이미 사용 중인 포트에 bind하면 실패합니다. (#6065, #6155)
- Spot node drain과 host stop은 deferred Join barrier를 포함한 Actor Join delivery 작업이 끝난 뒤에 Spot 자원을 놓습니다. (#3940, #5756; #5278, #6109)
- preparation terminal을 lifecycle barrier 뒤에 내보내, 시작 실패 뒤 종료가 늦은 drain을 앞지르지 않습니다. (#5860, #5884)
- host relocation이 Instance Spot을 실행 inventory에 넣어 옮기며, stale route 뒤 재전달되는 Instance Spot request는 operation ID와 deadline을 유지합니다. (#5690, #6078; #5739, #6446)
- relocation은 Instance Spot 메시지를 함께 옮겨 target에서 다시 전달하고, relocation 중 요청의 응답은 원래 호출자에게 완료되며, seal된 Instance Spot의 Ready command 39 입력은 일반 Spot 수신 보류에 합류합니다. seal 뒤에 도착한 Ready Instance Spot 요청은 한 번 `Unavailable`로 응답하고, 같은 operation ID로 다시 보내면 target에서 성공합니다. (#5739, #6351, #6397, #6403, #6409)
- 원격 Entry Spot Join은 Actor ID를 전달해 이전 source 정리를 기다리고 (#4789, #6090; #5373, #5557), Entry Spot target 선택은 대체 대상이 Serving이지만 아직 admit되지 않았을 때 MeshNode §5.2의 대기와 재조회를 따릅니다. (#4789, #6500)
- 정지 기한에 authority가 미정인 deferred 원격 Join은 `Unavailable`로 끝나고 `Accepted` completion에는 원래 OperationId를 담습니다. 클레임되지 않은 Accepted Actor Join은 host 종료 봉인에서 폐기합니다. (#5797, #5844, #6050, #6205, #6233, #6399)
- prepared aggregate에 묶인 source 행에서도 Restore 기한에 제출한 `Preserve`가 target `NewOwner`와 경쟁하며, Actor 복원은 Message Follow 캐시만 남은 대상의 설치를 거절하지 않습니다. (#5797, #6105, #6467)
- aggregate commit은 live target descriptor 대신 target owner lease를 확인하며, InMemory 수용 공간 기록은 Mesh 이름과 RID별로 둡니다. (#5354, #6338, #6298)
- relocation은 seal 기록에 source owner location을 유지하고 같은 target에 대한 다음 시도를 받습니다. (#5354, #6466)
- target은 새 relocation writer가 기록한 committed authority를 채택하고, v11 committed aggregate는 relocation 필드를 유지합니다. (#5354, #6410, #6424)
- C++ 시작은 예전 Java v11 `Aborted` aggregate에서 더 이상 실패하지 않고, 종료된 aggregate 목록은 progress 필드를 지운 뒤 제거하며, direct prepare는 목록을 seal한 뒤 `preparing`을 게시합니다. (#5354, #6433, #6434, #6438)
- 내부 발신자(route origin·message follow)가 발신 Spot ID 이름의 Spot object를 만들지 않습니다. (#4522, #6383)
- 수신 role이 상태 변경 전에 시작한 관리 계산의 기한까지 잠들지 않습니다. (#4397, #6389)
- Conan으로 빌드한 C++ Framework는 Conan이 고른 protoc을 쓰며, Redis Location Store 대상은 prebuilt archive에서도 공용 helper로 Boost 헤더를 찾습니다. (#5414, #5443; #5597, #5610)
- 설치 가능한 계측 빌드를 거절하는 검사를 의존성 내려받기 전에 합니다. (#5804)

## 성능 개선

- 서버 STREAM heartbeat는 매 tick 노드 전체를 훑는 대신 세션마다 one-shot timer 하나를 쓰며, 연결 시각을 위상으로 삼습니다. (#5315, #5494)
- Redis Location script를 `EVALSHA`로 실행하고 `NOSCRIPT`일 때만 `EVAL`로 대체합니다. (#5458, #5564)
- stream connector 요청 경로에서 packet·header·result의 이동·복사를 줄였습니다. (#5845, #6100)

## 알려진 한계

- 1 Mbps에서 64 KiB reliable block 네 개를 전송한 측정(확인 응답 window 1·4)에서, 제품 기본 송신 주기(서버 16 ms·클라이언트 2 ms)로 packet loss 5%는 시드 10개의 중앙 완료 시간이 이론상 기준 2.097152초의 1.53~1.57배였고 목표 1.5배에는 못 미칩니다. 시드에 따라 1.5배를 넘는 경우가 있습니다(최대 1.695). 서버 기본 송신 주기를 줄이면 시험에서는 목표를 넘지만 서버 CPU 비용이 커서 알려진 한계로 둡니다. (#3816, #6533)

## 설치

플랫폼에 맞는 Framework archive를 [GitHub Release](https://github.com/zlink-systems/zlink/releases/tag/framework-cpp%2Fv0.35.0)에서 선택하십시오.

릴리스 태그는 [`framework-cpp/v0.35.0`](https://github.com/zlink-systems/zlink/releases/tag/framework-cpp%2Fv0.35.0)입니다.
