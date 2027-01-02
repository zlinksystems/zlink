[English](./framework-dotnet-0.37.0.md) | [한국어](./framework-dotnet-0.37.0.ko.md)

# ZLink .NET Framework 0.37.0 릴리스 노트

## 업그레이드

- 서버 사이의 메시지 형식이 protobuf로 바뀌어 0.36.x 이하 서버와는 연결되지 않습니다. 0.36.x와 0.37.0을 섞어 운영하지 말고 모든 서버를 함께 올리세요. (#66)
- Location Store의 생성 완료 기록(`creation-operation-terminal-v2`)도 protobuf 형식으로 바뀌었습니다. 별도 이관 없이, 진행 중이던 생성 작업의 기한(deadline)에서 5분이 지난 뒤 배포하세요. (#66)
- 0.36.x 이하 버전이 사용하던 Location Store로는 서버가 시작되지 않습니다. 새 Location Store를 준비해 배포하세요. (#624)
- 공식 Location Store provider를 etcd 하나로 통일하고 Redis·PostgreSQL Location Store provider를 제거했습니다. (#624)
- 별도 Relocation Store를 제거해 Host 이전이 Location Store만으로 동작합니다. 서버 설정에서 Relocation Store 등록을 제거하세요. (#624)

## 공개 API 및 새 기능

- 서버 호출에 동기 종료자 `Submit`을 추가하고, 사용하지 않던 큐 바이트 인수를 제거했습니다. (#137)
- 생성된 Protobuf `IMessage` 타입은 별도 등록 없이 서버 Framework의 내장 Protobuf codec을 사용합니다. 기존 `ZLinkProtobufCodec.Default` 등록은 호환성을 위해 유지됩니다. (#114)
- INPROC STREAM 경로에서도 비신뢰 송신을 지원합니다. (#340)

## 공개 API 변경

- 공식 메모리 위치 저장소 `Zlink.Framework.Contracts.Locations.ZLinkInMemoryLocationStore`를 추가했습니다. 모든 역할을 한 process에서 돌리는 서버는 바깥 저장소 없이 `options.AddLocationStore(new ZLinkInMemoryLocationStore());`로 등록해 쓸 수 있습니다. 저장한 내용은 process가 끝나면 함께 사라지며, 여러 process가 서로를 찾아야 하는 구성에서는 쓰지 않습니다. (#2083)

## 동작 변경

- 새 서버가 Mesh 상태 조회에 보이기까지 Location runtime의 `PollingInterval`만큼 걸릴 수 있습니다. (#1803)
- 서버를 비우다 되돌리지 못해 host가 끝나면 `Relocate`의 결과가 언제나 `Blocked`/`RelocationFailed`입니다. (#2072)
- Location Store에 연결할 수 없는 동안에도 기존 Actor와 Spot이 즉시 중단되지 않고 실행권 유효 범위 안에서 계속 동작합니다. (#624)
- 처리를 기다리는 메시지의 메모리에 상한(host 메모리 한도의 5%, 최대 512 MiB)이 생겨, 상한에 닿으면 받기를 멈추고 보내는 쪽이 기다립니다. (#56)
- Actor나 Spot을 만들 때 첫 host가 자리를 잡기 전에 거절하면 다른 host에서 다시 시도해, 앱이 받던 생성 실패가 줄어듭니다. (#1898)
- host를 종료할 때 이미 보낸 ClientServer 요청과 RouteMesh의 채널 요청·노드 요청의 응답을 종료 기한까지 기다립니다. (#1120)
- ClientServer 채널의 기본 16 MiB 메시지 크기 제한을 제거했습니다. 필요하면 옵션으로 직접 상한을 지정하세요. (#1355)
- 한 host에 MeshNode가 여럿일 때 `MeshName`과 `RID`를 함께 비교해, 다른 MeshNode로 잘못 라우팅되던 문제를 고쳤습니다. (#1764, #1853)
- Actor가 Spot에 참여할 때 Actor 생명주기 콜백보다 먼저 Session 경로 전환이 게시됩니다. (#1300)
- Entry Spot으로 돌아온 Actor의 다음 메시지가 Entry Spot `onJoinedActor` 이후에 실행됩니다. (#1794, #1855)
- 원격 Join의 `onJoinedActor` 안에서도 `leaveActor`를 호출할 수 있습니다. (#1794, #1855)
- 이전 중인 Session–Actor binding이 제한 시간 안에 마무리되지 않으면, 그 Session은 닫히며 새 Actor binding과 새 요청·송신을 더 이상 수락하지 않습니다. (#1800, #1924)
- 바인딩된 Session에서 받은 `Send`의 수락과 연결 종료 통지가 도착 순서대로 Actor에 전달됩니다. (#1907, #2050)
- 원격 핸들러에서 발생한 오류의 종류와 메시지가 Framework 오류 모델에 맞춰 일관되게 전달됩니다. (#1655)
- 대상 서버 연결이 아직 준비되기 전에 원격 Actor Join이 실패하면 이제 일관되게 `Unavailable`로 보고됩니다. (#2016)
- Spot `OnClosing` 콜백에 전달되는 취소 신호가 Spot 종료 기한에 맞춰 동작합니다. (#1861)
- JSON 값 안에 Protobuf 메시지를 넣으면 이제 조용히 손실되지 않고 인코딩·디코딩 오류로 거부됩니다. (#832, #952)
- 수신한 메시지 메타데이터 스냅샷에서 내부 예약 키를 제외합니다. (#296)
- 같은 서버 호출 객체를 두 번 제출하면 이제 실패합니다. (#378)
- host가 dispose되면 Framework runtime도 함께 종료됩니다. (#1623)
