[English](./framework-dotnet-0.37.0.md) | [한국어](./framework-dotnet-0.37.0.ko.md)

# ZLink .NET Framework 0.37.0 릴리스 노트

## 업그레이드

- 서버 사이의 메시지 형식이 protobuf로 바뀌어 0.36.x 이하 서버와는 연결되지 않습니다. 0.36.x와 0.37.0을 섞어 운영하지 말고 모든 서버를 함께 올리세요. (#66)
- Location Store의 생성 완료 기록(`creation-operation-terminal-v2`)도 protobuf 형식으로 바뀌었습니다. 별도 이관 없이, 진행 중이던 생성 작업의 기한(deadline)에서 5분이 지난 뒤 배포하세요. (#66)

## 공개 API 변경

- 공식 메모리 위치 저장소 `Zlink.Framework.Contracts.Locations.ZLinkInMemoryLocationStore`를 추가했습니다. 모든 역할을 한 process에서 돌리는 서버는 바깥 저장소 없이 `options.AddLocationStore(new ZLinkInMemoryLocationStore());`로 등록해 쓸 수 있습니다. 저장한 내용은 process가 끝나면 함께 사라지며, 여러 process가 서로를 찾아야 하는 구성에서는 쓰지 않습니다. (#2083)

## 동작 변경

- 새 서버가 Mesh 상태 조회에 보이기까지 Location runtime의 `PollingInterval`만큼 걸릴 수 있습니다. (#1803)
