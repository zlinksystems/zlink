[English](./framework-dotnet-0.37.0.md) | [한국어](./framework-dotnet-0.37.0.ko.md)

# ZLink .NET Framework 0.37.0 릴리스 노트

## 공개 API 변경

- 단일 프로세스용 공식 메모리 위치 저장소 `Zlink.Framework.Contracts.Locations.ZLinkInMemoryLocationStore`(`IZLinkLocationStore` 구현)를 추가했습니다. 단조 시계 기반 저장소 시각, 생성 시각 기반 초기 카운터, 인스턴스별 고유 version 접두사, 만료 항목과 scan snapshot의 분할 상환 정리를 제공합니다(Location Store §7.1).

## 동작 변경

- 새 서버가 Mesh 상태 조회에 보이기까지 Location runtime의 `PollingInterval`만큼 걸릴 수 있습니다. (#1803)
