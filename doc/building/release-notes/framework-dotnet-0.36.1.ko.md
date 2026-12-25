[English](./framework-dotnet-0.36.1.md) | [한국어](./framework-dotnet-0.36.1.ko.md)

# ZLink .NET Framework 0.36.1 릴리스 노트

Framework 0.36.1은 .NET binding 1.30.1과 Core 1.30.0을 사용합니다.

## 0.35.x에서 올릴 때

- 0.35.x에서 올리면 [0.36.0 공개 API 변경](./framework-dotnet-0.36.0.ko.md#공개-api-변경)(connector 메시지 크기 옵션 제거, #6793)을 따릅니다.

## 새 기능

- `Zlink.Framework.Locations.Postgresql`은 PostgreSQL 기반 공식 Location Store와 Relocation Store를 제공합니다. `ZLinkPostgresqlLocationStore`와 `ZLinkPostgresqlRelocationStore`를 각각 등록합니다. (#28)
- PostgreSQL provider는 이번 릴리스에서 .NET 전용이며 Java·C++·Node는 0.37.0에서 제공합니다. 설정은 [PostgreSQL Location Provider interface 문서](https://github.com/zlinksystems/zlink/blob/framework-dotnet/v0.36.1/framework/doc/framework/common/spec/server/languages/dotnet/interfaces/08-location-provider-postgresql.ko.md)를 참고하세요. (#28)
- Store 관리 도구는 별도 .NET tool 패키지 `zlink-location-postgresql-admin`으로 제공합니다. `init`은 table과 namespace의 Store 시각 행을 만들고, `run`은 멈출 때까지 Store 시각 갱신과 정리를 수행하며, `cleanup`은 정리를 한 번 수행합니다. (#28)

## 설치

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.1" />
<PackageReference Include="Zlink.Framework.Locations.Postgresql" Version="0.36.1" />
```

```sh
dotnet tool install zlink-location-postgresql-admin --version 0.36.1
```

릴리스 태그는 [`framework-dotnet/v0.36.1`](https://github.com/zlinksystems/zlink/releases/tag/framework-dotnet%2Fv0.36.1)입니다.
