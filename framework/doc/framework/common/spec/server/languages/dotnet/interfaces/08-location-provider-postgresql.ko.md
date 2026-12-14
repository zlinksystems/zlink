# .NET 공식 PostgreSQL Location·Relocation Store 공개 인터페이스

[.NET 언어별 interface 목차](README.ko.md) · [Provider SPI](08-authority-relocation.ko.md) ·
[Location 설정과 운영](08-location-maintenance.ko.md)

## 1. 범위

공식 PostgreSQL package(`Zlink.Framework.Locations.Postgresql`)는 Location Store class와 Relocation Store class를
하나씩 제공한다. 두 class는 같은 option type을 받으며 각각 따로 등록한다. Public surface는 Store instance를
만들기 위한 option으로 제한한다. 각 option의 뜻과 조건, 공통 동작과 저장 형식은
[공식 PostgreSQL provider](../../../05-location-relocation/08-location-store-postgresql.ko.md)가 소유한다.
PostgreSQL 전용 Framework registration helper나 두 Store를 함께 구현하는 class는 제공하지 않는다.
Store 관리 도구는 이 package와 따로 배포하는 .NET tool package `zlink-location-postgresql-admin`이다 — .NET tool package는 library package와 한 package로 묶을 수 없다
([공식 PostgreSQL provider §4.2](../../../05-location-relocation/08-location-store-postgresql.ko.md#42-store-관리-도구)).

## 2. Public Contract

```csharp
namespace Zlink.Framework.Locations.Postgresql;

public sealed class ZLinkPostgresqlLocationOptions
{
    public string ConnectionString { get; set; } = string.Empty;
    public string Schema { get; set; } = "zlink";
    public string Namespace { get; set; } = string.Empty;
    public TimeSpan OperationTimeout { get; set; }
        = TimeSpan.FromSeconds(5);
}

public sealed class ZLinkPostgresqlLocationStore :
    Zlink.Framework.LocationProvider.IZLinkLocationStore,
    IAsyncDisposable
{
    public ZLinkPostgresqlLocationStore(ZLinkPostgresqlLocationOptions options);
    public ZLinkPostgresqlLocationStore(
        Action<ZLinkPostgresqlLocationOptions> configure);
    public ValueTask DisposeAsync();
}

public sealed class ZLinkPostgresqlRelocationStore :
    Zlink.Framework.LocationProvider.IZLinkRelocationStore,
    IAsyncDisposable
{
    public ZLinkPostgresqlRelocationStore(ZLinkPostgresqlLocationOptions options);
    public ZLinkPostgresqlRelocationStore(
        Action<ZLinkPostgresqlLocationOptions> configure);
    public ValueTask DisposeAsync();
}
```

생성자는 [공통 option](../../../05-location-relocation/08-location-store-postgresql.ko.md#12-공개-option)의 조건에
어긋나면 database에 접속하기 전에 `ArgumentException`으로 거부한다. `ConnectionString`은 Npgsql이 받는 connection string이다. Store가 소유한 operation은 구현한 generic
provider SPI와 정확히 같다.

## 3. 수명

Framework 등록 뒤 Store 수명은 Framework가 소유한다. Dispose가 시작되면 새 operation은
`ObjectDisposedException`으로 실패하며, 진행 중인 operation이 끝난 뒤 열린 snapshot과 connection을 포함해
Store가 소유한 자원을 해제한다.

## 4. 등록 예제

```csharp
var postgres = new ZLinkPostgresqlLocationOptions
{
    ConnectionString = "Host=pg-1,pg-2;Database=zlink;Username=zlink;Target Session Attributes=read-write",
    Namespace = "zlink-game"
};

services.AddZLinkFramework(options =>
{
    options.AddLocationStore(new ZLinkPostgresqlLocationStore(postgres));
    options.AddRelocationStore(new ZLinkPostgresqlRelocationStore(postgres));
    // 두 Store는 같은 database와 namespace를 쓰지만 각각 등록한다.
});
```

Application은 등록 뒤 Store operation을 직접 호출하거나 Store를 교체·dispose하지 않는다.
