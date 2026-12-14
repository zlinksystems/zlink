# .NET Official PostgreSQL Location and Relocation Store Public Interface

[.NET language interface index](README.en.md) · [Provider SPI](08-authority-relocation.en.md) ·
[Location configuration and operation](08-location-maintenance.en.md)

## 1. Scope

The official PostgreSQL package (`Zlink.Framework.Locations.Postgresql`) provides one Location Store class and one
Relocation Store class. Both take the same options type and are registered separately. The public surface is
limited to the options needed to create the Store instances. The meaning and conditions of each option, the common
behavior, and the storage format are owned by the
[official PostgreSQL provider](../../../05-location-relocation/08-location-store-postgresql.en.md). There is no
PostgreSQL-specific Framework registration helper and no class that implements both Stores. The Store admin tool
ships as a separate .NET tool package, `zlink-location-postgresql-admin` — a .NET tool package cannot be combined with a library package
([official PostgreSQL provider §4.2](../../../05-location-relocation/08-location-store-postgresql.en.md#42-store-admin-tool)).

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

The constructors reject violations of the
[common option](../../../05-location-relocation/08-location-store-postgresql.en.md#12-public-options) conditions with
`ArgumentException` before connecting to the database. `ConnectionString` is a connection string that Npgsql accepts. The operations each Store owns are exactly the generic
provider SPI it implements.

## 3. Lifetime

After Framework registration, the Framework owns the Store's lifetime. Once dispose starts, new operations fail with
`ObjectDisposedException`, and after operations in progress finish, the Store releases the resources it owns,
including open snapshots and connections.

## 4. Registration Example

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
    // Both Stores use the same database and namespace but are registered separately.
});
```

The application doesn't call Store operations directly, replace the Store, or dispose it after registration.
