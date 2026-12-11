[English](./framework-dotnet-0.36.1.md) | [한국어](./framework-dotnet-0.36.1.ko.md)

# ZLink .NET Framework 0.36.1 Release Notes

Framework 0.36.1 uses the .NET binding 1.30.1 and Core 1.30.0.

## New Features

- `Zlink.Framework.Locations.Postgresql` provides the official PostgreSQL Location Store and Relocation Store. Register `ZLinkPostgresqlLocationStore` and `ZLinkPostgresqlRelocationStore` separately. (#6841)
- The PostgreSQL provider is .NET only in this release; Java, C++, and Node arrive in 0.37.0. For configuration, see the [PostgreSQL Location Provider interface document](../../../framework/doc/framework/common/spec/server/languages/dotnet/interfaces/08-location-provider-postgresql.en.md). (#28)
- The Store admin tool ships as a separate .NET tool package, `zlink-location-postgresql-admin`. `init` creates the tables and the namespace's Store time row, `run` keeps the Store time updated and runs cleanup until stopped, and `cleanup` runs cleanup once. (#6841)

## Install

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.1" />
<PackageReference Include="Zlink.Framework.Locations.Postgresql" Version="0.36.1" />
```

```sh
dotnet tool install zlink-location-postgresql-admin --version 0.36.1
```

The release tag is [`framework-dotnet/v0.36.1`](https://github.com/zlink-systems/zlink/releases/tag/framework-dotnet%2Fv0.36.1).
