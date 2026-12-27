[English](./framework-dotnet-0.36.6.md) | [한국어](./framework-dotnet-0.36.6.ko.md)

# ZLink .NET Framework 0.36.6 릴리스 노트

Framework 0.36.6은 0.36.5와 같은 .NET binding 1.34.3과 Core 1.34.3을 사용합니다. Framework의 공개 API는 0.36.5와 같습니다.

## 변경 사항

- Actor가 들어 있는 `PerActor` User Spot을 `RelocateAsync`로 다른 host로 옮기지 못하던 문제를 고쳤습니다. Spot을 먼저 옮기고 이어서 Actor를 옮기며, 옮긴 Actor는 원래 User Spot에 그대로 속합니다(#1549).

`SpotWide` User Spot, Instance Spot과 Entry Spot에 있는 Actor의 이전은 바뀌지 않았습니다.

## 업그레이드

wire와 Location Store에 저장하는 형식은 0.36.5와 같으므로 두 버전의 host를 함께 실행하며 차례로 바꿀 수 있습니다. 이 수정은 Spot을 받는 host에서 동작합니다. `PerActor` User Spot은 0.36.6으로 바꾼 host로만 옮겨집니다.

## 설치

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.6" />
```

릴리스 태그는 [`framework-dotnet/v0.36.6`](https://github.com/zlinksystems/zlink/releases/tag/framework-dotnet%2Fv0.36.6)입니다.
