---
title: "게임 엔진 통합 · C#/.NET"
---

<!-- generated:start -->
<!-- 이 파일은 `common/guide/stream-connector/12-engine-integration.ko.md`에서 생성한다. 직접 고치지 않는다.
     고칠 곳은 공통 소스이고, `python3 doc/site/scripts/generate_language_guides.py`로 다시 만든다. -->
<!-- generated:end -->

# 게임 엔진 통합

<!-- framework-adapter-nav:start -->
[목차](README.ko.md) | [이전: Godot C#](09-godot-csharp.ko.md) | [다음: Node Protobuf 송수신](../../../node/guide/stream-connector/40-protobuf.ko.md)
<!-- framework-adapter-nav:end -->

<!-- language-switch:start -->
다른 언어로 보기 — [C++](../../../cpp/guide/stream-connector/12-engine-integration.ko.md) · **C#/.NET** · [Java](../../../java/guide/stream-connector/12-engine-integration.ko.md) · [Kotlin](../../../kotlin/guide/stream-connector/12-engine-integration.ko.md) · [Node/TypeScript](../../../node/guide/stream-connector/12-engine-integration.ko.md)
{ .zlink-langswitch }
<!-- language-switch:end -->

!!! info "이 장을 읽고 나면"

    엔진과 빌드 대상에 맞는 connector를 고르고, 설치부터 packet 송수신과 배포까지 다루는
    가이드와 실행 가능한 Engine Lobby sample을 찾을 수 있다.

게임 client는 STREAM server에 연결한다. Unity는 빌드 대상에 따라 connector가 달라지고,
Unreal과 Godot C#은 각각 C++와 .NET connector를 사용한다. 다음 표의 가이드는 설치, 연결,
송수신과 main thread 규칙을 다룬다. 배포 열은 엔진별 package와 빌드 절차를 가리킨다.

| 엔진과 빌드 대상 | connector | 사용 가이드 | 배포 |
|---|---|---|---|
| Unity native | `.NET` | [Unity native](../../../dotnet/guide/stream-connector/08-unity.ko.md) | [Unity sample의 native build](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/Unity/README.ko.md) |
| Unity WebGL | TypeScript connector와 UPM 어댑터 | [Unity WebGL](../../../node/guide/stream-connector/09-unity-webgl.ko.md) | [Unity sample의 WebGL build](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/Unity/README.ko.md) |
| Unreal | C++ connector의 Unreal plugin | [엔진 어댑터](../../../cpp/guide/stream-connector/09-engine-adapters.ko.md) | [C++ 배포](../../../cpp/guide/stream-connector/10-packaging.ko.md) |
| Godot C# | `.NET` | [Godot C#](../../../dotnet/guide/stream-connector/09-godot-csharp.ko.md) | Godot C# 장은 배포 절차를 다루지 않는다 |
| Godot C++ | C++ connector의 GDExtension 어댑터 | [엔진 어댑터](../../../cpp/guide/stream-connector/09-engine-adapters.ko.md) | [C++ 배포](../../../cpp/guide/stream-connector/10-packaging.ko.md) |
| Axmol | C++ connector의 Axmol 어댑터 | [엔진 어댑터](../../../cpp/guide/stream-connector/09-engine-adapters.ko.md) | [C++ 배포](../../../cpp/guide/stream-connector/10-packaging.ko.md) |
| Cocos Creator web | TypeScript connector | [브라우저](../../../node/guide/stream-connector/08-browser.ko.md) | [Cocos Creator sample](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/CocosCreator/README.ko.md) |

## 1. Engine Lobby sample

[Engine Lobby 계약](../../../common/sample/engine-lobby/README.ko.md)은 server와 client가 주고받는
packet을 정의한다. 어떤 engine client가 있고 각각 어느 미러 저장소로 제공되는지는 그 계약의
[구현 구조](../../../common/sample/engine-lobby/README.ko.md#8-구현-구조) 표가 정한다. 이 장은 Unity와 Unreal
client의 코드를 인용한다.

Unity sample은 같은 client source를 native와 WebGL 빌드에 사용한다. 다음 코드는
연결한 뒤 `JoinReq`로 응답을 받고 `ChatMsg`를 보낸다.

```csharp title="Unity/Assets/EngineLobby/ZLinkClient.cs"
--8<-- "framework/languages/engines/Unity/Assets/EngineLobby/ZLinkClient.cs:connect"
```

```csharp title="Unity/Assets/EngineLobby/ZLinkClient.cs"
--8<-- "framework/languages/engines/Unity/Assets/EngineLobby/ZLinkClient.cs:send"
```

`On<ChatNotify>` callback은 `Update()`에서 `Dispatch.Async()`를 실행할 때 처리된다.

```csharp title="Unity/Assets/EngineLobby/ZLinkClient.cs"
--8<-- "framework/languages/engines/Unity/Assets/EngineLobby/ZLinkClient.cs:receive"
```

Unreal client는 plugin을 만든 뒤 연결하고, `PingReq`의 응답을 받으면 lobby 참가를 시작한다.

```cpp title="Unreal/Source/EngineLobby/Private/EngineLobbyClientActor.cpp"
--8<-- "framework/languages/engines/Unreal/Source/EngineLobby/Private/EngineLobbyClientActor.cpp:connect-call"
```

`JoinReq`는 응답을 기다리고, `ChatMsg`는 단방향으로 보낸다.

```cpp title="Unreal/Source/EngineLobby/Private/EngineLobbyClientActor.cpp"
--8<-- "framework/languages/engines/Unreal/Source/EngineLobby/Private/EngineLobbyClientActor.cpp:send"
```

`Tick()`에서 connector를 pump하면 `ChatNotify` delegate가 화면을 갱신한다.

```cpp title="Unreal/Source/EngineLobby/Private/EngineLobbyClientActor.cpp"
--8<-- "framework/languages/engines/Unreal/Source/EngineLobby/Private/EngineLobbyClientActor.cpp:receive"
```
