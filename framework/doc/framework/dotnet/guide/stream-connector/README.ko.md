# .NET Stream Connector

`.NET` STREAM client connector의 가이드다. 데스크톱·서버 애플리케이션과
네이티브 빌드 게임 엔진(Unity · Godot C#)이 대상이다.

웹 빌드에는 이 connector를 사용하지 않는다. Unity WebGL과 Godot Web은
[Node/TypeScript connector](../../../node/guide/stream-connector/README.ko.md)를 사용한다.

| 순서 | 문서 | 내용 |
|----|------|------|
| 1 | [Stream Connector 개요](01-overview.ko.md) | 무엇에 쓰고 어디서 도는가, 서버 framework와의 경계 |
| 2 | [설치와 첫 연결](02-getting-started.ko.md) | 패키지 설치, 최소 연결, 첫 송신과 수신 |
| 3 | [Connector 옵션](03-connector-options.ko.md) | 옵션 목록과 기본값, 값이 검증되는 시점 |
| 4 | [packet 송신](04-sending.ko.md) | send와 request, packet 이름이 정해지는 순서, codec |
| 5 | [packet 수신](05-receiving.ko.md) | 등록과 해제, dispatch mode, 수신 큐와 개수 |
| 6 | [연결 생명주기](06-lifecycle.ko.md) | 연결 상태, 재연결, heartbeat, 종료 사유 |
| 7 | [오류 처리](07-error-handling.ko.md) | 닫힌 오류 코드 집합과 언어별 전달 방식 |
| 8 | [Unity](08-unity.ko.md) | 네이티브 빌드 Unity에서의 사용 |
| 9 | [Godot C#](09-godot-csharp.ko.md) | Godot C# 프로젝트에서의 사용 |
| 10 | [게임 엔진 통합](12-engine-integration.ko.md) | 엔진별 connector 선택과 Engine Lobby sample |
| 11 | [Node Protobuf 송수신](../../../node/guide/stream-connector/40-protobuf.ko.md) | protobufjs 코드 생성, 고정 타입 push와 명시 응답 타입 |
| 12 | [Node Protobuf codec과 타입](../../../node/guide/stream-connector/41-protobuf-codecs.ko.md) | codec 선택, 여러 메시지 제약, 서버 packet 이름 |

파일 번호는 언어에 상관없이 같은 장을 가리키는 식별자다. 1~7장은 다섯 언어가 공유한다.

## 채팅 연결의 Actor {#chat-connection-actors}

한 연결에 채널별 Actor를 bind하면 클라이언트는 각 Actor의 [handle](05-receiving.ko.md#82-bound-통지로-handle을-받는다)로 해당 채널의 메시지를 보낸다.
채널에 들어가기 전이나 모든 채널에서 나온 뒤에도 채널 목록과 입장 요청을 처리할 수 있도록, 앱은 Entry Spot에 남는 기본 Actor를 연결 동안 bind해 둘 수 있다.
Actor를 여러 개 bind한 연결에서는 기본 Actor도 해당 handle로 지정한다.
[서버 가이드](../server/README.ko.md#chat-client-actors)에 Actor를 bind하고 정리하는 순서가 있다.

## 관련 문서

- 공개 계약: [`.NET` 공개 계약](../../../common/spec/stream-connector/languages/dotnet/03-stream-connector.ko.md)
- 서버 가이드: [`.NET` 서버 가이드](../server/README.ko.md)
