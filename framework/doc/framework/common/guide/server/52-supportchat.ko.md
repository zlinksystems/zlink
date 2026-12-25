# SupportChat 따라 읽기

!!! info "이 장을 읽고 나면"

    SupportChat 샘플을 편집기에 열고, 고객의 상담 요청이 상담원에게 배정되고 대화가 닫히기까지
    메시지가 어느 서버의 어느 코드를 지나는지 따라갈 수 있다. 이 장의 코드는 [언어별 예제 저장소의 SupportChat 샘플](https://github.com/zlinksystems/zlink-<언어>-examples/tree/main/samples/SupportChat)에서 가져온다.

[샘플 고르기](14-samples.ko.md#5-supportchat--라이브-채팅-상담-시스템-구축)가 이 샘플을 소개한다.
이 장은 역할과 코드 위치, 주요 메시지 흐름, 실행 검증을 소스 순서대로 설명한다. 요구사항과
메시지 계약은 [SupportChat 시나리오](../../../common/sample/supportchat/README.ko.md)에서 참고한다.

## 1. 이 샘플이 보여 주는 것

`Session`은 클라이언트 세션을 관리하는 session node입니다. `Support`는 conversation Spot이 있는 play node입니다.
`Api`는 일반 HTTP 서버처럼 인증과 대화 개설 요청을 받아 처리하는 api node입니다.
play node인 `Support`는 `supportchat.api` [ClientServer Channel](../../../common/spec/server/02-channel-transport/03-client-server-channel.ko.md)의 Client로 api node인 `Api`를 호출합니다.

고객과 상담원은 각각 session node의 STREAM 연결 하나만 유지한다. 인증은 API가, 대화 상태는
Support의 conversation Spot이 소유한다. 상담원 한 명이 여러 대화를 동시에 처리하므로, 상담원의
연결 하나에 roster Actor와 대화별 conversation Actor가 함께 묶인다. 상담원은 방별 Actor handle로
packet을 보내고, Session은 packet의 Actor slot으로 relay 대상을 고른다.

<iframe class="zlink-diagram" src="/common/diagrams/14-supportchat.html" title="SupportChat 샘플 토폴로지" loading="lazy" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/14-supportchat.html" target="_blank">↗ 크게 보기</a></p>

이 장이 따라가는 흐름은 인증과 identity Actor bind → 상담 열기와 배정 → 상담원의 대화 join →
Actor slot으로 relay되는 채팅 → idle timer와 종료 순서다.

## 2. 역할과 코드 위치

| 역할 | process 수 | 소유하는 것 | 코드 위치 |
| --- | ---: | --- | --- |
| session node (Session) | 1 | STREAM 연결, 인증·join packet, Actor bind와 Actor slot relay | `Server/Session` |
| api node (Api) | 1 | token 검증, conversation Spot 생성 요청 | `Server/Api` |
| play node (Support) | 1 | Entry Spot, conversation Spot, identity·roster·conversation Actor, 배정과 push | `Server/Support/Infrastructure` |
| Client | 1 | 고객 시나리오와 상담원 시나리오, self-check | `Client` |

참가자, `MessageSeq`, typing과 idle·close 전이는 `Server/Support/Domain`에 있고 framework type을
참조하지 않는다. 상담원의 capacity 판단은 `Server/Support/Application`이 맡는다. 메시지는
`Shared`의 JSON 계약이 정한다.

## 3. 서버 구성

Session은 Support mesh의 object를 호출하고 API channel을 호출하며 STREAM 연결을 받는다.

=== "C#/.NET"

    `Server/Session/SessionServerHostFactory.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/SupportChat/Server/Session/SessionServerHostFactory.cs:doc-sc-session-register"
    ```

=== "C++"

    `Server/Session/main.cpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/SupportChat/Server/Session/main.cpp:doc-sc-session-register"
    ```

=== "Java"

    `Server/Session/src/main/java/systems/zlink/samples/supportchat/server/session/Program.java`

    ```java
    --8<-- "framework/languages/java/samples/java/SupportChat/Server/Session/src/main/java/systems/zlink/samples/supportchat/server/session/Program.java:doc-sc-session-register"
    ```

=== "Kotlin"

    `Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/session/SessionApplication.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/SupportChat/Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/session/SessionApplication.kt:doc-sc-session-register"
    ```

=== "Node/TypeScript"

    `Server/Session/supportchat-session-module.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/SupportChat.Ts/Server/Session/supportchat-session-module.ts:doc-sc-session-register"
    ```

Support는 Entry Spot, Actor factory와 conversation Spot factory를 등록한다.

=== "C#/.NET"

    `Server/Support/SupportServerHostFactory.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/SupportChat/Server/Support/SupportServerHostFactory.cs:doc-sc-support-register"
    ```

=== "C++"

    `Server/Support/main.cpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/SupportChat/Server/Support/main.cpp:doc-sc-support-register"
    ```

=== "Java"

    `Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/Program.java`

    ```java
    --8<-- "framework/languages/java/samples/java/SupportChat/Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/Program.java:doc-sc-support-register"
    ```

=== "Kotlin"

    `Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/SupportApplication.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/SupportChat/Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/SupportApplication.kt:doc-sc-support-register"
    ```

=== "Node/TypeScript"

    `Server/Support/supportchat-support-module.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/SupportChat.Ts/Server/Support/supportchat-support-module.ts:doc-sc-support-register"
    ```

## 4. 인증과 identity Actor

client가 보낸 첫 packet은 인증 요청이다. session은 packet 이름으로 인증, 대화 join, 그 밖의
packet을 나눈다.

<iframe class="zlink-diagram" src="/common/diagrams/sample-supportchat-auth-join.html" title="인증, 상담 생성과 agent join" loading="lazy" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/sample-supportchat-auth-join.html" target="_blank">↗ 크게 보기</a></p>

인증 뒤에는 identity Actor를 session에 묶어 이후 packet을 identity 또는 conversation Actor로 relay한다.

=== "C#/.NET"

    `Server/Session/Sessions/SupportChatSession.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/SupportChat/Server/Session/Sessions/SupportChatSession.cs:doc-sc-session-dispatch"
    ```

=== "C++"

    `Server/Session/main.cpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/SupportChat/Server/Session/main.cpp:doc-sc-session-dispatch"
    ```

=== "Java"

    `Server/Session/src/main/java/systems/zlink/samples/supportchat/server/session/sessions/SupportChatSession.java`

    ```java
    --8<-- "framework/languages/java/samples/java/SupportChat/Server/Session/src/main/java/systems/zlink/samples/supportchat/server/session/sessions/SupportChatSession.java:doc-sc-session-dispatch"
    ```

=== "Kotlin"

    `Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/session/sessions/SupportChatSession.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/SupportChat/Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/session/sessions/SupportChatSession.kt:doc-sc-session-dispatch"
    ```

=== "Node/TypeScript"

    `Server/Session/Sessions/supportchat-session.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/SupportChat.Ts/Server/Session/Sessions/supportchat-session.ts:doc-sc-session-dispatch"
    ```

인증이 끝나면 session은 identity Actor를 만들거나 찾아 현재 session에 묶는다. 고객이면 그 Actor가
곧 대화의 참가자이고, 상담원이면 roster Actor다.

=== "C#/.NET"

    `Server/Session/Sessions/SupportChatSession.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/SupportChat/Server/Session/Sessions/SupportChatSession.cs:doc-sc-session-auth"
    ```

=== "C++"

    `Server/Session/main.cpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/SupportChat/Server/Session/main.cpp:doc-sc-session-auth"
    ```

=== "Java"

    `Server/Session/src/main/java/systems/zlink/samples/supportchat/server/session/sessions/SupportChatSession.java`

    ```java
    --8<-- "framework/languages/java/samples/java/SupportChat/Server/Session/src/main/java/systems/zlink/samples/supportchat/server/session/sessions/SupportChatSession.java:doc-sc-session-auth"
    ```

=== "Kotlin"

    `Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/session/sessions/SupportChatSession.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/SupportChat/Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/session/sessions/SupportChatSession.kt:doc-sc-session-auth"
    ```

=== "Node/TypeScript"

    `Server/Session/Sessions/supportchat-session.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/SupportChat.Ts/Server/Session/Sessions/supportchat-session.ts:doc-sc-session-auth"
    ```

같은 id로 다시 접속하면 같은 Actor에 새 session이 묶인다. 묶기는
[Session과 Actor 연결](24-actor-session.ko.md)이 다룬다.

## 5. 상담 열기와 상담원 배정

고객의 open 요청은 identity Actor로 relay되어 Entry Spot의 actor request handler에 도착한다.
handler는 API에 conversation 생성을 요청하고, 받은 id로 conversation Spot join을 예약한다.

=== "C#/.NET"

    `Server/Support/Infrastructure/ZLink/Spots/EntrySpot/Handlers/OpenConversationActorHandler.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/SupportChat/Server/Support/Infrastructure/ZLink/Spots/EntrySpot/Handlers/OpenConversationActorHandler.cs:doc-sc-open-actor"
    ```

=== "C++"

    `Server/Support/main.cpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/SupportChat/Server/Support/main.cpp:doc-sc-open-actor"
    ```

=== "Java"

    `Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/spots/entryspot/handlers/OpenConversationActorHandler.java`

    ```java
    --8<-- "framework/languages/java/samples/java/SupportChat/Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/spots/entryspot/handlers/OpenConversationActorHandler.java:doc-sc-open-actor"
    ```

=== "Kotlin"

    `Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/infrastructure/zlink/spots/entryspot/handlers/OpenConversationActorHandler.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/SupportChat/Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/infrastructure/zlink/spots/entryspot/handlers/OpenConversationActorHandler.kt:doc-sc-open-actor"
    ```

=== "Node/TypeScript"

    `Server/Support/Infrastructure/ZLink/Spots/EntrySpot/support-entry-handlers.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/SupportChat.Ts/Server/Support/Infrastructure/ZLink/Spots/EntrySpot/support-entry-handlers.ts:doc-sc-open-actor"
    ```

API는 Spot manager로 conversation Spot을 만든다. framework가 id를 발급하고 owner를 고른다.

=== "C#/.NET"

    `Server/Api/Handlers/OpenConversationHandler.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/SupportChat/Server/Api/Handlers/OpenConversationHandler.cs:doc-sc-api-open"
    ```

=== "C++"

    `Server/Api/main.cpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/SupportChat/Server/Api/main.cpp:doc-sc-api-open"
    ```

=== "Java"

    `Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/infrastructure/FrameworkConversationSpotFactory.java`

    ```java
    --8<-- "framework/languages/java/samples/java/SupportChat/Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/infrastructure/FrameworkConversationSpotFactory.java:doc-sc-api-open"
    ```

=== "Kotlin"

    `Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/infrastructure/zlink/FrameworkConversationStarter.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/SupportChat/Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/infrastructure/zlink/FrameworkConversationStarter.kt:doc-sc-api-open"
    ```

=== "Node/TypeScript"

    `Server/Api/Handlers/open-conversation-handler.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/SupportChat.Ts/Server/Api/Handlers/open-conversation-handler.ts:doc-sc-api-open"
    ```

고객 Actor의 join이 끝나면 conversation Spot이 capacity가 남은 상담원을 고르고, 그 roster Actor의
bound session으로 배정 notify를 보낸다. 남은 상담원이 없으면 오류가 아니라 대기 상태다.

=== "C#/.NET"

    `Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/ConversationSpot.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/SupportChat/Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/ConversationSpot.cs:doc-sc-assign"
    ```

=== "C++"

    `Server/Support/main.cpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/SupportChat/Server/Support/main.cpp:doc-sc-assign"
    ```

=== "Java"

    `Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/spots/conversationspot/ConversationSpot.java`

    ```java
    --8<-- "framework/languages/java/samples/java/SupportChat/Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/spots/conversationspot/ConversationSpot.java:doc-sc-assign"
    ```

=== "Kotlin"

    `Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/infrastructure/zlink/spots/conversationspot/ConversationSpot.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/SupportChat/Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/infrastructure/zlink/spots/conversationspot/ConversationSpot.kt:doc-sc-assign"
    ```

=== "Node/TypeScript"

    `Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/conversation-spot.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/SupportChat.Ts/Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/conversation-spot.ts:doc-sc-assign"
    ```

roster Actor는 Entry Spot에 있고 conversation Spot의 member가 아니다. 그래도 bound session으로
보내는 데는 Actor의 위치가 필요 없다.

=== "C#/.NET"

    `Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/Notifications/ConversationNotificationPublisher.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/SupportChat/Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/Notifications/ConversationNotificationPublisher.cs:doc-sc-roster-push"
    ```

=== "C++"

    `Server/Support/main.cpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/SupportChat/Server/Support/main.cpp:doc-sc-roster-push"
    ```

=== "Java"

    `Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/infrastructure/ConversationNotificationPublisher.java`

    ```java
    --8<-- "framework/languages/java/samples/java/SupportChat/Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/infrastructure/ConversationNotificationPublisher.java:doc-sc-roster-push"
    ```

=== "Kotlin"

    `Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/infrastructure/zlink/spots/conversationspot/notifications/ConversationNotificationPublisher.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/SupportChat/Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/infrastructure/zlink/spots/conversationspot/notifications/ConversationNotificationPublisher.kt:doc-sc-roster-push"
    ```

=== "Node/TypeScript"

    `Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/conversation-spot.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/SupportChat.Ts/Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/conversation-spot.ts:doc-sc-roster-push"
    ```

User Spot 생성은 [Spot](21-spot.ko.md#4-호출하는-쪽--spot을-호출하는-node)이, join 예약은
[Actor membership](35-actor-membership.ko.md#2-예약-등록--handler가-끝난-뒤에-실행된다)이 다룬다.

## 6. 상담원의 대화 join — 연결 하나, Actor 여럿

한 Actor는 동시에 한 Spot에만 속한다. roster Actor는 Entry Spot에 남아야 하므로, 상담원이 대화에
들어갈 때 session은 대화별 conversation Actor를 새로 만들어 같은 session에 추가로 묶는다.

=== "C#/.NET"

    `Server/Session/Sessions/SupportChatSession.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/SupportChat/Server/Session/Sessions/SupportChatSession.cs:doc-sc-agent-join"
    ```

=== "C++"

    `Server/Session/main.cpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/SupportChat/Server/Session/main.cpp:doc-sc-agent-join"
    ```

=== "Java"

    `Server/Session/src/main/java/systems/zlink/samples/supportchat/server/session/sessions/SupportChatSession.java`

    ```java
    --8<-- "framework/languages/java/samples/java/SupportChat/Server/Session/src/main/java/systems/zlink/samples/supportchat/server/session/sessions/SupportChatSession.java:doc-sc-agent-join"
    ```

=== "Kotlin"

    `Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/session/sessions/SupportChatSession.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/SupportChat/Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/session/sessions/SupportChatSession.kt:doc-sc-agent-join"
    ```

=== "Node/TypeScript"

    `Server/Session/Sessions/supportchat-session.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/SupportChat.Ts/Server/Session/Sessions/supportchat-session.ts:doc-sc-agent-join"
    ```

이후 그 대화의 push는 conversation Actor의 bound session, 곧 상담원의 같은 연결로 도착한다. 묶을
수 있는 개수와 규칙은
[Session 묶음의 동작 원리](39-session-binding.ko.md#1-묶을-수-있는-개수--session-하나에-actor-여럿-actor-하나에-session-하나)가
다룬다.

## 7. 채팅 — Actor로 고르는 relay

상담원은 `JoinConversationRes.actorId`로 방의 Actor handle을 찾아 그 handle로 채팅 packet을 보낸다.
고객은 연결에 묶인 단일 Actor로 보낸다. 인증과 `JoinConversationReq(conversationId)`는 Session
handler가 직접 처리하는 binding packet이다. 그 밖의 packet은 Session이 payload를 해석하지 않고
relay한다. packet의 Actor slot이 있으면 dispatch context에 묶인 해당 Actor로, 없으면 연결의
identity Actor로 보낸다.

<iframe class="zlink-diagram" src="/common/diagrams/sample-supportchat-chat-typing.html" title="채팅과 typing" loading="lazy" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/sample-supportchat-chat-typing.html" target="_blank">↗ 크게 보기</a></p>

=== "C#/.NET"

    `Server/Session/Sessions/SupportChatSession.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/SupportChat/Server/Session/Sessions/SupportChatSession.cs:doc-sc-actor-relay"
    ```

=== "C++"

    `Server/Session/main.cpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/SupportChat/Server/Session/main.cpp:doc-sc-actor-relay"
    ```

=== "Java"

    `Server/Session/src/main/java/systems/zlink/samples/supportchat/server/session/sessions/SupportChatSession.java`

    ```java
    --8<-- "framework/languages/java/samples/java/SupportChat/Server/Session/src/main/java/systems/zlink/samples/supportchat/server/session/sessions/SupportChatSession.java:doc-sc-actor-relay"
    ```

=== "Kotlin"

    `Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/session/sessions/SupportChatSession.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/SupportChat/Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/session/sessions/SupportChatSession.kt:doc-sc-actor-relay"
    ```

=== "Node/TypeScript"

    `Server/Session/Sessions/supportchat-session.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/SupportChat.Ts/Server/Session/Sessions/supportchat-session.ts:doc-sc-actor-relay"
    ```

conversation Spot은 메시지에 `MessageSeq`를 부여하고, 보낸 사람을 제외한 참가자의 bound session으로
notify를 push한다.

=== "C#/.NET"

    `Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/Notifications/ConversationNotificationPublisher.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/SupportChat/Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/Notifications/ConversationNotificationPublisher.cs:doc-sc-message-push"
    ```

=== "C++"

    `Server/Support/main.cpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/SupportChat/Server/Support/main.cpp:doc-sc-message-push"
    ```

=== "Java"

    `Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/infrastructure/ConversationNotificationPublisher.java`

    ```java
    --8<-- "framework/languages/java/samples/java/SupportChat/Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/infrastructure/ConversationNotificationPublisher.java:doc-sc-message-push"
    ```

=== "Kotlin"

    `Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/infrastructure/zlink/spots/conversationspot/notifications/ConversationNotificationPublisher.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/SupportChat/Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/infrastructure/zlink/spots/conversationspot/notifications/ConversationNotificationPublisher.kt:doc-sc-message-push"
    ```

=== "Node/TypeScript"

    `Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/conversation-spot.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/SupportChat.Ts/Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/conversation-spot.ts:doc-sc-message-push"
    ```

응답 token의 수명은 [STREAM의 동작 원리](38-stream-boundary.ko.md#3-응답-token의-수명)가, Spot 안에서
한 번에 하나씩 실행되는 범위는 [실행 모델](32-execution-model.ko.md)이 다룬다.

## 8. idle timer와 종료

마지막 메시지 뒤 일정 시간이 지나면 conversation Spot의 timer가 대화를 idle로 옮기고, grace 시간
안에 메시지가 없으면 닫는다.

<iframe class="zlink-diagram" src="/common/diagrams/sample-supportchat-idle-close.html" title="idle, close와 reconnect" loading="lazy" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/sample-supportchat-idle-close.html" target="_blank">↗ 크게 보기</a></p>

idle timer는 대화 state를 바꾸고, 연결 끊김은 availability만 바꾸므로 두 경로는 서로 다른 상태를 다룬다.

=== "C#/.NET"

    `Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/Handlers/ConversationIdleTimerHandler.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/SupportChat/Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/Handlers/ConversationIdleTimerHandler.cs:doc-sc-idle-timer"
    ```

=== "C++"

    `Server/Support/main.cpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/SupportChat/Server/Support/main.cpp:doc-sc-idle-timer"
    ```

=== "Java"

    `Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/spots/conversationspot/ConversationIdleTimerHandler.java`

    ```java
    --8<-- "framework/languages/java/samples/java/SupportChat/Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/spots/conversationspot/ConversationIdleTimerHandler.java:doc-sc-idle-timer"
    ```

=== "Kotlin"

    `Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/infrastructure/zlink/spots/conversationspot/ConversationSpot.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/SupportChat/Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/infrastructure/zlink/spots/conversationspot/ConversationSpot.kt:doc-sc-idle-timer"
    ```

=== "Node/TypeScript"

    `Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/Handlers/conversation-idle-timer-handler.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/SupportChat.Ts/Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/Handlers/conversation-idle-timer-handler.ts:doc-sc-idle-timer"
    ```

대화가 닫히면 배정된 상담원의 capacity가 돌아온다. 상담원의 연결이 끊기면 Entry Spot의 disconnect
callback이 availability를 내리고, 대화 상태는 그대로 남아 재접속 뒤 이어진다.

=== "C#/.NET"

    `Server/Support/Infrastructure/ZLink/Spots/EntrySpot/SupportEntrySpot.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/SupportChat/Server/Support/Infrastructure/ZLink/Spots/EntrySpot/SupportEntrySpot.cs:doc-sc-agent-disconnect"
    ```

=== "C++"

    ```cpp
    // C++ 샘플의 Entry Spot에는 disconnect callback이 없다. 끊겨도 availability는 내려가지 않는다.
    ```

=== "Java"

    `Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/spots/entryspot/SupportEntrySpot.java`

    ```java
    --8<-- "framework/languages/java/samples/java/SupportChat/Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/spots/entryspot/SupportEntrySpot.java:doc-sc-agent-disconnect"
    ```

=== "Kotlin"

    `Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/infrastructure/zlink/spots/entryspot/SupportEntrySpot.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/SupportChat/Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/infrastructure/zlink/spots/entryspot/SupportEntrySpot.kt:doc-sc-agent-disconnect"
    ```

=== "Node/TypeScript"

    `Server/Support/Infrastructure/ZLink/Spots/EntrySpot/support-entry-spot.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/SupportChat.Ts/Server/Support/Infrastructure/ZLink/Spots/EntrySpot/support-entry-spot.ts:doc-sc-agent-disconnect"
    ```

availability는 상담원이 요청으로 켜고 끈다.

=== "C#/.NET"

    `Server/Support/Infrastructure/ZLink/Spots/EntrySpot/Handlers/SetAgentAvailableHandler.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/SupportChat/Server/Support/Infrastructure/ZLink/Spots/EntrySpot/Handlers/SetAgentAvailableHandler.cs:doc-sc-set-available"
    ```

=== "C++"

    `Server/Support/main.cpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/SupportChat/Server/Support/main.cpp:doc-sc-set-available"
    ```

=== "Java"

    `Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/spots/entryspot/handlers/SetAgentAvailableActorHandler.java`

    ```java
    --8<-- "framework/languages/java/samples/java/SupportChat/Server/Support/src/main/java/systems/zlink/samples/supportchat/server/support/spots/entryspot/handlers/SetAgentAvailableActorHandler.java:doc-sc-set-available"
    ```

=== "Kotlin"

    `Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/infrastructure/zlink/spots/entryspot/handlers/SetAgentAvailableHandler.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/SupportChat/Server/Support/src/main/kotlin/systems/zlink/samples/kotlin/supportchat/server/support/infrastructure/zlink/spots/entryspot/handlers/SetAgentAvailableHandler.kt:doc-sc-set-available"
    ```

=== "Node/TypeScript"

    `Server/Support/Infrastructure/ZLink/Spots/EntrySpot/support-entry-handlers.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/SupportChat.Ts/Server/Support/Infrastructure/ZLink/Spots/EntrySpot/support-entry-handlers.ts:doc-sc-set-available"
    ```

timer는 [Timer와 worker](36-timer-worker.ko.md#1-timer--주기-실행)가, 끊김 통지가 도착하는 곳은
[Session 묶음의 동작 원리](39-session-binding.ko.md#3-연결이-끊길-때의-통지)가 다룬다.

## 9. 실행과 검증

runner 하나가 Location 서버 컨테이너, 서버 process와 client 시나리오를 함께 띄운다.

=== "C#/.NET"

    ```bash
    framework/languages/dotnet/samples/SupportChat/run_sample.sh
    ```

=== "C++"

    ```bash
    framework/languages/cpp/samples/SupportChat/run_sample.sh
    ```

=== "Java"

    ```bash
    framework/languages/java/samples/java/SupportChat/run_sample.sh
    ```

=== "Kotlin"

    ```bash
    framework/languages/java/samples/kotlin/SupportChat/run_sample.sh
    ```

=== "Node/TypeScript"

    ```bash
    framework/languages/node/samples/SupportChat.Ts/run_sample.sh
    ```

client는 배정 notify, `MessageSeq` 순서, typing notify, idle과 close 전이, 재접속 뒤의 state를
assertion으로 확인한다. 확인 항목과 로그 문자열은
[SupportChat 시나리오](../../../common/sample/supportchat/README.ko.md#9-client-self-check)가
정한다.

## 10. 관련 문서

- 다른 샘플과의 비교와 선택 기준: [샘플 고르기](14-samples.ko.md)
- 요구사항, 메시지 계약과 완료 기준: [SupportChat 시나리오](../../../common/sample/supportchat/README.ko.md)
- session 하나에 Actor 하나만 묶는 구성: [Bingo 따라 읽기](50-bingo.ko.md)

<script>
(function(){function s(f){try{var d=f.contentDocument;var h=d.body?d.body.scrollHeight:0;if(h>40)f.style.height=h+"px";}catch(e){}}document.querySelectorAll("iframe.zlink-diagram").forEach(function(f){f.addEventListener("load",function(){setTimeout(function(){s(f);},250);});});[400,1000,2000].forEach(function(t){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},t);});window.addEventListener("resize",function(){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},150);});})();
</script>
