# 3. Request 계약

> [공통 계약 목차](README.ko.md)

## 3.1 HTTP 메서드

7종: `get / post / put / delete / patch / head / options`. client 인스턴스와
client builder(one-shot) 양쪽에서 동일 이름으로 제공한다.

언어 편차: cpp는 키워드 회피로 `delete_`.

## 3.2 path와 query

- path는 `/`로 시작해야 한다. 아니면 `ProtocolError`.
- `query(name, value)`는 percent-encoding을 적용해 URL에 누적한다.
- baseUrl + path 결합과 query 직렬화 결과는 5개 언어에서 동일해야 한다
  (계약 테스트 축).

## 3.3 헤더

- `header(name, value)` — 요청별 헤더. **client `defaultHeader`보다 우선**한다.
- 헤더 name은 대소문자 무시로 비교한다.
- 래퍼는 다음을 자동 주입하며 사용자가 override할 수 있다:
  `user-agent: zlink-http-client/<버전>`, `accept: application/json`.

## 3.4 요청별 timeout

`timeout(시간)` — 이 요청에 한해 client 기본 timeout을 대체한다.
의미론은 [6장 §6.2](06-redirect-retry-cookie.ko.md)의 시도당 timeout과 동일.

## 3.5 body 소스 5종과 배타 규칙

| 소스 | 시그니처(개념) | content-type | retry |
| --- | --- | --- | --- |
| typed JSON | `body(dto)` | `application/json` 자동(명시 시 미덮음) | 가능 |
| raw | `body(content, contentType)` | 인자 그대로 | 가능 |
| streaming 업로드 | `bodyStream(provider, contentType)` | 인자 그대로, chunked 전송 | **제외** |
| form | `form(name, value)` 누적 | `application/x-www-form-urlencoded` | 가능 |
| multipart | `multipart(name, value)` / `multipartFile(name, filename, content, contentType)` 누적 | `multipart/form-data` + boundary | 가능 |

- **상호 배타**: 서로 다른 소스를 한 요청에 섞으면 `ProtocolError`
  ("single body source").
- typed JSON 직렬화는 언어 codec 계층에 위임한다: cpp framework JSON profile(`dto_traits`),
  dotnet codec registry(기본 `System.Text.Json` Web), java/kotlin Jackson,
  node `JSON.stringify`.
- **typed JSON body에 Protobuf message가 있으면 보내지 않고 `ProtocolError`로 끝난다.** 값 자체, 필드, 목록, map과 더 깊은 곳을
  모두 본다. 그대로 JSON으로 바꾸면 Protobuf의 필드가 오류 없이 사라지거나 모양이 달라지기 때문이다. 무엇을 Protobuf message로 보는지와
  오류 메시지에 적는 것은 서버의 규칙([Message model](../server/00-foundation/05-message-model.ko.md))과 같다. C++는 최상위,
  DTO 필드나 container 원소로 쓴 Protobuf message type에 `dto_traits`가 없으면 compile에 실패한다. dotnet의 codec registry에 등록한 Protobuf codec이 최상위 message를 encode하는 것에는
  적용하지 않는다. Protobuf는 encode한 bytes를 raw body로도 보낼 수 있다.
- streaming provider는 pull형이다: chunk를 반환하고, 종료를 언어 관용의
  "없음" 값으로 알린다(cpp `std::nullopt`, dotnet/java/kotlin/node `null`).
- streaming 업로드는 rewind가 불가능하므로 retry와 redirect 재전송에서
  제외된다([6장](06-redirect-retry-cookie.ko.md)).
- `multipartFile`의 content는 현행 계약상 문자열이다. 바이너리 파일 업로드는
  `bodyStream`으로 우회한다(개정 후보 [R4](10-revision-candidates.ko.md)).

## 3.6 예시 (개념 표기)

```
client.post("/games")
      .header("x-request-id", "req-8f2c41")
      .query("region", "kr")
      .body(create_game_req)     // typed JSON
      .timeout(3s)
      .submit<create_game_res>() // typed response terminator — Java·Node 표기.
                                 // 언어별 이름은 언어별 인터페이스 §1.4
```
