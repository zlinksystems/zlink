# UDP 접속 토큰 발급·열기 C ABI (`zlink_udp_issuer`)

헤더는 `include/zlink_udp_issuer.h`, 구현은 `issuer.c`다. 발급(`zlink_udp_issue_connect_token`)과 열기(`zlink_udp_open_connect_token`)는 모두 번들된 netcode를 부르며 새 암호 코드는 없다. 이슈 #6477, 계약은 docs `02-udp-transport.md` §3.1.

## yojimbo(netcode)를 올릴 때 점검 항목

`netcode_token.h`는 netcode.c 안에만 있는 구조체 두 개를 **복사**해 둔 것이다(`netcode.h`에 선언이 없어 열기 함수가 필요로 한다).

| 복사본 (`netcode_token.h`) | 원본 (`core/udp/external/yojimbo/netcode/netcode.c`) |
|---|---|
| `struct netcode_connect_token_t` | 2263행 근방 |
| `struct netcode_connect_token_private_t` | 1151행 근방 |

yojimbo를 갱신할 때 두 구조체의 필드 순서·크기·상수(`NETCODE_VERSION_INFO_BYTES`, `NETCODE_CONNECT_TOKEN_NONCE_BYTES`, `NETCODE_CONNECT_TOKEN_PRIVATE_BYTES`)를 원본과 대조한다. 외부 함수 선언 세 개(`netcode_read_connect_token`, `netcode_decrypt_connect_token_private`, `netcode_read_connect_token_private`)의 시그니처도 같이 본다.

어긋남을 잡는 시험:

- `udp_issuer_abi`(ctest, `tests/issuer_abi_tests.c`의 `test_open`): 발급(원본 netcode 생성기)한 토큰을 열기 함수로 열어 `client_id`·`create_timestamp`·`expire_timestamp`·`spot_address`·`user_data` 필드를 대조한다. 앞쪽 필드가 어긋나면 값이 달라져 실패한다.
- ASan 구성의 같은 시험: 복사본이 원본보다 작아지면 netcode가 복사본 뒤를 쓰므로 스택 오버플로로 실패할 것으로 본다(실제 어긋난 구조체로 확인하지 않은 추정). **ASan이 아닌 구성에서는 이 경우를 놓칠 수 있다.**
- 아직 없는 것(후속, #6477): 복사본과 원본의 `sizeof`·`offsetof` 직접 대조 시험.
