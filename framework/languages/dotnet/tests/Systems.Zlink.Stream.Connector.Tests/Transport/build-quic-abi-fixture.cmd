@echo off
rem Run from a Visual Studio x64 Native Tools prompt. Outputs go to the requested directory.
if "%~1"=="" exit /b 2
pushd "%~1" || exit /b 2
cl /nologo /LD /MD /std:c11 /I "%~dp0..\..\..\..\..\..\core\quic-client" "%~dp0quic-abi-fixture.c" /link /OUT:zlink_quic_client.dll /EXPORT:zlink_quic_client_create /EXPORT:zlink_quic_client_destroy /EXPORT:zlink_quic_client_connect /EXPORT:zlink_quic_client_close /EXPORT:zlink_quic_client_wait /EXPORT:zlink_quic_client_send /EXPORT:zlink_quic_client_poll_packet /EXPORT:zlink_quic_event_release /EXPORT:zlink_quic_client_get_stats
set "quic_fixture_result=%errorlevel%"
popd
exit /b %quic_fixture_result%
