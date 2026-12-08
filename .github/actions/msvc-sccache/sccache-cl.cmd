@echo off
rem MSBuild passes cl output channels (VS_UNICODE_OUTPUT, SARIF_OUTPUT_PIPE) as inherited
rem handles. The sccache server runs cl in another process where those handles do not
rem exist, so cl writes nowhere and MSBuild logs lose every diagnostic (#6031). Clear
rem them so cl writes to stdout/stderr, which sccache returns to MSBuild.
set VS_UNICODE_OUTPUT=
set SARIF_OUTPUT_PIPE=
sccache "%ZLINK_SCCACHE_CL%" %*
