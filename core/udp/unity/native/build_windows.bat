@echo off
rem usage: build_windows.bat <out_dir>
cmake -S "%~dp0." -B "%~1" -G "Visual Studio 17 2022" -A x64 || exit /b 1
cmake --build "%~1" --config Release --target zlink_udp_client
