#include <windows.h>
BOOL WINAPI DllMain (HINSTANCE, DWORD reason, LPVOID)
{
    if (reason == DLL_PROCESS_DETACH) {
        LARGE_INTEGER bytes{};
        BOOL ok = GetFileSizeEx (GetStdHandle (STD_OUTPUT_HANDLE), &bytes);
        const char *record = !ok ? " X" : bytes.QuadPart == 7 ? " 7" :
          bytes.QuadPart == 17 ? " F" : " ?";
        DWORD n;
        WriteFile (GetStdHandle (STD_ERROR_HANDLE), record, 2, &n, nullptr);
    }
    return TRUE;
}
