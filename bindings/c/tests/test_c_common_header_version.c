#include <zlink/common.h>

#define CHECK(expr)                                                                                \
    do {                                                                                           \
        if (!(expr))                                                                               \
            return __LINE__;                                                                       \
    } while (0)

int main (void)
{
    CHECK (ZLINK_VERSION_MAJOR == 1);
    CHECK (ZLINK_VERSION_MINOR == 34);
    CHECK (ZLINK_VERSION_PATCH == 2);
    CHECK (ZLINK_VERSION == ZLINK_MAKE_VERSION (1, 34, 2));
    return 0;
}
