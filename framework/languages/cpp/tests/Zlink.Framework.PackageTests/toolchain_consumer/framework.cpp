#include <zlink/framework.hpp>

int main ()
{
    const auto app = zlink::framework::app_t::create ();
    (void) app;
    return 0;
}
