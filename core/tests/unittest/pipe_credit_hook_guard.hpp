/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_TEST_PIPE_CREDIT_HOOK_GUARD_HPP
#define ZLINK_TEST_PIPE_CREDIT_HOOK_GUARD_HPP

#include "core/pipe.hpp"

// Installs the global pipe credit hook for one scope. A failing Unity assertion
// leaves its test with longjmp, which runs no destructor: keep assertions out
// of the scope and out of the hook, and assert on the results afterwards.
class pipe_credit_hook_guard_t
{
  public:
    pipe_credit_hook_guard_t (zlink::pipe_decoder_credit_test_hook_fn hook_,
                              void *userdata_)
    {
        zlink::test_set_pipe_decoder_credit_hook (hook_, userdata_);
    }
    ~pipe_credit_hook_guard_t ()
    {
        zlink::test_set_pipe_decoder_credit_hook (NULL, NULL);
    }

  private:
    pipe_credit_hook_guard_t (const pipe_credit_hook_guard_t &) = delete;
    pipe_credit_hook_guard_t &operator= (const pipe_credit_hook_guard_t &) =
      delete;
};

#endif
