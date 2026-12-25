
/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_YPIPE_BASE_HPP_INCLUDED__
#define __ZLINK_YPIPE_BASE_HPP_INCLUDED__

#include <stddef.h>
#include <stdint.h>

#include "utils/macros.hpp"

namespace zlink
{
struct ypipe_replacement_accounting_t
{
    ypipe_replacement_accounting_t () : bytes (0), complete_messages (0) {}

    uint64_t bytes;
    uint64_t complete_messages;
};

enum ypipe_read_result_t
{
    ypipe_read_empty,
    ypipe_read_rejected,
    ypipe_read_consumed
};

//  Common queue contract for ordinary and conflating pipes.

template <typename T> class ypipe_base_t
{
  public:
    virtual ~ypipe_base_t () ZLINK_DEFAULT;
    virtual void write (const T &value_, bool incomplete_) = 0;
    virtual void write_with_replacement_accounting (const T &value_,
                                                    bool incomplete_,
                                                    uint64_t (*) (const T &),
                                                    bool (*) (const T &),
                                                    ypipe_replacement_accounting_t *replaced_)
    {
        if (replaced_) {
            replaced_->bytes = 0;
            replaced_->complete_messages = 0;
        }
        write (value_, incomplete_);
    }
    virtual void discard_accounting (uint64_t (*) (const T &),
                                     bool (*) (const T &),
                                     ypipe_replacement_accounting_t *discarded_)
    {
        if (discarded_) {
            discarded_->bytes = 0;
            discarded_->complete_messages = 0;
        }
    }
    virtual bool unwrite (T *value_) = 0;
    virtual bool flush () = 0;
    virtual bool check_read () = 0;
    virtual int diag_c_nonnull () { return -1; }
    virtual bool read (T *value_,
                       bool *prefetched_batch_exhausted_ = NULL) = 0;
    //  Inspect an item that is already visible to the reader without
    //  publishing the ypipe sleep marker. Implementations may extend the
    //  reader's prefetched range only when the writer has already published
    //  one; an empty probe must leave the reader awake.
    virtual bool probe_if_published (void (*fn_) (const T &, void *),
                                     void *userdata_) = 0;
    //  Inspect, from the front, the items the reader has already prefetched
    //  until fn_ returns false. Neither extends the prefetched range nor
    //  publishes the sleep marker. Returns false when the range ended first.
    virtual bool visit_prefetched (bool (*fn_) (const T &, void *),
                                   void *userdata_) = 0;
    virtual ypipe_read_result_t
    read_if (T *value_, bool (*fn_) (const T &, void *), void *userdata_,
             bool *prefetched_batch_exhausted_ = NULL) = 0;
};
}

#endif
